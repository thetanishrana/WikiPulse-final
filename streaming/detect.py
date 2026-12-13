"""Streaming detection job: Kafka `events.text` -> windowed counts -> spike scores -> alerts.

Pipeline (docs/PLAN.md "Detection, version 1"):
  1. Parse TextEvent JSON, drop duplicate event_ids (collector restarts can replay events).
  2. Sliding window (15 min, every 5 min) per (source, lang, topic): event count and distinct
     non-bot users. Stateful, runs in `update` mode so alerts fire as soon as a window crosses
     the thresholds. A window may be emitted several times as it grows; the alert upsert key
     (run_id, alert_id) makes that safe.
  3. Per micro-batch (`foreachBatch`): join baselines (or the global default), score, filter,
     then write to Kafka `alerts` and upsert into MongoDB.

Live and backtest runs use this same job; only --run-id and --starting-offsets differ.

Run: python -m streaming.detect --run-id live   (needs JDK 17 or 21; see README.md)
"""
from __future__ import annotations

import argparse
import logging
import signal
import time
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.reverts import spark_is_revert
from common.spark import build_spark

log = logging.getLogger("streaming.detect")

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("source", T.StringType()),
        T.StructField("event_time", T.StringType()),
        T.StructField("lang", T.StringType()),
        T.StructField("topic", T.StringType()),
        T.StructField("user", T.StringType()),
        T.StructField("is_bot", T.BooleanType()),
        T.StructField("text", T.StringType()),   # the edit summary; only read when revert edits are ignored
    ]
)
ISO_FMT = "yyyy-MM-dd'T'HH:mm:ss'Z'"
KEYS = ["source", "lang", "topic"]


def without_reverts(events: DataFrame) -> DataFrame:
    """Drop edits whose summary is revert-like (see common/reverts.py). Needs `source`, `lang` and `text`."""
    return events.where(~spark_is_revert(F.col("lang"), F.col("text"), F.col("source")))


def parse_events(df: DataFrame, ignore_reverts: bool = False) -> DataFrame:
    """JSON string column `value` -> typed columns, with `ts` as a timestamp.

    With `ignore_reverts`, revert-like edits are dropped before anything is counted.
    """
    events = (
        df.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .where(F.col("event_id").isNotNull() & F.col("event_time").isNotNull())
        .withColumn("ts", F.to_timestamp("event_time"))
    )
    return without_reverts(events) if ignore_reverts else events


def aggregate_windows(events: DataFrame, cfg: dict[str, Any]) -> DataFrame:
    """Window counts per topic. Works on batch and streaming frames (needs `ts`)."""
    det = cfg["detection"]
    return (
        events.groupBy(
            F.window("ts", f"{det['window_minutes']} minutes", f"{det['slide_minutes']} minutes"),
            *KEYS,
        )
        .agg(
            F.count("*").alias("event_count"),
            # Exact distinct count; countDistinct is not allowed in streaming aggregation.
            F.size(F.collect_set(F.when(~F.col("is_bot"), F.col("user")))).alias("unique_users"),
        )
        .select(
            *KEYS,
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "event_count",
            "unique_users",
        )
        .where(F.col("unique_users") >= det["min_unique_users"])  # cheap pre-filter
    )


def score_alerts(
    windows: DataFrame, baselines: DataFrame | None, cfg: dict[str, Any]
) -> DataFrame:
    """Join baselines (default when missing), compute the spike score, keep real alerts.

    baselines columns used: source, lang, topic, mean_count, std_count (docs/CONTRACTS.md).
    """
    det = cfg["detection"]
    default = det["default_baseline"]
    df = windows
    if baselines is not None:
        b = baselines.select(*KEYS, F.col("mean_count").alias("_mean"), F.col("std_count").alias("_std"))
        df = df.join(F.broadcast(b), KEYS, "left")
    else:
        df = df.withColumn("_mean", F.lit(None).cast("double")).withColumn(
            "_std", F.lit(None).cast("double")
        )
    df = (
        df.withColumn("baseline_mean", F.coalesce("_mean", F.lit(float(default["mean_count"]))))
        .withColumn("baseline_std", F.coalesce("_std", F.lit(float(default["std_count"]))))
        .drop("_mean", "_std")
        .withColumn(
            "score",
            (F.col("event_count") - F.col("baseline_mean"))
            / F.greatest(F.col("baseline_std"), F.lit(float(det["min_std"]))),
        )
        .where((F.col("unique_users") >= det["min_unique_users"]) & (F.col("score") >= det["min_score"]))
    )
    return df.select(
        *KEYS,
        F.date_format("window_start", ISO_FMT).alias("window_start"),
        F.date_format("window_end", ISO_FMT).alias("window_end"),
        "event_count",
        "unique_users",
        "baseline_mean",
        "baseline_std",
        "score",
    )


def load_baselines(
    spark: SparkSession, cfg: dict[str, Any], path: str | None = None
) -> DataFrame | None:
    """Baselines for the configured window length, or None if the table doesn't exist yet."""
    det = cfg["detection"]
    path = path or det["baselines_path"]
    if path == "none" or not Path(path).exists():
        log.warning("no baselines at %s; using the global default baseline", path)
        return None
    return spark.read.parquet(path).where(F.col("window_minutes") == det["window_minutes"])


def kafka_read_options(cfg: dict[str, Any], events_topic: str | None, starting_offsets: str) -> dict[str, str]:
    """Options of the Kafka source. `maxOffsetsPerTrigger` bounds a micro-batch, so a backlog is read in slices."""
    det = cfg["detection"]
    opts = {
        "kafka.bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
        "subscribe": events_topic or cfg["kafka"]["topics"]["events"],
        "startingOffsets": starting_offsets,
        "failOnDataLoss": "false",
        # A paused machine or a slow broker should not kill the stream: wait longer before a read times out.
        "kafka.default.api.timeout.ms": str(int(det["kafka_api_timeout_seconds"]) * 1000),
    }
    if int(det.get("max_offsets_per_trigger", 0)) > 0:
        opts["maxOffsetsPerTrigger"] = str(int(det["max_offsets_per_trigger"]))
    return opts


def run(
    cfg: dict[str, Any],
    *,
    run_id: str,
    starting_offsets: str,
    events_topic: str | None = None,
    baselines_path: str | None = None,
    enrich: bool = True,
    trigger_seconds: float | None = None,
) -> None:
    from streaming.sinks import AlertSink

    det = cfg["detection"]
    spark = build_spark(cfg, "wikipulse-detect", with_kafka=True)
    spark.sparkContext.setLogLevel("WARN")
    baselines = load_baselines(spark, cfg, baselines_path)
    sink = AlertSink.from_config(cfg, run_id, enrich=enrich)

    raw = spark.readStream.format("kafka").options(**kafka_read_options(cfg, events_topic, starting_offsets)).load()
    events = (
        parse_events(raw, ignore_reverts=bool(det.get("ignore_revert_edits", False)))
        .withWatermark("ts", f"{det['watermark_minutes']} minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    windows = aggregate_windows(events, cfg)

    def process(batch: DataFrame, batch_id: int) -> None:
        alerts = score_alerts(batch, baselines, cfg).collect()  # alerts are rare
        sink.write([r.asDict() for r in alerts])
        log.info("batch %d: %d alert rows", batch_id, len(alerts))

    query = (
        windows.writeStream.outputMode("update")
        .foreachBatch(process)
        .option("checkpointLocation", f"{det['checkpoint_dir']}/{run_id}")
        .trigger(processingTime=f"{trigger_seconds or det['trigger_seconds']} seconds")
        .start()
    )
    log.info("query started (run %s)", run_id)  # scripts/demo_replay.sh waits for this line
    # As PID 1 in Docker, Python ignores SIGTERM unless told otherwise. The handler only sets a
    # flag; the main thread stops the query itself (calling Spark from a handler would reuse the
    # py4j connection that awaitTermination is blocked on).
    stopping = False

    def _request_stop(*_: object) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, _request_stop)
    beat_every = float(det["heartbeat_seconds"])
    next_beat = 0.0
    try:
        while query.isActive and not stopping:
            query.awaitTermination(1)  # returns after 1 s, so the flag is checked regularly
            if time.monotonic() >= next_beat:
                sink.heartbeat(query.lastProgress)   # alive, and how far it has read; the web page warns when this goes quiet
                next_beat = time.monotonic() + beat_every
        log.info("stopping query")
        query.stop()
    finally:
        sink.close()


def main() -> None:
    from common.config import load_config

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", default="live", help='"live" or a backtest run name')
    p.add_argument("--starting-offsets", default="latest", help="latest | earliest (use for replays)")
    p.add_argument("--events-topic", help="override the input topic (e.g. a separate replay topic)")
    p.add_argument("--baselines-path", help='baselines Parquet dir, or "none" for the default baseline')
    p.add_argument("--no-wikidata", action="store_true", help="skip the Wikidata lookup (use for fast replays)")
    p.add_argument("--trigger-seconds", type=float, help="micro-batch interval (default: config; the demo uses 5)")
    p.add_argument("--max-offsets-per-trigger", type=int, help="most events one micro-batch reads (default: config; 0 = unbounded)")
    args = p.parse_args()
    cfg = load_config()
    if args.max_offsets_per_trigger is not None:
        cfg["detection"]["max_offsets_per_trigger"] = args.max_offsets_per_trigger
    run(
        cfg,
        run_id=args.run_id,
        starting_offsets=args.starting_offsets,
        events_topic=args.events_topic,
        baselines_path=args.baselines_path,
        enrich=not args.no_wikidata,
        trigger_seconds=args.trigger_seconds,
    )


if __name__ == "__main__":
    main()
