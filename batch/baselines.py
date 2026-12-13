"""Baselines: how much activity is normal for each topic (docs/CONTRACTS.md `baselines/` table).

Reads the Parquet `events/` table, counts events and distinct non-bot users per topic in
`window_minutes` buckets, and averages over EVERY bucket in the observed period, counting the
buckets where the topic was silent as zero. Otherwise rare topics would look busier than they are.

  mean_count = sum(count) / N        std_count = sqrt(sum(count^2) / N - mean^2)
  N = number of buckets between the first and last event in the input (shared by all topics)

With `detection.ignore_revert_edits` on (and a `text` column in the input) revert-like edits are not counted, so a
baseline measures what the detector measures; the period (N) is still taken from every event.

Topics with fewer than `baselines.min_events` events are left out; the detector gives them the
global default baseline. To judge a backtest fairly, learn only from data BEFORE the period you
score (--end), so baselines never contain the event being detected.

Run: python -m batch.baselines [--start 2026-11-30] [--end 2026-12-01]
(needs JDK 17 or 21; restart the detector afterwards, it reads baselines at startup)
"""
from __future__ import annotations

import argparse
import logging
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.reverts import spark_is_revert
from common.spark import build_spark

log = logging.getLogger("batch.baselines")
KEYS = ["source", "lang", "topic"]


def compute_baselines(
    events: DataFrame, cfg: dict[str, Any], *, computed_at: str | None = None
) -> DataFrame:
    """events needs: source, lang, topic, event_time (ISO string), user, is_bot."""
    window = int(cfg["detection"]["window_minutes"])
    min_events = int(cfg["baselines"]["min_events"])
    computed_at = computed_at or datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    secs = window * 60

    bucketed = events.withColumn(
        "bucket", F.floor(F.unix_timestamp(F.to_timestamp("event_time")) / secs)
    )
    span = bucketed.agg(F.min("bucket").alias("lo"), F.max("bucket").alias("hi")).first()
    if span is None or span["lo"] is None:
        raise ValueError("no events to compute baselines from")
    n_buckets = int(span["hi"] - span["lo"] + 1)
    log.info("%d buckets of %d minutes in the input", n_buckets, window)

    counted = bucketed
    if cfg["detection"].get("ignore_revert_edits") and "text" in events.columns:
        counted = bucketed.where(~spark_is_revert(F.col("lang"), F.col("text"), F.col("source")))
    per_bucket = counted.groupBy(*KEYS, "bucket").agg(
        F.count("*").alias("c"),
        F.size(F.collect_set(F.when(~F.col("is_bot"), F.col("user")))).alias("u"),
    )
    n = F.lit(float(n_buckets))
    totals = per_bucket.groupBy(*KEYS).agg(
        F.sum("c").alias("total_events"),
        (F.sum("c") / n).alias("mean_count"),
        (F.sum(F.col("c") * F.col("c")) / n).alias("mean_sq"),
        (F.sum("u") / n).alias("mean_users"),
    )
    return (
        totals.where(F.col("total_events") >= min_events)
        .withColumn(
            "std_count",
            F.sqrt(F.greatest(F.col("mean_sq") - F.col("mean_count") * F.col("mean_count"), F.lit(0.0))),
        )
        .select(
            *KEYS,
            F.lit(window).alias("window_minutes"),
            "mean_count",
            "std_count",
            "mean_users",
            F.lit(n_buckets * window / 1440.0).alias("days_observed"),
            F.lit(computed_at).alias("computed_at"),
        )
    )


def main() -> None:
    from common.config import load_config

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--input", default=cfg["baselines"]["input_dir"])
    p.add_argument("--output", default=cfg["detection"]["baselines_path"])
    p.add_argument("--start", help="UTC date or datetime, inclusive")
    p.add_argument("--end", help="UTC date or datetime, exclusive")
    args = p.parse_args()

    from eval.replay import parse_bound

    spark = build_spark(cfg, "wikipulse-baselines")
    spark.sparkContext.setLogLevel("WARN")
    events = spark.read.option("basePath", args.input).parquet(args.input)
    if args.start:
        events = events.where(F.col("event_time") >= parse_bound(args.start))
    if args.end:
        events = events.where(F.col("event_time") < parse_bound(args.end))
    result = compute_baselines(events, cfg)
    result.write.mode("overwrite").partitionBy("source", "lang").parquet(args.output)
    out = spark.read.parquet(args.output)
    log.info("wrote %d baselines to %s", out.count(), args.output)
    spark.stop()


if __name__ == "__main__":
    main()
