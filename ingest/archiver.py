"""Archiver: Kafka `events.text` -> Parquet `events/` table (docs/CONTRACTS.md section 3).

Layout: <output_dir>/source=<s>/lang=<l>/date=<YYYY-MM-DD>/part-<ts>-<uuid>.parquet
`source`, `lang` and `date` (UTC, from event_time) live in the path (Hive style), not in the files.

Delivery is at-least-once: offsets are committed only after the files are written, so a crash can
leave duplicate rows. Downstream readers must drop duplicates by `event_id`.

Run: python -m ingest.archiver
"""
from __future__ import annotations

import json
import logging
import signal
import time
import uuid
from collections import defaultdict
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

log = logging.getLogger("ingest.archiver")

SCHEMA = pa.schema(
    [
        ("event_id", pa.string()),
        ("event_time", pa.string()),
        ("ingest_time", pa.string()),
        ("topic", pa.string()),
        ("topic_id", pa.string()),
        ("user", pa.string()),
        ("is_bot", pa.bool_()),
        ("action", pa.string()),
        ("size_delta", pa.int64()),
        ("text", pa.string()),
        ("url", pa.string()),
    ]
)
PARTITION_FIELDS = ("source", "lang", "date")


def write_batch(events: Iterable[dict[str, Any]], output_dir: Path | str) -> list[Path]:
    """Write events to partitioned Parquet files. Drops duplicate event_ids within the batch."""
    groups: dict[tuple[str, str, str], dict[str, dict[str, Any]]] = defaultdict(dict)
    for ev in events:
        key = (ev["source"], ev["lang"], ev["event_time"][:10])
        groups[key][ev["event_id"]] = ev
    written: list[Path] = []
    stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime())
    for (source, lang, date), by_id in groups.items():
        rows = list(by_id.values())
        table = pa.Table.from_pylist(
            [{f.name: r.get(f.name) for f in SCHEMA} for r in rows], schema=SCHEMA
        )
        part_dir = Path(output_dir) / f"source={source}" / f"lang={lang}" / f"date={date}"
        part_dir.mkdir(parents=True, exist_ok=True)
        final = part_dir / f"part-{stamp}-{uuid.uuid4().hex[:8]}.parquet"
        tmp = final.with_name(f".{final.name}.tmp")   # a leading dot: Spark and pyarrow skip hidden files
        pq.write_table(table, tmp, compression="snappy")
        tmp.replace(final)  # readers never see half-written files
        written.append(final)
    return written


def run(cfg: dict[str, Any]) -> None:
    from confluent_kafka import Consumer

    arc = cfg["archiver"]
    consumer = Consumer(
        {
            "bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
            "group.id": arc["group_id"],
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([cfg["kafka"]["topics"]["events"]])
    batch: list[dict[str, Any]] = []
    last_flush = time.monotonic()
    total = 0

    def flush() -> None:
        nonlocal batch, last_flush, total
        if batch:
            files = write_batch(batch, arc["output_dir"])
            consumer.commit(asynchronous=False)  # only after the files exist
            total += len(batch)
            log.info("wrote %d events to %d files (total %d)", len(batch), len(files), total)
        batch = []
        last_flush = time.monotonic()

    def compact() -> None:
        from ingest.compact import compact_old_days

        try:
            parts, files = compact_old_days(arc["output_dir"], grace_hours=arc["compact_after_hours"])
        except (OSError, pa.ArrowException) as exc:  # never let housekeeping stop the archiver
            log.warning("compaction failed: %s", exc)
            return
        if parts:
            log.info("compacted %d partitions, removed %d small files", parts, files)

    signal.signal(signal.SIGTERM, signal.default_int_handler)
    compact()
    next_compact = time.monotonic() + arc["compact_every_seconds"]
    try:
        while True:
            if time.monotonic() >= next_compact:
                compact()
                next_compact = time.monotonic() + arc["compact_every_seconds"]
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    log.warning("kafka error: %s", msg.error())
                else:
                    try:
                        batch.append(json.loads(msg.value()))
                    except json.JSONDecodeError:
                        log.warning("skipping malformed message at offset %s", msg.offset())
            if len(batch) >= arc["batch_size"] or (
                batch and time.monotonic() - last_flush >= arc["batch_seconds"]
            ):
                flush()
    except KeyboardInterrupt:
        log.info("stopping; flushing remaining events")
    finally:
        flush()
        consumer.close()


def main() -> None:
    from common.config import load_config

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    run(load_config())


if __name__ == "__main__":
    main()
