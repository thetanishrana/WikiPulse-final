"""Compaction: merge the many small Parquet files of finished days into one file per partition.

The archiver writes a small file per flush (about 300 s), which adds up to hundreds of files per day
and slows every Spark read. Once a day is over (plus a grace period for late events) its partition is
rewritten as a single file, sorted by event_time, with duplicate event_ids removed.

Crash safe: the merged file is written under a temporary name and renamed into place BEFORE the old
files are deleted. A crash in between leaves duplicates, which the next pass removes (it dedupes).

Run once: python -m ingest.compact          (the archiver also runs it hourly)
"""
from __future__ import annotations

import logging
import time
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ingest.archiver import SCHEMA

log = logging.getLogger("ingest.compact")


def compact_partition(part_dir: Path) -> int:
    """Merge a partition's part-*.parquet files into one. Returns how many files were removed."""
    files = sorted(part_dir.glob("part-*.parquet"))
    if len(files) < 2:
        return 0
    rows: dict[str, dict] = {}
    for f in files:
        for r in pq.read_table(f, schema=SCHEMA).to_pylist():
            rows[r["event_id"]] = r
    merged = sorted(rows.values(), key=lambda r: (r["event_time"], r["event_id"]))
    stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime())
    final = part_dir / f"part-{stamp}-c{uuid.uuid4().hex[:7]}.parquet"
    tmp = final.with_name(f".{final.name}.tmp")   # a leading dot: Spark and pyarrow skip hidden files
    pq.write_table(pa.Table.from_pylist(merged, schema=SCHEMA), tmp, compression="snappy")
    tmp.replace(final)
    for f in files:
        f.unlink()
    return len(files)


def compact_old_days(root: Path | str, *, grace_hours: float = 6, now: datetime | None = None) -> tuple[int, int]:
    """Compact every partition whose day ended at least `grace_hours` ago.

    Returns (partitions compacted, files removed).
    """
    now = now or datetime.now(UTC)
    partitions = removed = 0
    for part in sorted(Path(root).glob("source=*/lang=*/date=*")):
        try:
            day = date.fromisoformat(part.name.removeprefix("date="))
        except ValueError:
            continue
        day_end = datetime(day.year, day.month, day.day, tzinfo=UTC) + timedelta(days=1)
        if now < day_end + timedelta(hours=grace_hours):
            continue
        n = compact_partition(part)
        if n:
            partitions += 1
            removed += n
    return partitions, removed


def main() -> None:
    from common.config import load_config

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config()
    parts, files = compact_old_days(cfg["archiver"]["output_dir"], grace_hours=cfg["archiver"]["compact_after_hours"])
    print(f"compacted {parts} partitions, removed {files} files")


if __name__ == "__main__":
    main()
