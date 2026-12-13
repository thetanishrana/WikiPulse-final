"""Export and import a data snapshot so teammates can work on the same data.

A snapshot is one .tar.gz holding the Parquet tables (`events/`, `ground_truth/`, `baselines/`) and
every stored alert (`alerts.jsonl`). Everything in it is public Wikipedia data and hashed user IDs.

  python -m common.snapshot export snapshots/wikipulse-2026-12-04.tar.gz
  python -m common.snapshot import snapshots/wikipulse-2026-12-04.tar.gz

Import extracts into data/ (path traversal and links are refused) and upserts the alerts into
MongoDB on (run_id, alert_id), so importing twice is harmless.
"""
from __future__ import annotations

import argparse
import io
import json
import tarfile
from pathlib import Path
from typing import Any

TABLES = ("events", "ground_truth", "baselines")
ALERTS_FILE = "alerts.jsonl"


def export_snapshot(out: Path, data_dir: Path, alerts: list[dict[str, Any]]) -> dict[str, int]:
    """Write the snapshot. Returns {table: file count, 'alerts': alert count}."""
    out.parent.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    tmp = out.with_suffix(".tmp")
    with tarfile.open(tmp, "w:gz") as tar:
        for name in TABLES:
            root = data_dir / name
            counts[name] = 0
            for f in sorted(p for p in root.rglob("*") if p.is_file() and p.suffix == ".parquet"):
                tar.add(f, arcname=f"{name}/{f.relative_to(root).as_posix()}")
                counts[name] += 1
        payload = "\n".join(json.dumps(a, default=str, ensure_ascii=False) for a in alerts).encode("utf-8")
        info = tarfile.TarInfo(ALERTS_FILE)
        info.size = len(payload)
        tar.addfile(info, io.BytesIO(payload))
    tmp.replace(out)
    counts["alerts"] = len(alerts)
    return counts


def import_snapshot(archive: Path, data_dir: Path) -> list[dict[str, Any]]:
    """Extract the tables into data_dir and return the alerts. Refuses anything unsafe."""
    alerts: list[dict[str, Any]] = []
    with tarfile.open(archive, "r:gz") as tar:
        for member in tar.getmembers():
            top = member.name.split("/", 1)[0]
            if not member.isfile() or (top not in TABLES and member.name != ALERTS_FILE):
                raise ValueError(f"unexpected entry in snapshot: {member.name!r}")
        tar.extractall(data_dir, members=[m for m in tar.getmembers() if m.name != ALERTS_FILE], filter="data")
        handle = tar.extractfile(ALERTS_FILE)
        if handle is not None:
            alerts = [json.loads(line) for line in handle.read().decode("utf-8").splitlines() if line]
    return alerts


def _collection(cfg: dict[str, Any]) -> Any:
    from pymongo import MongoClient

    return MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]][cfg["mongo"]["alerts_collection"]]


def main() -> None:
    from common.config import load_config

    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("action", choices=["export", "import"])
    p.add_argument("file", type=Path)
    p.add_argument("--data-dir", type=Path, default=Path("data"))
    args = p.parse_args()
    cfg = load_config()
    coll = _collection(cfg)
    if args.action == "export":
        alerts = list(coll.find({}, {"_id": 0}))
        counts = export_snapshot(args.file, args.data_dir, alerts)
        print(f"wrote {args.file} ({args.file.stat().st_size / 1e6:.1f} MB): {counts}")
    else:
        from pymongo import UpdateOne

        alerts = import_snapshot(args.file, args.data_dir)
        if alerts:
            coll.bulk_write([UpdateOne({"run_id": a["run_id"], "alert_id": a["alert_id"]}, {"$set": a}, upsert=True)
                             for a in alerts])
        print(f"imported tables into {args.data_dir} and {len(alerts)} alerts into MongoDB")


if __name__ == "__main__":
    main()
