"""Load tests/fixtures/alerts.json into the local MongoDB (upsert, safe to re-run).

Run: python -m dashboard.load_fixture
"""
import json
from pathlib import Path

from pymongo import MongoClient, UpdateOne

from common.config import load_config

FIXTURE = Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "alerts.json"


def main() -> None:
    cfg = load_config()
    docs = json.loads(FIXTURE.read_text(encoding="utf-8"))
    coll = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]][cfg["mongo"]["alerts_collection"]]
    coll.bulk_write(
        [UpdateOne({"run_id": d["run_id"], "alert_id": d["alert_id"]}, {"$set": d}, upsert=True) for d in docs]
    )
    print(f"loaded {len(docs)} alerts (runs: {sorted({d['run_id'] for d in docs})})")


if __name__ == "__main__":
    main()
