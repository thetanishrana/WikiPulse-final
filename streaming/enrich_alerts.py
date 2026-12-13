"""Backfill topic_id and country on alerts already stored in MongoDB.

Use it for alerts written before enrichment existed, while Wikidata was down, or by replays started
with --no-wikidata. Only topics missing a value are looked up, and lookups are cached.

Run: python -m streaming.enrich_alerts [--run-id live]
"""
from __future__ import annotations

import argparse
import logging
from typing import Any

log = logging.getLogger("streaming.enrich_alerts")


def backfill(coll: Any, client: Any, run_id: str | None = None) -> tuple[int, int]:
    """Fill missing topic_id/country. Returns (topics looked up, alert documents updated)."""
    base = {"run_id": run_id} if run_id else {}
    missing = {"$or": [{"topic_id": None}, {"country": None}]}
    groups = coll.aggregate([
        {"$match": {**base, **missing}},
        {"$group": {"_id": {"lang": "$lang", "topic": "$topic"}}},
    ])
    by_lang: dict[str, list[str]] = {}
    for g in groups:
        by_lang.setdefault(g["_id"]["lang"], []).append(g["_id"]["topic"])

    looked_up = updated = 0
    for lang, titles in by_lang.items():
        info = client.lookup_many(lang, titles)
        looked_up += len(titles)
        for title, i in info.items():
            for field, value in (("topic_id", i.topic_id), ("country", i.country)):
                if value is not None:
                    res = coll.update_many({**base, "lang": lang, "topic": title, field: None}, {"$set": {field: value}})
                    updated += res.modified_count
    return looked_up, updated


def main() -> None:
    from pymongo import MongoClient

    from common.config import get_user_agent, load_config
    from common.wikidata import MongoCache, WikidataClient

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--run-id", help="only this run (default: all runs)")
    args = p.parse_args()
    cfg = load_config()
    db = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]]
    client = WikidataClient(cfg, get_user_agent(cfg), cache=MongoCache(db[cfg["wikidata"]["cache_collection"]]))
    topics, docs = backfill(db[cfg["mongo"]["alerts_collection"]], client, args.run_id)
    print(f"looked up {topics} topics, updated {docs} alert fields")


if __name__ == "__main__":
    main()
