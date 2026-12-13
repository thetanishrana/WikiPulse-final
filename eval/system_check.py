"""Compare the alerts the streaming job stored for a run with the pandas replay of the same events.

  python -m eval.system_check --run-id systest --events data/events_history --baselines data/baselines_nov \
      --start 2026-11-15 --end 2026-11-17

`--start` and `--end` (inclusive) are the days that were replayed through Kafka into the job. The replay is the tuning
sweep's implementation of the detector's rule, which `python -m eval.sweep check` verifies against the Spark code on one
day; this checks the whole path instead: Kafka, micro-batches, watermark, deduplication, the alert sink and MongoDB.
Two alert sets are equal when they hold the same windows with the same event count, editor count and score.
`scripts/system_test.sh` runs the whole test.
"""
from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

KEY_COLUMNS = ["lang", "topic", "window_start", "event_count", "unique_users", "score"]


def alert_keys(df: pd.DataFrame) -> set[tuple[Any, ...]]:
    """One tuple per alert window: (lang, topic, window_start as ISO text, event_count, unique_users, score to 6 places)."""
    starts = df["window_start"]
    if pd.api.types.is_datetime64_any_dtype(starts):
        starts = starts.dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return {(r.lang, r.topic, s, int(r.event_count), int(r.unique_users), round(float(r.score), 6))
            for r, s in zip(df.itertuples(), starts, strict=True)}


def compare(stored: pd.DataFrame, replayed: pd.DataFrame) -> dict[str, Any]:
    """How the job's stored alerts differ from the replay's. Both need the KEY_COLUMNS."""
    a, b = alert_keys(replayed), alert_keys(stored)
    return {"replay_windows": len(a), "job_windows": len(b), "identical": a == b,
            "only_in_replay": [list(x) for x in sorted(a - b)[:20]], "only_in_job": [list(x) for x in sorted(b - a)[:20]],
            "only_in_replay_count": len(a - b), "only_in_job_count": len(b - a)}


def main() -> None:
    from pymongo import MongoClient

    from common.config import load_config
    from common.reverts import drop_reverts
    from eval.sweep import alerts_for, load_baselines, load_events

    cfg = load_config()
    det = cfg["detection"]
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--run-id", required=True, help="the run the streaming job wrote its alerts under")
    p.add_argument("--events", required=True, help="the Parquet events/ directory that was replayed")
    p.add_argument("--baselines", required=True, help="the baselines the job was started with")
    p.add_argument("--start", required=True, type=date.fromisoformat)
    p.add_argument("--end", required=True, type=date.fromisoformat, help="last day replayed, inclusive")
    p.add_argument("--ignore-reverts", action=argparse.BooleanOptionalAction, default=bool(det.get("ignore_revert_edits", False)),
                   help="must match the job's detection.ignore_revert_edits (default: config.yaml)")
    p.add_argument("--out", type=Path, default=None, help="JSON report (default docs/results/system_test_<start>_<end>.json)")
    args = p.parse_args()

    events = load_events(args.events, args.start, args.end, with_text=True)
    replayed = alerts_for(drop_reverts(events) if args.ignore_reverts else events, det,
                          load_baselines(args.baselines, int(det["window_minutes"])))
    coll = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]][cfg["mongo"]["alerts_collection"]]
    stored = pd.DataFrame(list(coll.find({"run_id": args.run_id}, {"_id": 0})), columns=KEY_COLUMNS)
    report = {"run_id": args.run_id, "days": [args.start.isoformat(), args.end.isoformat()], "events_replayed": len(events),
              "ignore_revert_edits": args.ignore_reverts, **compare(stored, replayed)}
    out = args.out or Path("docs/results") / f"system_test_{args.start}_{args.end}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    print(f"{report['events_replayed']} events replayed; replay {report['replay_windows']} alert windows, "
          f"streaming job {report['job_windows']}; identical: {report['identical']}")
    for name in ("only_in_replay", "only_in_job"):
        for row in report[name][:5]:
            print(f"  {name}: {row}")
    print(f"saved {out}")
    raise SystemExit(0 if report["identical"] else 1)


if __name__ == "__main__":
    main()
