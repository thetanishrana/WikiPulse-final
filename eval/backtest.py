"""Backtest on converted history: baselines learned BEFORE the period, alerts computed on the period, scored like the live run.

  python -m batch.baselines --input data/events_history --start 2026-11-01 --end 2026-11-15 --output data/baselines_nov
  python -m eval.backtest --events data/events_history --baselines data/baselines_nov --start 2026-11-15 --end 2026-11-29
  python -m eval.backtest ... --ignore-reverts        # the same with revert-like edits not counted

`--start` and `--end` (inclusive) are the days that are scored; the baselines must not contain them (learn them from
the days before `--start`, as above), so a backtest never sees the events it detects. The alerts come from the tuning
sweep's replay of the detector's rule, which `python -m eval.sweep check` verifies against the Spark job. They are then
scored by the same code as the live results (`eval.metrics`): recall on the Current Events portal, delay, alert volume,
and the English edit-count baseline at matched volume, so the table lines up with `docs/results.md`.

Writes docs/backtest[_no_reverts].md and docs/results/backtest_<start>_<end>[_no_reverts].json. There are no labels for
this period, so no precision is reported.
"""
from __future__ import annotations

import argparse
import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from common.reverts import drop_reverts
from eval import metrics
from eval.sweep import alerts_for, load_baselines, load_events

BASELINE_NOTE = ("Backtest: alerts were recomputed from converted history with the detector's rule (default baseline for topics "
                 "without a learned one). Baselines were learned only from the days before the first scored day.")


def alert_docs(alerts: pd.DataFrame, before: pd.Timestamp) -> list[dict[str, Any]]:
    """Alert windows starting before `before`, as the dict rows `eval.metrics` expects (the live run's MongoDB documents)."""
    kept = alerts[alerts["window_start"] < before]
    return kept.to_dict("records")


def main() -> None:
    from common.config import get_user_agent, load_config

    cfg = load_config()
    det = cfg["detection"]
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--events", required=True, help="history Parquet events/ directory (batch.history output)")
    p.add_argument("--baselines", required=True, help="baselines learned from the days BEFORE --start")
    p.add_argument("--start", required=True, type=date.fromisoformat)
    p.add_argument("--end", required=True, type=date.fromisoformat, help="last scored day, inclusive")
    p.add_argument("--lang", default="en", help="language that recall is measured on")
    p.add_argument("--ignore-reverts", action="store_true", help="do not count revert-like edits (detection.ignore_revert_edits)")
    p.add_argument("--run-id", default="backtest")
    p.add_argument("--out", type=Path, default=None, help="markdown report (default docs/backtest[_no_reverts].md)")
    args = p.parse_args()
    if args.end < args.start:
        p.error("--end must not be before --start")

    days = metrics.daterange(args.start, args.end)
    baselines = load_baselines(args.baselines, int(det["window_minutes"]))
    if baselines is None:
        p.error(f"no {det['window_minutes']}-minute baselines in {args.baselines}")

    # Alerts for every language, from the history. The day after --end is loaded too (a window may reach into it).
    ev = load_events(args.events, args.start, args.end + timedelta(days=1), with_text=True)
    alerts = alerts_for(drop_reverts(ev) if args.ignore_reverts else ev, det, baselines)
    docs = alert_docs(alerts, pd.Timestamp(args.end + timedelta(days=2), tz="UTC"))
    windows = metrics.windows_from_alerts(docs, args.lang)

    from pymongo import MongoClient

    from common.wikidata import MongoCache, WikidataClient

    gt = metrics.load_ground_truth(Path(cfg["portal"]["output_dir"]) / "part-0.parquet", args.start, args.end + timedelta(days=1), args.lang)
    events = metrics.load_events(args.events, args.lang, args.start, args.end + timedelta(days=1), with_text=args.ignore_reverts)
    db = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]]
    client = WikidataClient(cfg, get_user_agent(cfg), cache=MongoCache(db[cfg["wikidata"]["cache_collection"]]))
    canon = metrics.resolve_titles(list(gt["title"]), lambda ts: client.canonical_titles(args.lang, ts))
    res = metrics.compare(gt, canon, windows, events, days, det, all_language_docs=docs, ignore_reverts=args.ignore_reverts)
    res["backtest"] = {"events": str(args.events), "baselines": str(args.baselines), "days": [d.isoformat() for d in days],
                       "alert_windows_all_languages": len(docs), "baselines_rows": len(baselines)}

    suffix = "_no_reverts" if args.ignore_reverts else ""
    out_json = Path("docs/results") / f"backtest_{args.start}_{args.end}{suffix}.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(res, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    out_md = args.out or Path(f"docs/backtest{suffix}.md")
    out_md.write_text(metrics.render_markdown(res, args.run_id, args.lang, None, baseline_note=BASELINE_NOTE), encoding="utf-8")
    print(out_md.read_text(encoding="utf-8"))
    print(f"saved {out_json}")


if __name__ == "__main__":
    main()
