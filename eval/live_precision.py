"""Precision of the detector as it runs, measured directly on a labeled census of its alerts.

  python -m eval.live_precision --labels labels/labels_filtered_tanish.csv --start 2026-12-08 --end 2026-12-10

`labels/labels_template_filtered.csv` lists every topic whose first alert, with `detection.ignore_revert_edits` on, fell in
a period; the labels say whether a real event is behind each one (real, not_event or unsure). Precision is
real / (real + not_event); unsure is left out and reported. The 95% interval is Wilson's.

The labeled topics are then split by what the same events would have done WITHOUT the revert filter (replayed from the
archive with the live baselines):
  - "same first window": the topic's first alert is the same with and without the filter;
  - "delayed by the filter": without the filter it would have alerted earlier, on a revert-driven window, and the filter
    only moved its first alert later.
An estimate that counts only the first group (as the replay in docs/numbers.md did) leaves the second out.
With --labels twice (two labelers) the labels are combined: agree -> that label, otherwise unsure.
"""
from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

from eval.metrics import consolidate, read_labels, wilson


def precision_row(labels: pd.Series) -> dict[str, Any]:
    real, notev, unsure = (int((labels == x).sum()) for x in ("real", "not", "unsure"))
    judged = real + notev
    lo, hi = wilson(real, judged)
    return {"topics": len(labels), "real": real, "not_event": notev, "unsure": unsure, "judged": judged,
            "precision": round(real / judged, 4) if judged else None, "ci95": [round(lo, 4), round(hi, 4)] if judged else None}


def split_by_filter(sample: pd.DataFrame, unfiltered_first: dict[tuple[str, str], str]) -> pd.Series:
    """'same' where the topic's first alert is the same without the filter, 'delayed' where it would have come earlier,
    'new' where it would not have alerted at all (needs `lang`, `topic`, `first_window` in `sample`)."""
    out = []
    for r in sample.itertuples():
        first = unfiltered_first.get((r.lang, r.topic))
        out.append("new" if first is None else "same" if first == r.first_window else "delayed" if first < r.first_window else "new")
    return pd.Series(out, index=sample.index)


def by_group(labels: pd.DataFrame, sample: pd.DataFrame, kind: pd.Series) -> dict[str, dict[str, Any]]:
    joined = sample.assign(kind=kind).merge(labels, on=["lang", "topic"])
    groups = {"all": joined, "english": joined[joined["lang"] == "en"], "same first window": joined[joined["kind"] == "same"],
              "delayed by the filter": joined[joined["kind"] == "delayed"], "no alert without the filter": joined[joined["kind"] == "new"]}
    return {name: precision_row(g["label"]) for name, g in groups.items()}


def _fmt(r: dict[str, Any]) -> str:
    if r["precision"] is None:
        return f"{r['topics']:3d} topics, none judged ({r['unsure']} unsure)"
    return (f"{r['topics']:3d} topics: {r['real']} real, {r['not_event']} not an event, {r['unsure']} unsure; precision "
            f"{r['real']}/{r['judged']} = {100 * r['precision']:.0f}% (95% CI {100 * r['ci95'][0]:.0f} to {100 * r['ci95'][1]:.0f}%)")


def main() -> None:
    from common.config import load_config
    from eval.sweep import alerts_for, load_baselines, load_events

    cfg = load_config()
    det = cfg["detection"]
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--labels", type=Path, nargs="+", required=True, metavar="CSV", help="one CSV per labeler (lang, topic, first_window, label)")
    p.add_argument("--start", required=True, type=date.fromisoformat, help="first day of events to replay")
    p.add_argument("--end", required=True, type=date.fromisoformat, help="last day, inclusive")
    p.add_argument("--events", default=cfg["archiver"]["output_dir"])
    p.add_argument("--baselines", default=det["baselines_path"])
    p.add_argument("--out", type=Path, default=None)
    args = p.parse_args()
    if len(args.labels) > 2:
        p.error("--labels takes one CSV, or two (one per labeler)")

    sample = pd.read_csv(args.labels[0], encoding="utf-8-sig", dtype=str, keep_default_na=False)[["lang", "topic", "first_window"]]
    per = [read_labels(x) for x in args.labels]
    labels = per[0] if len(per) == 1 else consolidate(*per)
    events = load_events(args.events, args.start, args.end, with_text=True)
    unfiltered = alerts_for(events, det, load_baselines(args.baselines, int(det["window_minutes"])))
    unfiltered["ws"] = unfiltered["window_start"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    first = unfiltered.sort_values("window_start").groupby(["lang", "topic"])["ws"].first().to_dict()
    kind = split_by_filter(sample, first)
    result = {"labelers": [x.name for x in args.labels], "days": [args.start.isoformat(), args.end.isoformat()],
              "groups": by_group(labels, sample, kind), "unfiltered_topics_first_alerted_in_period": len(first)}
    out = args.out or Path("docs/results") / f"live_precision_{args.start}_{args.end}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    for name, row in result["groups"].items():
        print(f"{name:28s}{_fmt(row)}")
    print(f"\nsaved {out}")


if __name__ == "__main__":
    main()
