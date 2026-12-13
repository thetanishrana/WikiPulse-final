"""Does ignoring revert-like edits make the alerts better? Precision of the alerts the filter keeps and drops.

  python -m eval.filter_vs_labels --start 2026-12-01 --end 2026-12-05 \
      --labels labels/labels_neha.csv labels/labels_partner.csv

The labeled sample (`eval.labeling export`) holds each sampled topic's FIRST alert window. This replays the archive
twice with the detector's rule and the default baseline, as the live run behaved before 2026-12-04T21:46Z: once
counting every edit and once without revert-like edits (`common/reverts.py`). A labeled topic is *kept* if the filtered
replay still alerts on that same first window, otherwise *dropped*. Then it reports precision, real / (real + not an
event) with a 95% Wilson interval, for each group, once per labeler and once for both together (agree -> that label,
otherwise unsure, the same rule as `eval.metrics`). The sample is small and its labels are subjective: read the intervals.

Also writes docs/results/filter_vs_labels_<start>_<end>.json.
"""
from __future__ import annotations

import argparse
import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from eval.metrics import consolidate, read_labels, wilson

ISO_FMT = "%Y-%m-%dT%H:%M:%SZ"


def first_windows(path: Path | str) -> pd.DataFrame:
    """The sampled topics and the first alert window of each (columns lang, topic, first_window)."""
    df = pd.read_csv(path, encoding="utf-8-sig", dtype=str, keep_default_na=False)
    return df[["lang", "topic", "first_window"]].drop_duplicates(["lang", "topic"]).reset_index(drop=True)


def kept_by_filter(sample: pd.DataFrame, filtered_alerts: pd.DataFrame) -> pd.Series:
    """True for each sampled topic whose first window still alerts when revert-like edits are not counted."""
    starts = filtered_alerts["window_start"].dt.strftime(ISO_FMT)
    alive = set(zip(filtered_alerts["lang"], filtered_alerts["topic"], starts, strict=True))
    return pd.Series([(a, b, c) in alive for a, b, c in zip(sample["lang"], sample["topic"], sample["first_window"], strict=True)],
                     index=sample.index)


def precision_row(labels: pd.Series) -> dict[str, Any]:
    real, notev, unsure = (int((labels == x).sum()) for x in ("real", "not", "unsure"))
    judged = real + notev
    lo, hi = wilson(real, judged)
    return {"topics": len(labels), "real": real, "not_event": notev, "unsure": unsure, "judged": judged,
            "precision": round(real / judged, 4) if judged else None,
            "ci95": [round(lo, 4), round(hi, 4)] if judged else None}


def by_group(labels: pd.DataFrame, sample: pd.DataFrame, kept: pd.Series) -> dict[str, dict[str, Any]]:
    """Precision for all labeled topics, the ones the filter keeps and the ones it drops."""
    joined = sample.assign(kept=kept).merge(labels, on=["lang", "topic"])
    return {"all": precision_row(joined["label"]), "kept": precision_row(joined[joined["kept"]]["label"]),
            "dropped": precision_row(joined[~joined["kept"]]["label"])}


def _fmt(r: dict[str, Any]) -> str:
    if r["precision"] is None:
        return f"{r['topics']:3d} topics, none judged"
    return (f"{r['topics']:3d} topics: {r['real']} real, {r['not_event']} not an event, {r['unsure']} unsure; "
            f"precision {100 * r['precision']:.0f}% ({r['real']}/{r['judged']}, 95% CI {100 * r['ci95'][0]:.0f} to {100 * r['ci95'][1]:.0f}%)")


def main() -> None:
    from common.config import load_config
    from common.reverts import drop_reverts
    from eval.sweep import alerts_for, load_events

    cfg = load_config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--start", required=True, type=date.fromisoformat, help="first day of the sample window (a day earlier is loaded too)")
    p.add_argument("--end", required=True, type=date.fromisoformat, help="last day, inclusive")
    p.add_argument("--labels", type=Path, nargs="+", required=True, metavar="CSV", help="one CSV per labeler (lang, topic, first_window, label)")
    p.add_argument("--events", default=cfg["archiver"]["output_dir"])
    args = p.parse_args()

    det = cfg["detection"]
    events = load_events(args.events, args.start - timedelta(days=1), args.end, with_text=True)
    filtered = alerts_for(drop_reverts(events), det, None)
    unfiltered = alerts_for(events, det, None)
    sample = first_windows(args.labels[0])
    reproduced = int(kept_by_filter(sample, unfiltered).sum())
    kept = kept_by_filter(sample, filtered)

    per_labeler = {path.name: read_labels(path) for path in args.labels}
    sets = dict(per_labeler)
    if len(args.labels) == 2:
        sets["both (agree, else unsure)"] = consolidate(*per_labeler.values())
    result: dict[str, Any] = {"window": [args.start.isoformat(), args.end.isoformat()], "sampled_topics": len(sample),
                              "first_windows_reproduced_without_filter": reproduced,
                              "kept_by_filter": int(kept.sum()), "dropped_by_filter": int((~kept).sum()),
                              "precision": {name: by_group(lab, sample, kept) for name, lab in sets.items()}}
    out = Path("docs/results") / f"filter_vs_labels_{args.start}_{args.end}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    print(f"{len(sample)} sampled topics; the unfiltered replay reproduces {reproduced} of their first windows; "
          f"the filter keeps {int(kept.sum())} and drops {int((~kept).sum())}")
    for name, groups in result["precision"].items():
        print(f"\n{name}")
        for g in ("all", "kept", "dropped"):
            print(f"  {g:8s}{_fmt(groups[g])}")
    print(f"\nsaved {out}")


if __name__ == "__main__":
    main()
