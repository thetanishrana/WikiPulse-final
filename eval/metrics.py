"""Backtest metrics: how well do the alerts match what the Current Events portal reports?

  python -m eval.metrics --run-id live --start 2026-12-01 --end 2026-12-04 [--labels labels.csv]

Definitions (docs/results.md repeats them next to the numbers):
- Ground truth: portal articles per day (`ground_truth/`), English. Ongoing-story labels (rows whose
  text equals the title, such as "Gaza war") are excluded: they are always busy and never "breaking".
  Titles are resolved through Wikipedia to their canonical page (redirects, capitalisation) before matching.
- Recall: share of ground-truth articles with an alert window starting on the portal date or the next UTC day.
  Also reported for the "detectable" subset: articles with at least one edit in a window starting on those two days.
- Delay: minutes from the first edit in an alert's first window of the day to the edit that made it fire,
  computed from the archive in event time (alert documents store no wall-clock time).
- Precision: from a labeled sample (--labels CSV with columns lang,topic,label = real|not_event|unsure; give both
  labelers' files to apply "agree -> that label, otherwise unsure"), with a 95% Wilson interval;
  without labels, the portal-match rate, which is a lower bound.
- Alert volume: distinct topics with a window starting on each day (a topic counts once per day).
The same definitions are applied to an English-only edit-count baseline at matched alert volume.
"""
from __future__ import annotations

import argparse
import json
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from common.reverts import drop_reverts
from eval import baseline_detector as bd

# Alerts before this moment used the default baseline; later ones used the learned baselines.
BASELINE_SWITCH = "2026-12-04T21:46Z"


def daterange(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


# ------------------------------------------------------------------ loading


def load_events(root: Path | str, lang: str, start: date, end: date, with_text: bool = False) -> pd.DataFrame:
    """Archive edits for one language, deduplicated. `with_text` adds `lang` and the edit summary (`text`),
    which is only needed to tell which edits are revert-like (see common/reverts.py)."""
    import pyarrow.dataset as ds

    days = [d.isoformat() for d in daterange(start, end)]
    table = ds.dataset(root, format="parquet", partitioning="hive").to_table(
        filter=(ds.field("lang") == lang) & ds.field("date").isin(days),
        columns=["event_id", "topic", "event_time", "user", "is_bot", *(["text"] if with_text else [])],
    )
    df = table.to_pandas().drop_duplicates("event_id")
    if with_text:
        df["lang"] = lang
    df["ts"] = pd.to_datetime(df["event_time"], utc=True)
    return df.drop(columns=["event_id", "event_time"]).sort_values(["topic", "ts", "user"], kind="stable").reset_index(drop=True)


def load_ground_truth(path: Path | str, start: date, end: date, lang: str = "en") -> pd.DataFrame:
    import pyarrow.parquet as pq

    gt = pq.read_table(path).to_pandas()
    gt = gt[(gt["date"] >= start) & (gt["date"] <= end) & (gt["lang"] == lang)].copy()
    gt["rubric"] = gt["text"] == gt["title"]
    return gt.sort_values(["date", "title"], kind="stable").reset_index(drop=True)


def windows_from_alerts(docs: list[dict[str, Any]], lang: str) -> pd.DataFrame:
    """Alert documents (MongoDB) -> one row per alert window."""
    rows = [d for d in docs if d["lang"] == lang]
    cols = ["topic", "window_start", "window_end", "baseline_mean", "baseline_std"]
    df = pd.DataFrame(rows, columns=cols)
    for c in ("window_start", "window_end"):
        df[c] = pd.to_datetime(df[c], utc=True)
    return df.sort_values(["topic", "window_start"], kind="stable").reset_index(drop=True)


def resolve_titles(titles: list[str], lookup: Callable[[list[str]], dict[str, str | None]]) -> dict[str, str | None]:
    """Portal title -> canonical page title (None when the page does not exist)."""
    return lookup(sorted(set(titles)))


# ----------------------------------------------------------------- fire time


def add_fire_times(windows: pd.DataFrame, events: pd.DataFrame, det: dict[str, Any]) -> pd.DataFrame:
    """Add first_edit and fire_time to WikiPulse alert windows.

    fire_time is the edit at which the window first met the detector's rule, replayed from the archive:
    at least `min_unique_users` distinct non-bot editors and (count - baseline_mean) / max(baseline_std, min_std)
    at least `min_score`, using the baseline stored on the alert.
    """
    by_topic = {t: g for t, g in events.groupby("topic", sort=False)}
    first, fire = [], []
    for w in windows.itertuples(index=False):
        g = by_topic.get(w.topic)
        inside = g[(g["ts"] >= w.window_start) & (g["ts"] < w.window_end)] if g is not None else None
        if inside is None or inside.empty:
            first.append(pd.NaT)
            fire.append(pd.NaT)
            continue
        first.append(inside["ts"].iloc[0])
        denom = max(float(w.baseline_std), float(det["min_std"]))
        users: set[str] = set()
        fired = pd.NaT
        for n, (ts, user, bot) in enumerate(zip(inside["ts"], inside["user"], inside["is_bot"], strict=True), start=1):
            if not bot:
                users.add(user)
            if len(users) >= det["min_unique_users"] and (n - float(w.baseline_mean)) / denom >= det["min_score"]:
                fired = ts
                break
        fire.append(fired)
    out = windows.copy()
    # utc=True keeps both columns timezone-aware even when nothing fired (an all-NaT list would be naive).
    out["first_edit"], out["fire_time"] = pd.to_datetime(first, utc=True), pd.to_datetime(fire, utc=True)
    return out


# ------------------------------------------------------------------ evaluate


def _stats(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"n": 0, "median": None, "p90": None}
    arr = np.array(sorted(values))
    return {"n": len(arr), "median": round(float(np.percentile(arr, 50)), 2), "p90": round(float(np.percentile(arr, 90)), 2)}


def _ratio(num: int, den: int) -> float | None:
    return round(num / den, 4) if den else None


def evaluate(
    gt: pd.DataFrame,
    canon: dict[str, str | None],
    windows: pd.DataFrame,
    events: pd.DataFrame,
    days: list[date],
) -> dict[str, Any]:
    """Recall, delay, volume and portal-match rate over `days`. windows needs first_edit and fire_time."""
    def names(title: str) -> set[str]:
        """Every name an article may have in the data: the portal's title and today's canonical title.

        Pages get renamed, so an alert recorded under the title of the day may differ from today's name.
        """
        return {title} | ({canon[title]} if canon.get(title) else set())

    # Topics with at least one edit inside a 15-minute window that starts on each day: the same notion of
    # "on that day" that recall uses for alert windows.
    wc = bd.window_counts(events)
    edited: dict[date, set[str]] = {d: set(g["topic"]) for d, g in wc.assign(day=wc["window_start"].dt.date).groupby("day")}
    w = windows.assign(day=windows["window_start"].dt.date)
    per_day: list[dict[str, Any]] = []
    all_delays: list[float] = []
    hit_delays: list[float] = []
    for d in days:
        rows = gt[(gt["date"] == d) & (~gt["rubric"])]
        keys = [names(t) for t in rows["title"]]
        portal_keys = set().union(*(names(t) for t in gt[gt["date"].isin([d, d + timedelta(days=1)])]["title"]))
        alerted_by_next_day = set(w[w["day"].isin([d, d + timedelta(days=1)])]["topic"])
        hit = [bool(k & alerted_by_next_day) for k in keys]
        edited_by_next_day = edited.get(d, set()) | edited.get(d + timedelta(days=1), set())
        detectable = [bool(k & edited_by_next_day) for k in keys]
        today = w[w["day"] == d].sort_values("window_start", kind="stable")
        # The first window of each topic as a whole row: groupby().first() would take the first non-null value of each
        # column separately, mixing a later window's fire time with the first window's first edit.
        first = today.drop_duplicates("topic", keep="first").set_index("topic").sort_index()
        delay = ((first["fire_time"] - first["first_edit"]).dt.total_seconds() / 60).dropna()
        hit_topics = set().union(*keys) if keys else set()
        all_delays += [float(x) for x in delay]
        hit_delays += [float(x) for t, x in delay.items() if t in hit_topics]
        alerted = sorted(first.index)
        per_day.append({
            "date": d.isoformat(),
            "portal_articles": len(keys),
            "unresolved_titles": sum(1 for t in rows["title"] if canon.get(t) is None),
            "recall_hits": sum(hit),
            "detectable": sum(detectable),
            "recall_hits_detectable": sum(h and x for h, x in zip(hit, detectable, strict=True)),
            "alert_topics": len(alerted),
            "alert_windows": len(today),
            "alerts_in_portal": sum(1 for t in alerted if t in portal_keys),
        })

    def total(field: str) -> int:
        return sum(p[field] for p in per_day)

    return {
        "days": [d.isoformat() for d in days],
        "per_day": per_day,
        "recall_all": _ratio(total("recall_hits"), total("portal_articles")),
        "recall_detectable": _ratio(total("recall_hits_detectable"), total("detectable")),
        "portal_articles": total("portal_articles"),
        "detectable_articles": total("detectable"),
        "alert_topic_days": total("alert_topics"),
        "alerts_per_day": round(total("alert_topics") / len(days), 1) if days else None,
        "portal_match_rate": _ratio(total("alerts_in_portal"), total("alert_topics")),
        "delay_minutes_all": _stats(all_delays),
        "delay_minutes_portal_hits": _stats(hit_delays),
        "unresolved_titles": total("unresolved_titles"),
    }


def ceiling(gt: pd.DataFrame, canon: dict[str, str | None], events: pd.DataFrame, days: list[date],
            levels: tuple[int, ...] = (1, 3, 5, 8, 10, 15)) -> dict[str, Any]:
    """How many portal articles had a burst a threshold detector could even see?

    For each non-label portal article, its busiest 15-minute window (edits) on its portal day or the next
    UTC day (the same two days recall allows). A detector that needs k edits in 15 minutes can catch at most
    the articles whose busiest window has k or more.
    """
    counts = bd.window_counts(events)
    best = counts.assign(day=counts["window_start"].dt.date).groupby(["topic", "day"])["n"].max().to_dict()
    busiest: list[int] = []
    for d in days:
        for title in gt[(gt["date"] == d) & (~gt["rubric"])]["title"]:
            names = {title} | ({canon[title]} if canon.get(title) else set())
            busiest.append(max((best.get((n, d + timedelta(days=k)), 0) for n in names for k in (0, 1)), default=0))
    total = len(busiest)
    return {
        "articles": total,
        "at_least_edits": {str(k): sum(1 for b in busiest if b >= k) for k in levels},
        "share_at_least_edits": {str(k): _ratio(sum(1 for b in busiest if b >= k), total) for k in levels},
    }


def volume_by_language(docs: list[dict[str, Any]], days: list[date]) -> dict[str, float]:
    """Alert topics per day for each language (a topic counts once per day), over `days`."""
    if not docs or not days:
        return {}
    df = pd.DataFrame(docs, columns=["lang", "topic", "window_start"])
    df["day"] = pd.to_datetime(df["window_start"], utc=True).dt.date
    df = df[df["day"].isin(days)].drop_duplicates(["lang", "topic", "day"])
    return {lang: round(n / len(days), 1) for lang, n in sorted(df.groupby("lang").size().items())}


LABEL_ALIASES = {"real": "real", "not": "not", "not_event": "not", "not_an_event": "not", "notevent": "not", "unsure": "unsure"}


def read_labels(path: Path | str) -> pd.DataFrame:
    """Labeled alerts from a CSV with columns lang, topic, label (plus any others, such as url and notes).

    Accepts the labeling tool's files as they are: a byte-order mark from Excel, and the label spellings
    real / not_event / unsure (also "not"). Rows with a blank label are not labeled yet and are skipped.
    """
    df = pd.read_csv(path, encoding="utf-8-sig", dtype=str, keep_default_na=False)
    missing = {"lang", "topic", "label"} - set(df.columns)
    if missing:
        raise ValueError(f"{path}: missing column(s) {sorted(missing)}")
    norm = df["label"].str.strip().str.lower().str.replace(r"[\s-]+", "_", regex=True)
    bad = sorted(set(norm[(norm != "") & ~norm.isin(LABEL_ALIASES)]))
    if bad:
        raise ValueError(f"{path}: unknown label(s) {bad}; use real, not_event or unsure")
    out = df.assign(label=norm.map(LABEL_ALIASES))
    return out[out["label"].notna() & (norm != "")][["lang", "topic", "label"]].reset_index(drop=True)


def consolidate(a: pd.DataFrame, b: pd.DataFrame) -> pd.DataFrame:
    """Two labelers' answers -> one label per topic: the shared label if they agree, otherwise unsure."""
    ka, kb = set(zip(a["lang"], a["topic"], strict=True)), set(zip(b["lang"], b["topic"], strict=True))
    if ka != kb:
        raise ValueError("the two label files do not contain the same labeled topics")
    merged = a.merge(b, on=["lang", "topic"], suffixes=("_a", "_b"))
    merged["label"] = merged["label_a"].where(merged["label_a"] == merged["label_b"], "unsure")
    return merged[["lang", "topic", "label"]].sort_values(["lang", "topic"]).reset_index(drop=True)


def wilson(k: int, n: int, z: float = 1.96) -> tuple[float, float]:
    """95 percent Wilson score interval for k successes in n trials."""
    if n == 0:
        return (0.0, 0.0)
    p = k / n
    centre = p + z * z / (2 * n)
    half = z * np.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    denom = 1 + z * z / n
    return (float((centre - half) / denom), float((centre + half) / denom))


def precision_from_labels(labels: pd.DataFrame, alerted: set[tuple[str, str]]) -> dict[str, Any]:
    """Precision over labeled alerts: real / (real + not). 'unsure' is reported but left out."""
    mine = labels[[(r.lang, r.topic) in alerted for r in labels.itertuples()]]
    real, notev, unsure = (int((mine["label"] == x).sum()) for x in ("real", "not", "unsure"))
    lo, hi = wilson(real, real + notev)
    return {"labeled": len(mine), "real": real, "not": notev, "unsure": unsure, "precision": _ratio(real, real + notev),
            "ci95": [round(lo, 4), round(hi, 4)] if real + notev else None}


# --------------------------------------------------------------------- compare


def compare(
    gt: pd.DataFrame,
    canon: dict[str, str | None],
    wikipulse_windows: pd.DataFrame,
    events: pd.DataFrame,
    days: list[date],
    det: dict[str, Any],
    all_language_docs: list[dict[str, Any]] | None = None,
    ignore_reverts: bool = False,
) -> dict[str, Any]:
    """WikiPulse and the edit-count baseline on the same days, at matched alert volume.

    `ignore_reverts` says the WikiPulse alerts were made with `detection.ignore_revert_edits` on. Their fire
    times are then replayed without revert-like edits, as the detector counted them (`events` needs `lang`
    and `text`). Everything else, including the edit-count baseline and "detectable", still sees every edit.

    Whole-number thresholds change the baseline's volume in big steps, so when no threshold lands within
    10 percent of WikiPulse's volume, the neighbour on the other side of the target is reported too.
    """
    fire_events = drop_reverts(events) if ignore_reverts else events
    ours = evaluate(gt, canon, add_fire_times(wikipulse_windows, fire_events, det), events, days)
    target = ours["alert_topic_days"]
    counts = bd.window_counts(events)
    n, achieved = bd.pick_threshold(counts, target, days)
    if target and abs(achieved - target) / target > 0.10:
        thresholds = [k for k, _ in bd.bracket(counts, target, days)]
    else:
        thresholds = [n]
    baselines = []
    for k in thresholds:
        volume = bd.topic_days(counts, k, days)
        baselines.append({
            "threshold_edits": k,
            "topic_days": volume,
            "volume_gap": round((volume - target) / target, 4) if target else None,
            "metrics": evaluate(gt, canon, bd.alerts_at(counts, events, k), events, days),
        })
    resolved = sum(1 for v in canon.values() if v)
    return {
        "wikipulse": ours,
        "ignore_reverts": ignore_reverts,
        "baselines": baselines,
        "ceiling": ceiling(gt, canon, events, days),
        "volume_by_language": volume_by_language(all_language_docs or [], days),
        "volume_matched_within_10_percent": any(b["volume_gap"] is not None and abs(b["volume_gap"]) <= 0.10 for b in baselines),
        "title_resolution": {
            "portal_titles": len(canon),
            "resolved": resolved,
            "share_resolved": _ratio(resolved, len(canon)),
            "unresolved": sorted(t for t, v in canon.items() if not v),
        },
    }


def _pct(x: float | None) -> str:
    return "n/a" if x is None else f"{100 * x:.1f}%"


def _delay(s: dict[str, Any]) -> str:
    return "n/a" if s["median"] is None else f"{s['median']:.1f} / {s['p90']:.1f} min (n={s['n']})"


def render_markdown(res: dict[str, Any], run_id: str, lang: str, precision: dict[str, Any] | None,
                    baseline_note: str | None = None) -> str:
    a = res["wikipulse"]
    bs = res["baselines"]
    days = a["days"]
    heads = " | ".join(
        f"Edit-count baseline, {b['threshold_edits']}+ edits"
        + (f" ({b['volume_gap'] * 100:+.0f}% volume)" if b["volume_gap"] is not None else "") for b in bs)
    rule = "|---|---|" + "---|" * len(bs)

    def row(label: str, ours: str, theirs: list[str]) -> str:
        return f"| {label} | {ours} | " + " | ".join(theirs) + " |"

    lines = [
        "# Results",
        "",
        (f"Run `{run_id}`, language `{lang}`, {len(days)} days: {days[0]} to {days[-1]} (UTC). "
         + ("Regenerate with `python -m eval.backtest` (see its docstring)." if baseline_note
          else "Regenerate with `python -m eval.metrics` (see the module docstring for the exact command and definitions).")),
        "",
        baseline_note or f"Alerts before {BASELINE_SWITCH} used the default baseline; later alerts used the learned baselines.",
        *(["", "Revert-like edits (undo, rollback, vandalism cleanup) were not counted by the detector, and delay is replayed the same way."]
          if res.get("ignore_reverts") else []),
        "",
        f"| Measure | WikiPulse | {heads} |",
        rule,
        row("Alert topics per day", str(a["alerts_per_day"]), [str(b["metrics"]["alerts_per_day"]) for b in bs]),
        row("Recall, all portal articles", f"{_pct(a['recall_all'])} ({a['portal_articles']} articles)",
            [_pct(b["metrics"]["recall_all"]) for b in bs]),
        row("Recall, detectable articles", f"{_pct(a['recall_detectable'])} ({a['detectable_articles']} articles)",
            [_pct(b["metrics"]["recall_detectable"]) for b in bs]),
        row("Delay, all alerts (median / 90th pct)", _delay(a["delay_minutes_all"]),
            [_delay(b["metrics"]["delay_minutes_all"]) for b in bs]),
        row("Delay, portal-confirmed alerts", _delay(a["delay_minutes_portal_hits"]),
            [_delay(b["metrics"]["delay_minutes_portal_hits"]) for b in bs]),
        row("Alerts that are on the portal (lower bound of precision)", _pct(a["portal_match_rate"]),
            [_pct(b["metrics"]["portal_match_rate"]) for b in bs]),
    ]
    if precision is not None:
        ci = f", 95% CI {_pct(precision['ci95'][0])} to {_pct(precision['ci95'][1])}" if precision.get("ci95") else ""
        lines.append(row("Precision from labels",
                         f"{_pct(precision['precision'])} ({precision['real']} real, {precision['not']} not an event, "
                         f"{precision['unsure']} unsure of {precision['labeled']} labeled{ci})", ["not labeled"] * len(bs)))
    ce = res["ceiling"]
    tr = res["title_resolution"]
    verdict = "A baseline threshold lands within 10% of WikiPulse's volume." if res["volume_matched_within_10_percent"] else (
        "No whole-number threshold lands within 10% of WikiPulse's volume, so the two nearest are shown.")
    lines += [
        "",
        verdict,
        f"Portal titles resolved to a Wikipedia page: {tr['resolved']} of {tr['portal_titles']} ({_pct(tr['share_resolved'])}).",
        "",
        "## How much could any burst detector catch?",
        "",
        (f"Of the {ce['articles']} portal articles, how many had a 15-minute window with at least k edits on their portal day or the next "
         "(an upper bound on recall for a detector that needs k edits):"),
        "",
        "| k edits in 15 minutes | " + " | ".join(ce["at_least_edits"]) + " |",
        "|---|" + "---|" * len(ce["at_least_edits"]),
        "| Articles | " + " | ".join(f"{v} ({_pct(ce['share_at_least_edits'][k])})" for k, v in ce["at_least_edits"].items()) + " |",
        "",
        *([f"Alert topics per day by language (WikiPulse): {', '.join(f'{k} {v}' for k, v in res['volume_by_language'].items())}.", ""]
          if res.get("volume_by_language") else []),
        "## Definitions",
        ("- **Recall**: share of portal articles with an alert window starting on the portal date or the next UTC day. "
         "Ongoing-story labels (link-only bullets, whose text equals the title) are excluded. "
         "*Detectable* means the article had at least one edit in a 15-minute window starting on those two days, in our archive. "
         "An article matches under its portal title or its current canonical title, because pages get renamed."),
        ("- **Delay**: minutes from the first edit in the alert's first window of the day to the edit that made it fire, "
         "computed from the archive in event time."),
        "- **Alert topics per day**: distinct topics with a window starting that day.",
        "- **Edit-count baseline**: alert when an English topic has at least N edits in 15 minutes (no editor counts, no baselines).",
        "",
    ]
    return "\n".join(lines)


# ------------------------------------------------------------------------- CLI


def main() -> None:
    from pymongo import MongoClient

    from common.config import get_user_agent, load_config
    from common.wikidata import MongoCache, WikidataClient

    cfg = load_config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--run-id", default="live")
    p.add_argument("--start", required=True, type=date.fromisoformat)
    p.add_argument("--end", required=True, type=date.fromisoformat, help="last day, inclusive")
    p.add_argument("--lang", default="en")
    p.add_argument("--labels", type=Path, nargs="+", metavar="CSV",
                   help="labeled alerts: one CSV, or both labelers' CSVs (agree -> that label, else unsure); "
                        "columns lang,topic,label with label real, not_event or unsure")
    p.add_argument("--ignore-reverts", action="store_true",
                   help="the run's alerts were made with detection.ignore_revert_edits on: replay delay without revert-like edits")
    p.add_argument("--out", type=Path, default=Path("docs/results.md"))
    args = p.parse_args()

    days = daterange(args.start, args.end)
    db = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]]
    gt = load_ground_truth(Path(cfg["portal"]["output_dir"]) / "part-0.parquet", args.start, args.end + timedelta(days=1), args.lang)
    # One extra day: recall counts alerts on the day after the portal date, for both detectors alike.
    events = load_events(cfg["archiver"]["output_dir"], args.lang, args.start, args.end + timedelta(days=1),
                         with_text=args.ignore_reverts)
    docs = list(db[cfg["mongo"]["alerts_collection"]].find({"run_id": args.run_id}, {"_id": 0}))
    windows = windows_from_alerts(docs, args.lang)
    windows = windows[windows["window_start"] < pd.Timestamp(args.end + timedelta(days=2), tz="UTC")]

    client = WikidataClient(cfg, get_user_agent(cfg), cache=MongoCache(db[cfg["wikidata"]["cache_collection"]]))
    canon = resolve_titles(list(gt["title"]), lambda ts: client.canonical_titles(args.lang, ts))
    res = compare(gt, canon, windows, events, days, cfg["detection"], all_language_docs=docs, ignore_reverts=args.ignore_reverts)

    precision = None
    if args.labels:
        alerted = {(args.lang, t) for t in windows["topic"]}
        if len(args.labels) > 2:
            p.error("--labels takes one CSV, or two (one per labeler)")
        labels = read_labels(args.labels[0]) if len(args.labels) == 1 else consolidate(*(read_labels(x) for x in args.labels))
        precision = precision_from_labels(labels, alerted)
        res["precision_from_labels"] = precision
    out_json = Path("docs/results") / f"{args.run_id}_{args.start}_{args.end}.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(res, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    args.out.write_text(render_markdown(res, args.run_id, args.lang, precision), encoding="utf-8")
    print(args.out.read_text(encoding="utf-8"))
    print(f"saved {out_json}")


if __name__ == "__main__":
    main()
