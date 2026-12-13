"""Tuning sweep: recompute alerts from the Parquet archive for a grid of detector settings.

No Kafka, no Spark: the detector's rule (docs/PLAN.md "Detection, version 1", streaming/detect.py) is
replayed in pandas, so dozens of settings take seconds. Recall, delay and volume use the definitions in
`eval.metrics`, so the numbers line up with docs/results.md.

  python -m eval.sweep grid --start 2026-12-01 --end 2026-12-04
  python -m eval.sweep grid --start 2026-12-01 --end 2026-12-04 --window 15,30 --min-users 3,4,5 --min-score 4,5,6,8
  python -m eval.sweep check --day 2026-12-02 --baselines none --alerts alerts.jsonl

`grid` writes docs/sweep.md and docs/results/sweep_<start>_<end>.json.
`check` runs the Spark job's own window and scoring code (streaming.detect) on one day of the archive in
batch mode and requires the sweep to produce exactly the same alerts. With --alerts (a JSONL export) or
--run-id (MongoDB), it also compares against what the live run stored and explains the differences.

How the rule is replayed: every event joins each sliding window that contains it (windows start on
multiples of the slide, like Spark's `window()`), events are ordered by time within a window, and a running
event count and running count of distinct non-bot editors are kept. A window alerts when, at its last
event, editors >= min_users and (count - baseline_mean) / max(baseline_std, min_std) >= min_score. Both
grow with every event, so the first event where the rule holds is the one that made the alert fire.
"""
from __future__ import annotations

import argparse
import json
import logging
from datetime import date, timedelta
from itertools import product
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from common.reverts import drop_reverts
from eval import metrics

log = logging.getLogger("eval.sweep")

KEYS = ["source", "lang", "topic"]
EPOCH = pd.Timestamp("1970-01-01", tz="UTC")
ISO_FMT = "%Y-%m-%dT%H:%M:%SZ"


# ------------------------------------------------------------------ loading


def load_events(root: Path | str, start: date, end: date, langs: list[str] | None = None,
                with_text: bool = False) -> pd.DataFrame:
    """Archive rows for days start..end (inclusive), deduplicated by event_id. Adds `ts` (UTC).

    `with_text` also loads the edit summary, which is only needed to ignore revert-like edits.
    """
    import pyarrow.dataset as ds

    days = [d.isoformat() for d in metrics.daterange(start, end)]
    flt = ds.field("date").isin(days)
    if langs:
        flt &= ds.field("lang").isin(langs)
    table = ds.dataset(root, format="parquet", partitioning="hive").to_table(
        filter=flt, columns=["event_id", "source", "lang", "topic", "event_time", "user", "is_bot", *(["text"] if with_text else [])]
    )
    df = table.to_pandas().drop_duplicates("event_id")
    for c in ("source", "lang"):
        df[c] = df[c].astype(str)
    df["ts"] = pd.to_datetime(df["event_time"], utc=True)
    return df.drop(columns=["event_time"]).reset_index(drop=True)


def load_baselines(path: Path | str | None, window_minutes: int) -> pd.DataFrame | None:
    """Baselines for one window length, or None (default baseline for every topic)."""
    if path is None or str(path) == "none" or not Path(path).exists():
        return None
    b = pd.read_parquet(path)
    b = b[b["window_minutes"] == window_minutes]
    if b.empty:
        log.warning("no %d-minute baselines in %s; using the default baseline", window_minutes, path)
        return None
    b = b.astype({"source": str, "lang": str})
    return b[[*KEYS, "mean_count", "std_count"]]


# ------------------------------------------------------------------ the rule


def explode_windows(events: pd.DataFrame, window_minutes: int, slide_minutes: int) -> pd.DataFrame:
    """One row per (event, window containing it), ordered by time inside each window.

    Adds: wid (window id), window_start, n (events so far in the window), u (distinct non-bot editors so far).
    """
    if window_minutes % slide_minutes:
        raise ValueError("window_minutes must be a multiple of slide_minutes")
    span = window_minutes // slide_minutes
    slide_ns = slide_minutes * 60 * 10**9
    key = pd.MultiIndex.from_frame(events[KEYS]).factorize()[0] if len(events) else np.array([], dtype=int)
    ts_ns = events["ts"].dt.tz_convert(None).to_numpy().astype("datetime64[ns]").astype("int64")
    bucket = ts_ns // slide_ns
    n_ev = len(events)
    idx = np.tile(np.arange(n_ev), span)
    ws = np.concatenate([bucket - k for k in range(span)])
    df = pd.DataFrame({"ev": idx, "key": key[idx], "ws": ws, "ts_ns": ts_ns[idx]})
    user = events["user"].to_numpy()
    # Spark counts collect_set(when(~is_bot, user)): bots and missing users never count as editors.
    human = (~events["is_bot"].fillna(True).to_numpy().astype(bool)) & pd.notna(user)
    df["user"] = np.where(human, user, None)[idx]
    df = df.sort_values(["key", "ws", "ts_ns", "ev"], kind="stable").reset_index(drop=True)
    df["wid"] = df.groupby(["key", "ws"], sort=False).ngroup()
    df["n"] = df.groupby("wid", sort=False).cumcount() + 1
    first_seen = df["user"].notna() & ~df.duplicated(["wid", "user"])
    df["u"] = first_seen.astype("int64").groupby(df["wid"], sort=False).cumsum()
    meta = events[KEYS].iloc[df["ev"].to_numpy()].reset_index(drop=True)
    df[KEYS] = meta
    df["ts"] = pd.to_datetime(df["ts_ns"], utc=True)
    df["window_start"] = EPOCH + pd.to_timedelta(df["ws"] * slide_ns, unit="ns")
    return df.drop(columns=["ts_ns", "ev"])


def attach_baselines(rows: pd.DataFrame, baselines: pd.DataFrame | None, default: dict[str, float]) -> pd.DataFrame:
    """Add baseline_mean and baseline_std (the topic's own, else the global default)."""
    if baselines is None:
        rows["baseline_mean"] = float(default["mean_count"])
        rows["baseline_std"] = float(default["std_count"])
        return rows
    b = baselines.rename(columns={"mean_count": "baseline_mean", "std_count": "baseline_std"})
    out = rows.merge(b, on=KEYS, how="left")
    out["baseline_mean"] = out["baseline_mean"].fillna(float(default["mean_count"]))
    out["baseline_std"] = out["baseline_std"].fillna(float(default["std_count"]))
    return out


class Sweep:
    """Prepared windows for one window length; `alerts()` applies one (min_users, min_score) setting."""

    def __init__(
        self,
        events: pd.DataFrame,
        det: dict[str, Any],
        window_minutes: int,
        baselines: pd.DataFrame | None,
        *,
        floor_users: int = 1,
        floor_score: float = -np.inf,
    ) -> None:
        self.window_minutes = window_minutes
        self.min_std = float(det["min_std"])
        rows = explode_windows(events, window_minutes, int(det["slide_minutes"]))
        last = rows.groupby("wid", sort=False).tail(1)
        last = attach_baselines(last.copy(), baselines, det["default_baseline"])
        last["denom"] = np.maximum(last["baseline_std"].to_numpy(), self.min_std)
        last["score"] = (last["n"] - last["baseline_mean"]) / last["denom"]
        # Keep only windows that could alert under the loosest setting of the grid.
        keep = last[(last["u"] >= floor_users) & (last["score"] >= floor_score)]
        self.windows = keep[["wid", *KEYS, "window_start", "n", "u", "baseline_mean", "baseline_std", "denom", "score"]]
        rows = rows[rows["wid"].isin(keep["wid"])]
        self.rows = rows.merge(self.windows[["wid", "baseline_mean", "denom"]], on="wid", how="left")
        firsts = self.rows.groupby("wid", sort=False)["ts"].first().rename("first_edit")
        self.windows = self.windows.merge(firsts, left_on="wid", right_index=True, how="left")

    def alerts(self, min_users: int, min_score: float) -> pd.DataFrame:
        """Alert windows: KEYS, window_start/end, event_count, unique_users, baseline, score, first_edit, fire_time."""
        r = self.rows
        ok = (r["u"].to_numpy() >= min_users) & ((r["n"].to_numpy() - r["baseline_mean"].to_numpy()) / r["denom"].to_numpy() >= min_score)
        fire = r.loc[ok].groupby("wid", sort=False)["ts"].first().rename("fire_time")
        w = self.windows.merge(fire, left_on="wid", right_index=True, how="inner")
        w = w.rename(columns={"n": "event_count", "u": "unique_users"})
        w["window_end"] = w["window_start"] + pd.Timedelta(minutes=self.window_minutes)
        cols = [*KEYS, "window_start", "window_end", "event_count", "unique_users",
                "baseline_mean", "baseline_std", "score", "first_edit", "fire_time"]
        return w[cols].sort_values([*KEYS, "window_start"], kind="stable").reset_index(drop=True)


def alerts_for(events: pd.DataFrame, det: dict[str, Any], baselines: pd.DataFrame | None) -> pd.DataFrame:
    """Alerts under one full detection config (what the Spark job would emit for these events)."""
    s = Sweep(events, det, int(det["window_minutes"]), baselines,
              floor_users=int(det["min_unique_users"]), floor_score=float(det["min_score"]))
    return s.alerts(int(det["min_unique_users"]), float(det["min_score"]))


# ------------------------------------------------------------------ grid


def topic_volume(alerts: pd.DataFrame, days: list[date]) -> dict[str, Any]:
    """Distinct (lang, topic) per day with a window starting that day, overall and per language."""
    a = alerts.assign(day=alerts["window_start"].dt.date)
    a = a[a["day"].isin(days)].drop_duplicates(["lang", "topic", "day"])
    per_lang = {lang: round(len(g) / len(days), 1) for lang, g in a.groupby("lang")}
    return {"alert_topics_per_day": round(len(a) / len(days), 1), "per_lang": per_lang}


def run_grid(
    events: pd.DataFrame,
    gt: pd.DataFrame,
    canon: dict[str, str | None],
    days: list[date],
    det: dict[str, Any],
    windows: list[int],
    min_users: list[int],
    min_scores: list[float],
    baselines_path: str | None,
    lang: str = "en",
    ignore_reverts: bool = False,
) -> list[dict[str, Any]]:
    """One result row per setting: volume (all languages and per language) and English recall and delay.

    With `ignore_reverts`, alerts are computed without revert-like edits; recall's "detectable" and the
    ceiling still look at every edit (an article is detectable if anyone edited it).
    """
    en_events = events[events["lang"] == lang].sort_values(["topic", "ts", "user"], kind="stable").reset_index(drop=True)
    out = []
    for w in windows:
        sweep = Sweep(drop_reverts(events) if ignore_reverts else events, det, w, load_baselines(baselines_path, w),
                      floor_users=min(min_users), floor_score=min(min_scores))
        for mu, ms in product(min_users, min_scores):
            a = sweep.alerts(mu, ms)
            en = a[a["lang"] == lang]
            res = metrics.evaluate(gt, canon, en, en_events, days)
            out.append({
                "window_minutes": w,
                "min_unique_users": mu,
                "min_score": ms,
                **topic_volume(a, days),
                "recall_all": res["recall_all"],
                "recall_detectable": res["recall_detectable"],
                "recall_hits": sum(p["recall_hits"] for p in res["per_day"]),
                "recall_hits_detectable": sum(p["recall_hits_detectable"] for p in res["per_day"]),
                "portal_articles": res["portal_articles"],
                "detectable_articles": res["detectable_articles"],
                "portal_match_rate": res["portal_match_rate"],
                "delay_minutes_all": res["delay_minutes_all"],
                "current": (w, mu, ms) == (int(det["window_minutes"]), int(det["min_unique_users"]), float(det["min_score"])),
            })
    return out


def render_grid(rows: list[dict[str, Any]], days: list[date], lang: str, baselines_path: str | None,
                canon_source: str, target: float, ignore_reverts: bool = False) -> str:
    cur = next((r for r in rows if r["current"]), None)

    def rel(r: dict[str, Any]) -> str:
        if not cur or not cur["recall_detectable"] or r["recall_detectable"] is None:
            return "n/a"
        return f"{100 * (r['recall_detectable'] / cur['recall_detectable'] - 1):+.0f}%"

    def pct(x: float | None) -> str:
        return "n/a" if x is None else f"{100 * x:.1f}%"

    langs = sorted({k for r in rows for k in r["per_lang"]})
    head = ("| Window | Min editors | Min score | Topics/day (all) | " + " | ".join(f"{x}/day" for x in langs)
            + f" | Recall, detectable ({lang}) | vs current | Recall, all ({lang}) | Delay median / p90 | Meets target |")
    lines = [
        "# Tuning sweep",
        "",
        (f"{len(days)} days: {days[0]} to {days[-1]} (UTC). Baselines: `{baselines_path or 'none (default)'}`. "
         f"Title matching: {canon_source}. Regenerate with `python -m eval.sweep grid --start {days[0]} --end {days[-1]}` "
         "(see the module docstring)."),
        "",
        *([("**Revert-like edits (undo, rollback, vandalism cleanup) are not counted** when deciding whether a window alerts; "
           "see `common/reverts.py`."), ""] if ignore_reverts else []),
        (f"Target: at most {target:g} alert topics per day (all languages) with recall on detectable rows no more than "
         "10% below the current settings (marked **bold**). Recall and delay follow `eval.metrics`."),
        "",
        head,
        "|" + "---|" * (head.count("|") - 1),
    ]
    for r in rows:
        meets = (r["alert_topics_per_day"] <= target and cur is not None and cur["recall_detectable"]
                 and r["recall_detectable"] is not None
                 and r["recall_detectable"] >= 0.9 * cur["recall_detectable"])
        d = r["delay_minutes_all"]
        cells = [str(r["window_minutes"]), str(r["min_unique_users"]), f"{r['min_score']:g}",
                 str(r["alert_topics_per_day"]), *[str(r["per_lang"].get(x, 0)) for x in langs],
                 f"{pct(r['recall_detectable'])} ({r['recall_hits_detectable']}/{r['detectable_articles']})", rel(r),
                 f"{pct(r['recall_all'])} ({r['recall_hits']}/{r['portal_articles']})",
                 "n/a" if d["median"] is None else f"{d['median']:.1f} / {d['p90']:.1f}",
                 "yes" if meets else ""]
        if r["current"]:
            cells = [f"**{c}**" if c else c for c in cells]
        lines.append("| " + " | ".join(cells) + " |")
    lines.append("")
    return "\n".join(lines)


# ------------------------------------------------------------------ check against Spark


def spark_alerts(day: date, cfg: dict[str, Any], events_dir: str, baselines_path: str | None,
                 ignore_reverts: bool = False) -> pd.DataFrame:
    """The Spark job's window + scoring code (streaming.detect) on one day of the archive, in batch mode."""
    from pyspark.sql import functions as F

    from common.spark import build_spark
    from streaming.detect import aggregate_windows, score_alerts, without_reverts
    from streaming.detect import load_baselines as spark_baselines

    spark = build_spark(cfg, "wikipulse-sweep-check")
    spark.sparkContext.setLogLevel("WARN")
    days = [day.isoformat(), (day + timedelta(days=1)).isoformat()]
    ev = (
        spark.read.parquet(events_dir)
        .where(F.col("date").cast("string").isin(days))
        .dropDuplicates(["event_id"])
        .withColumn("ts", F.to_timestamp("event_time"))
    )
    if ignore_reverts:
        ev = without_reverts(ev)
    b = spark_baselines(spark, cfg, baselines_path or "none")
    rows = score_alerts(aggregate_windows(ev, cfg), b, cfg).toPandas()
    return rows[rows["window_start"].str.startswith(day.isoformat())].reset_index(drop=True)


def _key_set(df: pd.DataFrame) -> set[tuple[Any, ...]]:
    return {(r.source, r.lang, r.topic, r.window_start) for r in df.itertuples(index=False)}


def _full_set(df: pd.DataFrame) -> set[tuple[Any, ...]]:
    return {(r.source, r.lang, r.topic, r.window_start, int(r.event_count), int(r.unique_users), round(float(r.score), 9))
            for r in df.itertuples(index=False)}


def check_day(day: date, cfg: dict[str, Any], events_dir: str, baselines_path: str | None,
              stored: list[dict[str, Any]] | None, ignore_reverts: bool = False) -> dict[str, Any]:
    det = cfg["detection"]
    events = load_events(events_dir, day, day + timedelta(days=1), with_text=ignore_reverts)
    if ignore_reverts:
        events = drop_reverts(events)
    ours = alerts_for(events, det, load_baselines(baselines_path, int(det["window_minutes"])))
    ours = ours[ours["window_start"].dt.date == day].copy()
    ours["window_start"] = ours["window_start"].dt.strftime(ISO_FMT)
    theirs = spark_alerts(day, cfg, events_dir, baselines_path, ignore_reverts)
    a, b = _full_set(ours), _full_set(theirs)
    report: dict[str, Any] = {
        "day": day.isoformat(),
        "settings": {k: det[k] for k in ("window_minutes", "slide_minutes", "min_unique_users", "min_score", "min_std")},
        "baselines": baselines_path or "none",
        "ignore_revert_edits": ignore_reverts,
        "sweep_alerts": len(a),
        "spark_alerts": len(b),
        "identical": a == b,
        "only_sweep": sorted(a - b)[:20],
        "only_spark": sorted(b - a)[:20],
    }
    if stored is not None:
        s = pd.DataFrame([d for d in stored if d["window_start"].startswith(day.isoformat())])
        sk = _key_set(s) if len(s) else set()
        ok = _key_set(ours)
        report["stored"] = {
            "alerts": len(sk),
            "same_windows": len(sk & ok),
            "identical": len(s) > 0 and _full_set(s) == a,  # same windows, counts, editors and scores
            "only_stored": sorted(sk - ok)[:20],
            "only_sweep": sorted(ok - sk)[:20],
            "n_only_stored": len(sk - ok),
            "n_only_sweep": len(ok - sk),
        }
    return report


# ------------------------------------------------------------------ CLI


def _floats(s: str) -> list[float]:
    return [float(x) for x in s.split(",")]


def _ints(s: str) -> list[int]:
    return [int(x) for x in s.split(",")]


def load_canon(path: Path, titles: list[str]) -> tuple[dict[str, str | None], str]:
    """Portal title -> canonical title from a cached JSON (see --resolve-titles), else the title itself."""
    if path.exists():
        cached = json.loads(path.read_text(encoding="utf-8"))
        return {t: cached.get(t, t) for t in titles}, f"canonical titles from `{path}`"
    log.warning("no %s; matching portal titles as written (run with --resolve-titles to resolve redirects)", path)
    return {t: t for t in titles}, "portal titles as written (redirects not resolved)"


def resolve_and_cache(path: Path, titles: list[str], lang: str, cfg: dict[str, Any]) -> None:
    from pymongo import MongoClient

    from common.config import get_user_agent
    from common.wikidata import MongoCache, WikidataClient

    db = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]]
    client = WikidataClient(cfg, get_user_agent(cfg), cache=MongoCache(db[cfg["wikidata"]["cache_collection"]]))
    canon = client.canonical_titles(lang, sorted(set(titles)))
    path.write_text(json.dumps(canon, indent=1, sort_keys=True, ensure_ascii=False) + "\n", encoding="utf-8")


def main() -> None:
    from common.config import load_config

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config()
    det = cfg["detection"]
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("grid", help="results table for a grid of settings")
    g.add_argument("--start", required=True, type=date.fromisoformat)
    g.add_argument("--end", required=True, type=date.fromisoformat, help="last day, inclusive")
    g.add_argument("--window", type=_ints, default=[15, 30])
    g.add_argument("--min-users", type=_ints, default=[3, 4, 5])
    g.add_argument("--min-score", type=_floats, default=[4.0, 5.0, 6.0, 8.0])
    g.add_argument("--lang", default="en", help="language that recall is measured on")
    g.add_argument("--target", type=float, default=60, help="alert topics per day, all languages")
    g.add_argument("--resolve-titles", action="store_true", help="resolve portal titles through Wikipedia first")
    g.add_argument("--out", type=Path, default=None,
                   help="markdown report (default docs/sweep.md, or docs/sweep_no_reverts.md when reverts are ignored)")
    c = sub.add_parser("check", help="compare the sweep with the Spark job on one day")
    c.add_argument("--day", required=True, type=date.fromisoformat)
    c.add_argument("--alerts", type=Path, help="JSONL of stored alert documents to compare with as well")
    c.add_argument("--run-id", help="compare with this run's alerts in MongoDB as well")
    for sp in (g, c):
        sp.add_argument("--events", default=cfg["archiver"]["output_dir"])
        sp.add_argument("--ignore-reverts", action=argparse.BooleanOptionalAction, default=bool(det.get("ignore_revert_edits", False)),
                        help="do not count revert-like edits (undo, rollback, vandalism cleanup). Default: detection.ignore_revert_edits "
                             "from config.yaml, which is on for the live run; pass --no-ignore-reverts to count them")
        sp.add_argument("--baselines", default=det["baselines_path"], help='Parquet dir, or "none" for the default baseline')
    args = p.parse_args()
    baselines = None if args.baselines == "none" else args.baselines

    if args.cmd == "check":
        stored = None
        if args.alerts:
            stored = [json.loads(x) for x in args.alerts.read_text(encoding="utf-8").splitlines() if x.strip()]
            if args.run_id:
                stored = [d for d in stored if d.get("run_id") == args.run_id]
        elif args.run_id:
            from pymongo import MongoClient

            coll = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]][cfg["mongo"]["alerts_collection"]]
            stored = list(coll.find({"run_id": args.run_id}, {"_id": 0}))
        report = check_day(args.day, cfg, args.events, baselines, stored, args.ignore_reverts)
        out = Path("docs/results") / f"sweep_check_{args.day}{'_no_reverts' if args.ignore_reverts else ''}.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2, default=str))
        print(f"saved {out}")
        raise SystemExit(0 if report["identical"] else 1)

    days = metrics.daterange(args.start, args.end)
    gt_path = Path(cfg["portal"]["output_dir"]) / "part-0.parquet"
    gt = metrics.load_ground_truth(gt_path, args.start, args.end + timedelta(days=1), args.lang)
    canon_path = Path(cfg["portal"]["output_dir"]) / f"canonical_{args.lang}.json"
    if args.resolve_titles:
        resolve_and_cache(canon_path, list(gt["title"]), args.lang, cfg)
    canon, canon_source = load_canon(canon_path, list(gt["title"]))
    # The day after `end` is loaded too: recall counts an alert on the portal date or the next day.
    events = load_events(args.events, args.start, args.end + timedelta(days=1), with_text=args.ignore_reverts)
    rows = run_grid(events, gt, canon, days, det, args.window, args.min_users, args.min_score, baselines, args.lang,
                    ignore_reverts=args.ignore_reverts)
    suffix = "_no_reverts" if args.ignore_reverts else ""
    out_json = Path("docs/results") / f"sweep_{args.start}_{args.end}{suffix}.json"
    args.out = args.out or Path(f"docs/sweep{suffix}.md")
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(rows, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    args.out.write_text(render_grid(rows, days, args.lang, baselines, canon_source, args.target, args.ignore_reverts), encoding="utf-8")
    print(args.out.read_text(encoding="utf-8"))
    print(f"saved {out_json}")


if __name__ == "__main__":
    main()
