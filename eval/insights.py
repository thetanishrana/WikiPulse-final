"""Insights for the report (task T4): three analyses of the alerts, each with a chart and the numbers behind it.

  python -m eval.insights all       --run-id live --start 2026-12-01 --end 2026-12-06
  python -m eval.insights all       --snapshot snapshots/wikipulse-2026-12-05.tar.gz --run-id live --start 2026-12-01 --end 2026-12-05
  python -m eval.insights categories --run-id live --start 2026-12-01 --end 2026-12-06 [--lang en]
  python -m eval.insights languages  --run-id live --start 2026-12-01 --end 2026-12-06
  python -m eval.insights countries  --run-id live --start 2026-12-01 --end 2026-12-06

`--end` is the last day, inclusive (like eval.metrics). Alerts come from MongoDB, from a JSONL export of
alert documents with `--alerts file.jsonl`, or directly from a `.tar.gz` snapshot via `--snapshot`. A snapshot is
read as common.snapshot writes it (`events/`, `ground_truth/`, `alerts.jsonl`) and never falls back to the local
`data/` directory; a snapshot that lacks one of them is an error.
Each analysis writes a chart to docs/figures/insight_<name>.png and its numbers to
docs/results/insights_<name>_<run>_<start>_<end>.json, and prints the numbers and a 2 to 3 sentence
`takeaway` for the report (printed again together at the end). Output is deterministic.

1. categories: which Current Events portal categories get alerted fastest. Per category: portal articles
   (ongoing-story labels excluded), how many got an alert on the portal date or the next UTC day (the recall
   rule of eval.metrics), and the median delay of those alerts (minutes from the first edit in the alert's
   window to the edit that made it fire: the delay definition of eval.metrics). Needs the edit archive.
2. languages: for topics alerted in more than one language (linked by Wikidata `topic_id`), which language
   alerted first. Only alerts within --max-gap-hours of a topic's earliest alert count as the same event.
   Resolution is one window slide (5 minutes): a topic's alert time is the start of its first alert window.
3. countries: which countries the alerted topics belong to (Wikidata `country`). A topic counts once, even if
   several languages alerted on it. The share of topics with no country is reported next to the chart.

Caveats that belong in the report: the portal is a weak ground truth (few portal articles get alerts, so
category groups can be tiny: look at `n`), the language that "alerts first" also depends on how much each
wiki is edited and on the default baseline before 2026-12-04T21:46Z, and `country` is only set for topics
the Wikidata lookup could resolve.
"""
from __future__ import annotations

import argparse
import copy
import json
import sys
import tarfile
import tempfile
from contextlib import ExitStack
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

FIG_DIR = Path("docs/figures")
RESULT_DIR = Path("docs/results")
MIN_DAYS = 5  # TASKS.md: each analysis must be reproducible on at least 5 days


def daterange(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


# ------------------------------------------------------------------ snapshot


def resolve_snapshot(snapshot_path: Path, tmp_dir: Path, cfg: dict[str, Any] | None) -> tuple[Path, dict[str, Any]]:
    """Extract a .tar.gz snapshot into `tmp_dir` and point the config at what is inside it.

    The layout is the one common.snapshot writes: `events/` (Hive partitions source=/lang=/date=),
    `ground_truth/part-0.parquet`, `baselines/` and `alerts.jsonl`. Returns (alerts file, config copy) where
    `archiver.output_dir` and `portal.output_dir` are the extracted tables, so nothing is read from the local
    `data/` directory. The configured portal directory is kept as `portal.canonical_dir`, because snapshots
    hold only Parquet and so never contain the canonical-title cache (`canonical_<lang>.json`).
    Raises ValueError when the snapshot lacks `events/`, `ground_truth/` or `alerts.jsonl`.
    """
    with tarfile.open(snapshot_path, "r:gz") as tf:
        try:
            tf.extractall(tmp_dir, filter="data")
        except TypeError:  # Python without extraction filters
            tf.extractall(tmp_dir)

    events_root = tmp_dir / "events"
    gt_dir = tmp_dir / "ground_truth"
    alerts_file = tmp_dir / "alerts.jsonl"
    missing = [name for name, ok in (("events/", events_root.is_dir()), ("ground_truth/", gt_dir.is_dir()),
                                     ("alerts.jsonl", alerts_file.is_file())) if not ok]
    if missing:
        raise ValueError(f"{snapshot_path} is not a WikiPulse snapshot: missing {', '.join(missing)}")

    resolved_cfg = copy.deepcopy(cfg) if cfg else {}
    portal = resolved_cfg.setdefault("portal", {})
    portal["canonical_dir"] = portal.get("output_dir")  # where a canonical_<lang>.json cache may live
    portal["output_dir"] = str(gt_dir)
    resolved_cfg.setdefault("archiver", {})["output_dir"] = str(events_root)
    return alerts_file, resolved_cfg


# ------------------------------------------------------------------ alerts


def prepare_alerts(docs: list[dict[str, Any]], start: date, end: date) -> pd.DataFrame:
    """Alert documents -> one row per alert window starting on a day in start..end (inclusive).

    Adds `entity`: the Wikidata item when the alert has one, else "lang:topic" (so that the same
    article in two languages is one entity only when Wikidata links them).
    """
    cols = ["lang", "topic", "topic_id", "country", "window_start"]
    df = pd.DataFrame(docs, columns=cols).copy()
    df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
    lo = pd.Timestamp(start, tz="UTC")
    hi = pd.Timestamp(end + timedelta(days=1), tz="UTC")
    df = df[(df["window_start"] >= lo) & (df["window_start"] < hi)].copy()
    for c in ("topic_id", "country"):
        df[c] = df[c].where(df[c].notna() & (df[c].astype(str).str.strip() != ""), None)
    df["entity"] = [t if isinstance(t, str) and t else f"{lang}:{topic}" for t, lang, topic in zip(df["topic_id"], df["lang"], df["topic"], strict=True)]
    return df.sort_values(["window_start", "lang", "topic"], kind="stable").reset_index(drop=True)


def _round(x: float | None, nd: int = 2) -> float | None:
    return None if x is None or pd.isna(x) else round(float(x), nd)


def _share(num: int, den: int) -> float | None:
    return round(num / den, 4) if den else None


# --------------------------------------------------------- 1. categories


def _takeaway_categories(cats: list[dict[str, Any]], total: int, alerted: int) -> str:
    ranked = [c for c in cats if c["delay_median_min"] is not None]
    first = f"{alerted} of {total} portal articles got an alert on their portal day or the next."
    if not ranked:
        return first + " No category has a measurable delay, so categories cannot be compared on speed."
    fast, slow = ranked[0], ranked[-1]
    if fast is slow:
        second = (f"Only {fast['category']} has a measurable delay "
                  f"(median {fast['delay_median_min']} min, n={fast['delay_n']}).")
    else:
        second = (f"{fast['category']} alerted fastest (median {fast['delay_median_min']} min, "
                  f"n={fast['delay_n']}) and {slow['category']} slowest "
                  f"(median {slow['delay_median_min']} min, n={slow['delay_n']}).")
    if any(c["delay_n"] < 5 for c in ranked):
        third = "Some categories rest on fewer than 5 delays, so read the ordering as anecdotal."
    else:
        third = "Every ranked category has at least 5 delays, but the portal is still a weak ground truth."
    return f"{first} {second} {third}"


def category_speed(gt: pd.DataFrame, canon: dict[str, str | None], windows: pd.DataFrame, days: list[date]) -> dict[str, Any]:
    """Alert share and delay per portal category.

    gt: portal rows (date, title, category, rubric). windows: alert windows of one language with
    `topic`, `window_start`, `first_edit`, `fire_time` (see eval.metrics.add_fire_times).
    A portal article is alerted when one of its names (portal title or canonical title) has an alert window
    starting on its portal date or the next day. Its delay is that of the earliest such window.
    """
    w = windows.assign(day=windows["window_start"].dt.date).sort_values("window_start", kind="stable")
    by_topic = {t: g for t, g in w.groupby("topic", sort=False)}
    rows: list[dict[str, Any]] = []
    for d in days:
        wanted = {d, d + timedelta(days=1)}
        for r in gt[(gt["date"] == d) & (~gt["rubric"])].itertuples():
            names = {r.title} | ({canon[r.title]} if canon.get(r.title) else set())
            hits = [g[g["day"].isin(wanted)] for n in sorted(names) if (g := by_topic.get(n)) is not None]
            hits = [h for h in hits if not h.empty]
            delay = None
            if hits:
                first = pd.concat(hits).sort_values("window_start", kind="stable").iloc[0]
                if pd.notna(first["fire_time"]) and pd.notna(first["first_edit"]):
                    delay = (first["fire_time"] - first["first_edit"]).total_seconds() / 60
            category = (r.category or "").strip() or "(no category)"
            rows.append({"category": category, "alerted": bool(hits), "delay": delay})
    df = pd.DataFrame(rows, columns=["category", "alerted", "delay"])
    out: list[dict[str, Any]] = []
    for cat, g in df.groupby("category", sort=True):
        delays = g["delay"].dropna()
        out.append({
            "category": cat,
            "articles": len(g),
            "alerted": int(g["alerted"].sum()),
            "alerted_share": _share(int(g["alerted"].sum()), len(g)),
            "delay_n": len(delays),
            "delay_median_min": _round(delays.median()) if len(delays) else None,
        })
    # fastest first; categories with no alerted article last; ties by name
    out.sort(key=lambda c: (c["delay_median_min"] is None, c["delay_median_min"] or 0.0, c["category"]))
    total, alerted = len(df), int(df["alerted"].sum()) if len(df) else 0
    fastest = next((c for c in out if c["delay_median_min"] is not None), None)
    return {
        "days": [d.isoformat() for d in days],
        "portal_articles": total,
        "alerted_articles": alerted,
        "categories": out,
        "takeaway": _takeaway_categories(out, total, alerted),
        "headline": (
            f"{alerted} of {total} portal articles were alerted; "
            + (f"the fastest category was {fastest['category']} (median {fastest['delay_median_min']} min, n={fastest['delay_n']})."
               if fastest else "no category has an alerted article, so no delay can be compared.")
        ),
    }


# ---------------------------------------------------------- 2. languages


def _takeaway_languages(per_lang: list[dict[str, Any]], pairs: list[dict[str, Any]], counted: int,
                        ties: int, linked: int, windows: int, gap: float) -> str:
    coverage = (f"{linked} of {windows} alert windows carry a Wikidata ID, and topics without one cannot "
                "be linked across languages.")
    if not counted:
        return (f"No topic was alerted in more than one language within {gap:g} hours, so no language "
                f"can be said to lead. {coverage}")
    top = per_lang[0]
    if top["alerted_first_alone"]:
        first = (f"Across {counted} topics alerted in 2+ languages, {top['lang']} alerted first alone most "
                 f"often ({top['alerted_first_alone']}); {ties} were ties within one window.")
    else:
        first = f"Across {counted} topics alerted in 2+ languages, no language alerted first alone ({ties} ties)."
    if pairs:
        p = pairs[0]
        second = (f"The most common order was {p['leader']} then {p['follower']} "
                  f"({p['topics']} topics, median lag {p['median_lag_min']} min).")
    else:
        second = "Every counted topic was a tie, so no follower lag can be measured."
    third = coverage + " Who leads also depends on how much each wiki is edited and on the default baseline."
    return f"{first} {second} {third}"


def language_lead(alerts: pd.DataFrame, max_gap_hours: float = 24.0) -> dict[str, Any]:
    """Which language alerts first on topics alerted in more than one language.

    Topics are linked across languages by `topic_id`; alerts without one cannot be linked and are left out.
    Each language's first alert on the topic counts; languages whose first alert is more than
    `max_gap_hours` after the topic's earliest alert are treated as a different event and ignored.
    """
    linked = alerts[alerts["topic_id"].notna()]
    first = linked.sort_values("window_start", kind="stable").drop_duplicates(["entity", "lang"])
    langs = sorted(alerts["lang"].unique())
    led = dict.fromkeys(langs, 0)
    tied = dict.fromkeys(langs, 0)
    seen = dict.fromkeys(langs, 0)
    lags: dict[str, list[float]] = {lang: [] for lang in langs}
    pairs: dict[tuple[str, str], list[float]] = {}
    multi = counted = ties = 0
    gap = pd.Timedelta(hours=max_gap_hours)
    for _, g in first.groupby("entity", sort=True):
        if g["lang"].nunique() < 2:
            continue
        multi += 1
        t0 = g["window_start"].min()
        g = g[g["window_start"] - t0 <= gap]
        if len(g) < 2:
            continue
        counted += 1
        leaders = sorted(g[g["window_start"] == t0]["lang"])
        for lang in g["lang"]:
            seen[lang] += 1
        if len(leaders) == 1:
            led[leaders[0]] += 1
        else:
            ties += 1
            for lang in leaders:
                tied[lang] += 1
        for r in g[g["window_start"] > t0].itertuples():
            lag = (r.window_start - t0).total_seconds() / 60
            lags[r.lang].append(lag)
            pairs.setdefault((leaders[0], r.lang), []).append(lag)
    per_lang = [{
        "lang": lang,
        "topics": seen[lang],
        "alerted_first_alone": led[lang],
        "alerted_first_tied": tied[lang],
        "followed": len(lags[lang]),
        "median_minutes_behind_leader": _round(pd.Series(lags[lang]).median()) if lags[lang] else None,
    } for lang in langs if seen[lang]]
    per_lang.sort(key=lambda x: (-x["alerted_first_alone"], x["lang"]))
    top = per_lang[0] if per_lang else None
    pair_rows = [
        {"leader": a, "follower": b, "topics": len(v), "median_lag_min": _round(pd.Series(v).median())}
        for (a, b), v in sorted(pairs.items(), key=lambda kv: (-len(kv[1]), kv[0]))
    ]
    return {
        "alert_windows": len(alerts),
        "alerts_with_topic_id": int(alerts["topic_id"].notna().sum()),
        "topics_alerted_in_2plus_languages": multi,
        "topics_counted": counted,
        "ties": ties,
        "max_gap_hours": max_gap_hours,
        "per_language": per_lang,
        "leader_follower_pairs": pair_rows,
        "takeaway": _takeaway_languages(per_lang, pair_rows, counted, ties,
                                        int(alerts["topic_id"].notna().sum()), len(alerts), max_gap_hours),
        "headline": (
            f"Of {counted} topics alerted in 2+ languages, {top['lang']} alerted first alone on {top['alerted_first_alone']}; "
            f"{ties} were ties within one window."
            if top else "No topic was alerted in more than one language (or none had a Wikidata ID)."
        ),
    }


# ----------------------------------------------------------- 3. countries


def _commonest(s: pd.Series) -> str | None:
    """Most frequent non-null value; ties go to the alphabetically first."""
    counts = s.dropna().value_counts()
    return min(counts.index, key=lambda c: (-counts[c], c)) if len(counts) else None


def _takeaway_countries(ranked: list[tuple[str, int]], known: int, total: int) -> str:
    if not ranked:
        return (f"No alerted topic has a country, so countries cannot be compared. "
                f"0 of {total} topics have one; the Wikidata lookup could not resolve them.")
    k = min(3, len(ranked))
    top_k = sum(n for _, n in ranked[:k])
    first = (f"{ranked[0][0]} had the most alerted topics ({ranked[0][1]} of {known} with a country, "
             f"{ranked[0][1] / known:.0%}).")
    second = f"The top {k} countries together account for {top_k / known:.0%} of topics with a country."
    third = f"Only {known} of {total} topics ({known / total:.0%}) have a country, so this shows attention among resolvable topics only."
    return f"{first} {second} {third}"


def country_attention(alerts: pd.DataFrame, top: int = 15) -> dict[str, Any]:
    """Distinct alerted topics per country. A topic (Wikidata item, else lang+title) counts once."""
    ents = alerts.groupby("entity", sort=True)["country"].agg(_commonest)
    total = len(ents)
    known = ents.dropna()
    counts = known.value_counts()
    ranked = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
    return {
        "topics": total,
        "topics_with_country": len(known),
        "share_with_country": _share(len(known), total),
        "countries": len(ranked),
        "top": [{"country": c, "topics": int(n), "share_of_known": _share(int(n), len(known))} for c, n in ranked[:top]],
        "other_countries_topics": int(sum(n for _, n in ranked[top:])),
        "takeaway": _takeaway_countries(ranked, len(known), total),
        "headline": (
            f"{ranked[0][0]} had the most alerted topics ({ranked[0][1]} of {len(known)} with a country; "
            f"{total - len(known)} of {total} topics have no country)."
            if ranked else "No alerted topic has a country."
        ),
    }


# ------------------------------------------------------------------ charts


def _font(size: int):
    from PIL import ImageFont

    try:
        return ImageFont.load_default(size=size)  # scalable built-in font (Pillow 10.1+)
    except TypeError:  # older Pillow: fixed-size bitmap font
        return ImageFont.load_default()


def bar_chart_png(path: Path | str, title: str, labels: list[str], values: list[float], notes: list[str],
                  axis_label: str, footer: str = "") -> None:
    """Horizontal bar chart as a PNG (Pillow only, so no plotting library is needed). Deterministic.

    `notes[i]` is printed right of bar i (for example the value and n). With no bars, the footer explains why.
    """
    from PIL import Image, ImageDraw

    f_title, f_text, f_small = _font(22), _font(16), _font(14)
    probe = ImageDraw.Draw(Image.new("RGB", (1, 1)))
    left = int(max([probe.textlength(s, font=f_text) for s in labels] or [0])) + 24
    note_w = int(max([probe.textlength(s, font=f_text) for s in notes] or [0])) + 16
    plot_w, row_h, top, bottom = 560, 34, 64, 70
    width = max(left + plot_w + note_w + 24, 720)
    height = top + max(len(labels), 1) * row_h + bottom
    img = Image.new("RGB", (width, height), "white")
    d = ImageDraw.Draw(img)
    d.text((16, 16), title, fill="#111111", font=f_title)
    vmax = max([v for v in values if v is not None] or [1.0]) or 1.0
    for i, (lab, val, note) in enumerate(zip(labels, values, notes, strict=True)):
        y = top + i * row_h
        d.text((16, y + 7), lab, fill="#222222", font=f_text)
        bar = int(plot_w * (val / vmax)) if val else 0
        d.rectangle([left, y + 4, left + max(bar, 1), y + row_h - 6], fill="#2b6cb0")
        d.text((left + max(bar, 1) + 8, y + 7), note, fill="#333333", font=f_text)
    y_end = top + max(len(labels), 1) * row_h
    d.line([left, top - 4, left, y_end], fill="#999999", width=1)
    d.text((left, y_end + 8), axis_label, fill="#555555", font=f_small)
    if footer:
        d.text((16, y_end + 34), footer, fill="#555555", font=f_small)
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    img.save(path, format="PNG", optimize=False)


def chart_categories(res: dict[str, Any], path: Path | str) -> None:
    cats = [c for c in res["categories"] if c["delay_median_min"] is not None]
    bar_chart_png(
        path, "Which portal categories get alerted fastest",
        [c["category"] for c in cats], [c["delay_median_min"] for c in cats],
        [f"{c['delay_median_min']:.1f} min  (alerted {c['alerted']}/{c['articles']}, delay n={c['delay_n']})" for c in cats],
        "median minutes from first edit in the alert window to the alert",
        footer=(f"{res['alerted_articles']} of {res['portal_articles']} portal articles alerted. "
                "Small n: read as anecdotal." if cats else "No category had an alerted portal article.")
               + ("" if res.get("titles_resolved", True) else "\nPortal titles matched as written (redirects not resolved): recall may be low."))


def chart_languages(res: dict[str, Any], path: Path | str) -> None:
    pl = res["per_language"]
    bar_chart_png(
        path, "Which language alerts first (topics alerted in 2+ languages)",
        [x["lang"] for x in pl], [x["alerted_first_alone"] for x in pl],
        [f"{x['alerted_first_alone']} first of {x['topics']} topics" for x in pl],
        "topics where this language's alert came first, alone",
        footer=f"{res['topics_counted']} topics counted, {res['ties']} ties; alerts {res['max_gap_hours']:g} h or more apart are not linked."
        if pl else "No topic was alerted in more than one language.")


def chart_countries(res: dict[str, Any], path: Path | str) -> None:
    top = res["top"]
    bar_chart_png(
        path, "Which countries get the most alerted topics",
        [c["country"] for c in top], [c["topics"] for c in top],
        [f"{c['topics']}" for c in top], "distinct alerted topics",
        footer=f"{res['topics_with_country']} of {res['topics']} topics have a country; the rest are not shown."
        if top else "No alerted topic has a country.")


# --------------------------------------------------------------------- CLI


def save(name: str, res: dict[str, Any], run_id: str, start: date, end: date, fig_dir: Path, out_dir: Path,
         chart) -> str:
    out_dir.mkdir(parents=True, exist_ok=True)
    fig = fig_dir / f"insight_{name}.png"
    chart(res, fig)
    path = out_dir / f"insights_{name}_{run_id}_{start}_{end}.json"
    path.write_text(json.dumps(res, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    print(json.dumps(res, indent=2, sort_keys=True, default=str))
    print(f"saved {path} and {fig}")
    print(f"takeaway ({name}): {res['takeaway']}")
    return res["takeaway"]


def load_alert_docs(args: argparse.Namespace, cfg: dict[str, Any] | None) -> list[dict[str, Any]]:
    if args.alerts:
        docs = [json.loads(x) for x in args.alerts.read_text(encoding="utf-8").splitlines() if x.strip()]
        return [d for d in docs if d.get("run_id", args.run_id) == args.run_id]
    from pymongo import MongoClient

    coll = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]][cfg["mongo"]["alerts_collection"]]
    return list(coll.find({"run_id": args.run_id}, {"_id": 0}))


def run_categories(args: argparse.Namespace, cfg: dict[str, Any], docs: list[dict[str, Any]]) -> dict[str, Any]:
    """Needs the edit archive, the portal table and canonical titles; imports eval.metrics lazily."""
    from eval import metrics

    days = daterange(args.start, args.end)
    gt = metrics.load_ground_truth(Path(cfg["portal"]["output_dir"]) / "part-0.parquet", args.start,
                                   args.end + timedelta(days=1), args.lang)
    gt = gt[gt["date"] <= args.end]
    events = metrics.load_events(cfg["archiver"]["output_dir"], args.lang, args.start, args.end + timedelta(days=1),
                                 with_text=args.ignore_reverts)
    windows = metrics.windows_from_alerts(docs, args.lang)
    windows = windows[windows["window_start"] < pd.Timestamp(args.end + timedelta(days=2), tz="UTC")]
    # The cache is looked for next to the ground truth and, for a snapshot (Parquet only), in the configured
    # portal directory that resolve_snapshot kept as `canonical_dir`.
    cache_dirs = [Path(cfg["portal"]["output_dir"])]
    if cfg["portal"].get("canonical_dir"):
        cache_dirs.append(Path(cfg["portal"]["canonical_dir"]))
    cached = next((p for d in cache_dirs if (p := d / f"canonical_{args.lang}.json").exists()), None)
    titles_resolved = True
    if cached is not None:  # written by `python -m eval.sweep grid --resolve-titles`
        c = json.loads(cached.read_text(encoding="utf-8"))
        canon = {t: c.get(t, t) for t in gt["title"]}
    elif args.no_wikidata or args.alerts or args.snapshot:
        canon = {t: t for t in gt["title"]}
        titles_resolved = False
        print(f"warning: no canonical_{args.lang}.json found and no live Wikidata lookup in this mode; portal titles are "
              "matched as written (redirects not resolved), so recall may be understated. Run "
              "`python -m eval.sweep grid --resolve-titles` once to create the cache.", file=sys.stderr)
    else:
        from pymongo import MongoClient

        from common.config import get_user_agent
        from common.wikidata import MongoCache, WikidataClient

        db = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]]
        client = WikidataClient(cfg, get_user_agent(cfg), cache=MongoCache(db[cfg["wikidata"]["cache_collection"]]))
        canon = metrics.resolve_titles(list(gt["title"]), lambda ts: client.canonical_titles(args.lang, ts))
    fire_events = events
    if args.ignore_reverts:
        from common.reverts import drop_reverts

        fire_events = drop_reverts(events)
    windows = metrics.add_fire_times(windows, fire_events, cfg["detection"])
    res = category_speed(gt, canon, windows, days)
    res["titles_resolved"] = titles_resolved  # False: portal titles matched as written, recall may be understated
    return res


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("analysis", choices=["all", "categories", "languages", "countries"])
    p.add_argument("--run-id", default="live")
    p.add_argument("--start", required=True, type=date.fromisoformat)
    p.add_argument("--end", required=True, type=date.fromisoformat, help="last day, inclusive")
    p.add_argument("--snapshot", type=Path, help="path to snapshot .tar.gz archive (extracts and runs offline)")
    p.add_argument("--alerts", type=Path, help="JSONL of alert documents instead of MongoDB (offline mode)")
    p.add_argument("--no-wikidata", action="store_true", help="skip live Wikidata canonical title lookup if cache is missing")
    p.add_argument("--lang", default="en", help="categories: language of the portal and alerts")
    p.add_argument("--ignore-reverts", action="store_true", help="categories: the run was made with detection.ignore_revert_edits on")
    p.add_argument("--max-gap-hours", type=float, default=24.0, help="languages: alerts further apart are different events")
    p.add_argument("--top", type=int, default=15, help="countries: how many to show")
    p.add_argument("--fig-dir", type=Path, default=FIG_DIR)
    p.add_argument("--out-dir", type=Path, default=RESULT_DIR)
    args = p.parse_args()
    if args.end < args.start:
        p.error("--end must not be before --start")
    if (args.end - args.start).days + 1 < MIN_DAYS:
        print(f"warning: {(args.end - args.start).days + 1} days; the task asks for at least {MIN_DAYS}", file=sys.stderr)

    with ExitStack() as stack:
        cfg = None
        if args.analysis in ("all", "categories") or (not args.alerts and not args.snapshot):
            from common.config import load_config

            cfg = load_config()

        if args.snapshot:
            if not args.snapshot.exists():
                p.error(f"--snapshot not found: {args.snapshot}")
            tmp_dir = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="wikipulse_snap_")))
            try:
                snap_alerts, cfg = resolve_snapshot(args.snapshot, tmp_dir, cfg)
            except (ValueError, tarfile.TarError) as exc:
                p.error(str(exc))
            if not args.alerts:
                args.alerts = snap_alerts

        docs = load_alert_docs(args, cfg)
        alerts = prepare_alerts(docs, args.start, args.end)
        todo = ["categories", "languages", "countries"] if args.analysis == "all" else [args.analysis]
        takeaways: dict[str, str] = {}
        for name in todo:
            if name == "categories":
                takeaways[name] = save(name, run_categories(args, cfg, docs), args.run_id, args.start, args.end, args.fig_dir, args.out_dir, chart_categories)
            elif name == "languages":
                takeaways[name] = save(name, language_lead(alerts, args.max_gap_hours), args.run_id, args.start, args.end, args.fig_dir, args.out_dir, chart_languages)
            else:
                takeaways[name] = save(name, country_attention(alerts, args.top), args.run_id, args.start, args.end, args.fig_dir, args.out_dir, chart_countries)
        print("\n=== takeaways ===")
        for i, (name, text) in enumerate(takeaways.items(), start=1):
            print(f"{i}. {name}: {text}")


if __name__ == "__main__":
    main()