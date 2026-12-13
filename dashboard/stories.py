"""Turn raw alert windows into the stories a person actually reads.

An alert window is one 15-minute slice of one article in one language. A *story* groups every alert about the
same thing: the same Wikidata item across languages (so "Nidal Hasan" in English, German and French is one
story), or the same article when it has no Wikidata item. Stories are ranked by an explainable heat score.
"""
from __future__ import annotations

import re
from datetime import datetime

import pandas as pd

from dashboard.data import wikipedia_url

# Pages that spike because something is scheduled or ongoing (seasons, tournaments, lists), not because the
# world just changed. A transparent title heuristic: it can be wrong, so the app shows a count and a toggle.
ROUTINE = re.compile(
    r"\bseason\b|^List of\b|^Deaths in\b|^\d{4} in\b|^\d{4}[–-]\d{2,4}\b|\bchampionships?\b|\btournaments?\b|\bPremier League\b|\bWorld Cup\b"
    r"|\bGrand Prix\b|\bCup\b|\bLeague\b|\b(FIFA|UEFA|NBA|NFL|NHL|MLB|WTA|ATP)\b|\bepisodes?\b|\bseries \d",
    re.IGNORECASE,
)
HALF_LIFE_HOURS = 6.0  # a story's heat halves for every 6 hours since its last alert


def is_routine(title: str) -> bool:
    return bool(ROUTINE.search(title))


def heat(peak_editors: int, languages: int, hours_since_last_alert: float) -> float:
    """Explainable ranking: distinct editors, +50% for each extra language, halving every 6 hours of silence."""
    return round(peak_editors * (1 + 0.5 * (languages - 1)) * 0.5 ** (max(hours_since_last_alert, 0) / HALF_LIFE_HOURS), 2)


def with_story_ids(alerts: pd.DataFrame) -> pd.DataFrame:
    """Add story_id: the article's Wikidata item, else `lang|topic`.

    The item is decided per article, not per alert window. Enrichment can lag (Wikimedia unreachable for a
    while), leaving some windows of an article without an ID; those must still join their article's story
    instead of forming a duplicate one.
    """
    df = alerts.copy()
    known = (df.dropna(subset=["topic_id"]).drop_duplicates(["lang", "topic"], keep="last")
             .set_index(["lang", "topic"])["topic_id"].to_dict())
    df["story_id"] = [known.get((lang, topic)) or f"{lang}|{topic}" for lang, topic in zip(df["lang"], df["topic"], strict=True)]
    return df


def build_stories(alerts: pd.DataFrame, now: datetime) -> pd.DataFrame:
    """One row per story, hottest first. `alerts` is dashboard.data.to_frame(...) output."""
    cols = ["story_id", "title", "languages", "titles", "urls", "country", "topic_id", "peak_editors", "peak_edits",
            "peak_score", "normal_edits", "first_seen", "last_alert", "windows", "routine", "heat"]
    if alerts.empty:
        return pd.DataFrame(columns=cols)
    df = with_story_ids(alerts)
    rows = []
    for story_id, g in df.groupby("story_id", sort=False):
        biggest = g.sort_values(["unique_users", "event_count"], ascending=False)
        per_lang = biggest.drop_duplicates("lang").set_index("lang")["topic"].to_dict()
        langs = sorted(per_lang)
        title = per_lang.get("en") or biggest["topic"].iloc[0]
        last = g["window_end"].max()
        hours = (pd.Timestamp(now) - last).total_seconds() / 3600
        peak_editors = int(g["unique_users"].max())
        rows.append({
            "story_id": story_id,
            "title": title,
            "languages": langs,
            "titles": per_lang,
            "urls": {lang: wikipedia_url(lang, t) for lang, t in per_lang.items()},
            "country": next((c for c in g["country"] if isinstance(c, str) and c), None),
            "topic_id": g["topic_id"].dropna().iloc[0] if g["topic_id"].notna().any() else None,
            "peak_editors": peak_editors,
            "peak_edits": int(g["event_count"].max()),
            "peak_score": round(float(g["score"].max()), 1),
            "normal_edits": round(float(biggest["baseline_mean"].iloc[0]), 2),  # a usual quarter-hour for the page
            "first_seen": g["first_seen"].min(),
            "last_alert": last,
            "windows": len(g),
            "routine": is_routine(title),
            "heat": heat(peak_editors, len(langs), hours),
        })
    return pd.DataFrame(rows, columns=cols).sort_values(["heat", "last_alert"], ascending=False, ignore_index=True)


def story_timeline(alerts: pd.DataFrame, story_id: str) -> pd.DataFrame:
    """Editors and edits per alert window for one story (all its languages), oldest first."""
    sub = with_story_ids(alerts).query("story_id == @story_id")
    return (sub.groupby("window_start", as_index=True)[["unique_users", "event_count"]].max()
            .rename(columns={"unique_users": "editors", "event_count": "edits"}).sort_index())
