"""Data access and shaping for the dashboard. Pure pandas apart from `fetch_alerts`."""
from __future__ import annotations

from typing import Any
from urllib.parse import quote

import pandas as pd

TIME_COLS = ["window_start", "window_end", "first_seen"]


def wikipedia_url(lang: str, topic: str) -> str:
    return f"https://{lang}.wikipedia.org/wiki/{quote(topic.replace(' ', '_'))}"


def list_runs(coll: Any) -> list[str]:
    return sorted(coll.distinct("run_id"))


def fetch_alerts(coll: Any, run_id: str, limit: int = 5000) -> list[dict[str, Any]]:
    """Newest alert windows of one run (newest first)."""
    cur = coll.find({"run_id": run_id}, {"_id": 0}).sort("window_end", -1).limit(limit)
    return list(cur)


def to_frame(docs: list[dict[str, Any]]) -> pd.DataFrame:
    df = pd.DataFrame(docs)
    if df.empty:
        return df
    for c in TIME_COLS:
        df[c] = pd.to_datetime(df[c], utc=True)
    return df


def filter_frame(df: pd.DataFrame, langs: list[str] | None, min_score: float) -> pd.DataFrame:
    if df.empty:
        return df
    out = df[df["score"] >= min_score]
    if langs:
        out = out[out["lang"].isin(langs)]
    return out


def summarize_topics(df: pd.DataFrame) -> pd.DataFrame:
    """One row per (lang, topic): the newest alerts first, with peak numbers over its windows."""
    cols = ["lang", "topic", "country", "first_seen", "last_alert", "peak_score",
            "peak_events", "peak_users", "windows", "url"]
    if df.empty:
        return pd.DataFrame(columns=cols)
    g = df.groupby(["lang", "topic"], as_index=False).agg(
        country=("country", lambda s: next((x for x in s if x), None)),
        first_seen=("first_seen", "min"),
        last_alert=("window_end", "max"),
        peak_score=("score", "max"),
        peak_events=("event_count", "max"),
        peak_users=("unique_users", "max"),
        windows=("alert_id", "count"),
    )
    g["url"] = [wikipedia_url(lang, topic) for lang, topic in zip(g["lang"], g["topic"], strict=True)]
    return g.sort_values("last_alert", ascending=False, ignore_index=True)[cols]


def topic_series(df: pd.DataFrame, lang: str, topic: str) -> pd.DataFrame:
    """Activity per window for one topic, indexed by window start (for the chart)."""
    sub = df[(df["lang"] == lang) & (df["topic"] == topic)]
    return (
        sub.sort_values("window_start")
        .set_index("window_start")[["event_count", "unique_users"]]
        .rename(columns={"event_count": "edits", "unique_users": "distinct editors"})
    )
