"""The comparison detector for the backtest: an English-only edit-count threshold.

Alert on a topic when it has at least N edits in a 15-minute window (sliding every 5 minutes, aligned
like the Spark job's windows). No editor counts, no baselines, no scores. N is chosen so that this
detector raises about as many alerts per day as WikiPulse, which makes the comparison fair.
"""
from __future__ import annotations

from datetime import date

import pandas as pd

WINDOW_MIN = 15
STEP_MIN = 5
_STEP = pd.Timedelta(minutes=STEP_MIN)
_SPAN = WINDOW_MIN // STEP_MIN


def window_counts(events: pd.DataFrame) -> pd.DataFrame:
    """Edit count of every (topic, window) that contains at least one edit.

    events: topic, ts (UTC). Windows start on 5-minute boundaries and are 15 minutes long.
    """
    bucket = (events["ts"].dt.floor(f"{STEP_MIN}min") - pd.Timestamp("1970-01-01", tz="UTC")) // _STEP
    per_bucket = events.assign(bucket=bucket.astype("int64")).groupby(["topic", "bucket"]).size().rename("n")
    per_bucket = per_bucket.reset_index()
    parts = [per_bucket.assign(ws=per_bucket["bucket"] - k) for k in range(_SPAN)]
    out = pd.concat(parts).groupby(["topic", "ws"], as_index=False)["n"].sum()
    out["window_start"] = pd.Timestamp("1970-01-01", tz="UTC") + out["ws"] * _STEP
    return out[["topic", "window_start", "n"]].sort_values(["topic", "window_start"], kind="stable").reset_index(drop=True)


def alerts_at(counts: pd.DataFrame, events: pd.DataFrame, n: int) -> pd.DataFrame:
    """Alert windows for threshold n, with first_edit and fire_time (the time of the n-th edit)."""
    hot = counts[counts["n"] >= n].reset_index(drop=True)
    # Compare as naive UTC datetime64: tz-aware columns turn into object arrays of Timestamps.
    by_topic = {t: g["ts"].dt.tz_convert(None).to_numpy() for t, g in events.groupby("topic", sort=False)}
    first, fire = [], []
    for row in hot.itertuples(index=False):
        ts = by_topic[row.topic]
        lo = row.window_start.tz_convert(None).to_datetime64()
        hi = (row.window_start + pd.Timedelta(minutes=WINDOW_MIN)).tz_convert(None).to_datetime64()
        inside = ts[(ts >= lo) & (ts < hi)]
        first.append(pd.Timestamp(inside[0], tz="UTC"))
        fire.append(pd.Timestamp(inside[n - 1], tz="UTC"))
    out = hot[["topic", "window_start"]].copy()
    out["window_end"] = out["window_start"] + pd.Timedelta(minutes=WINDOW_MIN)
    out["first_edit"], out["fire_time"] = pd.to_datetime(first, utc=True), pd.to_datetime(fire, utc=True)  # aware even when empty
    return out


def topic_days(counts: pd.DataFrame, n: int, days: list[date]) -> int:
    """How many (topic, day) pairs alert at threshold n, counting a topic once per day."""
    hot = counts[counts["n"] >= n]
    day = hot["window_start"].dt.date
    return int(hot[day.isin(days)].assign(day=day).drop_duplicates(["topic", "day"]).shape[0])


def pick_threshold(counts: pd.DataFrame, target: int, days: list[date], candidates: range = range(3, 61)) -> tuple[int, int]:
    """The N whose alert volume is closest to `target` topic-days (ties go to the larger N)."""
    best = min(candidates, key=lambda n: (abs(topic_days(counts, n, days) - target), -n))
    return best, topic_days(counts, best, days)


def bracket(counts: pd.DataFrame, target: int, days: list[date], candidates: range = range(3, 61)) -> list[tuple[int, int]]:
    """The two thresholds on either side of `target` topic-days: (N, volume) just above and just at or below it.

    Volume falls as N rises, in steps and sometimes plateaus, so these are the real neighbours.
    """
    volumes = {n: topic_days(counts, n, days) for n in candidates}
    above = max((n for n in candidates if volumes[n] > target), default=None)
    below = min((n for n in candidates if volumes[n] <= target), default=None)
    return sorted((n, volumes[n]) for n in (above, below) if n is not None)
