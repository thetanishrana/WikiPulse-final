import json
import random
from datetime import UTC, datetime, timedelta

import pandas as pd
import pytest

from common.config import load_config
from common.reverts import drop_reverts
from eval.metrics import add_fire_times
from eval.sweep import ISO_FMT, Sweep, alerts_for, explode_windows, topic_volume
from streaming.detect import aggregate_windows, parse_events, score_alerts

CFG = load_config()
DET = CFG["detection"]
T0 = datetime(2026, 12, 2, 11, 50, tzinfo=UTC)


SUMMARIES = ["Added source", "fixed typo", "Updated figures", "Reverted edits by X (talk) to last version by Y",
             "Undid revision 5 by X", "rv vandalism", ""]


def _random_events(seed=7, n=1500, summaries=False):
    """Bursty synthetic edits: a few busy topics, many quiet ones, some bots, two languages."""
    rnd = random.Random(seed)
    rows = []
    for i in range(n):
        busy = rnd.random() < 0.6
        topic = f"Busy {rnd.randrange(4)}" if busy else f"Quiet {rnd.randrange(80)}"
        minute = rnd.gauss(30, 6) if busy else rnd.uniform(0, 90)
        rows.append({
            "event_id": f"e{i}",
            "source": "wikipedia",
            "lang": rnd.choice(["en", "en", "fr"]),
            "topic": topic,
            "event_time": (T0 + timedelta(seconds=int(max(0, minute) * 60))).strftime(ISO_FMT),
            "user": f"u{rnd.randrange(12)}",
            "is_bot": rnd.random() < 0.1,
            **({"text": rnd.choice(SUMMARIES)} if summaries else {}),
        })
    return rows


def _pandas_events(rows):
    df = pd.DataFrame(rows)
    df["ts"] = pd.to_datetime(df["event_time"], utc=True)
    return df


def _spark_alerts(spark, rows, cfg, baselines=None, ignore_reverts=False):
    events = parse_events(spark.createDataFrame([(json.dumps(r),) for r in rows], ["value"]), ignore_reverts=ignore_reverts)
    return score_alerts(aggregate_windows(events, cfg), baselines, cfg).toPandas()


def _as_set(df):
    return {(r.lang, r.topic, r.window_start, int(r.event_count), int(r.unique_users), round(float(r.score), 9))
            for r in df.itertuples(index=False)}


def _sweep_set(df):
    df = df.assign(window_start=df["window_start"].dt.strftime(ISO_FMT))
    return _as_set(df)


@pytest.mark.parametrize("window,users,score", [(15, 3, 4.0), (15, 2, 6.0), (30, 4, 5.0), (10, 3, 3.0)])
def test_sweep_matches_the_spark_job(spark, window, users, score):
    rows = _random_events()
    cfg = {**CFG, "detection": {**DET, "window_minutes": window, "min_unique_users": users, "min_score": score}}
    expected = _as_set(_spark_alerts(spark, rows, cfg))
    got = _sweep_set(alerts_for(_pandas_events(rows), cfg["detection"], None))
    assert expected  # the fixture must actually produce alerts
    assert got == expected


def test_sweep_matches_the_spark_job_with_baselines(spark):
    rows = _random_events(seed=3)
    b = pd.DataFrame([("wikipedia", "en", "Busy 0", 15, 4.0, 2.5), ("wikipedia", "fr", "Busy 1", 15, 1.0, 0.3)],
                     columns=["source", "lang", "topic", "window_minutes", "mean_count", "std_count"])
    expected = _as_set(_spark_alerts(spark, rows, CFG, spark.createDataFrame(b)))
    got = _sweep_set(alerts_for(_pandas_events(rows), DET, b[["source", "lang", "topic", "mean_count", "std_count"]]))
    assert got == expected


def test_one_sweep_serves_every_threshold():
    events = _pandas_events(_random_events())
    sweep = Sweep(events, DET, 15, None, floor_users=2, floor_score=3.0)
    for users, score in [(2, 3.0), (3, 4.0), (4, 6.0)]:
        det = {**DET, "min_unique_users": users, "min_score": score}
        assert _sweep_set(sweep.alerts(users, score)) == _sweep_set(alerts_for(events, det, None))


def test_fire_time_agrees_with_metrics():
    events = _pandas_events(_random_events())
    alerts = alerts_for(events, DET, None)
    en_alerts = alerts[alerts["lang"] == "en"].reset_index(drop=True)
    en = events[events["lang"] == "en"].sort_values(["topic", "ts", "user"], kind="stable").reset_index(drop=True)
    ref = add_fire_times(en_alerts.drop(columns=["first_edit", "fire_time"]), en, DET)
    assert list(en_alerts["fire_time"]) == list(ref["fire_time"])
    assert list(en_alerts["first_edit"]) == list(ref["first_edit"])


def test_windows_are_aligned_and_bots_do_not_count_as_editors():
    events = _pandas_events([
        {"event_id": "a", "source": "wikipedia", "lang": "en", "topic": "T", "event_time": "2026-12-02T12:07:00Z", "user": "x", "is_bot": False},
        {"event_id": "b", "source": "wikipedia", "lang": "en", "topic": "T", "event_time": "2026-12-02T12:08:00Z", "user": "x", "is_bot": False},
        {"event_id": "c", "source": "wikipedia", "lang": "en", "topic": "T", "event_time": "2026-12-02T12:09:00Z", "user": "y", "is_bot": True},
    ])
    rows = explode_windows(events, 15, 5)
    starts = sorted({t.strftime("%H:%M") for t in rows["window_start"]})
    assert starts == ["11:55", "12:00", "12:05"]  # every 15-minute window that contains 12:07-12:09
    last = rows.groupby("wid").tail(1)
    assert set(last["n"]) == {3} and set(last["u"]) == {1}


def test_topic_volume_counts_a_topic_once_per_day():
    a = pd.DataFrame({
        "lang": ["en", "en", "fr", "en"],
        "topic": ["A", "A", "A", "B"],
        "window_start": pd.to_datetime(["2026-12-01T01:00Z", "2026-12-01T02:00Z", "2026-12-01T01:00Z", "2026-12-02T01:00Z"]),
    })
    v = topic_volume(a, [datetime(2026, 12, 1).date(), datetime(2026, 12, 2).date()])
    assert v == {"alert_topics_per_day": 1.5, "per_lang": {"en": 1.0, "fr": 0.5}}


def test_sweep_matches_the_spark_job_when_reverts_are_ignored(spark):
    rows = _random_events(summaries=True)
    expected = _as_set(_spark_alerts(spark, rows, CFG, ignore_reverts=True))
    plain = _as_set(_spark_alerts(spark, rows, CFG))
    got = _sweep_set(alerts_for(drop_reverts(_pandas_events(rows)), DET, None))
    assert expected and expected != plain      # the option must change the result, or this test proves nothing
    assert got == expected                     # and the sweep must predict exactly what the detector does


def test_ignoring_reverts_never_creates_alerts():
    rows = _random_events(summaries=True)
    events = _pandas_events(rows)
    kept = _sweep_set(alerts_for(drop_reverts(events), DET, None))
    everything = _sweep_set(alerts_for(events, DET, None))
    assert {(k[0], k[1], k[2]) for k in kept} <= {(k[0], k[1], k[2]) for k in everything}

