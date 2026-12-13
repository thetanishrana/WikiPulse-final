import json
import math

from batch.baselines import compute_baselines
from common.config import load_config

CFG = load_config()  # window 15 min, min_events 5


def _events(spark, rows):
    return spark.createDataFrame(
        [("wikipedia", "en", t, ts, u, bot) for t, ts, u, bot in rows],
        ["source", "lang", "topic", "event_time", "user", "is_bot"],
    )


def _by_topic(df):
    return {r["topic"]: r.asDict() for r in df.collect()}


def test_mean_and_std_count_silent_buckets_as_zero(spark):
    # 4 buckets of 15 min (00:00-01:00). Topic A: 3 events in bucket 0 and 3 in bucket 3.
    rows = [("A", "2026-11-01T00:01:00Z", f"u{i}", False) for i in range(3)]
    rows += [("A", "2026-11-01T00:46:00Z", f"u{i}", False) for i in range(3)]
    rows += [("Anchor", "2026-11-01T00:00:00Z", "z", False), ("Anchor", "2026-11-01T00:59:00Z", "z", False)]
    b = _by_topic(compute_baselines(_events(spark, rows), CFG, computed_at="t0"))
    a = b["A"]
    assert a["window_minutes"] == 15 and a["computed_at"] == "t0"
    assert a["mean_count"] == 1.5                      # (3 + 0 + 0 + 3) / 4
    assert math.isclose(a["std_count"], 1.5)           # sqrt((9 + 9) / 4 - 1.5^2) = 1.5
    assert a["mean_users"] == 1.5 and a["days_observed"] == 4 * 15 / 1440


def test_bots_count_as_events_but_not_users(spark):
    rows = [("B", "2026-11-01T00:00:00Z", f"bot{i}", True) for i in range(6)]
    b = _by_topic(compute_baselines(_events(spark, rows), CFG))["B"]
    assert b["mean_count"] == 6.0 and b["mean_users"] == 0.0 and b["std_count"] == 0.0


def test_rare_topics_are_left_out(spark):
    rows = [("Rare", "2026-11-01T00:00:00Z", "u", False)] * 2 + [
        ("Common", "2026-11-01T00:00:00Z", f"u{i}", False) for i in range(5)
    ]
    assert set(_by_topic(compute_baselines(_events(spark, rows), CFG))) == {"Common"}


def test_output_columns_match_the_contract(spark):
    rows = [("A", "2026-11-01T00:00:00Z", f"u{i}", False) for i in range(5)]
    cols = compute_baselines(_events(spark, rows), CFG).columns
    assert cols == ["source", "lang", "topic", "window_minutes", "mean_count", "std_count",
                    "mean_users", "days_observed", "computed_at"]
    assert json.dumps(cols)  # plain strings


def _events_with_text(spark, rows):
    return spark.createDataFrame(
        [("wikipedia", "en", t, ts, u, bot, text) for t, ts, u, bot, text in rows],
        ["source", "lang", "topic", "event_time", "user", "is_bot", "text"],
    )


def _cfg(ignore):
    return {**CFG, "detection": {**CFG["detection"], "ignore_revert_edits": ignore}}


def test_revert_edits_are_not_counted_when_the_detector_ignores_them(spark):
    # "War": 5 ordinary edits and 3 reverts in one bucket. "Cleanup": 6 reverts only. Anchors fix the period at 4 buckets.
    rows = [("War", "2026-11-01T00:01:00Z", f"u{i}", False, "Added a source") for i in range(5)]
    rows += [("War", "2026-11-01T00:02:00Z", f"v{i}", False, "Undid revision 12 by x") for i in range(3)]
    rows += [("Cleanup", "2026-11-01T00:03:00Z", f"w{i}", False, "Reverted edits by y") for i in range(6)]
    rows += [("Anchor", "2026-11-01T00:00:00Z", "z", False, "x"), ("Anchor", "2026-11-01T00:59:00Z", "z", False, "x")]
    on = _by_topic(compute_baselines(_events_with_text(spark, rows), _cfg(True)))
    off = _by_topic(compute_baselines(_events_with_text(spark, rows), _cfg(False)))
    assert on["War"]["mean_count"] == 5 / 4 and "Cleanup" not in on          # 5 counted, over the same 4 buckets
    assert off["War"]["mean_count"] == 8 / 4 and off["Cleanup"]["mean_count"] == 6 / 4


def test_without_a_text_column_nothing_is_dropped(spark):
    rows = [("A", "2026-11-01T00:00:00Z", f"u{i}", False) for i in range(5)]
    assert "A" in _by_topic(compute_baselines(_events(spark, rows), _cfg(True)))
