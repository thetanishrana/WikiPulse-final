import pandas as pd
import pytest

from eval.filter_vs_labels import by_group, kept_by_filter, precision_row

SAMPLE = pd.DataFrame({
    "lang": ["en", "en", "en", "es"],
    "topic": ["Quake", "Edit war", "Vote", "Terremoto"],
    "first_window": ["2026-12-01T10:00:00Z", "2026-12-01T11:00:00Z", "2026-12-02T09:00:00Z", "2026-12-01T10:05:00Z"],
})


def _alerts(rows):
    df = pd.DataFrame(rows, columns=["lang", "topic", "window_start"])
    df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
    return df


def test_a_topic_is_kept_only_if_the_same_first_window_still_alerts():
    # "Edit war" no longer alerts; "Vote" alerts, but in a later window than the sampled one, so it is not kept.
    filtered = _alerts([("en", "Quake", "2026-12-01T10:00:00Z"), ("en", "Vote", "2026-12-02T09:05:00Z"),
                        ("es", "Terremoto", "2026-12-01T10:05:00Z")])
    assert kept_by_filter(SAMPLE, filtered).tolist() == [True, False, False, True]


def test_nothing_is_kept_when_the_filtered_replay_has_no_alerts():
    empty = _alerts([])
    assert kept_by_filter(SAMPLE, empty).tolist() == [False] * 4


def test_precision_counts_real_over_real_plus_not_event_and_leaves_unsure_out():
    r = precision_row(pd.Series(["real", "real", "not", "unsure"]))
    assert (r["real"], r["not_event"], r["unsure"], r["judged"], r["topics"]) == (2, 1, 1, 3, 4)
    assert r["precision"] == pytest.approx(0.6667, abs=1e-4) and r["ci95"][0] < 0.6667 < r["ci95"][1]


def test_a_group_with_nothing_judged_has_no_precision():
    r = precision_row(pd.Series(["unsure"]))
    assert r["precision"] is None and r["ci95"] is None and r["judged"] == 0


def test_precision_is_split_into_all_kept_and_dropped():
    labels = pd.DataFrame({"lang": ["en", "en", "en", "es"], "topic": ["Quake", "Edit war", "Vote", "Terremoto"],
                           "label": ["real", "not", "not", "real"]})
    kept = pd.Series([True, False, False, True])
    g = by_group(labels, SAMPLE, kept)
    assert (g["all"]["real"], g["all"]["not_event"]) == (2, 2)
    assert (g["kept"]["real"], g["kept"]["not_event"], g["kept"]["precision"]) == (2, 0, 1.0)
    assert (g["dropped"]["real"], g["dropped"]["not_event"], g["dropped"]["precision"]) == (0, 2, 0.0)
