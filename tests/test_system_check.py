import pandas as pd

from eval.system_check import compare

COLS = ["lang", "topic", "window_start", "event_count", "unique_users", "score"]


def _df(rows, ts=False):
    df = pd.DataFrame(rows, columns=COLS)
    if ts:
        df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
    return df


ROWS = [("en", "Quake", "2026-11-15T10:00:00Z", 6, 3, 5.5), ("fr", "Séisme", "2026-11-15T10:05:00Z", 7, 4, 6.5)]


def test_identical_alert_sets_are_equal_whatever_the_time_type():
    # The job's alerts have ISO text; the replay's have timestamps.
    r = compare(_df(ROWS), _df(ROWS, ts=True))
    assert r["identical"] and r["replay_windows"] == r["job_windows"] == 2 and r["only_in_replay_count"] == r["only_in_job_count"] == 0


def test_a_window_the_job_missed_or_invented_is_reported_with_its_values():
    missing = _df(ROWS[:1])
    extra = _df(ROWS + [("de", "Beben", "2026-11-15T11:00:00Z", 5, 3, 4.5)])
    r = compare(missing, _df(ROWS, ts=True))
    assert not r["identical"] and r["only_in_replay"] == [["fr", "Séisme", "2026-11-15T10:05:00Z", 7, 4, 6.5]] and r["only_in_job"] == []
    r = compare(extra, _df(ROWS, ts=True))
    assert not r["identical"] and r["only_in_job"][0][:3] == ["de", "Beben", "2026-11-15T11:00:00Z"]


def test_a_different_count_or_score_is_a_difference_even_for_the_same_window():
    changed = _df([("en", "Quake", "2026-11-15T10:00:00Z", 5, 3, 4.5), ROWS[1]])        # the job counted one edit fewer
    r = compare(changed, _df(ROWS, ts=True))
    assert not r["identical"] and r["only_in_replay_count"] == 1 and r["only_in_job_count"] == 1


def test_scores_that_differ_only_after_the_sixth_decimal_are_equal():
    a = _df([("en", "Quake", "2026-11-15T10:00:00Z", 6, 3, 5.5)])
    b = _df([("en", "Quake", "2026-11-15T10:00:00Z", 6, 3, 5.5000000001)], ts=False)
    assert compare(a, b)["identical"]
