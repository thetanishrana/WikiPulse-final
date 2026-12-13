import pandas as pd

from eval.backtest import alert_docs
from eval.metrics import render_markdown


def _alerts():
    df = pd.DataFrame({"lang": ["en", "en", "fr"], "topic": ["A", "B", "C"],
                       "window_start": ["2026-11-29T23:55:00Z", "2026-12-01T00:05:00Z", "2026-11-30T10:00:00Z"]})
    df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
    return df


def test_alert_windows_after_the_scored_period_are_left_out():
    docs = alert_docs(_alerts(), pd.Timestamp("2026-12-01", tz="UTC"))
    assert [d["topic"] for d in docs] == ["A", "C"]
    assert all(isinstance(d, dict) and "window_start" in d for d in docs)


def test_the_report_names_the_backtest_command_and_its_own_baseline_note():
    res = {"wikipulse": {"days": ["2026-11-15", "2026-11-16"], "alerts_per_day": 1.0, "recall_all": 0.1, "portal_articles": 10,
                         "recall_detectable": 0.2, "detectable_articles": 5, "delay_minutes_all": {"median": None, "p90": None, "n": 0},
                         "delay_minutes_portal_hits": {"median": None, "p90": None, "n": 0}, "portal_match_rate": 0.1},
           "baselines": [], "volume_matched_within_10_percent": False,
           "ceiling": {"articles": 10, "at_least_edits": {"1": 5}, "share_at_least_edits": {"1": 0.5}},
           "title_resolution": {"resolved": 10, "portal_titles": 10, "share_resolved": 1.0, "unresolved": []}}
    text = render_markdown(res, "backtest", "en", None, baseline_note="Backtest note.")
    assert "python -m eval.backtest" in text and "Backtest note." in text and "python -m eval.metrics" not in text
    assert "used the default baseline" not in text
