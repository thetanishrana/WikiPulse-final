import json
from pathlib import Path

from dashboard.data import filter_frame, summarize_topics, to_frame, topic_series, wikipedia_url

DOCS = json.loads((Path(__file__).parent / "fixtures" / "alerts.json").read_text(encoding="utf-8"))
FIXTURE_RUN = [d for d in DOCS if d["run_id"] == "fixture"]


def test_wikipedia_url_encodes_titles():
    assert wikipedia_url("en", "Example Earthquake") == "https://en.wikipedia.org/wiki/Example_Earthquake"
    assert wikipedia_url("fr", "Élection exemple") == "https://fr.wikipedia.org/wiki/%C3%89lection_exemple"


def test_summary_has_one_row_per_topic_with_peaks_newest_first():
    topics = summarize_topics(to_frame(FIXTURE_RUN))
    assert len(topics) == 3
    assert topics.iloc[0]["topic"] == "Élection exemple"  # latest window_end first
    quake = topics[topics["topic"] == "Example Earthquake"].iloc[0]
    assert (quake["peak_score"], quake["peak_events"], quake["peak_users"], quake["windows"]) == (20.5, 21, 9, 3)
    assert quake["country"] == "Japan" and str(quake["first_seen"]).startswith("2026-11-01 12:00")


def test_filters_by_language_and_score():
    df = to_frame(FIXTURE_RUN)
    assert set(filter_frame(df, ["en"], 0)["lang"]) == {"en"}
    assert set(filter_frame(df, None, 10)["topic"]) == {"Example Earthquake", "例の地震"}
    assert len(filter_frame(df, ["de"], 0)) == 0


def test_topic_series_is_ordered_by_window():
    s = topic_series(to_frame(FIXTURE_RUN), "en", "Example Earthquake")
    assert list(s["edits"]) == [8, 21, 17] and s.index.is_monotonic_increasing


def test_empty_input_is_handled():
    df = to_frame([])
    assert summarize_topics(df).empty and filter_frame(df, ["en"], 0).empty
