import json
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from dashboard.data import to_frame
from dashboard.stories import build_stories, heat, is_routine, story_timeline

DOCS = json.loads((Path(__file__).parent / "fixtures" / "alerts.json").read_text(encoding="utf-8"))
FIXTURE_RUN = to_frame([d for d in DOCS if d["run_id"] == "fixture"])
NOW = datetime(2026, 11, 1, 12, 30, tzinfo=UTC)          # 5 minutes after the earthquake's newest window ends


def test_alerts_about_the_same_wikidata_item_become_one_story_across_languages():
    stories = build_stories(FIXTURE_RUN, NOW)
    assert len(stories) == 2                                 # the earthquake (en + ja) and the French election
    quake = stories.iloc[0]
    assert quake["title"] == "Example Earthquake" and quake["languages"] == ["en", "ja"]
    assert quake["titles"] == {"en": "Example Earthquake", "ja": "例の地震"}
    assert (quake["peak_editors"], quake["peak_edits"], quake["windows"]) == (9, 21, 4)
    assert quake["country"] == "Japan" and quake["urls"]["en"].endswith("/wiki/Example_Earthquake")
    assert quake["normal_edits"] == 0.5                      # the baseline of its busiest window


def test_stories_without_a_wikidata_item_stay_separate_per_article():
    vote = build_stories(FIXTURE_RUN, NOW).iloc[1]
    assert vote["title"] == "Élection exemple" and vote["languages"] == ["fr"] and vote["topic_id"] is None


def test_heat_rewards_editors_and_languages_and_fades_with_silence():
    assert heat(10, 1, 0) == 10.0
    assert heat(10, 3, 0) == 20.0                            # +50% per extra language
    assert heat(10, 1, 6) == 5.0                             # halves every six hours
    assert heat(10, 1, -3) == 10.0                           # a clock a little behind never boosts
    stories = build_stories(FIXTURE_RUN, NOW)
    assert list(stories["heat"]) == sorted(stories["heat"], reverse=True)


def test_routine_pages_are_flagged_by_their_titles():
    for title in ["The Voice of Germany season 16", "2026 Big 12 Championship Game", "List of rivers of Peru",
                  "2026–27 Premier League", "Bigg Boss (Hindi TV series) season 20", "Deaths in 2026", "2026 in film"]:
        assert is_routine(title), title
    for title in ["Nidal Hasan", "Friedrich Merz", "2026 Strait of Hormuz crisis", "Fortinet", "Example Earthquake"]:
        assert not is_routine(title), title


def test_timeline_merges_the_languages_of_a_story_and_is_ordered():
    quake = build_stories(FIXTURE_RUN, NOW).iloc[0]
    tl = story_timeline(FIXTURE_RUN, quake["story_id"])
    assert list(tl.columns) == ["editors", "edits"] and tl.index.is_monotonic_increasing
    assert tl["edits"].max() == 21 and len(tl) == 3          # the ja window and the en window share a start


def test_no_alerts_means_no_stories():
    assert build_stories(pd.DataFrame(), NOW).empty


def _alert(topic, topic_id, start, lang="en", users=5):
    return {"alert_id": f"{lang}|{topic}|{start}", "run_id": "live", "source": "wikipedia", "lang": lang, "topic": topic,
            "topic_id": topic_id, "window_start": start, "window_end": start.replace(":00:00", ":15:00"),
            "event_count": 8, "unique_users": users, "baseline_mean": 0.5, "baseline_std": 1.0, "score": 7.5,
            "first_seen": start, "country": None}


def test_an_article_whose_windows_are_only_partly_enriched_is_still_one_story():
    # Wikidata was unreachable for the later windows, so they have no item; they must not form a second story.
    docs = [_alert("Some Event", "Q42", "2026-11-01T10:00:00Z", users=8),
            _alert("Some Event", "Q42", "2026-11-01T11:00:00Z", users=6),
            _alert("Some Event", None, "2026-11-01T12:00:00Z", users=7)]
    stories = build_stories(to_frame(docs), NOW)
    assert len(stories) == 1
    story = stories.iloc[0]
    assert (story["story_id"], story["windows"], story["peak_editors"], story["topic_id"]) == ("Q42", 3, 8, "Q42")
    assert len(story_timeline(to_frame(docs), "Q42")) == 3            # the timeline includes the unenriched window


def test_an_article_with_no_wikidata_item_anywhere_keeps_its_own_story():
    docs = [_alert("Brand New Page", None, "2026-11-01T10:00:00Z"), _alert("Other Page", "Q7", "2026-11-01T10:00:00Z")]
    stories = build_stories(to_frame(docs), NOW)
    assert sorted(stories["story_id"]) == ["Q7", "en|Brand New Page"]


def test_the_same_title_in_two_languages_is_not_merged_without_an_item():
    docs = [_alert("Paris", None, "2026-11-01T10:00:00Z", lang="en"), _alert("Paris", None, "2026-11-01T10:00:00Z", lang="fr")]
    assert len(build_stories(to_frame(docs), NOW)) == 2
