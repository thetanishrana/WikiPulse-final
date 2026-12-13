import json
from datetime import UTC, date, datetime

import pandas as pd
import pytest

from eval import baseline_detector as bd
from eval.metrics import (
    add_fire_times,
    ceiling,
    compare,
    consolidate,
    evaluate,
    precision_from_labels,
    read_labels,
    render_markdown,
    volume_by_language,
    wilson,
    windows_from_alerts,
)

DET = {"min_unique_users": 3, "min_score": 4.0, "min_std": 1.0}
D1, D2 = date(2026, 12, 1), date(2026, 12, 2)


def ts(day, hh, mm, ss=0):
    return datetime(2026, 12, day, hh, mm, ss, tzinfo=UTC)


def _events(rows):
    """rows: (topic, ts, user, is_bot)"""
    df = pd.DataFrame(rows, columns=["topic", "ts", "user", "is_bot"])
    df["ts"] = pd.to_datetime(df["ts"], utc=True)
    return df.sort_values(["topic", "ts", "user"], kind="stable").reset_index(drop=True)


def _gt(rows):
    df = pd.DataFrame(rows, columns=["date", "title", "text"])
    df["lang"], df["category"] = "en", "Sports"
    df["rubric"] = df["text"] == df["title"]
    return df


def _windows(rows):
    """rows: (topic, window_start); baseline 0.5 / 1.0 as the default baseline"""
    df = pd.DataFrame(rows, columns=["topic", "window_start"])
    df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
    df["window_end"] = df["window_start"] + pd.Timedelta(minutes=15)
    df["baseline_mean"], df["baseline_std"] = 0.5, 1.0
    return df


def _burst(topic, day, hh, mm, n, users=None):
    users = users or [f"u{i}" for i in range(n)]
    return [(topic, ts(day, hh, mm, i), users[i % len(users)], False) for i in range(n)]


# Dec 1: "Quake" (alerted the same day), "Vote" (alerted the next day), "Quiet" (never edited),
# "Edited" (edited but never alerted), "UK" (a redirect to "United Kingdom", alerted), plus a rubric row.
GT = _gt([
    (D1, "Quake", "An earthquake strikes"), (D1, "Vote", "A vote is held"), (D1, "Quiet", "Something quiet"),
    (D1, "Edited", "Something edited"), (D1, "UK", "The UK acts"), (D1, "Gaza war", "Gaza war"),
])
CANON = {"Quake": "Quake", "Vote": "Vote", "Quiet": "Quiet", "Edited": "Edited", "UK": "United Kingdom",
         "Gaza war": "Gaza war"}
EVENTS = _events(
    _burst("Quake", 1, 10, 0, 6) + _burst("Vote", 1, 23, 50, 1) + _burst("Edited", 1, 9, 0, 1)
    + _burst("United Kingdom", 1, 12, 0, 6) + _burst("Unrelated", 1, 8, 0, 5)
)
WINDOWS = _windows([
    ("Quake", ts(1, 10, 0)), ("Vote", ts(2, 0, 5)), ("United Kingdom", ts(1, 12, 0)), ("Unrelated", ts(1, 8, 0)),
])


def _run(windows=WINDOWS):
    w = add_fire_times(windows, EVENTS, DET)
    return evaluate(GT, CANON, w, EVENTS, [D1])


def test_recall_counts_same_day_and_next_day_alerts_and_resolves_redirects():
    r = _run()
    # 5 non-rubric articles: Quake (same day), Vote (next day), UK -> United Kingdom (redirect) are hits.
    assert (r["portal_articles"], r["recall_all"]) == (5, 0.6)
    assert r["per_day"][0]["recall_hits"] == 3


def test_ongoing_story_labels_are_excluded_from_recall():
    assert _run()["portal_articles"] == 5            # six rows, one is the "Gaza war" label


def test_detectable_recall_only_counts_articles_that_were_edited_that_day():
    r = _run()
    # Edited that day: Quake, Edited, United Kingdom, and Vote at 23:50 -> 4 detectable; "Quiet" is not.
    assert r["detectable_articles"] == 4
    assert r["recall_detectable"] == 0.75           # Quake, Vote, UK are detectable hits; Edited is a miss


def test_a_topic_that_is_not_on_the_portal_still_counts_in_volume_but_not_as_a_portal_match():
    r = _run()
    assert r["per_day"][0]["alert_topics"] == 3      # Quake, United Kingdom, Unrelated start windows on Dec 1
    assert r["portal_match_rate"] == pytest.approx(2 / 3, abs=1e-4)


def test_delay_is_first_edit_to_the_edit_that_fires():
    # Quake burst: 6 edits by 6 users, one per second from 10:00:00. Fires when users >= 3 and
    # (n - 0.5) / 1.0 >= 4, so at n = 5 (4.5 >= 4): the fifth edit at 10:00:04.
    w = add_fire_times(WINDOWS, EVENTS, DET)
    row = w[w["topic"] == "Quake"].iloc[0]
    assert (row["fire_time"] - row["first_edit"]).total_seconds() == 4
    assert _run()["delay_minutes_all"]["n"] == 3


def test_bots_never_make_a_window_fire():
    ev = _events([("Botty", ts(1, 10, 0, i), f"bot{i}", True) for i in range(10)])
    w = add_fire_times(_windows([("Botty", ts(1, 10, 0))]), ev, DET)
    assert pd.isna(w.iloc[0]["fire_time"])


def test_results_are_deterministic():
    a = json.dumps(_run(), sort_keys=True, default=str)
    b = json.dumps(_run(), sort_keys=True, default=str)
    assert a == b


def test_precision_from_labels_ignores_unsure_and_unrelated_topics():
    labels = pd.DataFrame({"lang": ["en"] * 5, "topic": ["A", "B", "C", "D", "Z"],
                           "label": ["real", "real", "not", "unsure", "real"]})
    p = precision_from_labels(labels, {("en", "A"), ("en", "B"), ("en", "C"), ("en", "D")})
    assert {k: p[k] for k in ("labeled", "real", "not", "unsure", "precision")} == {
        "labeled": 4, "real": 2, "not": 1, "unsure": 1, "precision": 0.6667}
    assert p["ci95"][0] < 0.6667 < p["ci95"][1]


def test_alert_documents_become_windows():
    docs = [{"lang": "en", "topic": "T", "window_start": "2026-12-01T10:00:00Z", "window_end": "2026-12-01T10:15:00Z",
             "baseline_mean": 0.5, "baseline_std": 1.0}, {"lang": "fr", "topic": "X", "window_start": "2026-12-01T10:00:00Z",
             "window_end": "2026-12-01T10:15:00Z", "baseline_mean": 0.5, "baseline_std": 1.0}]
    w = windows_from_alerts(docs, "en")
    assert list(w["topic"]) == ["T"] and w["window_start"].iloc[0] == pd.Timestamp("2026-12-01T10:00:00Z")


# ----------------------------------------------------------- baseline detector


def test_edit_count_windows_slide_by_five_minutes_over_fifteen():
    ev = _events([("T", ts(1, 10, 2), "a", False), ("T", ts(1, 10, 7), "b", False), ("T", ts(1, 10, 12), "c", False)])
    counts = bd.window_counts(ev)
    got = {c.window_start.strftime("%H:%M"): c.n for c in counts.itertuples()}
    assert got == {"09:50": 1, "09:55": 2, "10:00": 3, "10:05": 2, "10:10": 1}   # each edit sits in three windows


def test_baseline_alert_fires_on_the_nth_edit():
    ev = _events(_burst("T", 1, 10, 0, 6))
    alerts = bd.alerts_at(bd.window_counts(ev), ev, 4)
    first = alerts[alerts["window_start"] == pd.Timestamp(ts(1, 10, 0))].iloc[0]
    assert (first["fire_time"] - first["first_edit"]).total_seconds() == 3         # the 4th edit, 3 s after the 1st


def test_threshold_is_chosen_to_match_the_target_volume():
    ev = _events(_burst("A", 1, 10, 0, 9) + _burst("B", 1, 11, 0, 6) + _burst("C", 1, 12, 0, 4) + _burst("D", 1, 13, 0, 3))
    counts = bd.window_counts(ev)
    assert bd.topic_days(counts, 3, [D1]) == 4 and bd.topic_days(counts, 7, [D1]) == 1
    assert bd.pick_threshold(counts, 2, [D1]) == (6, 2)            # N = 4..6 all keep A and B; ties go to the largest N
    assert bd.pick_threshold(counts, 4, [D1]) == (3, 4)


def test_comparison_reports_volume_gap_and_resolution():
    res = compare(GT, CANON, WINDOWS, EVENTS, [D1], DET)
    assert 1 <= len(res["baselines"]) <= 2
    assert all(b["threshold_edits"] >= 3 for b in res["baselines"])
    assert res["title_resolution"]["share_resolved"] == 1.0
    assert isinstance(res["volume_matched_within_10_percent"], bool)
    text = render_markdown(res, "live", "en", None)
    assert "| Recall, all portal articles |" in text and "## Definitions" in text
    assert text == render_markdown(res, "live", "en", None)         # the report is deterministic too


def test_both_neighbouring_thresholds_are_shown_when_none_is_within_ten_percent():
    # 30 topics burst with 5 edits, 10 more with 8: thresholds <= 5 give 40, 6-8 give 10, so the target of 25
    # is missed by more than 10 percent either way and both neighbours must be reported.
    rows = []
    for i in range(30):
        rows += _burst(f"T{i}", 1, 10, 0, 5, users=["a", "b", "c", "d", "e"])
    for i in range(10):
        rows += _burst(f"B{i}", 1, 14, 0, 8, users=["a", "b", "c", "d", "e", "f", "g", "h"])
    events = _events(rows)
    wins = _windows([(f"T{i}", ts(1, 10, 0)) for i in range(25)])        # WikiPulse alerts on 25 topics
    res = compare(_gt([(D1, "T0", "x")]), {"T0": "T0"}, wins, events, [D1], DET)
    assert sorted(b["threshold_edits"] for b in res["baselines"]) == [5, 6]
    assert res["volume_matched_within_10_percent"] is False
    assert "No whole-number threshold" in render_markdown(res, "live", "en", None)


def test_an_article_renamed_after_the_alert_still_matches_by_its_old_title():
    # The portal title now redirects to "New Name", but the alert and the edits used "Old Name" that day.
    gt = _gt([(D1, "Old Name", "A bill passes")])
    ev = _events(_burst("Old Name", 1, 10, 0, 6))
    w = add_fire_times(_windows([("Old Name", ts(1, 10, 0))]), ev, DET)
    r = evaluate(gt, {"Old Name": "New Name"}, w, ev, [D1])
    assert (r["recall_all"], r["recall_detectable"], r["detectable_articles"]) == (1.0, 1.0, 1)


def test_a_title_that_is_only_known_under_its_new_name_matches_too():
    gt = _gt([(D1, "Old Name", "A bill passes")])
    ev = _events(_burst("New Name", 1, 10, 0, 6))
    w = add_fire_times(_windows([("New Name", ts(1, 10, 0))]), ev, DET)
    assert evaluate(gt, {"Old Name": "New Name"}, w, ev, [D1])["recall_all"] == 1.0


def test_ceiling_counts_articles_by_their_busiest_window_and_skips_labels():
    # Non-label portal rows: Quake (6 edits in one window), Vote (1), Quiet (0), Edited (1), UK -> "United Kingdom" (6).
    c = ceiling(GT, CANON, EVENTS, [D1])
    assert c["articles"] == 5
    assert c["at_least_edits"] == {"1": 4, "3": 2, "5": 2, "8": 0, "10": 0, "15": 0}
    assert c["share_at_least_edits"]["3"] == 0.4


def test_ceiling_and_detectable_count_edits_on_the_day_after_too():
    gt = _gt([(D1, "Late", "A thing happens")])
    ev = _events(_burst("Late", 2, 3, 0, 5))                       # the burst is on Dec 2, the day after the portal date
    assert ceiling(gt, {"Late": "Late"}, ev, [D1])["at_least_edits"]["5"] == 1
    w = add_fire_times(_windows([("Late", ts(2, 3, 0))]), ev, DET)
    r = evaluate(gt, {"Late": "Late"}, w, ev, [D1])
    assert (r["detectable_articles"], r["recall_all"]) == (1, 1.0)


def test_alert_volume_by_language_counts_a_topic_once_per_day():
    docs = [
        {"lang": "en", "topic": "A", "window_start": "2026-12-01T10:00:00Z"},
        {"lang": "en", "topic": "A", "window_start": "2026-12-01T10:05:00Z"},     # same topic, same day
        {"lang": "en", "topic": "B", "window_start": "2026-12-02T09:00:00Z"},
        {"lang": "fr", "topic": "C", "window_start": "2026-12-01T11:00:00Z"},
        {"lang": "fr", "topic": "D", "window_start": "2026-12-09T11:00:00Z"},     # outside the days
    ]
    assert volume_by_language(docs, [D1, D2]) == {"en": 1.0, "fr": 0.5}
    assert volume_by_language([], [D1]) == {}


# ------------------------------------------------------------------ labels


def _labels_csv(tmp_path, name, rows, bom=True):
    path = tmp_path / name
    body = "topic,lang,url,first_window,score,label,notes\n" + "".join(f"{t},{lang},u,w,5,{lab},\n" for t, lang, lab in rows)
    path.write_text(body, encoding="utf-8-sig" if bom else "utf-8")
    return path


def test_labeling_tool_files_are_read_as_they_are(tmp_path):
    rows = [("A", "en", "real"), ("B", "en", "not_event"), ("C", "fr", "Not Event"), ("D", "en", "UNSURE"), ("E", "en", "")]
    for bom in (True, False):
        df = read_labels(_labels_csv(tmp_path, f"l{bom}.csv", rows, bom=bom))
        assert list(df.columns) == ["lang", "topic", "label"]                     # no BOM in the first column name
        assert dict(zip(df["topic"], df["label"], strict=True)) == {"A": "real", "B": "not", "C": "not", "D": "unsure"}   # E not labeled yet


def test_unknown_labels_and_missing_columns_are_reported(tmp_path):
    with pytest.raises(ValueError, match="unknown label"):
        read_labels(_labels_csv(tmp_path, "bad.csv", [("A", "en", "maybe")]))
    (tmp_path / "nocol.csv").write_text("topic,label\nA,real\n", encoding="utf-8")
    with pytest.raises(ValueError, match="missing column"):
        read_labels(tmp_path / "nocol.csv")


def test_two_labelers_are_combined_with_agree_else_unsure(tmp_path):
    a = read_labels(_labels_csv(tmp_path, "a.csv", [("A", "en", "real"), ("B", "en", "real"), ("C", "en", "not_event")]))
    b = read_labels(_labels_csv(tmp_path, "b.csv", [("A", "en", "real"), ("B", "en", "not_event"), ("C", "en", "not_event")]))
    assert dict(zip(consolidate(a, b)["topic"], consolidate(a, b)["label"], strict=True)) == {"A": "real", "B": "unsure", "C": "not"}
    with pytest.raises(ValueError, match="same labeled topics"):
        consolidate(a, b.iloc[:2])


def test_the_wilson_interval_matches_known_values_and_handles_no_data():
    lo, hi = wilson(62, 100)
    assert (round(lo, 3), round(hi, 3)) == (0.522, 0.709)
    assert wilson(0, 0) == (0.0, 0.0) and wilson(5, 5)[1] == pytest.approx(1.0)


def test_precision_appears_in_the_report_with_its_interval(tmp_path):
    labels = read_labels(_labels_csv(tmp_path, "l.csv", [("A", "en", "real"), ("B", "en", "real"), ("C", "en", "not_event")]))
    p = precision_from_labels(labels, {("en", "A"), ("en", "B"), ("en", "C")})
    res = compare(GT, CANON, WINDOWS, EVENTS, [D1], DET)
    text = render_markdown(res, "live", "en", p)
    assert "Precision from labels | 66.7% (2 real, 1 not an event, 0 unsure of 3 labeled, 95% CI" in text


def test_ignoring_reverts_replays_fire_time_without_them_but_still_counts_every_edit_elsewhere():
    # "Quake": 3 revert edits then 3 ordinary edits, one per second. With reverts counted the window fires at the
    # fifth edit (10:00:04); the detector with reverts ignored sees only the 3 ordinary edits and the window never fires.
    summaries = ["Undid revision 1", "Reverted edits by x", "rv vandalism", "Added a source", "Fixed a date", "Added a photo"]
    ev = _events([("Quake", ts(1, 10, 0, i), f"u{i}", False) for i in range(6)])
    ev["lang"] = "en"
    ev["text"] = ev["user"].map(lambda u: summaries[int(u[1:])])
    wins = _windows([("Quake", ts(1, 10, 0))])
    gt = _gt([(D1, "Quake", "An earthquake strikes")])
    counted = compare(gt, {"Quake": "Quake"}, wins, ev, [D1], DET)
    ignored = compare(gt, {"Quake": "Quake"}, wins, ev, [D1], DET, ignore_reverts=True)
    assert counted["wikipulse"]["delay_minutes_all"]["n"] == 1 and counted["ignore_reverts"] is False
    assert ignored["wikipulse"]["delay_minutes_all"]["n"] == 0 and ignored["ignore_reverts"] is True
    assert ignored["wikipulse"]["detectable_articles"] == counted["wikipulse"]["detectable_articles"] == 1   # still sees every edit
    assert "were not counted by the detector" in render_markdown(ignored, "live", "en", None)
    assert "were not counted by the detector" not in render_markdown(counted, "live", "en", None)


def test_the_report_still_renders_when_there_were_no_wikipulse_alerts():
    none = pd.DataFrame({"topic": pd.Series([], dtype=object), "window_start": pd.to_datetime([], utc=True),
                         "window_end": pd.to_datetime([], utc=True), "baseline_mean": pd.Series([], dtype=float),
                         "baseline_std": pd.Series([], dtype=float)})
    res = compare(_gt([(D1, "Quake", "x")]), {"Quake": "Quake"}, none, EVENTS, [D1], DET)
    assert "Edit-count baseline" in render_markdown(res, "live", "en", None)


def test_delay_comes_from_the_topics_first_window_only():
    # "Quake" alerts in two windows on Dec 1. The first window could not be replayed from the archive (no fire time),
    # the second could. The delay of the topic's first window of the day is unknown, so it must not borrow the second's.
    wins = _windows([("Quake", ts(1, 10, 0)), ("Quake", ts(1, 10, 5))])
    wins["first_edit"] = pd.to_datetime([pd.NaT, ts(1, 10, 5)], utc=True)
    wins["fire_time"] = pd.to_datetime([pd.NaT, ts(1, 10, 7)], utc=True)
    r = evaluate(GT, CANON, wins, EVENTS, [D1])
    assert r["delay_minutes_all"]["n"] == 0
    wins["first_edit"] = pd.to_datetime([ts(1, 10, 0), ts(1, 10, 5)], utc=True)
    wins["fire_time"] = pd.to_datetime([ts(1, 10, 4), ts(1, 10, 9)], utc=True)
    assert evaluate(GT, CANON, wins, EVENTS, [D1])["delay_minutes_all"]["median"] == 4.0   # the first window's 4 minutes
