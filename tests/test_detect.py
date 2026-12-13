import json

from common.config import load_config
from streaming.detect import aggregate_windows, parse_events, score_alerts
from streaming.sinks import make_alert_docs

CFG = load_config()  # window 15/5, min_unique_users 3, min_score 4, default baseline 0.5/1.0


def _ev(i, topic, user, time, bot=False, lang="en", text=None):
    return json.dumps(
        {"event_id": f"e{i}", "source": "wikipedia", "event_time": time, "lang": lang,
         "topic": topic, "user": user, "is_bot": bot, "text": text}
    )


def _events_df(spark, rows, ignore_reverts=False):
    return parse_events(spark.createDataFrame([(r,) for r in rows], ["value"]), ignore_reverts=ignore_reverts)


def _alerts(spark, rows, baselines=None, ignore_reverts=False):
    windows = aggregate_windows(_events_df(spark, rows, ignore_reverts), CFG)
    return [r.asDict() for r in score_alerts(windows, baselines, CFG).collect()]


def test_spike_with_enough_users_alerts_in_every_overlapping_window(spark):
    # 5 edits by 4 distinct humans inside one 5-minute slot -> in 3 overlapping 15-min windows.
    rows = [_ev(i, "Quake", u, "2026-11-01T12:01:00Z") for i, u in enumerate("abcda")]
    rows.append(_ev(9, "Quake", "e", "2026-11-01T12:02:00Z"))
    alerts = _alerts(spark, rows)
    assert len(alerts) == 3
    a = min(alerts, key=lambda r: r["window_start"])
    assert (a["topic"], a["event_count"], a["unique_users"]) == ("Quake", 6, 5)
    assert a["window_start"].endswith("Z") and a["baseline_mean"] == 0.5
    assert a["score"] == 5.5  # (6 - 0.5) / max(1.0, 1.0)


def test_too_few_users_or_low_score_does_not_alert(spark):
    few_users = [_ev(i, "A", "x" if i % 2 else "y", "2026-11-01T12:01:00Z") for i in range(10)]
    low_score = [_ev(20 + i, "B", u, "2026-11-01T12:01:00Z") for i, u in enumerate("abc")]  # 3 events
    assert _alerts(spark, few_users + low_score) == []


def test_bots_count_as_events_but_not_as_users(spark):
    humans = [_ev(i, "C", u, "2026-11-01T12:01:00Z") for i, u in enumerate("ab")]
    bots = [_ev(10 + i, "C", f"bot{i}", "2026-11-01T12:01:00Z", bot=True) for i in range(6)]
    assert _alerts(spark, humans + bots) == []  # 8 events but only 2 human users


def test_topics_are_separate_per_language(spark):
    en = [_ev(i, "Same", u, "2026-11-01T12:01:00Z", lang="en") for i, u in enumerate("abcde")]
    fr = [_ev(10 + i, "Same", u, "2026-11-01T12:01:00Z", lang="fr") for i, u in enumerate("ab")]
    assert {a["lang"] for a in _alerts(spark, en + fr)} == {"en"}


def test_baseline_suppresses_alert_for_normally_busy_topic(spark):
    rows = [_ev(i, "Busy", u, "2026-11-01T12:01:00Z") for i, u in enumerate("abcdefghij")]
    assert len(_alerts(spark, rows)) == 3  # default baseline: a 10-event window is a spike
    baselines = spark.createDataFrame(
        [("wikipedia", "en", "Busy", 15, 9.0, 2.0)],
        ["source", "lang", "topic", "window_minutes", "mean_count", "std_count"],
    )
    assert _alerts(spark, rows, baselines) == []  # (10 - 9) / 2 = 0.5


def test_make_alert_docs_ids_types_and_first_seen():
    row = {"source": "wikipedia", "lang": "en", "topic": "Quake", "window_start": "2026-11-01T12:05:00Z",
           "window_end": "2026-11-01T12:20:00Z", "event_count": 6, "unique_users": 5,
           "baseline_mean": 0.5, "baseline_std": 1.0, "score": 5.5}
    earlier = dict(row, window_start="2026-11-01T12:00:00Z")
    docs = make_alert_docs([row, earlier], "live", {})
    assert docs[0]["alert_id"] == "wikipedia|en|Quake|2026-11-01T12:05:00Z"
    assert {d["first_seen"] for d in docs} == {"2026-11-01T12:00:00Z"}
    assert docs[0]["run_id"] == "live" and docs[0]["topic_id"] is None and docs[0]["country"] is None
    # Already stored earlier first_seen wins over this batch.
    kept = make_alert_docs([row], "live", {("wikipedia", "en", "Quake"): "2026-10-31T00:00:00Z"})
    assert kept[0]["first_seen"] == "2026-10-31T00:00:00Z"


# ------------------------------------------------------------- ignoring revert edits


def _edit_war(topic="Dispute"):
    """Five edits by 3 people in one slot, but two of the people only undo each other."""
    return [
        _ev(1, topic, "a", "2026-11-01T12:01:00Z", text="Added a paragraph"),
        _ev(2, topic, "b", "2026-11-01T12:01:10Z", text="Reverted edits by a (talk) to last version by c"),
        _ev(3, topic, "a", "2026-11-01T12:01:20Z", text="Added the paragraph again"),
        _ev(4, topic, "c", "2026-11-01T12:01:30Z", text="Undid revision 3 by a (talk)"),
        _ev(5, topic, "a", "2026-11-01T12:01:40Z", text="Added the paragraph a third time"),
    ]


def test_the_revert_setting_exists_and_is_a_plain_on_off_switch():
    # Whether it is on is an operating decision recorded in config.yaml (and its comment), not something to pin here.
    assert isinstance(CFG["detection"]["ignore_revert_edits"], bool)


def test_an_edit_war_alerts_today_but_not_when_reverts_are_ignored(spark):
    rows = _edit_war()
    assert {a["unique_users"] for a in _alerts(spark, rows)} == {3}        # a, b and c all count
    assert _alerts(spark, rows, ignore_reverts=True) == []                 # only "a" is left


def test_a_real_burst_still_alerts_and_only_the_reverts_stop_counting(spark):
    rows = [_ev(i, "Quake", u, "2026-11-01T12:01:00Z", text="Updated the casualty figures") for i, u in enumerate("abcde")]
    rows += [_ev(10, "Quake", "f", "2026-11-01T12:02:00Z", text="Reverted vandalism"),
             _ev(11, "Quake", "g", "2026-11-01T12:02:30Z", text="rv")]
    plain = {(a["window_start"], a["event_count"], a["unique_users"]) for a in _alerts(spark, rows)}
    ignored = {(a["window_start"], a["event_count"], a["unique_users"]) for a in _alerts(spark, rows, ignore_reverts=True)}
    assert plain and ignored
    assert max(c for _, c, _ in plain) == 7 and max(u for _, _, u in plain) == 7
    assert max(c for _, c, _ in ignored) == 5 and max(u for _, _, u in ignored) == 5


def test_missing_summaries_and_other_languages_are_never_treated_as_reverts(spark):
    rows = [_ev(i, "Page", u, "2026-11-01T12:01:00Z", text=None) for i, u in enumerate("abcde")]
    rows += [_ev(10 + i, "Seite", u, "2026-11-01T12:01:00Z", lang="de", text="Quelle ergänzt") for i, u in enumerate("abcde")]
    assert {a["topic"] for a in _alerts(spark, rows, ignore_reverts=True)} == {"Page", "Seite"}



def test_a_micro_batch_is_bounded_so_a_backlog_is_read_in_slices():
    from streaming.detect import kafka_read_options

    opts = kafka_read_options(CFG, "events.replay", "earliest")
    assert opts["subscribe"] == "events.replay" and opts["startingOffsets"] == "earliest"
    assert int(opts["maxOffsetsPerTrigger"]) == CFG["detection"]["max_offsets_per_trigger"] > 0
    unbounded = {**CFG, "detection": {**CFG["detection"], "max_offsets_per_trigger": 0}}
    assert "maxOffsetsPerTrigger" not in kafka_read_options(unbounded, None, "latest")
    assert kafka_read_options(unbounded, None, "latest")["subscribe"] == CFG["kafka"]["topics"]["events"]
