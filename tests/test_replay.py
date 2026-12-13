import json

from eval.replay import iter_events, parse_bound, replay
from ingest.archiver import write_batch


def _ev(i, time, lang="en", topic="T"):
    return {"event_id": f"e{i}", "source": "wikipedia", "event_time": time,
            "ingest_time": time, "lang": lang, "topic": topic, "topic_id": None, "user": "u",
            "is_bot": False, "action": "edit", "size_delta": 5, "text": None, "url": None}


class ListSink:
    def __init__(self):
        self.sent = []

    def send(self, topic, key, value):
        self.sent.append((topic, key, json.loads(value)))


def _archive(tmp_path):
    # Written out of order, across two days and two languages, with one duplicate row.
    events = [
        _ev(3, "2026-11-02T00:10:00Z"),
        _ev(1, "2026-11-01T23:50:00Z"),
        _ev(2, "2026-11-01T23:55:00Z", lang="fr"),
        _ev(4, "2026-11-02T00:05:00Z", lang="fr"),
    ]
    write_batch(events, tmp_path)
    write_batch([events[1]], tmp_path)  # duplicate in a second file
    return tmp_path


def test_events_come_out_in_time_order_without_duplicates(tmp_path):
    out = list(iter_events(_archive(tmp_path)))
    assert [e["event_id"] for e in out] == ["e1", "e2", "e4", "e3"]
    assert set(out[0]) == {"event_id", "source", "event_time", "ingest_time", "lang", "topic",
                           "topic_id", "user", "is_bot", "action", "size_delta", "text", "url"}
    assert out[1]["lang"] == "fr" and out[1]["source"] == "wikipedia"


def test_time_range_and_language_filters(tmp_path):
    arc = _archive(tmp_path)
    ids = lambda **kw: [e["event_id"] for e in iter_events(arc, **kw)]
    assert ids(start="2026-11-02") == ["e4", "e3"]
    assert ids(end="2026-11-02") == ["e1", "e2"]
    assert ids(start="2026-11-02T00:06:00", end="2026-11-02T00:10:00") == []  # end is exclusive
    assert ids(start="2026-11-02T00:06:00") == ["e3"]
    assert ids(langs=["fr"]) == ["e2", "e4"]


def test_replay_sends_keyed_json_to_the_given_topic(tmp_path):
    sink = ListSink()
    n = replay(iter_events(_archive(tmp_path)), sink, "events.replay")
    assert n == 4
    topic, key, value = sink.sent[0]
    assert (topic, key) == ("events.replay", "wikipedia|en|T") and value["event_id"] == "e1"


def test_speed_paces_by_event_time():
    clock = {"t": 100.0}
    slept = []

    def sleep(s):
        slept.append(s)
        clock["t"] += s

    events = [_ev(1, "2026-11-01T00:00:00Z"), _ev(2, "2026-11-01T00:10:00Z"),
              _ev(3, "2026-11-01T01:00:00Z")]
    replay(events, ListSink(), "t", speed=60, now=lambda: clock["t"], sleep=sleep)
    assert slept == [10.0, 50.0]  # 10 min and 50 min of event time at 60x
    slept.clear()
    replay(events, ListSink(), "t", speed=0, now=lambda: clock["t"], sleep=sleep)
    assert slept == []


def test_parse_bound_normalizes():
    assert parse_bound("2026-11-01") == "2026-11-01T00:00:00Z"
    assert parse_bound("2026-11-01T05:00:00+05:00") == "2026-11-01T00:00:00Z"


def test_shift_to_now_moves_by_whole_slides_and_ends_before_now():
    from datetime import UTC, datetime, timedelta

    from eval.replay import shift_to_now

    now = datetime(2026, 12, 8, 15, 7, 42, tzinfo=UTC)
    delta = shift_to_now("2026-12-01T18:00:00", now, 5)
    assert delta % timedelta(minutes=5) == timedelta(0)
    assert now - timedelta(minutes=5) < datetime(2026, 12, 1, 18, tzinfo=UTC) + delta <= now


def test_shift_times_keeps_order_and_other_fields():
    from datetime import timedelta

    from eval.replay import shift_times

    events = [_ev(1, "2026-12-01T17:00:05Z"), _ev(2, "2026-12-01T23:59:59Z")]
    out = list(shift_times(events, timedelta(days=6, minutes=55)))
    assert [e["event_time"] for e in out] == ["2026-12-07T17:55:05Z", "2026-12-08T00:54:59Z"]
    assert [e["ingest_time"] for e in out] == [e["ingest_time"] for e in events]
    assert all(a["event_id"] == b["event_id"] and a["topic"] == b["topic"] for a, b in zip(out, events, strict=True))


def test_shifted_replay_gives_the_same_alerts():
    from datetime import timedelta

    import pandas as pd

    from common.config import load_config
    from eval.replay import shift_times
    from eval.sweep import alerts_for

    det = load_config()["detection"]
    burst = [{**_ev(i, f"2026-12-01T17:0{i % 10}:{i:02d}Z", topic="Burst"), "user": f"u{i % 4}"} for i in range(12)]
    delta = timedelta(days=6, hours=21, minutes=35)

    def alerts(events, back=timedelta(0)):
        df = pd.DataFrame(events)
        df["ts"] = pd.to_datetime(df["event_time"], utc=True)
        return [(r.topic, r.event_count, r.unique_users, r.window_start - back) for r in alerts_for(df, det, None).itertuples()]

    before = alerts(burst)
    assert before and before == alerts(list(shift_times(burst, delta)), back=delta)


def test_pacing_starts_at_the_first_event_not_before_loading():
    # The events take 300 s to load (a cold start), then span 2 minutes of event time: at 60x the
    # replay must still take 2 seconds after the first event, not send everything at once.
    clock = {"t": 0.0}
    sent_at = []

    def sleep(s):
        clock["t"] += s

    def slow_events():
        clock["t"] += 300
        yield from [_ev(1, "2026-11-01T12:00:00Z"), _ev(2, "2026-11-01T12:01:00Z"), _ev(3, "2026-11-01T12:02:00Z")]

    class TimedSink(ListSink):
        def send(self, topic, key, value):
            sent_at.append(clock["t"])

    replay(slow_events(), TimedSink(), "t", speed=60, now=lambda: clock["t"], sleep=sleep)
    assert sent_at == [300.0, 301.0, 302.0]
