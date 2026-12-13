import json
from pathlib import Path

from common.config import load_config
from common.schema import hash_user
from ingest.wikipedia import to_text_event

FIXTURE = Path(__file__).parent / "fixtures" / "recentchange.jsonl"
INGEST = "2026-11-01T12:00:30Z"


def _events():
    cfg = load_config()
    raws = [json.loads(line) for line in FIXTURE.read_text().splitlines()]
    return [to_text_event(r, salt="s", ingest_time=INGEST, cfg=cfg) for r in raws]


def test_filters_keep_only_article_edits_and_new_in_configured_languages():
    kept = [e for e in _events() if e is not None]
    assert [e.event_id for e in kept] == ["aaaaaaaa-0001", "aaaaaaaa-0002", "aaaaaaaa-0003"]


def test_edit_mapping():
    e = _events()[0]
    assert (e.source, e.lang, e.topic, e.action) == ("wikipedia", "en", "2026 Example Earthquake", "edit")
    assert e.size_delta == 600
    assert e.event_time.endswith("Z") and e.user == hash_user("Alice", "s") and e.user != "Alice"
    assert e.kafka_key() == "wikipedia|en|2026 Example Earthquake"


def test_new_page_and_bot_flag():
    new, bot = _events()[1], _events()[2]
    assert new.action == "new" and new.size_delta == 1200 and new.lang == "fr"
    assert bot.is_bot is True


# ---- collector logic (no network, no Kafka)

from ingest.wikipedia import handle_message, parse_sse


class ListSink:
    def __init__(self):
        self.sent = []

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))


def test_parse_sse_ids_comments_and_multiline_data():
    lines = [":ok", "", "event: message", 'id: [{"offset":1}]', "data: {\"a\":", "data: 1}", "",
             "data: second", ""]
    assert list(parse_sse(lines)) == [('[{"offset":1}]', '{"a":\n1}'), ('[{"offset":1}]', "second")]


def test_handle_message_routes_kept_events_and_skips_the_rest():
    cfg = load_config()
    sink = ListSink()
    results = [
        handle_message(line, sink=sink, salt="s", cfg=cfg)
        for line in FIXTURE.read_text().splitlines()
    ] + [handle_message("{not json", sink=sink, salt="s", cfg=cfg)]
    assert results == [True, True, True, False, False, False, False]
    topics = [t for t, _, _ in sink.sent]
    assert topics == ["raw.wikipedia", "events.text"] * 3
    _, key, value = sink.sent[1]
    assert key == "wikipedia|en|2026 Example Earthquake"
    assert json.loads(value)["user"] != "Alice"


# ---- the reconnect loop (fake HTTP, no network, no Kafka)

import logging

import pytest
import requests

from ingest import wikipedia as wiki


class FakeStream:
    """A streaming HTTP response: yields SSE lines, then optionally raises."""

    def __init__(self, lines, then=None):
        self.lines, self.then = lines, then

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def raise_for_status(self):
        pass

    def iter_lines(self, decode_unicode=True):
        yield from self.lines
        if self.then:
            raise self.then


def _sse(event_id, raw_line):
    return [f"id: {event_id}", f"data: {raw_line}", ""]


def test_run_resumes_from_last_event_id_and_logs_routine_drops_quietly(tmp_path, monkeypatch, caplog):
    cfg = load_config()
    cfg["collector"] = dict(cfg["collector"], state_file=str(tmp_path / "state.txt"))
    raws = FIXTURE.read_text().splitlines()
    seen_headers = []
    script = iter([
        requests.ConnectionError("Max retries exceeded"),                        # cannot connect at all
        FakeStream(_sse("id-1", raws[0]), then=requests.exceptions.ChunkedEncodingError("Response ended prematurely")),
        FakeStream(_sse("id-2", raws[1]), then=KeyboardInterrupt()),             # ends the loop
    ])

    def fake_get(url, headers, stream, timeout):
        seen_headers.append(dict(headers))
        step = next(script)
        if isinstance(step, Exception):
            raise step
        return step

    monkeypatch.setattr(wiki.requests, "get", fake_get)
    monkeypatch.setattr(wiki.time, "sleep", lambda s: None)
    sink = ListSink()
    caplog.set_level(logging.INFO, logger="ingest.wikipedia")
    with pytest.raises(KeyboardInterrupt):
        wiki.run(cfg, sink, salt="s", user_agent="WikiPulse-test/0.0")

    assert "Last-Event-ID" not in seen_headers[0] and "Last-Event-ID" not in seen_headers[1]
    assert seen_headers[2]["Last-Event-ID"] == "id-1"                  # resumed after the drop
    assert (tmp_path / "state.txt").read_text() == "id-2"              # saved on the way out
    sent_ids = [json.loads(value)["event_id"] for topic, _, value in sink.sent if topic == "events.text"]
    assert sent_ids == ["aaaaaaaa-0001", "aaaaaaaa-0002"]
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "cannot read the stream" in warnings[0]   # only the real failure
    assert any("stream dropped" in r.getMessage() and r.levelno == logging.INFO for r in caplog.records)
