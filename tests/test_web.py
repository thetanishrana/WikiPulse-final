import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from web.app import create_app

DOCS = json.loads((Path(__file__).parent / "fixtures" / "alerts.json").read_text(encoding="utf-8"))
NOW = datetime(2026, 11, 1, 12, 30, tzinfo=UTC)   # five minutes after the newest earthquake window ends


class Source:
    """An in-memory stand-in for MongoDB that records how often it is asked."""

    def __init__(self):
        self.calls = []

    def __call__(self, run_id, since):
        self.calls.append((run_id, since))
        since_iso = since.strftime("%Y-%m-%dT%H:%M:%SZ")
        return [d for d in DOCS if d["run_id"] == run_id and d["window_end"] >= since_iso]


def _client(now=NOW, clock=None, source=None, **kw):
    src = source or Source()
    app = create_app(src, languages=["en", "es", "de", "fr"], default_run="fixture",
                     now=lambda: now, clock=clock or (lambda: 0.0), **kw)
    return TestClient(app), src


def test_stories_are_grouped_across_languages_and_shaped_for_the_page():
    body = _client()[0].get("/api/stories?hours=24").json()
    assert (body["run"], body["live"], body["hours"], body["languages"]) == ("fixture", True, 24, ["en", "es", "de", "fr"])
    assert body["generated"] == "2026-11-01T12:30:00Z" and body["alertWindows"] == 5
    first, second = body["stories"]
    assert first["title"] == "Example Earthquake" and first["languages"] == ["en", "ja"]
    assert (first["editors"], first["edits"], first["windows"], first["country"]) == (9, 21, 4, "Japan")
    assert first["urls"]["en"] == "https://en.wikipedia.org/wiki/Example_Earthquake" and first["wikidata"] == "Q1"
    assert [p["t"] for p in first["timeline"]] == sorted(p["t"] for p in first["timeline"])
    assert first["lastAlert"] == "2026-11-01T12:25:00Z" and first["firstSeen"] == "2026-11-01T12:00:00Z"
    assert second["title"] == "Élection exemple" and second["wikidata"] is None
    assert body["lastAlert"] == "2026-11-01T14:45:00Z"        # newest window of any story


def test_the_time_window_limits_what_is_returned():
    day_later = datetime(2026, 11, 2, 12, 30, tzinfo=UTC)
    body = _client(now=day_later)[0].get("/api/stories?hours=1").json()
    assert body["stories"] == [] and body["alertWindows"] == 0 and body["lastAlert"] is None


def test_a_different_run_is_shown_as_not_live():
    body = _client()[0].get("/api/stories?run=other-run&hours=48").json()
    assert body["live"] is False and body["run"] == "other-run"
    assert [s["title"] for s in body["stories"]] == ["Example Earthquake"] and body["alertWindows"] == 1   # only that run's alert


def test_an_unknown_run_is_empty_not_an_error():
    body = _client()[0].get("/api/stories?run=does-not-exist").json()
    assert body["live"] is False and body["stories"] == [] and body["lastAlert"] is None


@pytest.mark.parametrize("query", ["hours=0", "hours=169", "hours=abc", "limit=0", "limit=500", "run=a%20b", "run=..%2Fx", "run="])
def test_bad_parameters_are_rejected(query):
    assert _client()[0].get(f"/api/stories?{query}").status_code == 422


def test_results_are_cached_for_a_few_seconds_then_recomputed():
    t = {"now": 100.0}
    client, src = _client(clock=lambda: t["now"], cache_seconds=5.0)
    client.get("/api/stories"); client.get("/api/stories")         
    assert len(src.calls) == 1
    t["now"] += 6
    client.get("/api/stories")
    assert len(src.calls) == 2
    client.get("/api/stories?hours=6")                                 # a different window is a different entry
    assert len(src.calls) == 3


def test_a_different_limit_is_a_different_cache_entry():
    client = _client(clock=lambda: 100.0, cache_seconds=5.0)[0]
    assert len(client.get("/api/stories?limit=1").json()["stories"]) == 1
    assert len(client.get("/api/stories?limit=100").json()["stories"]) == 2     # not the cached one-story answer


def test_the_page_is_told_how_long_a_silence_means_trouble():
    body = _client(stale_minutes=30.0)[0].get("/api/stories").json()
    assert body["staleMinutes"] == 30.0 and _client()[0].get("/api/stories").json()["staleMinutes"] == 45.0


def test_the_page_and_assets_are_served_with_security_headers():
    client = _client()[0]
    for path, kind in [("/", "text/html"), ("/static/app.js", "javascript"), ("/static/app.css", "text/css")]:
        r = client.get(path)
        assert r.status_code == 200 and kind in r.headers["content-type"], path
        assert "default-src 'self'" in r.headers["content-security-policy"]
        assert r.headers["x-content-type-options"] == "nosniff" and r.headers["x-frame-options"] == "DENY"
    assert "frame-ancestors 'none'" in client.get("/api/stories").headers["content-security-policy"]


def test_api_docs_are_not_exposed_and_health_is_ok():
    client = _client()[0]
    assert client.get("/healthz").json() == {"ok": True}
    assert all(client.get(p).status_code == 404 for p in ("/docs", "/redoc", "/openapi.json"))


def test_the_page_never_injects_untrusted_html():
    # Story titles come from Wikipedia. The script must build elements and set text, never assign HTML.
    js = (Path(__file__).parent.parent / "web" / "static" / "app.js").read_text(encoding="utf-8")
    for banned in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval("):
        assert banned not in js, banned


def test_health_checks_work_with_head_requests():
    client = _client()[0]
    assert client.head("/").status_code == 200 and client.head("/healthz").status_code == 200


def test_the_detector_heartbeat_is_passed_to_the_page_for_the_live_run_only():
    beat = {"run_id": "fixture", "at": "2026-11-01T12:29:50Z", "newest_event": "2026-11-01T12:29:40.000Z", "batch": 7}
    asked = []

    def health(run):
        asked.append(run)
        return beat

    client, _ = _client(health=health, stale_event_minutes=7.0, stale_detector_seconds=120.0)
    body = client.get("/api/stories").json()
    assert body["health"] == {"detectorAt": "2026-11-01T12:29:50Z", "newestEvent": "2026-11-01T12:29:40.000Z",
                              "staleEventMinutes": 7.0, "staleDetectorSeconds": 120.0}
    assert client.get("/api/stories?run=other-run").json()["health"] is None      # a replay has no live detector
    assert asked == ["fixture"]


def test_without_a_heartbeat_the_page_gets_none_and_falls_back_to_alert_silence():
    assert _client()[0].get("/api/stories").json()["health"] is None
    assert _client(health=lambda run: None)[0].get("/api/stories").json()["health"] is None


def test_the_page_warns_from_the_heartbeat_not_from_alert_silence():
    js = (Path(__file__).parent.parent / "web" / "static" / "app.js").read_text(encoding="utf-8")
    for needed in ("Detector not responding", "No new edits for", "staleDetectorSeconds", "staleEventMinutes", "detectorAt"):
        assert needed in js, needed
