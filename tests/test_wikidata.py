import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from common.config import load_config
from common.wikidata import MemoryCache, WikidataClient, WikidataInfo, pick_country, sparql_query
from streaming.sinks import enrich_docs

CFG = load_config()
FIX = Path(__file__).parent / "fixtures" / "wikidata"
PAGEPROPS = json.loads((FIX / "pageprops_en.json").read_text(encoding="utf-8"))
SPARQL = json.loads((FIX / "sparql.json").read_text(encoding="utf-8"))
TITLES = ["Warren Buffett", "Tokyo", "UK", "ukraine", "Zzqx nonexistent page 123"]


class FakeResponse:
    def __init__(self, body, status=200):
        self._body, self.status_code, self.headers = body, status, {}

    def json(self):
        return self._body

    def raise_for_status(self):
        assert self.status_code < 400


class FakeSession:
    """Answers Wikipedia calls with the saved pageprops response and SPARQL calls with the saved one."""

    def __init__(self, fail=False):
        self.calls, self.fail = [], fail

    def get(self, url, params, headers, timeout):
        self.calls.append((url, params, headers))
        if self.fail:
            return FakeResponse({}, status=503)
        return FakeResponse(SPARQL if "sparql" in url else PAGEPROPS)

    def count(self, kind):
        return sum(kind in url for url, _, _ in self.calls)


def _client(session=None, cache=None, now=None, cfg=CFG):
    kw = {"now": now} if now else {}
    return WikidataClient(cfg, "WikiPulse-test/0.0", session=session or FakeSession(), cache=cache,
                          sleep=lambda s: None, **kw)


def test_ids_and_countries_for_people_places_redirects_and_normalised_titles():
    got = _client().lookup_many("en", TITLES)
    assert got == {
        "Warren Buffett": WikidataInfo("Q47213", "United States"),   # person: citizenship (P27)
        "Tokyo": WikidataInfo("Q1490", "Japan"),                     # place: country (P17)
        "UK": WikidataInfo("Q145", "United Kingdom"),                # redirect to "United Kingdom"
        "ukraine": WikidataInfo("Q212", "Ukraine"),                  # normalised to "Ukraine"
        "Zzqx nonexistent page 123": WikidataInfo(None, None),       # no such page
    }


def test_one_request_per_service_and_only_real_items_are_queried():
    session = FakeSession()
    _client(session).lookup_many("en", TITLES)
    assert session.count("wikipedia.org") == 1 and session.count("sparql") == 1
    url, params, headers = session.calls[0]
    assert url.startswith("https://en.wikipedia.org") and params["redirects"] == "1"
    assert headers == {"User-Agent": "WikiPulse-test/0.0"}
    query = session.calls[1][1]["query"]
    assert all(f"wd:{q}" in query for q in ("Q47213", "Q1490", "Q145", "Q212"))
    assert "wdt:P17" in query and "wdt:P27" in query and "wdt:P495" in query


def test_results_are_cached_including_pages_with_no_item():
    session, cache = FakeSession(), MemoryCache()
    c = _client(session, cache)
    c.lookup_many("en", TITLES)
    before = len(session.calls)
    again = c.lookup_many("en", TITLES)
    assert len(session.calls) == before                      # no new requests
    assert again["Tokyo"].country == "Japan" and again["Zzqx nonexistent page 123"].topic_id is None
    assert set(cache.docs) == {f"en|{t}" for t in TITLES}


def test_cache_entries_expire_negative_sooner_than_positive():
    clock = {"t": datetime(2026, 12, 1, tzinfo=UTC)}
    session, cache = FakeSession(), MemoryCache()
    c = _client(session, cache, now=lambda: clock["t"])
    c.lookup_many("en", ["Tokyo", "Zzqx nonexistent page 123"])
    n = len(session.calls)
    clock["t"] += timedelta(days=2)                          # past the 1-day negative window only
    c.lookup_many("en", ["Tokyo", "Zzqx nonexistent page 123"])
    assert session.count("wikipedia.org") == 2               # the missing page was re-checked ...
    assert session.count("sparql") == 1                      # ... with no item, so no SPARQL needed
    n = len(session.calls)
    c.lookup_many("en", ["Tokyo"])
    assert len(session.calls) == n                           # ... but Tokyo is still fresh
    clock["t"] += timedelta(days=31)
    c.lookup_many("en", ["Tokyo"])
    assert len(session.calls) > n                            # and after 30+ days it is refreshed


def test_titles_are_looked_up_in_batches():
    cfg = json.loads(json.dumps(CFG))
    cfg["wikidata"]["batch_size"] = 2
    session = _client(cfg=cfg).session
    pauses = []
    c = WikidataClient(cfg, "ua", session=session, sleep=pauses.append)
    c.lookup_many("en", TITLES)                              # 5 titles -> 3 Wikipedia requests
    assert session.count("wikipedia.org") == 3
    assert pauses == [cfg["wikidata"]["batch_delay_seconds"]] * 2   # a pause between batches only


def test_api_failure_raises_and_caches_nothing():
    cache = MemoryCache()
    c = _client(FakeSession(fail=True), cache)
    with pytest.raises(RuntimeError, match="busy"):
        c.lookup_many("en", ["Tokyo"])
    assert cache.docs == {}


def test_country_property_priority_then_label():
    def b(item, prop, cid, label):
        return {"item": {"value": f"http://www.wikidata.org/entity/{item}"}, "prop": {"value": prop},
                "country": {"value": f"http://www.wikidata.org/entity/{cid}"}, "countryLabel": {"value": label}}
    rows = [b("Q1", "P27", "Q30", "United States"), b("Q1", "P17", "Q142", "France"),
            b("Q2", "P17", "Q183", "Germany"), b("Q2", "P17", "Q40", "Austria"),
            b("Q3", "P999", "Q1", "Ignored")]
    got = pick_country(rows, ["P17", "P27", "P495"])
    assert got == {"Q1": ("Q142", "France"), "Q2": ("Q40", "Austria")}  # P17 beats P27; ties by label


def test_sparql_query_rejects_anything_that_is_not_an_id():
    assert "VALUES ?item { wd:Q1 wd:Q2 }" in sparql_query(["Q1", "Q2"], ["P17"])
    for bad in (["Q1 } DROP"], ["wd:Q1"], ["Q"]):
        with pytest.raises(ValueError):
            sparql_query(bad, ["P17"])
    with pytest.raises(ValueError):
        sparql_query(["Q1"], ["P17 ?x"])


def test_enrich_docs_fills_nulls_and_keeps_existing_values():
    class FakeClient:
        def lookup_many(self, lang, titles):
            return {t: WikidataInfo("Q1490", "Japan") for t in titles} if lang == "en" else {}

    docs = [
        {"lang": "en", "topic": "Tokyo", "topic_id": None, "country": None},
        {"lang": "en", "topic": "Other", "topic_id": "Q9", "country": "Keep"},
        {"lang": "fr", "topic": "Paris", "topic_id": None, "country": None},
    ]
    enrich_docs(docs, FakeClient())
    assert (docs[0]["topic_id"], docs[0]["country"]) == ("Q1490", "Japan")
    assert (docs[1]["topic_id"], docs[1]["country"]) == ("Q9", "Keep")
    assert (docs[2]["topic_id"], docs[2]["country"]) == (None, None)


def test_canonical_titles_follow_redirects_and_skip_sparql():
    session = FakeSession()
    got = _client(session).canonical_titles("en", TITLES)
    assert got == {"Warren Buffett": "Warren Buffett", "Tokyo": "Tokyo", "UK": "United Kingdom",
                   "ukraine": "Ukraine", "Zzqx nonexistent page 123": None}
    assert session.count("wikipedia.org") == 1 and session.count("sparql") == 0   # no SPARQL needed


def test_canonical_titles_are_cached_and_expire():
    clock = {"t": datetime(2026, 12, 1, tzinfo=UTC)}
    session, cache = FakeSession(), MemoryCache()
    c = _client(session, cache, now=lambda: clock["t"])
    c.canonical_titles("en", TITLES)
    n = len(session.calls)
    c.canonical_titles("en", TITLES)
    assert len(session.calls) == n                           # served from cache
    clock["t"] += timedelta(days=2)                          # a missing page is re-checked after a day ...
    c.canonical_titles("en", TITLES)
    assert len(session.calls) == n + 1                       # ... and only that one batch is fetched again
