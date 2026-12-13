import json
from datetime import UTC, datetime

from pymongo import UpdateMany

from common.wikidata import WikidataInfo
from streaming.sinks import AlertSink

ROW = {"source": "wikipedia", "lang": "en", "topic": "Tokyo", "window_start": "2026-12-02T10:00:00Z",
       "window_end": "2026-12-02T10:15:00Z", "event_count": 9, "unique_users": 4,
       "baseline_mean": 0.5, "baseline_std": 1.0, "score": 8.5}


class FakeColl:
    """In-memory stand-in for the alerts collection that applies the real UpdateOne and UpdateMany documents."""

    def __init__(self):
        self.docs, self.bulk_calls = {}, 0

    @staticmethod
    def _match(d, flt):
        for k, v in flt.items():
            if isinstance(v, dict) and "$gte" in v:
                if not (d.get(k) is not None and d[k] >= v["$gte"]):
                    return False
            elif d.get(k) != v:
                return False
        return True

    def find_one(self, flt, sort=None, projection=None):
        hits = [d for d in self.docs.values() if self._match(d, flt)]
        return min(hits, key=lambda d: d["first_seen"]) if hits else None

    def find(self, flt, projection=None, limit=0):
        hits = [dict(d) for d in self.docs.values() if self._match(d, flt)]
        return hits[:limit] if limit else hits

    def bulk_write(self, ops):
        self.bulk_calls += 1
        for op in ops:
            if isinstance(op, UpdateMany):
                for d in self.docs.values():
                    if self._match(d, op._filter):
                        d.update(op._doc.get("$set", {}))
                continue
            key = (op._filter["run_id"], op._filter["alert_id"])
            new = key not in self.docs
            doc = self.docs.setdefault(key, dict(op._filter) if new else {})
            doc.update(op._doc.get("$set", {}))
            if new:
                doc.update(op._doc.get("$setOnInsert", {}))


class FakeKafka:
    def __init__(self):
        self.sent, self.flushes = [], 0

    def send(self, topic, key, value):
        self.sent.append((topic, key, json.loads(value)))

    def flush(self):
        self.flushes += 1


class FakeWikidata:
    def __init__(self, fail=False, empty=False):
        self.fail, self.empty, self.calls = fail, empty, 0

    def lookup_many(self, lang, titles):
        self.calls += 1
        if self.fail:
            raise RuntimeError("wikidata down")
        if self.empty:                                   # pages with no Wikidata item
            return {t: WikidataInfo(None, None) for t in titles}
        return {t: WikidataInfo("Q1490", "Japan") for t in titles}


WALL = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)    # "now" for the healing window; ROW's window ends 10:15 the same day


def _sink(wikidata=None, clock=None, cooldown=60.0, heal=120.0, retry=0.0, limit=200):
    coll, kafka = FakeColl(), FakeKafka()
    kw = {"now": lambda: clock["t"]} if clock else {}
    sink = AlertSink("live", alerts_topic="alerts", coll=coll, kafka=kafka, wikidata=wikidata,
                     cooldown_seconds=cooldown, heal_interval_seconds=heal, heal_retry_seconds=retry, heal_limit=limit,
                     wall=lambda: WALL, **kw)
    return sink, coll, kafka


def _stored(coll):
    (doc,) = coll.docs.values()
    return doc


def test_alert_is_stored_and_sent_then_enriched():
    sink, coll, kafka = _sink(FakeWikidata())
    sink.write([ROW])
    doc = _stored(coll)
    assert (doc["topic"], doc["score"], doc["first_seen"]) == ("Tokyo", 8.5, "2026-12-02T10:00:00Z")
    assert (doc["topic_id"], doc["country"]) == ("Q1490", "Japan")
    topic, key, msg = kafka.sent[0]
    assert (topic, key, kafka.flushes) == ("alerts", "wikipedia|en|Tokyo", 1)
    assert msg["alert_id"] == doc["alert_id"] and msg["country"] is None  # Kafka copy is "filled later"


def test_alerts_are_delivered_even_when_wikidata_fails():
    sink, coll, kafka = _sink(FakeWikidata(fail=True))
    sink.write([ROW])                                   # must not raise
    doc = _stored(coll)
    assert doc["score"] == 8.5 and doc["country"] is None and doc["topic_id"] is None
    assert len(kafka.sent) == 1


def test_a_failed_lookup_pauses_enrichment_for_the_cooldown():
    clock, wd = {"t": 1000.0}, FakeWikidata(fail=True)
    sink, _, _ = _sink(wd, clock, cooldown=60)
    sink.write([ROW])
    assert wd.calls == 1
    clock["t"] += 30
    sink.write([ROW])
    assert wd.calls == 1                                # still cooling down: no new call
    clock["t"] += 31
    sink.write([ROW])
    assert wd.calls == 2                                # cooldown over: tries again


def test_re_emitted_windows_do_not_wipe_earlier_enrichment():
    wd = FakeWikidata()
    sink, coll, _ = _sink(wd)
    sink.write([ROW])
    assert _stored(coll)["country"] == "Japan"
    wd.fail = True                                      # later, Wikidata is down and the window grows
    sink.write([dict(ROW, event_count=12, score=11.5)])
    doc = _stored(coll)
    assert (doc["event_count"], doc["score"]) == (12, 11.5)   # the new numbers landed ...
    assert (doc["topic_id"], doc["country"]) == ("Q1490", "Japan")  # ... and the country survived


def test_no_wikidata_client_means_no_enrichment_and_no_extra_writes():
    sink, coll, _ = _sink(None)
    sink.write([ROW])
    assert coll.bulk_calls == 1 and _stored(coll)["country"] is None


def test_first_seen_is_the_earliest_window_of_the_topic():
    sink, coll, _ = _sink(None)
    sink.write([dict(ROW, window_start="2026-12-02T10:05:00Z", window_end="2026-12-02T10:20:00Z")])
    sink.write([ROW])                                   # an earlier window shows up later
    assert {d["first_seen"] for d in coll.docs.values()} == {"2026-12-02T10:00:00Z", "2026-12-02T10:05:00Z"}
    assert len(coll.docs) == 2


def test_empty_batch_does_nothing():
    sink, coll, kafka = _sink(FakeWikidata())
    sink.write([])
    assert coll.bulk_calls == 0 and kafka.sent == []


# --------------------------------------------------------------- backfill


class BackfillColl:
    """Just enough of a collection for streaming.enrich_alerts.backfill."""

    def __init__(self, docs):
        self.docs = docs

    @staticmethod
    def _matches(d, flt):
        return all(d.get(k) == v for k, v in flt.items() if k != "$or")

    def aggregate(self, pipeline):
        flt = pipeline[0]["$match"]
        ors = flt.get("$or", [{}])
        seen = {(d["lang"], d["topic"]) for d in self.docs
                if self._matches(d, flt) and any(self._matches(d, o) for o in ors)}
        return [{"_id": {"lang": lang, "topic": t}} for lang, t in seen]

    def update_many(self, flt, update):
        hits = [d for d in self.docs if self._matches(d, flt)]
        for d in hits:
            d.update(update["$set"])
        return type("R", (), {"modified_count": len(hits)})


def test_backfill_fills_only_missing_values_and_only_the_chosen_run():
    from streaming.enrich_alerts import backfill

    docs = [
        {"run_id": "live", "lang": "en", "topic": "Tokyo", "topic_id": None, "country": None},
        {"run_id": "live", "lang": "en", "topic": "Tokyo", "topic_id": None, "country": None},
        {"run_id": "live", "lang": "en", "topic": "Done", "topic_id": "Q9", "country": "Keep"},
        {"run_id": "other", "lang": "en", "topic": "Tokyo", "topic_id": None, "country": None},
    ]
    wd = FakeWikidata()
    assert backfill(BackfillColl(docs), wd, "live") == (1, 4)      # 1 topic; 2 docs x 2 fields
    assert [(d["topic_id"], d["country"]) for d in docs] == [
        ("Q1490", "Japan"), ("Q1490", "Japan"), ("Q9", "Keep"), (None, None)]
    assert wd.calls == 1
    assert backfill(BackfillColl(docs), wd, "live") == (0, 0)      # nothing left to do
    assert backfill(BackfillColl(docs), wd) == (1, 2)              # no run filter: the other run too


# ------------------------------------------------------------------ healing


def _row(topic, start="2026-12-02T09:00:00Z", end="2026-12-02T09:15:00Z", lang="en"):
    return dict(ROW, topic=topic, lang=lang, window_start=start, window_end=end)


def test_windows_missed_during_an_outage_are_filled_in_once_wikidata_is_back():
    clock, wd = {"t": 1000.0}, FakeWikidata(fail=True)
    sink, coll, _ = _sink(wd, clock, cooldown=60, heal=120)
    sink.write([_row("Tokyo")])                                  # Wikidata is down: stored without an ID
    assert all(d["topic_id"] is None for d in coll.docs.values())
    wd.fail = False
    clock["t"] += 200                                            # cooldown and heal interval have passed
    sink.write([_row("Other", start="2026-12-02T09:30:00Z", end="2026-12-02T09:45:00Z")])
    ids = {d["topic"]: (d["topic_id"], d["country"]) for d in coll.docs.values()}
    assert ids == {"Tokyo": ("Q1490", "Japan"), "Other": ("Q1490", "Japan")}      # the old window was healed too


def test_healing_runs_at_most_once_per_interval():
    clock, wd = {"t": 1000.0}, FakeWikidata(empty=True)           # nothing ever gets an ID, so healing always has work
    sink, _coll, _ = _sink(wd, clock, cooldown=60, heal=120)
    sink.write([_row("A")])
    assert wd.calls == 2                                           # the batch itself, then one healing pass
    clock["t"] += 30
    sink.write([_row("B", start="2026-12-02T09:30:00Z", end="2026-12-02T09:45:00Z")])
    assert wd.calls == 3                                           # only the batch: healing waits for its interval
    clock["t"] += 200
    sink.write([_row("C", start="2026-12-02T09:50:00Z", end="2026-12-02T10:05:00Z")])
    assert wd.calls == 5                                           # the batch, and healing again


def test_old_windows_and_existing_values_are_left_alone():
    clock, wd = {"t": 1000.0}, FakeWikidata()
    sink, coll, _ = _sink(wd, clock)
    coll.docs[("live", "old")] = {"run_id": "live", "alert_id": "old", "lang": "en", "topic": "Ancient", "topic_id": None,
                                  "country": None, "window_end": "2026-11-20T10:15:00Z", "first_seen": "x"}
    coll.docs[("live", "kept")] = {"run_id": "live", "alert_id": "kept", "lang": "en", "topic": "Tokyo", "topic_id": None,
                                   "country": "Keep Me", "window_end": "2026-12-02T09:15:00Z", "first_seen": "x"}
    sink.write([_row("Now")])
    assert coll.docs[("live", "old")]["topic_id"] is None                     # older than the healing window
    assert coll.docs[("live", "kept")]["topic_id"] == "Q1490" and coll.docs[("live", "kept")]["country"] == "Keep Me"


def test_a_failure_while_healing_never_breaks_delivery_and_starts_a_cooldown():
    clock, wd = {"t": 1000.0}, FakeWikidata(fail=True)
    sink, _coll, kafka = _sink(wd, clock)
    sink.write([_row("Tokyo")])
    assert len(kafka.sent) == 1 and wd.calls == 1               # delivered; the failed lookup paused everything after it


def test_healing_also_runs_on_a_batch_with_no_new_alerts():
    clock, wd = {"t": 1000.0}, FakeWikidata(fail=True)
    sink, coll, _ = _sink(wd, clock, cooldown=60, heal=120)
    sink.write([_row("Tokyo")])                                   # stored without an ID while Wikidata is down
    wd.fail = False
    clock["t"] += 200
    sink.write([])                                                # a quiet batch
    assert next(iter(coll.docs.values()))["topic_id"] == "Q1490"


class OnlyZebraHasAnItem:
    """Wikidata knows one page only; every other topic has no item."""

    def __init__(self):
        self.asked = []

    def lookup_many(self, lang, titles):
        self.asked.append(list(titles))
        return {t: WikidataInfo("Q1" if t == "Zebra" else None, None) for t in titles}


def _missing(topic):
    return {"run_id": "live", "alert_id": topic, "lang": "en", "topic": topic, "topic_id": None, "country": None,
            "window_end": "2026-12-02T09:15:00Z", "first_seen": "x"}


def test_topics_with_no_wikidata_item_cannot_starve_the_ones_behind_them():
    # 60 topics sort before "Zebra" and have no item. Each pass looks up 20 topics, so without a retry delay the same
    # first 20 would be tried forever and Zebra would never be reached.
    clock, wd = {"t": 1000.0}, OnlyZebraHasAnItem()
    sink, coll, _ = _sink(wd, clock, heal=120, retry=6 * 3600, limit=20)
    for i in range(60):
        coll.docs[("live", f"A{i:02d}")] = _missing(f"A{i:02d}")
    coll.docs[("live", "Zebra")] = _missing("Zebra")
    for _ in range(5):
        sink.write([])
        clock["t"] += 121
    assert coll.docs[("live", "Zebra")]["topic_id"] == "Q1"
    tried = [t for batch in wd.asked for t in batch]
    assert len(tried) == len(set(tried))                    # nobody was asked about twice within the retry delay


def test_a_topic_with_no_item_is_tried_again_after_the_retry_delay():
    clock, wd = {"t": 1000.0}, OnlyZebraHasAnItem()
    sink, coll, _ = _sink(wd, clock, heal=120, retry=600, limit=20)
    coll.docs[("live", "Nobody")] = _missing("Nobody")
    sink.write([])
    clock["t"] += 121
    sink.write([])
    assert sum("Nobody" in b for b in wd.asked) == 1       # still waiting out the retry delay
    clock["t"] += 600
    sink.write([])
    assert sum("Nobody" in b for b in wd.asked) == 2


# ------------------------------------------------------------------ heartbeat


class FakeBeats:
    def __init__(self, fail=False):
        self.docs, self.fail = {}, fail

    def replace_one(self, flt, doc, upsert=False):
        if self.fail:
            from pymongo.errors import AutoReconnect

            raise AutoReconnect("mongo down")
        self.docs[flt["_id"]] = doc


def _beat_sink(beats, clock=None):
    sink, _, _ = _sink(None, clock)
    sink.heartbeat_coll = beats
    return sink


def test_the_heartbeat_records_when_the_detector_reported_and_how_far_it_has_read():
    beats = FakeBeats()
    _beat_sink(beats).heartbeat({"batchId": 41, "eventTime": {"max": "2026-12-02T11:59:30.000Z", "min": "x"}})
    assert beats.docs["live"] == {"_id": "live", "run_id": "live", "at": "2026-12-02T12:00:00Z", "batch": 41,
                                  "newest_event": "2026-12-02T11:59:30.000Z"}


def test_an_idle_batch_keeps_the_last_known_newest_event():
    # Spark reports eventTime only for batches that read something; a quiet batch must not erase what was read before.
    beats = FakeBeats()
    sink = _beat_sink(beats)
    sink.heartbeat({"batchId": 41, "eventTime": {"max": "2026-12-02T11:59:30.000Z"}})
    sink.heartbeat({"batchId": 42, "numInputRows": 0})
    sink.heartbeat(None)                                  # no progress report yet
    assert beats.docs["live"]["newest_event"] == "2026-12-02T11:59:30.000Z" and beats.docs["live"]["batch"] is None


def test_a_failed_heartbeat_never_raises():
    _beat_sink(FakeBeats(fail=True)).heartbeat({"batchId": 1})        # must not stop the stream


def test_without_a_heartbeat_collection_nothing_happens():
    sink, _, _ = _sink(None)
    sink.heartbeat({"batchId": 1})
