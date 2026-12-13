"""Wikidata lookup for alerted topics (task T3): (lang, title) -> Wikidata ID + country.

Two cheap calls per batch of titles, both cached in MongoDB so a topic is looked up once:
  1. `<lang>.wikipedia.org` pageprops, following normalisation and redirects -> Wikidata item ID
  2. Wikidata Query Service (one SPARQL query for the whole batch) -> country, taken from the first of
     `wikidata.country_properties` the item has (P17 country, P27 citizenship, P495 country of origin)

Only alerted topics are looked up (the alert sink calls this), never the whole stream.
"""
from __future__ import annotations

import logging
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from common.http import get_json

log = logging.getLogger("common.wikidata")
QID = re.compile(r"^Q\d+$")
PID = re.compile(r"^P\d+$")


@dataclass(frozen=True)
class WikidataInfo:
    topic_id: str | None = None
    country: str | None = None


class Cache(Protocol):
    def get_many(self, keys: list[str]) -> dict[str, dict[str, Any]]: ...
    def put_many(self, docs: dict[str, dict[str, Any]]) -> None: ...


class MemoryCache:
    def __init__(self) -> None:
        self.docs: dict[str, dict[str, Any]] = {}

    def get_many(self, keys: list[str]) -> dict[str, dict[str, Any]]:
        return {k: self.docs[k] for k in keys if k in self.docs}

    def put_many(self, docs: dict[str, dict[str, Any]]) -> None:
        self.docs.update(docs)


class MongoCache:
    """Documents are keyed `lang|title` in the `wikidata_cache` collection."""

    def __init__(self, collection: Any) -> None:
        self.coll = collection

    def get_many(self, keys: list[str]) -> dict[str, dict[str, Any]]:
        return {d["_id"]: d for d in self.coll.find({"_id": {"$in": keys}})}

    def put_many(self, docs: dict[str, dict[str, Any]]) -> None:
        from pymongo import ReplaceOne

        if docs:
            self.coll.bulk_write([ReplaceOne({"_id": k}, {"_id": k, **v}, upsert=True) for k, v in docs.items()])


def pick_country(bindings: list[dict[str, Any]], priority: list[str]) -> dict[str, tuple[str, str]]:
    """SPARQL bindings -> {item ID: (country ID, English label)}.

    Chooses by property priority, then by label so the answer is deterministic.
    """
    best: dict[str, tuple[int, str, str]] = {}
    for b in bindings:
        item = b["item"]["value"].rsplit("/", 1)[-1]
        prop = b["prop"]["value"]
        if prop not in priority or "countryLabel" not in b:
            continue
        cand = (priority.index(prop), b["countryLabel"]["value"], b["country"]["value"].rsplit("/", 1)[-1])
        if item not in best or cand < best[item]:
            best[item] = cand
    return {item: (c[2], c[1]) for item, c in best.items()}


def sparql_query(qids: list[str], priority: list[str]) -> str:
    """One query for a batch. IDs are validated, since they are interpolated into the query text."""
    if not all(QID.match(q) for q in qids) or not all(PID.match(p) for p in priority):
        raise ValueError("invalid Wikidata ID")
    values = " ".join(f"wd:{q}" for q in qids)
    union = " UNION ".join(f'{{ ?item wdt:{p} ?country . BIND("{p}" AS ?prop) }}' for p in priority)
    return (
        "SELECT ?item ?prop ?country ?countryLabel WHERE { "
        f"VALUES ?item {{ {values} }} {union} "
        'SERVICE wikibase:label { bd:serviceParam wikibase:language "en". } }'
    )


class WikidataClient:
    def __init__(
        self,
        cfg: dict[str, Any],
        user_agent: str,
        *,
        cache: Cache | None = None,
        session: Any = None,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        import time

        import requests

        self.cfg = cfg["wikidata"]
        self.ua = user_agent
        self.cache = cache if cache is not None else MemoryCache()
        self.session = session or requests.Session()
        self.now = now
        self.sleep = sleep or time.sleep

    # ------------------------------------------------------------ public

    def lookup(self, lang: str, title: str) -> WikidataInfo:
        return self.lookup_many(lang, [title])[title]

    def lookup_many(self, lang: str, titles: list[str]) -> dict[str, WikidataInfo]:
        """Info for every title (unknown pages give an empty WikidataInfo). Raises if an API stays down."""
        unique = list(dict.fromkeys(titles))
        cached = self.cache.get_many([f"{lang}|{t}" for t in unique])
        out: dict[str, WikidataInfo] = {}
        misses: list[str] = []
        for t in unique:
            doc = cached.get(f"{lang}|{t}")
            if doc and self._fresh(doc):
                out[t] = WikidataInfo(doc.get("topic_id"), doc.get("country"))
            else:
                misses.append(t)
        size = int(self.cfg["batch_size"])
        for i in range(0, len(misses), size):
            if i:
                self.sleep(float(self.cfg["batch_delay_seconds"]))  # be polite between batches
            chunk = misses[i : i + size]
            found = self._fetch(lang, chunk)
            stamp = self.now().isoformat()
            self.cache.put_many({
                f"{lang}|{t}": {"lang": lang, "title": t, "topic_id": info.topic_id,
                                "country": info.country, "fetched_at": stamp}
                for t, info in found.items()
            })
            out.update(found)
        return out

    # ----------------------------------------------------------- internals

    def _fresh(self, doc: dict[str, Any]) -> bool:
        days = self.cfg["max_age_days"] if doc.get("topic_id") else self.cfg["negative_max_age_days"]
        try:
            return self.now() - datetime.fromisoformat(doc["fetched_at"]) < timedelta(days=days)
        except (KeyError, ValueError):
            return False

    def _get(self, url: str, params: dict[str, str]) -> dict[str, Any]:
        return get_json(self.session, url, params, self.ua, max_retries=int(self.cfg["max_retries"]),
                        timeout=float(self.cfg["timeout_seconds"]), sleep=self.sleep)

    def _pages(self, lang: str, titles: list[str]) -> tuple[dict[str, str | None], dict[str, str | None]]:
        """One pageprops request -> ({title: Wikidata item or None}, {title: canonical title or None})."""
        data = self._get(
            self.cfg["wikipedia_api_url"].format(lang=lang),
            {"action": "query", "prop": "pageprops", "ppprop": "wikibase_item", "redirects": "1",
             "titles": "|".join(titles), "format": "json", "formatversion": "2", "maxlag": "5"},
        ).get("query", {})
        normalized = {n["from"]: n["to"] for n in data.get("normalized", [])}
        redirects = {r["from"]: r["to"] for r in data.get("redirects", [])}
        pages = [p for p in data.get("pages", []) if not p.get("missing")]
        items = {p["title"]: p.get("pageprops", {}).get("wikibase_item") for p in pages}
        qid_of: dict[str, str | None] = {}
        canonical_of: dict[str, str | None] = {}
        for t in titles:
            final = normalized.get(t, t)
            final = redirects.get(final, final)
            qid_of[t] = items.get(final)
            canonical_of[t] = final if final in items else None
        return qid_of, canonical_of

    def canonical_titles(self, lang: str, titles: list[str]) -> dict[str, str | None]:
        """Each title's real page title (after capitalisation and redirects), or None if no such page.

        Needs only Wikipedia (no SPARQL), and results are cached under `canon|lang|title`.
        """
        unique = list(dict.fromkeys(titles))
        cached = self.cache.get_many([f"canon|{lang}|{t}" for t in unique])
        out: dict[str, str | None] = {}
        misses: list[str] = []
        for t in unique:
            doc = cached.get(f"canon|{lang}|{t}")
            if doc and self._fresh({**doc, "topic_id": doc.get("canonical")}):
                out[t] = doc["canonical"]
            else:
                misses.append(t)
        size = int(self.cfg["batch_size"])
        for i in range(0, len(misses), size):
            if i:
                self.sleep(float(self.cfg["batch_delay_seconds"]))
            chunk = misses[i : i + size]
            _, canonical_of = self._pages(lang, chunk)
            stamp = self.now().isoformat()
            self.cache.put_many({f"canon|{lang}|{t}": {"canonical": c, "fetched_at": stamp} for t, c in canonical_of.items()})
            out.update(canonical_of)
        return out

    def _fetch(self, lang: str, titles: list[str]) -> dict[str, WikidataInfo]:
        qid_of, _ = self._pages(lang, titles)

        qids = sorted({q for q in qid_of.values() if q})
        countries = self._countries(qids) if qids else {}
        return {t: WikidataInfo(q, countries[q][1] if q in countries else None) for t, q in qid_of.items()}

    def _countries(self, qids: list[str]) -> dict[str, tuple[str, str]]:
        priority = list(self.cfg["country_properties"])
        data = self._get(self.cfg["sparql_url"],
                         {"query": sparql_query(qids, priority), "format": "json"})
        return pick_country(data["results"]["bindings"], priority)
