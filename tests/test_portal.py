import json
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from common.config import load_config
from eval.portal import (
    daterange,
    extract_pages,
    fetch_wikitext,
    normalize_title,
    parse_day,
    portal_title,
    write_ground_truth,
)

CFG = load_config()
FIX = Path(__file__).parent / "fixtures" / "portal"
NOV15, OCT3 = date(2026, 11, 15), date(2026, 10, 3)


def _api(name):
    return json.loads((FIX / f"{name}.json").read_text(encoding="utf-8"))


def _wikitext(name):
    (text,) = extract_pages(_api(name)).values()
    return text


@pytest.fixture(scope="module")
def nov15():
    return parse_day(NOV15, _wikitext("2026_November_15"), CFG)


@pytest.fixture(scope="module")
def oct3():
    return parse_day(OCT3, _wikitext("2026_October_3"), CFG)


# ------------------------------------------------------------- real pages


def test_page_titles_have_no_leading_zero_on_the_day():
    assert portal_title(OCT3, CFG["portal"]["title_template"]) == "Portal:Current events/2026 October 3"


def test_extract_pages_reads_the_api_response():
    pages = extract_pages(_api("2026_November_15"))
    assert list(pages) == ["Portal:Current events/2026 November 15"]
    assert pages["Portal:Current events/2026 November 15"].startswith("{{Current events|year=2026")


def test_november_15_rows(nov15):
    assert len(nov15) == 152
    assert {(r["date"], r["lang"]) for r in nov15} == {(NOV15, "en")}
    assert len({r["title"] for r in nov15}) == len(nov15)  # one row per article per day
    assert {r["category"] for r in nov15} == {
        "Armed conflicts and attacks", "Business and economy", "Disasters and accidents",
        "Health and environment", "International relations", "Law and crime",
        "Politics and elections", "Science and technology", "Sports"}
    titles = {r["title"] for r in nov15}
    assert {"2026 Iran war", "Naval mine", "2026 WTA Finals", "Barrel (unit)", "Gaza Strip"} <= titles


def test_countries_dates_namespaces_and_anchors_are_dropped(nov15, oct3):
    for rows in (nov15, oct3):
        titles = {r["title"] for r in rows}
        assert not titles & {"Iran", "Israel", "Nigeria", "Colombia", "Australia", "Estonia"}
        assert not any("#" in t or "[" in t or "|" in t for t in titles)
        assert not any(":" in t and t.split(":")[0].lower() in CFG["portal"]["excluded_namespaces"]
                       for t in titles)
    assert "Barrel (unit)" in {r["title"] for r in nov15}  # `[[Barrel (unit)#Oil barrel|...]]`


def test_text_is_plain_and_category_follows_the_heading(nov15):
    mine = next(r for r in nov15 if r["title"] == "Naval mine")
    assert mine["category"] == "Armed conflicts and attacks"
    assert mine["text"].startswith("Iran's Islamic Revolutionary Guard Corps says that a supertanker")
    for r in nov15:
        assert not any(bad in r["text"] for bad in ("[[", "]]", "http", "''", "{{"))
    label = next(r for r in nov15 if r["title"] == "2026 Iran war")
    assert label["text"] == "2026 Iran war"  # an ongoing-story label: the bullet is only a link


def test_october_3_rows(oct3):
    assert len(oct3) == 64
    assert {r["category"] for r in oct3} == {
        "Armed conflicts and attacks", "Arts and culture", "Disasters and accidents",
        "Politics and elections", "Science and technology"}
    assert next(r for r in oct3 if r["title"] == "Samuel of Bulgaria")["category"] == "Arts and culture"


# --------------------------------------------------------------- edge cases


def test_edge_cases_on_small_wikitext():
    wt = (
        "{{Current events|top=yes}}\n"
        "'''Sports'''\n"
        "*Something happened: [[File:x.jpg]] [[November 15]] [[2026]] [[1990s]] [[19th century]] [[Wikipedia:Foo]] "
        "[[Category:Bar]] [[Star Wars: A New Hope]] [[taylor swift|T. Swift]] [[Japan]] "
        "{{ill|Gaikoku|fr|Étranger}} [https://example.org (Source)] <ref>[[Ref Link]]</ref> "
        "<!-- [[Hidden]] --> [[Real_Event_2026#History|the event]] [[Real Event 2026]]\n"
        "not a bullet [[Ignored]]\n"
        "*[[Another Topic]]\n"
    )
    rows = parse_day(date(2026, 1, 1), wt, CFG)
    assert [r["title"] for r in rows] == [
        "Star Wars: A New Hope", "Taylor swift", "Real Event 2026", "Another Topic"]
    text = rows[0]["text"]
    assert text.startswith("Something happened: November 15 2026 1990s 19th century Wikipedia:Foo Star Wars: A New Hope T. Swift")
    assert "File:" not in text and "Category:" not in text  # images and categories vanish
    assert "Gaikoku" in text and "Hidden" not in text and "Source" not in text  # labels win, sources go


def test_items_before_any_heading_have_no_category():
    assert parse_day(OCT3, "*[[Loose Item]]", CFG)[0]["category"] is None


def test_normalize_title():
    assert normalize_title("  taylor_swift  ") == "Taylor swift"
    assert normalize_title("A__B   c") == "A B c"


def test_daterange_is_inclusive():
    assert daterange(date(2026, 11, 29), date(2026, 12, 2)) == [
        date(2026, 11, 29), date(2026, 11, 30), date(2026, 12, 1), date(2026, 12, 2)]


# ------------------------------------------------------------------ fetching


class FakeResponse:
    def __init__(self, body, status=200, headers=None):
        self._body, self.status_code, self.headers = body, status, headers or {}

    def json(self):
        return self._body

    def raise_for_status(self):
        assert self.status_code < 400, self.status_code


class FakeSession:
    """Serves queued responses and records every request."""

    def __init__(self, responses):
        self.responses, self.calls = list(responses), []

    def get(self, url, params, headers, timeout):
        self.calls.append({"params": params, "headers": headers})
        return self.responses.pop(0)


def _page(title, text):
    if text is None:
        return {"title": title, "missing": True}
    return {"title": title, "revisions": [{"slots": {"main": {"content": text}}}]}


def test_fetch_batches_titles_maps_dates_and_handles_missing_pages():
    days = daterange(date(2026, 11, 1), date(2026, 11, 12))  # 12 days -> batches of 10 + 2
    title = lambda d: portal_title(d, CFG["portal"]["title_template"])
    first = {"query": {"pages": [_page(title(d), None if d.day == 3 else f"text {d.day}") for d in days[:10]]}}
    second = {"query": {"pages": [_page(title(d), f"text {d.day}") for d in days[10:]]}}
    session, sleeps = FakeSession([FakeResponse(first), FakeResponse(second)]), []
    out = fetch_wikitext(days, CFG, user_agent="WikiPulse-test/0.0", session=session, sleep=sleeps.append)
    assert len(session.calls) == 2 and sleeps == [CFG["portal"]["request_delay_seconds"]]
    assert session.calls[0]["params"]["titles"].count("|") == 9
    assert session.calls[0]["headers"] == {"User-Agent": "WikiPulse-test/0.0"}
    assert session.calls[0]["params"]["maxlag"] == str(CFG["portal"]["maxlag_seconds"])
    assert out[date(2026, 11, 3)] is None and out[date(2026, 11, 12)] == "text 12"
    assert len(out) == 12


def test_fetch_retries_when_rate_limited_or_servers_lag():
    day = date(2026, 11, 15)
    ok = FakeResponse({"query": {"pages": [_page(portal_title(day, CFG["portal"]["title_template"]), "hi")]}})
    session = FakeSession([
        FakeResponse({}, status=429, headers={"Retry-After": "7"}),
        FakeResponse({"error": {"code": "maxlag"}}),
        ok,
    ])
    sleeps = []
    out = fetch_wikitext([day], CFG, user_agent="ua", session=session, sleep=sleeps.append)
    assert out == {day: "hi"} and sleeps == [7.0, 2.0] and len(session.calls) == 3


def test_fetch_gives_up_after_max_retries():
    session = FakeSession([FakeResponse({}, status=503)] * (CFG["portal"]["max_retries"] + 1))
    with pytest.raises(RuntimeError, match="busy"):
        fetch_wikitext([date(2026, 11, 15)], CFG, user_agent="ua", session=session, sleep=lambda s: None)


# -------------------------------------------------------------------- output


def test_ground_truth_replaces_only_the_rewritten_days(tmp_path):
    row = lambda d, t: {"date": d, "title": t, "lang": "en", "category": "Sports", "text": t}
    d1, d2 = date(2026, 11, 1), date(2026, 11, 2)
    assert write_ground_truth([row(d1, "A"), row(d2, "B")], [d1, d2], tmp_path) == 2
    assert write_ground_truth([row(d2, "C"), row(d2, "D")], [d2], tmp_path) == 3  # d1 kept, d2 replaced
    table = pq.read_table(tmp_path / "part-0.parquet")
    assert table.column_names == ["date", "title", "lang", "category", "text"]
    assert [(r["date"], r["title"]) for r in table.to_pylist()] == [(d1, "A"), (d2, "C"), (d2, "D")]
    assert not list(tmp_path.glob("*.tmp"))


def test_fetch_retries_when_the_connection_times_out():
    import requests

    day = date(2026, 11, 15)
    ok = FakeResponse({"query": {"pages": [_page(portal_title(day, CFG["portal"]["title_template"]), "hi")]}})

    class Flaky(FakeSession):
        def get(self, url, params, headers, timeout):
            if not self.calls:
                self.calls.append(1)
                raise requests.ReadTimeout("slow")
            return super().get(url, params, headers, timeout)

    sleeps = []
    out = fetch_wikitext([day], CFG, user_agent="ua", session=Flaky([ok]), sleep=sleeps.append)
    assert out == {day: "hi"} and sleeps == [1]


def test_link_only_bullets_are_labels_even_when_the_display_text_differs():
    wt = "'''Armed conflicts'''\n*[[Middle Eastern crisis (2023–present)|Middle Eastern crisis]]\n**[[2026 Iran war]], [[Oil tanker]]\n"
    rows = {r["title"]: r for r in parse_day(OCT3, wt, CFG)}
    assert rows["Middle Eastern crisis (2023–present)"]["text"] == "Middle Eastern crisis (2023–present)"   # = title
    assert rows["Oil tanker"]["text"] == "Oil tanker"                                                      # a label too


def test_a_news_item_replaces_an_earlier_label_for_the_same_article():
    wt = ("'''Politics'''\n*[[2026 Victorian state election]]\n"
          "**Voters go to the polls in the [[2026 Victorian state election]], with [[Labor]] ahead.\n")
    rows = {r["title"]: r for r in parse_day(OCT3, wt, CFG)}
    assert rows["2026 Victorian state election"]["text"].startswith("Voters go to the polls")   # not a label
    assert rows["Labor"]["text"].startswith("Voters go to the polls")
    assert len(rows) == 2
