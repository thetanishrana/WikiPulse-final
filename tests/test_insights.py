"""Tests for eval/insights.py. Hand-made fixtures only: no Kafka, MongoDB, Spark or internet."""
import io
import json
import sys
import tarfile
from argparse import Namespace
from datetime import date

import pandas as pd
import pytest

from eval import insights
from eval.insights import (
    bar_chart_png,
    category_speed,
    chart_categories,
    chart_countries,
    chart_languages,
    country_attention,
    daterange,
    language_lead,
    load_alert_docs,
    main,
    prepare_alerts,
    resolve_snapshot,
    run_categories,
)

D1, D2 = date(2026, 12, 1), date(2026, 12, 2)
D5 = date(2026, 12, 5)


def _t(day, hh, mm):
    return f"2026-12-{day:02d}T{hh:02d}:{mm:02d}:00Z"


def alert(lang, topic, window_start, topic_id=None, country=None, **extra):
    return {"lang": lang, "topic": topic, "topic_id": topic_id, "country": country,
            "window_start": window_start, **extra}


def _alerts(docs, start=D1, end=D5):
    return prepare_alerts(docs, start, end)


def _snapshot(path, members):
    """A .tar.gz with the given {name: bytes} members, laid out like common.snapshot writes it."""
    with tarfile.open(path, "w:gz") as tar:
        for name, data in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return path


@pytest.fixture
def pil():
    return pytest.importorskip("PIL.Image")


# ------------------------------------------------------------------ small helpers


def test_daterange_is_inclusive():
    assert daterange(D1, D1) == [D1]
    assert daterange(D1, date(2026, 12, 3)) == [D1, D2, date(2026, 12, 3)]


def test_share_round_and_commonest_helpers():
    assert insights._share(1, 3) == 0.3333
    assert insights._share(1, 0) is None
    assert insights._round(None) is None
    assert insights._round(float("nan")) is None
    assert insights._round(1.23456) == 1.23
    assert insights._commonest(pd.Series(["b", "a", "b", None])) == "b"
    assert insights._commonest(pd.Series(["b", "a"])) == "a"          # a tie goes to the first name
    assert insights._commonest(pd.Series([None, None])) is None


# ------------------------------------------------------------------ prepare_alerts


def test_prepare_alerts_keeps_the_requested_days_and_includes_the_last_one():
    docs = [
        alert("en", "Before", "2026-11-30T23:55:00Z"),
        alert("en", "First", _t(1, 0, 0)),
        alert("en", "Last", _t(5, 23, 55)),
        alert("en", "After", _t(6, 0, 0)),
    ]
    assert list(_alerts(docs)["topic"]) == ["First", "Last"]


def test_entity_is_the_wikidata_item_else_language_and_title():
    docs = [
        alert("en", "Paris", _t(1, 10, 0), topic_id="Q90"),
        alert("fr", "Paris (ville)", _t(1, 10, 5), topic_id="Q90"),
        alert("en", "Local", _t(1, 10, 10)),
        alert("es", "Local", _t(1, 10, 15), topic_id="  "),
    ]
    df = _alerts(docs)
    assert list(df["entity"]) == ["Q90", "Q90", "en:Local", "es:Local"]
    assert df["topic_id"].isna().tolist() == [False, False, True, True]      # a blank id counts as missing


def test_alerts_are_sorted_by_window_then_language_then_topic():
    docs = [alert("fr", "B", _t(1, 11, 0)), alert("en", "Z", _t(1, 10, 0)),
            alert("en", "A", _t(1, 10, 0)), alert("de", "M", _t(1, 10, 0))]
    df = _alerts(docs)
    assert list(zip(df["lang"], df["topic"], strict=True)) == [("de", "M"), ("en", "A"), ("en", "Z"), ("fr", "B")]


# ------------------------------------------------------------------ 2. languages


def test_language_lead_names_the_first_language_and_how_far_behind_the_others_are():
    docs = [
        alert("en", "Quake", _t(1, 10, 0), topic_id="Q1"),
        alert("en", "Quake", _t(1, 10, 5), topic_id="Q1"),            # a later window of the leader changes nothing
        alert("es", "Terremoto", _t(1, 10, 10), topic_id="Q1"),
        alert("fr", "Seisme", _t(1, 10, 25), topic_id="Q1"),
    ]
    res = language_lead(_alerts(docs))
    assert (res["topics_alerted_in_2plus_languages"], res["topics_counted"], res["ties"]) == (1, 1, 0)
    assert [r["lang"] for r in res["per_language"]] == ["en", "es", "fr"]
    per = {r["lang"]: r for r in res["per_language"]}
    assert per["en"]["alerted_first_alone"] == 1 and per["en"]["topics"] == 1
    assert per["es"]["median_minutes_behind_leader"] == 10.0
    assert per["fr"]["median_minutes_behind_leader"] == 25.0
    assert res["leader_follower_pairs"] == [
        {"leader": "en", "follower": "es", "topics": 1, "median_lag_min": 10.0},
        {"leader": "en", "follower": "fr", "topics": 1, "median_lag_min": 25.0},
    ]
    assert "en alerted first alone on 1" in res["headline"]
    assert "median lag 10.0 min" in res["takeaway"]


def test_a_tie_within_one_window_is_not_a_win():
    docs = [alert("en", "X", _t(1, 12, 0), topic_id="Q2"), alert("de", "X", _t(1, 12, 0), topic_id="Q2")]
    res = language_lead(_alerts(docs))
    assert (res["topics_counted"], res["ties"]) == (1, 1)
    per = {r["lang"]: r for r in res["per_language"]}
    assert per["en"]["alerted_first_alone"] == 0 and per["en"]["alerted_first_tied"] == 1
    assert per["de"]["alerted_first_alone"] == 0 and per["de"]["alerted_first_tied"] == 1
    assert res["leader_follower_pairs"] == []
    assert "no language alerted first alone" in res["takeaway"]
    assert "Every counted topic was a tie" in res["takeaway"]


@pytest.mark.parametrize("es_time, counted", [(_t(2, 10, 0), 1), (_t(2, 10, 5), 0)])
def test_alerts_more_than_the_gap_apart_are_different_events(es_time, counted):
    docs = [alert("en", "Q", _t(1, 10, 0), topic_id="Q3"), alert("es", "Q", es_time, topic_id="Q3")]
    res = language_lead(_alerts(docs))                    # the default gap is 24 hours, and exactly 24 h still counts
    assert res["topics_alerted_in_2plus_languages"] == 1
    assert res["topics_counted"] == counted


def test_the_gap_can_be_changed():
    docs = [alert("en", "Q", _t(1, 10, 0), topic_id="Q3"), alert("es", "Q", _t(1, 12, 0), topic_id="Q3")]
    assert language_lead(_alerts(docs), max_gap_hours=3)["topics_counted"] == 1
    assert language_lead(_alerts(docs), max_gap_hours=1)["topics_counted"] == 0


def test_a_topic_alerted_twice_in_one_language_counts_that_language_once():
    docs = [
        alert("en", "Q", _t(1, 10, 0), topic_id="Q4"),
        alert("en", "Q", _t(1, 10, 5), topic_id="Q4"),
        alert("es", "Q", _t(1, 10, 20), topic_id="Q4"),
    ]
    res = language_lead(_alerts(docs))
    per = {r["lang"]: r for r in res["per_language"]}
    assert per["en"]["topics"] == 1 and per["es"]["followed"] == 1
    assert per["es"]["median_minutes_behind_leader"] == 20.0


def test_alerts_without_a_wikidata_id_are_never_linked_across_languages():
    docs = [alert("en", "Same", _t(1, 9, 0)), alert("es", "Same", _t(1, 9, 5))]
    res = language_lead(_alerts(docs))
    assert (res["alert_windows"], res["alerts_with_topic_id"]) == (2, 0)
    assert res["topics_alerted_in_2plus_languages"] == 0
    assert res["per_language"] == [] and res["leader_follower_pairs"] == []
    assert "No topic was alerted in more than one language" in res["headline"]
    assert "within 24 hours" in res["takeaway"]
    assert "0 of 2 alert windows carry a Wikidata ID" in res["takeaway"]


def test_language_lead_is_deterministic():
    docs = [alert("en", "Q", _t(1, 10, 0), topic_id="Q1"), alert("fr", "Q", _t(1, 10, 10), topic_id="Q1"),
            alert("de", "Q", _t(1, 10, 10), topic_id="Q1")]
    a = json.dumps(language_lead(_alerts(docs)), sort_keys=True)
    b = json.dumps(language_lead(_alerts(list(reversed(docs)))), sort_keys=True)
    assert a == b


# ------------------------------------------------------------------ 3. countries


COUNTRY_DOCS = [
    alert("en", "Paris attacks", _t(1, 10, 0), topic_id="Q1", country="France"),
    alert("fr", "Attentats", _t(1, 10, 5), topic_id="Q1", country="France"),      # same item: one topic
    alert("en", "Tokyo", _t(1, 11, 0), topic_id="Q2", country="Japan"),
    alert("en", "Osaka", _t(1, 11, 5), topic_id="Q3", country="Japan"),
    alert("en", "Mixed", _t(1, 12, 0), topic_id="Q4", country="Peru"),
    alert("en", "Mixed", _t(1, 12, 5), topic_id="Q4", country="Chile"),           # a tie goes to the first name
    alert("en", "Nowhere", _t(1, 13, 0), topic_id="Q5"),
    alert("en", "Blank", _t(1, 13, 5), topic_id="", country="  "),
]


def test_country_attention_counts_each_topic_once_and_ranks_by_topics_then_name():
    res = country_attention(_alerts(COUNTRY_DOCS), top=2)
    assert (res["topics"], res["topics_with_country"], res["share_with_country"], res["countries"]) == (6, 4, 0.6667, 3)
    assert res["top"] == [
        {"country": "Japan", "topics": 2, "share_of_known": 0.5},
        {"country": "Chile", "topics": 1, "share_of_known": 0.25},
    ]
    assert res["other_countries_topics"] == 1                                       # France is cut off by top=2
    assert res["headline"] == "Japan had the most alerted topics (2 of 4 with a country; 2 of 6 topics have no country)."
    assert "Japan had the most alerted topics (2 of 4 with a country, 50%)" in res["takeaway"]
    assert "Only 4 of 6 topics (67%) have a country" in res["takeaway"]


def test_country_attention_when_no_topic_has_a_country():
    res = country_attention(_alerts([alert("en", "A", _t(1, 10, 0), topic_id="Q1")]))
    assert res["top"] == [] and res["topics_with_country"] == 0 and res["topics"] == 1
    assert res["headline"] == "No alerted topic has a country."
    assert "0 of 1 topics have one" in res["takeaway"]


# ------------------------------------------------------------------ 1. categories


def _gt(rows):
    return pd.DataFrame(rows, columns=["date", "title", "category", "rubric"])


def _windows(rows):
    """rows: (topic, window_start, first_edit, fire_time) as ISO strings or None."""
    df = pd.DataFrame(rows, columns=["topic", "window_start", "first_edit", "fire_time"])
    for c in ("window_start", "first_edit", "fire_time"):
        df[c] = pd.to_datetime(df[c], utc=True)
    return df


GT = _gt([
    (D1, "Quake", "Disasters", False),
    (D1, "Quiet", "Disasters", False),
    (D1, "Vote", "Politics", False),
    (D1, "UK", "Politics", False),
    (D1, "Match", "Sports", False),
    (D1, "Late", "Sports", False),
    (D1, "Orphan", "  ", False),
    (D1, "Gaza war", "Politics", True),            # an ongoing-story label: never counted
])
CANON = {"UK": "United Kingdom"}
WINDOWS = _windows([
    ("Quake", _t(1, 10, 0), _t(1, 10, 0), _t(1, 10, 6)),                    # 6 min
    ("Quake", _t(1, 11, 0), _t(1, 11, 0), _t(1, 11, 30)),                   # a later window: the first one decides
    ("Vote", _t(2, 0, 5), _t(2, 0, 5), _t(2, 0, 15)),                       # next day still counts: 10 min
    ("United Kingdom", _t(1, 12, 0), _t(1, 12, 0), _t(1, 12, 12)),          # alerted under the canonical title: 12 min
    ("Match", _t(1, 14, 0), _t(1, 14, 0), None),                            # alerted, but no fire time to measure
    ("Late", _t(3, 10, 0), _t(3, 10, 0), _t(3, 10, 5)),                     # two days later: not an alert for Dec 1
    ("Unrelated", _t(1, 8, 0), _t(1, 8, 0), _t(1, 8, 4)),                   # not on the portal
])


def test_category_speed_counts_alerts_on_the_portal_day_or_the_next_and_resolves_titles():
    res = category_speed(GT, CANON, WINDOWS, [D1])
    assert res["days"] == ["2026-12-01"]
    assert (res["portal_articles"], res["alerted_articles"]) == (7, 4)       # Quake, Vote, UK, Match
    by_cat = {c["category"]: c for c in res["categories"]}
    assert by_cat["Disasters"] == {"category": "Disasters", "articles": 2, "alerted": 1, "alerted_share": 0.5,
                                   "delay_n": 1, "delay_median_min": 6.0}
    assert by_cat["Politics"] == {"category": "Politics", "articles": 2, "alerted": 2, "alerted_share": 1.0,
                                  "delay_n": 2, "delay_median_min": 11.0}
    assert by_cat["Sports"]["alerted"] == 1 and by_cat["Sports"]["delay_n"] == 0
    assert by_cat["Sports"]["delay_median_min"] is None
    assert by_cat["(no category)"]["articles"] == 1 and by_cat["(no category)"]["alerted"] == 0


def test_category_speed_orders_fastest_first_and_unmeasured_categories_last_by_name():
    res = category_speed(GT, CANON, WINDOWS, [D1])
    assert [c["category"] for c in res["categories"]] == ["Disasters", "Politics", "(no category)", "Sports"]


def test_category_speed_headline_and_takeaway_say_the_ordering_is_anecdotal():
    res = category_speed(GT, CANON, WINDOWS, [D1])
    assert res["headline"] == ("4 of 7 portal articles were alerted; "
                               "the fastest category was Disasters (median 6.0 min, n=1).")
    assert "Disasters alerted fastest (median 6.0 min, n=1) and Politics slowest (median 11.0 min, n=2)" in res["takeaway"]
    assert "anecdotal" in res["takeaway"]


def test_category_speed_without_matching_alerts():
    nothing = pd.DataFrame({c: pd.to_datetime(pd.Series([], dtype=object), utc=True)
                            for c in ("window_start", "first_edit", "fire_time")})
    nothing.insert(0, "topic", pd.Series([], dtype=object))
    res = category_speed(GT, CANON, nothing, [D1])
    assert (res["portal_articles"], res["alerted_articles"]) == (7, 0)
    assert all(c["delay_median_min"] is None for c in res["categories"])
    assert res["headline"].endswith("no category has an alerted article, so no delay can be compared.")
    assert "No category has a measurable delay" in res["takeaway"]


# ------------------------------------------------------------------ 1. categories, from files (run_categories)


def _write_portal(gt_dir):
    gt_dir.mkdir(parents=True)
    pd.DataFrame({
        "date": [D1, D1], "lang": ["en", "en"], "title": ["Quake", "UK"],
        "text": ["An earthquake strikes", "The UK acts"],
        "category": ["Disasters and accidents", "Politics and elections"],
    }).to_parquet(gt_dir / "part-0.parquet", index=False)


def _burst(topic, hh, mm, n=6):
    return [(f"{topic}-{i}", topic, f"2026-12-01T{hh:02d}:{mm:02d}:{i:02d}Z", f"user{i}", False) for i in range(n)]


def _write_events(root):
    leaf = root / "source=wikipedia" / "lang=en" / "date=2026-12-01"
    leaf.mkdir(parents=True)
    rows = _burst("Quake", 10, 0) + _burst("United Kingdom", 12, 0)
    pd.DataFrame(rows, columns=["event_id", "topic", "event_time", "user", "is_bot"]).to_parquet(
        leaf / "part-0.parquet", index=False)


def _doc(lang, topic, hh):
    return {"lang": lang, "topic": topic, "window_start": f"2026-12-01T{hh:02d}:00:00Z",
            "window_end": f"2026-12-01T{hh:02d}:15:00Z", "baseline_mean": 0.5, "baseline_std": 1.0}


DOCS = [_doc("en", "Quake", 10), _doc("en", "United Kingdom", 12), _doc("fr", "Seisme", 10)]
DETECTION = {"min_unique_users": 3, "min_score": 4.0, "min_std": 1.0}


def _categories_setup(tmp_path):
    _write_portal(tmp_path / "ground_truth")
    _write_events(tmp_path / "events")
    cfg = {"portal": {"output_dir": str(tmp_path / "ground_truth")},
           "archiver": {"output_dir": str(tmp_path / "events")}, "detection": dict(DETECTION)}
    args = Namespace(start=D1, end=D1, lang="en", ignore_reverts=False, no_wikidata=True, alerts=None, snapshot=None)
    return args, cfg


def test_run_categories_without_the_title_cache_matches_titles_as_written_and_says_so(tmp_path, capsys):
    args, cfg = _categories_setup(tmp_path)
    res = run_categories(args, cfg, DOCS)
    assert res["titles_resolved"] is False
    assert (res["portal_articles"], res["alerted_articles"]) == (2, 1)     # "UK" is not matched to "United Kingdom"
    assert "matched as written" in capsys.readouterr().err
    by_cat = {c["category"]: c for c in res["categories"]}
    assert by_cat["Disasters and accidents"]["delay_median_min"] == 0.07   # fires on the 5th edit, 4 s after the first


def test_run_categories_with_the_title_cache_resolves_redirects(tmp_path):
    args, cfg = _categories_setup(tmp_path)
    (tmp_path / "ground_truth" / "canonical_en.json").write_text(
        json.dumps({"Quake": "Quake", "UK": "United Kingdom"}), encoding="utf-8")
    res = run_categories(args, cfg, DOCS)
    assert res["titles_resolved"] is True
    assert (res["portal_articles"], res["alerted_articles"]) == (2, 2)


def test_run_categories_finds_the_title_cache_in_the_configured_portal_directory_for_a_snapshot(tmp_path):
    args, cfg = _categories_setup(tmp_path)
    cache_dir = tmp_path / "configured_portal"
    cache_dir.mkdir()
    (cache_dir / "canonical_en.json").write_text(json.dumps({"UK": "United Kingdom"}), encoding="utf-8")
    cfg["portal"]["canonical_dir"] = str(cache_dir)       # what resolve_snapshot sets
    args.snapshot = tmp_path / "snap.tar.gz"
    res = run_categories(args, cfg, DOCS)
    assert res["titles_resolved"] is True and res["alerted_articles"] == 2


# ------------------------------------------------------------------ snapshots


def test_resolve_snapshot_points_the_config_at_the_extracted_tables(tmp_path):
    snap = _snapshot(tmp_path / "snap.tar.gz", {
        "events/source=wikipedia/lang=en/date=2026-12-01/part-1.parquet": b"x",
        "ground_truth/part-0.parquet": b"x",
        "alerts.jsonl": b'{"run_id": "live"}\n',
    })
    out = tmp_path / "out"
    out.mkdir()
    cfg = {"portal": {"output_dir": "data/ground_truth"}, "archiver": {"output_dir": "data/events"},
           "mongo": {"uri": "mongodb://example"}}
    alerts_file, resolved = resolve_snapshot(snap, out, cfg)
    assert alerts_file == out / "alerts.jsonl"
    assert resolved["archiver"]["output_dir"] == str(out / "events")
    assert resolved["portal"]["output_dir"] == str(out / "ground_truth")
    assert resolved["portal"]["canonical_dir"] == "data/ground_truth"
    assert resolved["mongo"] == {"uri": "mongodb://example"}
    assert cfg["portal"] == {"output_dir": "data/ground_truth"}           # the caller's config is left alone


def test_resolve_snapshot_accepts_no_config(tmp_path):
    snap = _snapshot(tmp_path / "snap.tar.gz", {
        "events/source=wikipedia/lang=en/date=2026-12-01/part-1.parquet": b"x",
        "ground_truth/part-0.parquet": b"x",
        "alerts.jsonl": b"\n",
    })
    out = tmp_path / "out"
    out.mkdir()
    _, resolved = resolve_snapshot(snap, out, None)
    assert resolved["portal"]["canonical_dir"] is None
    assert resolved["archiver"]["output_dir"] == str(out / "events")


def test_resolve_snapshot_names_what_is_missing(tmp_path):
    snap = _snapshot(tmp_path / "snap.tar.gz", {"events/source=wikipedia/lang=en/date=2026-12-01/part-1.parquet": b"x"})
    out = tmp_path / "out"
    out.mkdir()
    with pytest.raises(ValueError, match="missing ground_truth/, alerts.jsonl"):
        resolve_snapshot(snap, out, {})


# ------------------------------------------------------------------ loading alerts


def test_load_alert_docs_reads_one_run_from_a_jsonl_file(tmp_path):
    f = tmp_path / "alerts.jsonl"
    f.write_text("\n".join([
        json.dumps({"run_id": "live", "topic": "A"}),
        json.dumps({"run_id": "replay", "topic": "B"}),
        "   ",
        json.dumps({"topic": "C"}),                    # no run_id: taken to belong to the requested run
    ]) + "\n", encoding="utf-8")
    docs = load_alert_docs(Namespace(alerts=f, run_id="live"), None)
    assert [d["topic"] for d in docs] == ["A", "C"]


# ------------------------------------------------------------------ charts


def test_bar_chart_png_writes_the_same_png_every_time(tmp_path, pil):
    first, second = tmp_path / "a.png", tmp_path / "nested" / "b.png"
    for path in (first, second):
        bar_chart_png(path, "A title", ["short", "a longer label"], [3.0, 1.0], ["3 (n=1)", "1"], "axis", footer="foot")
    assert first.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"
    assert first.read_bytes() == second.read_bytes()
    with pil.open(first) as im:
        assert im.size[0] >= 720


def test_bar_chart_png_with_no_bars_still_writes_a_file(tmp_path, pil):
    path = tmp_path / "empty.png"
    bar_chart_png(path, "Nothing", [], [], [], "axis", footer="No data.")
    assert path.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"


def test_every_analysis_result_can_be_charted(tmp_path, pil):
    linked = [alert("en", "Q", _t(1, 10, 0), topic_id="Q1"), alert("es", "Q", _t(1, 10, 10), topic_id="Q1")]
    chart_languages(language_lead(_alerts(linked)), tmp_path / "languages.png")
    chart_languages(language_lead(_alerts([alert("en", "A", _t(1, 9, 0))])), tmp_path / "languages_none.png")
    chart_countries(country_attention(_alerts(COUNTRY_DOCS)), tmp_path / "countries.png")
    chart_countries(country_attention(_alerts([alert("en", "A", _t(1, 9, 0), topic_id="Q9")])), tmp_path / "countries_none.png")
    res = category_speed(GT, CANON, WINDOWS, [D1])
    chart_categories(res, tmp_path / "categories.png")
    chart_categories({**res, "titles_resolved": False}, tmp_path / "categories_unresolved.png")
    assert len(list(tmp_path.glob("*.png"))) == 6


# ------------------------------------------------------------------ command line


def _cli(monkeypatch, *argv):
    monkeypatch.setattr(sys, "argv", ["eval.insights", *argv])
    main()


def _alerts_file(tmp_path):
    f = tmp_path / "alerts.jsonl"
    docs = [
        {**alert("en", "Quake", _t(1, 10, 0), topic_id="Q1", country="Japan"), "run_id": "live"},
        {**alert("es", "Terremoto", _t(1, 10, 10), topic_id="Q1", country="Japan"), "run_id": "live"},
        {**alert("en", "Other run", _t(1, 11, 0), topic_id="Q2", country="Peru"), "run_id": "replay"},
        {**alert("fr", "Other run", _t(1, 11, 5), topic_id="Q2", country="Peru"), "run_id": "replay"},
    ]
    f.write_text("\n".join(json.dumps(d) for d in docs) + "\n", encoding="utf-8")
    return f


def test_cli_writes_numbers_and_chart_for_one_run_from_a_jsonl_file(tmp_path, monkeypatch, capsys, pil):
    f = _alerts_file(tmp_path)
    common = ["--run-id", "live", "--start", "2026-12-01", "--end", "2026-12-05", "--alerts", str(f),
              "--fig-dir", str(tmp_path / "figs"), "--out-dir", str(tmp_path / "out")]
    _cli(monkeypatch, "languages", *common)
    _cli(monkeypatch, "countries", *common)
    languages = json.loads((tmp_path / "out" / "insights_languages_live_2026-12-01_2026-12-05.json").read_text(encoding="utf-8"))
    countries = json.loads((tmp_path / "out" / "insights_countries_live_2026-12-01_2026-12-05.json").read_text(encoding="utf-8"))
    assert languages["topics_counted"] == 1 and languages["alert_windows"] == 2     # the replay run is left out
    assert countries["topics"] == 1 and countries["top"][0]["country"] == "Japan"
    assert (tmp_path / "figs" / "insight_languages.png").exists()
    assert (tmp_path / "figs" / "insight_countries.png").exists()
    out = capsys.readouterr().out
    assert "takeaway (languages):" in out and "=== takeaways ===" in out


def test_cli_warns_about_fewer_than_five_days(tmp_path, monkeypatch, capsys, pil):
    f = _alerts_file(tmp_path)
    _cli(monkeypatch, "countries", "--start", "2026-12-01", "--end", "2026-12-02", "--alerts", str(f),
         "--fig-dir", str(tmp_path / "figs"), "--out-dir", str(tmp_path / "out"))
    assert "the task asks for at least 5" in capsys.readouterr().err


def test_cli_rejects_an_end_before_the_start(tmp_path, monkeypatch):
    with pytest.raises(SystemExit) as exc:
        _cli(monkeypatch, "languages", "--start", "2026-12-05", "--end", "2026-12-01",
             "--alerts", str(tmp_path / "none.jsonl"))
    assert exc.value.code == 2


def test_cli_reads_alerts_straight_from_a_snapshot(tmp_path, monkeypatch, pil):
    alerts = _alerts_file(tmp_path).read_bytes()
    snap = _snapshot(tmp_path / "snap.tar.gz", {
        "events/source=wikipedia/lang=en/date=2026-12-01/part-1.parquet": b"x",
        "ground_truth/part-0.parquet": b"x",
        "alerts.jsonl": alerts,
    })
    _cli(monkeypatch, "countries", "--snapshot", str(snap), "--start", "2026-12-01", "--end", "2026-12-05",
         "--fig-dir", str(tmp_path / "figs"), "--out-dir", str(tmp_path / "out"))
    res = json.loads((tmp_path / "out" / "insights_countries_live_2026-12-01_2026-12-05.json").read_text(encoding="utf-8"))
    assert res["topics"] == 1 and res["top"][0]["country"] == "Japan"


def test_cli_refuses_a_snapshot_that_is_missing_or_incomplete(tmp_path, monkeypatch):
    with pytest.raises(SystemExit) as gone:
        _cli(monkeypatch, "countries", "--snapshot", str(tmp_path / "nope.tar.gz"),
             "--start", "2026-12-01", "--end", "2026-12-05")
    assert gone.value.code == 2
    partial = _snapshot(tmp_path / "partial.tar.gz", {"alerts.jsonl": b"\n"})
    with pytest.raises(SystemExit) as incomplete:
        _cli(monkeypatch, "countries", "--snapshot", str(partial), "--start", "2026-12-01", "--end", "2026-12-05",
             "--out-dir", str(tmp_path / "out"))
    assert incomplete.value.code == 2
