"""History conversion (T2): dump rows -> TextEvents, Spark vs plain Python vs MapReduce.

Runs on tests/fixtures/history_sample.tsv, a 1,000-line synthetic dump, with no network and no
Hadoop (the MapReduce programs are run as a local pipe: mapper | sort | reducer, which is the
contract Hadoop Streaming gives them).
"""
import os
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from batch import history
from batch.baselines import compute_baselines
from batch.history_check import (
    compare_outputs,
    fidelity,
    replace_section,
    validate_events_dir,
)
from batch.history_format import (
    COL,
    DUMP_COLUMNS,
    EVENT_FIELDS,
    check_columns,
    convert_fields,
    convert_line,
    parse_bound,
    validate_event,
)
from batch.history_format import hash_user as hash_user_mr
from common.config import load_config
from common.schema import TextEvent, hash_user
from eval.replay import iter_events

FIXTURE = Path(__file__).parent / "fixtures" / "history_sample.tsv"
ROOT = Path(__file__).resolve().parent.parent
SALT = "s"
LANGS = ["en", "es", "de", "fr"]
START, END = "2026-11-01", "2026-12-01"


def _lines() -> list[str]:
    return FIXTURE.read_text(encoding="utf-8").splitlines()


def _oracle(**bounds) -> dict:
    """Expected output from the plain-Python rules, one row per event_id."""
    out = {}
    for line in _lines():
        ev = convert_line(line, salt=SALT, langs=LANGS, **bounds)
        if ev is not None:
            out.setdefault(ev["event_id"], ev)
    return out


def _spark_rows(spark, **bounds) -> list[dict]:
    raw = spark.read.text(str(FIXTURE))
    df = history.convert(raw, salt=SALT, langs=LANGS, **bounds)
    return [r.asDict() for r in df.collect()]


# ---- the fixture and the column list -------------------------------------------------------


def test_fixture_has_1000_lines_and_columns_are_consistent():
    assert len(_lines()) == 1000
    assert len(DUMP_COLUMNS) == len(set(DUMP_COLUMNS))
    assert COL["wiki_db"] == 0
    assert set(EVENT_FIELDS) == set(TextEvent.__dataclass_fields__)
    # the well-formed fixture rows pass the column sanity check, a shifted layout does not
    rows = [line.split("\t") for line in _lines()[:300] if line.count("\t") == len(DUMP_COLUMNS) - 1]
    assert check_columns(rows) == []
    inserted = [r[:4] + ["x"] + r[4:] for r in rows]  # one extra column: width differs
    assert any("columns" in problem for problem in check_columns(inserted))
    swapped = []  # same width, two columns exchanged: values stop looking like ids / titles
    for r in rows:
        r = list(r)
        a, b = COL["revision_id"], COL["page_title_historical"]
        r[a], r[b] = r[b], r[a]
        swapped.append(r)
    assert any("revision_id" in problem for problem in check_columns(swapped))


def test_user_hash_matches_the_live_collectors():
    assert hash_user_mr("Alice", "s") == hash_user("Alice", "s")


# ---- the rules, one hand-written case at a time (first lines of the fixture) ---------------


def _golden(n: int, **kw):
    return convert_line(_lines()[n - 1], salt=SALT, langs=LANGS, **kw)


def test_edit_mapping_matches_the_live_collector_test():
    ev = _golden(1)
    assert ev == {
        "event_id": "hist-enwiki-1001",
        "source": "wikipedia",
        "event_time": "2026-11-30T12:00:05Z",
        "ingest_time": "2026-11-30T12:00:05Z",
        "lang": "en",
        "topic": "2026 Example Earthquake",  # underscores -> spaces, as the live stream gives titles
        "user": hash_user("Alice", SALT),
        "is_bot": False,
        "action": "edit",
        "topic_id": None,
        "size_delta": 600,
        "text": "update casualty figures",
        "url": None,
    }


def test_new_page_bot_anonymous_and_fallbacks():
    new = _golden(2)
    assert (new["action"], new["lang"], new["size_delta"], new["topic"]) == (
        "new", "fr", 1200, "Tremblement de terre d'exemple",
    )
    bot = _golden(3)
    assert bot["is_bot"] is True and bot["size_delta"] == -10 and bot["text"] is None
    anon = _golden(10)
    assert anon["user"] == hash_user("192.0.2.1", SALT) and anon["topic"] == "Köln"
    assert anon["text"] == 'Rv "vandalism" \\ zurück\nzweite Zeile\tTab'
    fallback = _golden(11)  # no historical user or title: use the current ones
    assert fallback["user"] == hash_user("Zed", SALT) and fallback["topic"] == "Fallback Title"
    assert fallback["size_delta"] is None
    assert _golden(20)["action"] == "new"  # empty parent id counts as a creation, like 0


@pytest.mark.parametrize(
    "n",
    [4, 5, 6, 7, 8, 9, 13, 14, 15],
    ids=["talk-ns", "page-event", "other-lang", "not-wikipedia", "no-user", "bad-id",
         "not-create", "user-event", "short-row"],
)
def test_rows_that_must_be_dropped(n):
    assert _golden(n) is None


def test_time_bounds_start_inclusive_end_exclusive():
    kw = {"start": parse_bound(START), "end": parse_bound(END)}
    assert _golden(16, **kw) is not None   # 2026-11-30 23:59:59
    assert _golden(17, **kw) is None       # 2026-12-01 00:00:00
    assert _golden(18, **kw) is None       # 2026-10-31 23:59:59
    assert _golden(17) is not None         # no bounds: kept
    assert parse_bound("2026-11-01") == "2026-11-01T00:00:00Z"
    assert parse_bound("2026-11-01T06:30:00Z") == "2026-11-01T06:30:00Z"
    with pytest.raises(ValueError):
        parse_bound("tomorrow")


# ---- Spark == plain Python ------------------------------------------------------------------


@pytest.mark.parametrize("bounds", [{}, {"start": START, "end": END}], ids=["all", "window"])
def test_spark_conversion_equals_the_python_rules(spark, bounds):
    got = {r["event_id"]: {f: r[f] for f in EVENT_FIELDS} for r in _spark_rows(spark, **bounds)}
    expected = _oracle(**{k: parse_bound(v) for k, v in bounds.items()})
    assert len(expected) > 300  # the fixture exercises the job, not just the filters
    assert got.keys() == expected.keys()
    assert got == expected


def test_every_output_row_is_valid_and_only_articles(spark):
    rows = _spark_rows(spark)
    assert rows and all(not validate_event({f: r[f] for f in EVENT_FIELDS}) for r in rows)
    ids = {r["event_id"] for r in rows}
    not_articles = {
        f"hist-{f[0]}-{f[COL['revision_id']]}"
        for f in (line.split("\t") for line in _lines())
        if len(f) == len(DUMP_COLUMNS) and f[COL["event_entity"]] == "revision"
        and f[COL["page_namespace_historical"]] != "0"
    }
    assert not_articles and not (ids & not_articles)
    assert {r["action"] for r in rows} == {"edit", "new"}
    assert len(ids) == len(rows)  # the duplicate fixture line became one row


# ---- the output layout, and the programs that read it ---------------------------------------


def test_output_layout_is_readable_by_replay_baselines_and_the_checker(spark, tmp_path):
    out = tmp_path / "events_history"
    raw = spark.read.text(str(FIXTURE))
    history.write_events(history.convert(raw, salt=SALT, langs=LANGS, start=START, end=END), out)

    part = out / "source=wikipedia" / "lang=de"
    assert part.is_dir()
    for day_dir in part.glob("date=*"):
        assert len(list(day_dir.glob("*.parquet"))) == 1  # one file per (lang, date)

    replayed = list(iter_events(out, start="2026-11-29", end="2026-12-01"))
    assert replayed and all(list(e) == list(EVENT_FIELDS) for e in replayed)
    assert [e["event_time"] for e in replayed] == sorted(e["event_time"] for e in replayed)

    baselines = compute_baselines(spark.read.option("basePath", str(out)).parquet(str(out)), load_config())
    assert baselines.count() >= 0  # runs on the converted table without error

    result = validate_events_dir(out)
    assert result["rows"] == len(replayed)
    assert result["invalid_rows"] == 0 and result["valid_percent"] == 100.0
    assert result["duplicate_event_ids"] == 0
    assert result["per_lang"]["de"]["days"] >= 1


def test_refuses_to_write_into_the_live_archive(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    live = load_config()["archiver"]["output_dir"]
    monkeypatch.setattr(sys, "argv", ["history", "--input", str(FIXTURE), "--output", live])
    with pytest.raises(SystemExit, match="live archive"):
        history.main()


# ---- MapReduce == Spark ---------------------------------------------------------------------


def _run_mapreduce(tmp_path: Path, *mapper_args: str) -> Path:
    """mapper | sort | reducer, the same contract Hadoop Streaming gives the two programs."""
    env = {**os.environ, "WIKIPULSE_SALT": SALT}
    mapped = subprocess.run(
        [sys.executable, str(ROOT / "batch/mr/mapper.py"), "--langs", ",".join(LANGS), *mapper_args],
        input=FIXTURE.read_bytes(), capture_output=True, check=True, env=env,
    ).stdout
    shuffled = b"\n".join(sorted(mapped.split(b"\n")[:-1])) + b"\n"  # bytewise, like LC_ALL=C sort
    reduced = subprocess.run(
        [sys.executable, str(ROOT / "batch/mr/reducer.py")],
        input=shuffled, capture_output=True, check=True,
    ).stdout
    out = tmp_path / "mr_out"
    out.mkdir()
    (out / "part-00000").write_bytes(reduced)
    (out / "_SUCCESS").write_bytes(b"")
    return out


def test_mapreduce_output_equals_spark_output(spark, tmp_path):
    spark_out = tmp_path / "spark_out"
    raw = spark.read.text(str(FIXTURE))
    history.write_events(
        history.convert(raw, salt=SALT, langs=LANGS, start=START, end=END), spark_out
    )
    mr_out = _run_mapreduce(tmp_path, "--start", START, "--end", END)
    result = compare_outputs(spark_out, mr_out)
    assert result["spark_rows"] == result["mapreduce_rows"] > 300
    assert result["id_mismatches"] == 0 and result["rows_with_different_values"] == 0


def test_compare_notices_a_difference(spark, tmp_path):
    spark_out = tmp_path / "spark_out"
    history.write_events(
        history.convert(spark.read.text(str(FIXTURE)), salt=SALT, langs=LANGS), spark_out
    )
    mr_out = _run_mapreduce(tmp_path, "--start", START, "--end", END)  # window drops Dec 1 rows
    result = compare_outputs(spark_out, mr_out)
    assert result["only_in_spark"] > 0 and result["only_in_mapreduce"] == 0


def test_mapper_needs_the_salt(tmp_path):
    env = {k: v for k, v in os.environ.items() if k != "WIKIPULSE_SALT"}
    proc = subprocess.run(
        [sys.executable, str(ROOT / "batch/mr/mapper.py"), "--langs", "en"],
        input=b"", capture_output=True, env=env, check=False,
    )
    assert proc.returncode != 0 and b"WIKIPULSE_SALT" in proc.stderr


def test_reducer_keeps_one_row_per_key(tmp_path):
    proc = subprocess.run(
        [sys.executable, str(ROOT / "batch/mr/reducer.py")],
        input=b"a\t1\na\t1\nb\t2\n", capture_output=True, check=True,
    )
    assert proc.stdout == b"a\t1\nb\t2\n"


# ---- fidelity against the live archive and the doc updater ---------------------------------


def _write_events(root: Path, rows: list[tuple[str, str, str]]) -> None:
    for event_id, event_time, lang in rows:
        part = root / "source=wikipedia" / f"lang={lang}" / f"date={event_time[:10]}"
        part.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.table({"event_id": [event_id], "event_time": [event_time]}),
            part / f"part-{event_id}.parquet",
        )


def test_fidelity_counts_only_the_window_the_live_archive_covers(tmp_path):
    live, hist = tmp_path / "live", tmp_path / "hist"
    # live archive starts at 12:00:30 -> window starts 12:01:00; one live row is a duplicate id
    _write_events(live, [("l1", "2026-11-30T12:00:30Z", "en"), ("l2", "2026-11-30T12:05:00Z", "en"),
                         ("l2", "2026-11-30T12:05:00Z", "en"), ("l3", "2026-11-30T13:00:00Z", "de")])
    _write_events(hist, [("h0", "2026-11-30T11:00:00Z", "en"), ("h1", "2026-11-30T12:00:30Z", "en"),
                         ("h2", "2026-11-30T12:05:00Z", "en"), ("h3", "2026-11-30T13:00:00Z", "de")])
    res = fidelity(str(hist), str(live), "2026-11-30", ["en", "de"], tolerance=5.0)
    assert res["window_start"] == "2026-11-30T12:01:00Z"
    assert res["languages"]["en"]["live_events"] == 1   # l1 is before the window; duplicate l2 counted once
    assert res["languages"]["en"]["history_events"] == 1
    assert res["languages"]["de"]["difference_percent"] == 0.0
    assert res["languages"]["de"]["within_tolerance"] is True


def test_replace_section(tmp_path):
    doc = tmp_path / "d.md"
    doc.write_text("a\n<!-- X:START -->\nold\n<!-- X:END -->\nb\n", encoding="utf-8")
    replace_section(doc, "X", "new line")
    assert doc.read_text(encoding="utf-8") == "a\n<!-- X:START -->\nnew line\n<!-- X:END -->\nb\n"
    with pytest.raises(SystemExit):
        replace_section(doc, "MISSING", "x")


# A row copied from the real 2026-11 dewiki dump (78 columns), as printed by
# `python -m batch.history_check columns`. It pins the column layout to the real file.
REAL_DEWIKI_ROW = {
    1: "dewiki", 3: "revision", 4: "create", 5: "2026-01-01 00:00:00.0",
    6: "Tippfehler im Buchtitel korrigiert.", 7: "4425716", 8: "75956115",
    9: "Graph Pixel", 10: "Graph Pixel", 13: "autoreview,editor", 14: "autoreview,editor",
    17: "true", 18: "false", 19: "false", 20: "false", 21: "false", 22: "true", 23: "false",
    24: "2024-06-26 13:27:19.0", 25: "2024-06-26 13:27:20.0", 26: "2024-06-26 14:49:30.0",
    27: "26050", 28: "1126", 29: "365750",
    30: "Visbeker_Braut_und_Bräutigam", 31: "Visbeker_Braut_und_Bräutigam",
    32: "0", 33: "true", 34: "0", 35: "true", 36: "false", 37: "false",
    38: "2004-09-21 10:06:50.0", 39: "2004-09-21 10:06:50.0", 40: "124", 41: "45389422",
    61: "262909679", 62: "247055353", 63: "true", 65: "false", 66: "6647", 67: "-1",
    68: "hvbuvsz17tvc9hcbcmy1dpv23lwerf6", 71: "false", 73: "false", 76: "false", 77: "false",
    78: "wikieditor",
}


def test_real_dewiki_row_converts_as_expected():
    assert len(DUMP_COLUMNS) == 78
    fields = [REAL_DEWIKI_ROW.get(i, "") for i in range(1, 79)]
    assert check_columns([fields]) == []
    ev = convert_fields(fields, salt="s", langs={"de"})
    assert ev is not None
    assert ev["event_id"] == "hist-dewiki-262909679"
    assert ev["event_time"] == "2026-01-01T00:00:00Z"
    assert ev["topic"] == "Visbeker Braut und Bräutigam"
    assert (ev["action"], ev["size_delta"], ev["is_bot"]) == ("edit", -1, False)
    assert ev["text"] == "Tippfehler im Buchtitel korrigiert."
    assert validate_event(ev) == []
    # outside the window it is dropped
    assert convert_fields(fields, salt="s", langs={"de"}, start="2026-11-01", end="2026-12-01") is None


def test_unescape_only_touches_tab_newline_and_carriage_return():
    from batch.history_format import unescape

    assert unescape("a\\nb\\tc\\rd") == "a\nb\tc\rd"
    assert unescape("Ernsts\\Infobox") == "Ernsts\\Infobox"  # a lone backslash stays
    assert unescape("") == ""
