"""Checks around the history conversion. Subcommands:

  columns   <file or URL>        does the dump's column order match batch/history_format.py?
  validate  --events DIR         schema validity, coverage (days per language) of a Parquet events/ dir
  compare   --spark DIR --mr DIR event ids and rows of the Spark output vs the MapReduce output
  fidelity  --history DIR --live DIR --date D --lang en ...   history vs the live archive, per language

validate, compare and fidelity can write their numbers into docs/benchmarks.md (between marker
comments) and to docs/results/*.json, so every number in the doc comes from a command.
"""
from __future__ import annotations

import argparse
import bz2
import hashlib
import io
import json
import os
import re
import sys
import urllib.request
from collections import Counter, defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from batch.history_format import (
    COL,
    DUMP_COLUMNS,
    EVENT_FIELDS,
    check_columns,
    parse_bound,
    validate_event,
)

DEFAULT_DOC = "docs/benchmarks.md"
MAX_FILES = 10_000  # sanity bound when listing MapReduce output files


# ---------------------------------------------------------------- helpers
def replace_section(doc: Path | str, name: str, body: str) -> None:
    """Replace the text between <!-- NAME:START --> and <!-- NAME:END --> in a markdown file."""
    path = Path(doc)
    text = path.read_text(encoding="utf-8")
    start, end = f"<!-- {name}:START -->", f"<!-- {name}:END -->"
    pattern = re.compile(re.escape(start) + r".*?" + re.escape(end), re.DOTALL)
    if not pattern.search(text):
        raise SystemExit(f"{path} has no {start} ... {end} markers")
    path.write_text(pattern.sub(lambda _: f"{start}\n{body.rstrip()}\n{end}", text), encoding="utf-8")


def write_json(path: Path | str, data: dict[str, Any]) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def iter_parquet_rows(events_dir: Path | str, columns: list[str] | None = None) -> Iterator[dict[str, Any]]:
    """All rows of a Hive-partitioned events/ directory (partition columns included)."""
    import pyarrow.dataset as ds

    dataset = ds.dataset(str(events_dir), format="parquet", partitioning="hive")
    for batch in dataset.to_batches(columns=columns):
        yield from batch.to_pylist()


def iter_mr_rows(mr_dir: Path | str) -> Iterator[dict[str, Any]]:
    """Rows from a Hadoop Streaming output directory (part-* files of `event_id<TAB>JSON`)."""
    root = Path(mr_dir)
    files = sorted(p for p in root.iterdir() if p.name.startswith("part-"))[:MAX_FILES]
    if not files:
        raise SystemExit(f"no part-* files in {root}")
    for path in files:
        with open(path, encoding="utf-8", newline="\n") as f:
            for line in f:
                _, _, value = line.rstrip("\n").partition("\t")
                yield json.loads(value)


def row_digest(row: dict[str, Any]) -> bytes:
    return hashlib.md5(
        json.dumps([row.get(f) for f in EVENT_FIELDS], ensure_ascii=False).encode("utf-8")
    ).digest()


# ---------------------------------------------------------------- columns
@contextmanager
def _open_lines(src: str) -> Iterator[io.TextIOWrapper]:
    """Text lines of a (possibly bz2, possibly remote) file; remote files are streamed, not saved."""
    if src.startswith(("http://", "https://")):
        contact = os.environ.get("WIKIPULSE_CONTACT_EMAIL", "unset")
        req = urllib.request.Request(
            src, headers={"User-Agent": f"WikiPulse/0.1 (NYU CS-GY 6513 student project; {contact})"}
        )
        with urllib.request.urlopen(req, timeout=60) as resp, bz2.BZ2File(resp) as raw:
            yield io.TextIOWrapper(raw, encoding="utf-8", errors="replace", newline="\n")
    elif src.endswith(".bz2"):
        with bz2.open(src, "rb") as raw:
            yield io.TextIOWrapper(raw, encoding="utf-8", errors="replace", newline="\n")
    else:
        with open(src, "rb") as raw:
            yield io.TextIOWrapper(raw, encoding="utf-8", errors="replace", newline="\n")


def cmd_columns(args: argparse.Namespace) -> int:
    rows: list[list[str]] = []
    with _open_lines(args.source) as lines:
        for i, line in enumerate(lines):
            if i >= args.rows:
                break
            rows.append(line.rstrip("\n").split("\t"))
    print(f"read {len(rows)} rows; field counts: {dict(Counter(len(r) for r in rows))}")
    print(f"batch/history_format.py expects {len(DUMP_COLUMNS)} columns")
    example = next(
        (r for r in rows if len(r) > COL["event_entity"] and r[COL["event_entity"]] == "revision"),
        rows[0] if rows else [],
    )
    print("\nfirst revision row, field by field (position starts at 1):")
    for i, value in enumerate(example):
        name = DUMP_COLUMNS[i] if i < len(DUMP_COLUMNS) else "?"
        print(f"{i + 1:3d}  {name:46s} {value[:70]!r}")
    problems = check_columns(rows)
    if problems:
        print("\nPROBLEMS:\n  " + "\n  ".join(problems))
        return 1
    print("\nOK: columns look consistent with batch/history_format.py")
    return 0


# ---------------------------------------------------------------- validate
def _consecutive_days(days: list[str]) -> int:
    best = run = 0
    prev: date | None = None
    for d in sorted(days):
        cur = date.fromisoformat(d)
        run = run + 1 if prev is not None and cur - prev == timedelta(days=1) else 1
        best = max(best, run)
        prev = cur
    return best


def validate_events_dir(events_dir: Path | str) -> dict[str, Any]:
    total = 0
    invalid = 0
    problems: Counter[str] = Counter()
    seen: set[str] = set()
    dupes = 0
    days: dict[str, set[str]] = defaultdict(set)
    per_lang: Counter[str] = Counter()
    for row in iter_parquet_rows(events_dir):
        total += 1
        issues = validate_event(row)
        if row["event_time"][:10] != row["date"]:
            issues.append("partition date differs from event_time")
        if row["lang"] is None or row["source"] != "wikipedia":
            issues.append("bad partition")
        if row["event_id"] in seen:
            dupes += 1
        seen.add(row["event_id"])
        if issues:
            invalid += 1
            problems.update(issues)
        days[row["lang"]].add(row["date"])
        per_lang[row["lang"]] += 1
    return {
        "events_dir": str(events_dir),
        "rows": total,
        "invalid_rows": invalid,
        "valid_percent": round(100.0 * (total - invalid) / total, 4) if total else None,
        "duplicate_event_ids": dupes,
        "problems": dict(problems),
        "per_lang": {
            lang: {
                "rows": per_lang[lang],
                "days": len(days[lang]),
                "first_day": min(days[lang]),
                "last_day": max(days[lang]),
                "longest_consecutive_days": _consecutive_days(list(days[lang])),
            }
            for lang in sorted(days)
        },
    }


def cmd_validate(args: argparse.Namespace) -> int:
    res = validate_events_dir(args.events)
    print(json.dumps(res, indent=2))
    if args.json:
        write_json(args.json, res)
    if args.doc:
        lines = [
            f"Command: `python -m batch.history_check validate --events {args.events}`",
            "",
            (
                f"{res['rows']:,} rows, {res['invalid_rows']} invalid "
                f"({res['valid_percent']}% valid), {res['duplicate_event_ids']} duplicate event ids."
            ),
            "",
            "| lang | rows | days | first day | last day | longest run of consecutive days |",
            "|---|---:|---:|---|---|---:|",
        ]
        for lang, s in res["per_lang"].items():
            lines.append(
                f"| {lang} | {s['rows']:,} | {s['days']} | {s['first_day']} | {s['last_day']} "
                f"| {s['longest_consecutive_days']} |"
            )
        replace_section(args.doc, "COVERAGE", "\n".join(lines))
    return 1 if res["invalid_rows"] or res["duplicate_event_ids"] or not res["rows"] else 0


# ---------------------------------------------------------------- compare
def compare_outputs(spark_dir: Path | str, mr_dir: Path | str) -> dict[str, Any]:
    spark = {r["event_id"]: row_digest(r) for r in iter_parquet_rows(spark_dir, list(EVENT_FIELDS))}
    mr = {r["event_id"]: row_digest(r) for r in iter_mr_rows(mr_dir)}
    only_spark = sorted(spark.keys() - mr.keys())
    only_mr = sorted(mr.keys() - spark.keys())
    differing = sorted(i for i in spark.keys() & mr.keys() if spark[i] != mr[i])
    return {
        "spark_rows": len(spark),
        "mapreduce_rows": len(mr),
        "id_mismatches": len(only_spark) + len(only_mr),
        "only_in_spark": len(only_spark),
        "only_in_mapreduce": len(only_mr),
        "rows_with_different_values": len(differing),
        "examples": {"only_spark": only_spark[:3], "only_mr": only_mr[:3], "differing": differing[:3]},
    }


def cmd_compare(args: argparse.Namespace) -> int:
    res = compare_outputs(args.spark, args.mr)
    print(json.dumps(res, indent=2))
    return 1 if res["id_mismatches"] or res["rows_with_different_values"] else 0


# ---------------------------------------------------------------- fidelity
def _ceil_minute(ts: str) -> str:
    """'2026-11-30T07:41:23Z' -> '2026-11-30T07:42:00Z'."""
    base = ts[:16] + ":00Z"
    return base if ts[17:19] == "00" else _plus_minute(base)


def _plus_minute(ts: str) -> str:
    dt = datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
    return (dt + timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ")


def fidelity(history: str, live: str, day: str, langs: list[str], tolerance: float) -> dict[str, Any]:
    """Per-language event counts, history vs live archive, over the part of `day` the live archive covers."""
    import pyarrow.dataset as ds

    def load(root: str) -> Any:
        return ds.dataset(root, format="parquet", partitioning="hive")

    flt = ds.field("date") == day
    live_ids: dict[str, dict[str, str]] = defaultdict(dict)
    for batch in load(live).to_batches(columns=["event_id", "event_time", "lang"], filter=flt):
        for r in batch.to_pylist():
            if r["lang"] in langs:
                live_ids[r["lang"]][r["event_id"]] = r["event_time"]  # archive is at-least-once
    if not live_ids:
        raise SystemExit(f"no live rows for {day} in {live}")
    first_live = min(min(v.values()) for v in live_ids.values())
    window_start = _ceil_minute(first_live)
    window_end = parse_bound(str(date.fromisoformat(day) + timedelta(days=1)))
    hist_counts: Counter[str] = Counter()
    for batch in load(history).to_batches(columns=["event_time", "lang"], filter=flt):
        for r in batch.to_pylist():
            if r["lang"] in langs and window_start <= r["event_time"] < window_end:
                hist_counts[r["lang"]] += 1
    out: dict[str, Any] = {
        "day": day,
        "window_start": window_start,
        "window_end": window_end,
        "tolerance_percent": tolerance,
        "languages": {},
    }
    for lang in langs:
        live_n = sum(1 for t in live_ids.get(lang, {}).values() if window_start <= t < window_end)
        hist_n = hist_counts[lang]
        diff = 100.0 * (hist_n - live_n) / live_n if live_n else None
        out["languages"][lang] = {
            "live_events": live_n,
            "history_events": hist_n,
            "difference_percent": None if diff is None else round(diff, 2),
            "within_tolerance": diff is not None and abs(diff) <= tolerance,
        }
    return out


def cmd_fidelity(args: argparse.Namespace) -> int:
    res = fidelity(args.history, args.live, args.date, args.lang, args.tolerance)
    print(json.dumps(res, indent=2))
    if args.json:
        write_json(args.json, res)
    if args.doc:
        lines = [
            (
                f"Command: `python -m batch.history_check fidelity --history {args.history} "
                f"--live {args.live} --date {args.date} "
                + " ".join(f"--lang {x}" for x in args.lang)
                + "`"
            ),
            "",
            (
                f"Window: {res['window_start']} to {res['window_end']} (the part of {args.date} UTC "
                f"that the live archive covers; it started mid-day). Tolerance: {args.tolerance}%."
            ),
            "",
            "| lang | live archive | history dump | difference | within tolerance |",
            "|---|---:|---:|---:|---|",
        ]
        for lang, s in res["languages"].items():
            diff = "n/a" if s["difference_percent"] is None else f"{s['difference_percent']:+.2f}%"
            lines.append(
                f"| {lang} | {s['live_events']:,} | {s['history_events']:,} | {diff} "
                f"| {'yes' if s['within_tolerance'] else 'no'} |"
            )
        replace_section(args.doc, "FIDELITY", "\n".join(lines))
    return 0 if all(s["within_tolerance"] for s in res["languages"].values()) else 1


# ---------------------------------------------------------------- cli
def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    c = sub.add_parser("columns")
    c.add_argument("source", help="path or https URL of a dump .tsv.bz2 (only the start is read)")
    c.add_argument("--rows", type=int, default=3000)
    c.set_defaults(fn=cmd_columns)

    v = sub.add_parser("validate")
    v.add_argument("--events", required=True)
    v.add_argument("--json", help="write results here, e.g. docs/results/history_validate.json")
    v.add_argument("--doc", help=f"update the COVERAGE section of this file, e.g. {DEFAULT_DOC}")
    v.set_defaults(fn=cmd_validate)

    m = sub.add_parser("compare")
    m.add_argument("--spark", required=True)
    m.add_argument("--mr", required=True)
    m.set_defaults(fn=cmd_compare)

    f = sub.add_parser("fidelity")
    f.add_argument("--history", required=True)
    f.add_argument("--live", required=True)
    f.add_argument("--date", required=True, help="UTC day, e.g. 2026-11-30")
    f.add_argument("--lang", action="append", required=True)
    f.add_argument("--tolerance", type=float, default=5.0, help="percent")
    f.add_argument("--json")
    f.add_argument("--doc")
    f.set_defaults(fn=cmd_fidelity)

    args = p.parse_args(argv)
    return int(args.fn(args))


if __name__ == "__main__":
    sys.exit(main())
