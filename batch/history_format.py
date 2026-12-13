"""Conversion rules: one MediaWiki history dump row -> one TextEvent (docs/CONTRACTS.md section 1).

Standard library only, on purpose. The Hadoop Streaming mapper ships this file to the task
(`-files`), the Spark job reads its column list, and the tests use `convert_line` as an
independent oracle. Keep the rules here in sync with `batch/history.py` (the Spark version); the
tests compare the two on a fixture and `batch/history_check.py compare` compares them on real data.

The dump is tab-separated with NO header row, so the column order below decides everything.
Before the first real run, check it against the file you downloaded:

    python -m batch.history_check columns <path or URL of a .tsv.bz2>

Differences from the live collector (`ingest/wikipedia.py`), all deliberate:
  * event_id   "hist-<wiki_db>-<revision_id>" (the dump has no stream `meta.id`).
  * ingest_time is set equal to event_time (nothing was "received"); keeps output reproducible.
  * url        is null (nullable in the contract; the dump has no article URL).
  * topic_id   is null, as in the live archive (filled later from Wikidata).
"""
from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable
from typing import Any

SOURCE = "wikipedia"
ID_PREFIX = "hist"

# Column order of the dump TSV. Verify against the real file (see module docstring) and edit here
# only; the Spark job, the mapper and the tests all derive their column numbers from this tuple.
DUMP_COLUMNS: tuple[str, ...] = (
    "wiki_db",
    "unknown_col_2",  # empty in the sample row; not used
    "event_entity",
    "event_type",
    "event_timestamp",
    "event_comment",
    "event_user_id",
    "event_user_central_id",
    "event_user_text_historical",
    "event_user_text",
    "event_user_blocks_historical",
    "event_user_blocks",
    "event_user_groups_historical",
    "event_user_groups",
    "event_user_is_bot_by_historical",
    "event_user_is_bot_by",
    "event_user_is_created_by_self",
    "event_user_is_created_by_system",
    "event_user_is_created_by_peer",
    "event_user_is_anonymous",
    "event_user_is_temporary",
    "event_user_is_permanent",
    "event_user_is_cross_wiki",
    "event_user_registration_timestamp",
    "event_user_creation_timestamp",
    "event_user_first_edit_timestamp",
    "event_user_revision_count",
    "event_user_seconds_since_previous_revision",
    "page_id",
    "page_title_historical",
    "page_title",
    "page_namespace_historical",
    "page_namespace_is_content_historical",
    "page_namespace",
    "page_namespace_is_content",
    "page_is_redirect",
    "page_is_deleted",
    "page_creation_timestamp",
    "page_first_edit_timestamp",
    "page_revision_count",
    "page_seconds_since_previous_revision",
    "user_id",
    "user_central_id",
    "user_text_historical",
    "user_text",
    "user_blocks_historical",
    "user_blocks",
    "user_groups_historical",
    "user_groups",
    "user_is_bot_by_historical",
    "user_is_bot_by",
    "user_is_created_by_self",
    "user_is_created_by_system",
    "user_is_created_by_peer",
    "user_is_anonymous",
    "user_is_temporary",
    "user_is_permanent",
    "user_registration_timestamp",
    "user_creation_timestamp",
    "user_first_edit_timestamp",
    "revision_id",
    "revision_parent_id",
    "revision_minor_edit",
    "revision_deleted_parts",
    "revision_deleted_parts_are_suppressed",
    "revision_text_bytes",
    "revision_text_bytes_diff",
    "revision_text_sha1",
    "revision_content_model",
    "revision_content_format",
    "revision_is_deleted_by_page_deletion",
    "revision_deleted_by_page_deletion_timestamp",
    "revision_is_identity_reverted",
    "revision_first_identity_reverting_revision_id",
    "revision_seconds_to_identity_revert",
    "revision_is_identity_revert",
    "revision_is_from_before_page_creation",
    "revision_tags",
)
assert len(DUMP_COLUMNS) == 78
COL: dict[str, int] = {name: i for i, name in enumerate(DUMP_COLUMNS)}

# The only dump columns the conversion reads.
USED_COLUMNS: tuple[str, ...] = (
    "wiki_db",
    "event_entity",
    "event_type",
    "event_timestamp",
    "event_comment",
    "event_user_text_historical",
    "event_user_text",
    "event_user_is_bot_by_historical",
    "page_title_historical",
    "page_title",
    "page_namespace_historical",
    "revision_id",
    "revision_parent_id",
    "revision_text_bytes_diff",
)

# TextEvent columns, in contract order (same as common.schema.TextEvent).
EVENT_FIELDS: tuple[str, ...] = (
    "event_id",
    "source",
    "event_time",
    "ingest_time",
    "lang",
    "topic",
    "user",
    "is_bot",
    "action",
    "topic_id",
    "size_delta",
    "text",
    "url",
)

TS_PATTERN = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}"
_TS_RE = re.compile(TS_PATTERN)
_DIGITS_RE = re.compile(r"[0-9]+")
_INT_RE = re.compile(r"-?[0-9]+")
_EMPTY_ARRAY_RE = re.compile(r"array\(\s*\)")
_ISO_Z_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")
_HEX64_RE = re.compile(r"[0-9a-f]{64}")


def hash_user(user: str, salt: str) -> str:
    """Same as common.schema.hash_user (a test keeps them identical)."""
    return hashlib.sha256((salt + user).encode("utf-8")).hexdigest()


def iso_time(ts: str) -> str | None:
    """'2026-11-30 12:34:56.0' -> '2026-11-30T12:34:56Z'; None if it is not a timestamp."""
    if not _TS_RE.match(ts):
        return None
    return ts[:19].replace(" ", "T") + "Z"


def parse_bound(value: str) -> str:
    """'2026-11-01' or '2026-11-01T06:30:00Z' -> '2026-11-01T06:30:00Z' (for string comparison)."""
    value = value.strip()
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        return value + "T00:00:00Z"
    out = iso_time(value)
    if out is None:
        raise ValueError(f"not a date or UTC datetime: {value!r}")
    return out


def is_bot(array_text: str) -> bool:
    """The dump writes bot groups as 'array(bot)'; an empty array or empty string means no bot."""
    value = array_text.strip()
    return value != "" and _EMPTY_ARRAY_RE.fullmatch(value) is None


def blank_to_none(value: str) -> str | None:
    return value if value != "" else None


def unescape(value: str) -> str:
    """Undo the dump's escaping: a tab, newline or carriage return inside a text field is written as
    the two characters backslash-t, backslash-n, backslash-r. Backslashes themselves are not doubled
    (checked on the real 2026-11 dewiki file), so a lone backslash is left alone. A comment that really
    contains a backslash followed by n cannot be told apart from an escaped newline; that is the
    dump's ambiguity, not ours. Keep the Spark version in batch/history.py in step with this one."""
    return value.replace("\\t", "\t").replace("\\n", "\n").replace("\\r", "\r")


def lang_of(wiki_db: str) -> str | None:
    """'enwiki' -> 'en'; None for non-Wikipedia databases such as 'enwikinews'."""
    return wiki_db[: -len("wiki")] if wiki_db.endswith("wiki") and len(wiki_db) > 4 else None


def convert_fields(
    fields: list[str],
    *,
    salt: str,
    langs: Iterable[str],
    start: str | None = None,
    end: str | None = None,
) -> dict[str, Any] | None:
    """One split dump row -> TextEvent dict, or None if the row is filtered out or malformed.

    Filters (same as the live collector): articles only (namespace 0 at the time of the edit),
    page edits and creations only (event_entity=revision, event_type=create), configured languages.
    `start` is inclusive, `end` exclusive; both normalised by `parse_bound`.
    """
    if len(fields) < len(DUMP_COLUMNS):
        return None
    f = {name: fields[COL[name]] for name in USED_COLUMNS}
    if f["event_entity"] != "revision" or f["event_type"] != "create":
        return None
    if f["page_namespace_historical"] != "0":
        return None
    lang = lang_of(f["wiki_db"])
    if lang is None or lang not in set(langs):
        return None
    event_time = iso_time(f["event_timestamp"])
    if event_time is None:
        return None
    if (start and event_time < start) or (end and event_time >= end):
        return None
    if _DIGITS_RE.fullmatch(f["revision_id"]) is None:
        return None
    user = f["event_user_text_historical"] or f["event_user_text"]
    topic = (f["page_title_historical"] or f["page_title"]).replace("_", " ")
    if user == "" or topic == "":
        return None
    delta = f["revision_text_bytes_diff"]
    return {
        "event_id": f"{ID_PREFIX}-{f['wiki_db']}-{f['revision_id']}",
        "source": SOURCE,
        "event_time": event_time,
        "ingest_time": event_time,
        "lang": lang,
        "topic": topic,
        "user": hash_user(user, salt),
        "is_bot": is_bot(f["event_user_is_bot_by_historical"]),
        "action": "new" if f["revision_parent_id"] in ("", "0") else "edit",
        "topic_id": None,
        "size_delta": int(delta) if _INT_RE.fullmatch(delta) else None,
        "text": blank_to_none(unescape(f["event_comment"])),
        "url": None,
    }


def convert_line(line: str, **kwargs: Any) -> dict[str, Any] | None:
    return convert_fields(line.rstrip("\n").split("\t"), **kwargs)


def validate_event(ev: dict[str, Any]) -> list[str]:
    """Contract checks for one converted row; returns a list of problems (empty = valid)."""
    problems = []
    for name in ("event_id", "source", "event_time", "ingest_time", "lang", "topic", "user"):
        if not isinstance(ev.get(name), str) or ev[name] == "":
            problems.append(f"{name} missing")
    if not isinstance(ev.get("is_bot"), bool):
        problems.append("is_bot not a bool")
    if ev.get("action") not in ("edit", "new"):
        problems.append(f"action {ev.get('action')!r}")
    for name in ("event_time", "ingest_time"):
        if not (isinstance(ev.get(name), str) and _ISO_Z_RE.fullmatch(ev[name])):
            problems.append(f"{name} not ISO UTC ending in Z")
    if ev.get("source") != SOURCE:
        problems.append("source is not wikipedia")
    if not (isinstance(ev.get("user"), str) and _HEX64_RE.fullmatch(ev["user"])):
        problems.append("user is not a SHA-256 hex digest")
    if not str(ev.get("event_id", "")).startswith(ID_PREFIX + "-"):
        problems.append("event_id has no hist- prefix")
    delta = ev.get("size_delta")
    if delta is not None and (isinstance(delta, bool) or not isinstance(delta, int)):
        problems.append("size_delta not an int")
    return problems


def check_columns(rows: list[list[str]]) -> list[str]:
    """Sanity-check split rows from a real dump against DUMP_COLUMNS; returns problems.

    Looks only at revision rows. If the column order in this file is wrong, the shifted fields
    (timestamps, ids, namespaces) stop looking like what they should, and this says so before a
    long job runs on garbage.
    """
    problems: list[str] = []
    wrong = [r for r in rows if len(r) != len(DUMP_COLUMNS)]
    if rows and len(wrong) > 0.02 * len(rows):  # a stray malformed line is tolerated
        widths = sorted({len(r) for r in wrong})
        problems.append(
            f"expected {len(DUMP_COLUMNS)} columns per row, {len(wrong)}/{len(rows)} rows have "
            f"{widths}: DUMP_COLUMNS in batch/history_format.py does not match this dump"
        )
        return problems
    rows = [r for r in rows if len(r) == len(DUMP_COLUMNS)]
    rev = [r for r in rows if r[COL["event_entity"]] == "revision"]
    if not rev:
        return ["no revision rows in the sample"]
    checks = {
        "wiki_db": lambda v: re.fullmatch(r"[a-z0-9_]+", v) is not None,
        "event_timestamp": lambda v: _TS_RE.match(v) is not None,
        "page_namespace_historical": lambda v: _INT_RE.fullmatch(v) is not None,
        "revision_id": lambda v: _DIGITS_RE.fullmatch(v) is not None,
        "revision_parent_id": lambda v: v == "" or _DIGITS_RE.fullmatch(v) is not None,
        "revision_text_bytes_diff": lambda v: v == "" or _INT_RE.fullmatch(v) is not None,
    }
    for name, ok in checks.items():
        bad = [r[COL[name]] for r in rev if not ok(r[COL[name]])]
        if len(bad) > 0.02 * len(rev):
            problems.append(f"column {name!r}: {len(bad)}/{len(rev)} values look wrong, e.g. {bad[:3]}")
    if not any(r[COL["event_type"]] == "create" for r in rev):
        problems.append("no revision row with event_type 'create' in the sample")
    return problems
