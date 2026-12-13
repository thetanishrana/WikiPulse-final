"""Regenerate tests/fixtures/history_sample.tsv: a 1,000-line synthetic MediaWiki history dump.

Needed only when DUMP_COLUMNS in batch/history_format.py changes. The first lines are hand-written
cases that tests/test_history.py checks one by one; the rest is seeded random filler covering every
filter (other namespaces, other entities, other wikis, time bounds, bots, anonymous users, ...).

  python scripts/make_history_fixture.py
"""
from __future__ import annotations

import random
from pathlib import Path

from batch.history_format import COL, DUMP_COLUMNS

OUT = Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "history_sample.tsv"
LINES = 1000


def row(**fields: str) -> str:
    values = [""] * len(DUMP_COLUMNS)
    for name, value in fields.items():
        values[COL[name]] = value
    return "\t".join(values)


def rev(wiki: str, rev_id: int, ts: str, title: str, user: str, **extra: str) -> str:
    base = {
        "wiki_db": wiki,
        "event_entity": "revision",
        "event_type": "create",
        "event_timestamp": ts,
        "event_user_text_historical": user,
        "event_user_text": user,
        "event_user_is_bot_by_historical": "array()",
        "event_user_is_bot_by": "array()",
        "page_title_historical": title,
        "page_title": title,
        "page_namespace_historical": "0",
        "page_namespace": "0",
        "revision_id": str(rev_id),
        "revision_parent_id": str(rev_id - 1),
        "revision_text_bytes_diff": "100",
    }
    base.update(extra)
    return row(**base)


def golden() -> list[str]:
    g = [
        # 1-3 mirror tests/fixtures/recentchange.jsonl: edit, page creation, bot edit
        rev("enwiki", 1001, "2026-11-30 12:00:05.0", "2026_Example_Earthquake", "Alice",
            revision_text_bytes_diff="600", event_comment="update casualty figures"),
        rev("frwiki", 2002, "2026-11-30 12:00:09.0", "Tremblement_de_terre_d'exemple", "Bernard",
            revision_parent_id="0", revision_text_bytes_diff="1200", event_comment="création"),
        rev("enwiki", 1003, "2026-11-30 12:00:12.0", "List_of_Examples", "CleanupBot",
            event_user_is_bot_by_historical="array(bot)", revision_text_bytes_diff="-10"),
        # 4-9 must be filtered out
        rev("enwiki", 1004, "2026-11-30 12:01:00.0", "Talk:Something", "Alice",
            page_namespace_historical="1"),
        row(wiki_db="enwiki", event_entity="page", event_type="move",
            event_timestamp="2026-11-30 12:02:00.0", page_namespace_historical="0"),
        rev("itwiki", 1006, "2026-11-30 12:03:00.0", "Terremoto", "Carla"),
        rev("enwikinews", 1007, "2026-11-30 12:04:00.0", "Some_news", "Alice"),
        rev("enwiki", 1008, "2026-11-30 12:05:00.0", "Hidden_user_edit", ""),
        rev("enwiki", 1009, "2026-11-30 12:06:00.0", "Bad_id", "Alice", revision_id="abc"),
        # 10: anonymous user, unicode title, tricky comment
        rev("dewiki", 3004, "2026-11-30 12:07:00.0", "Köln", "192.0.2.1", revision_parent_id="3003",
            revision_text_bytes_diff="25", event_comment='Rv "vandalism" \\ zurück\\nzweite Zeile\\tTab'),
        # 11-12: fallbacks (user text, title) and an empty size
        rev("enwiki", 1011, "2026-11-30 12:08:00.0", "Fallback_Title", "Zed",
            event_user_text_historical="", page_title_historical="", revision_text_bytes_diff=""),
        rev("eswiki", 5012, "2026-11-30 12:09:00.0", "Terremoto_de_ejemplo", "Dora"),
        # 13: a revision event that is not a creation; 14: a user event
        rev("enwiki", 1013, "2026-11-30 12:10:00.0", "Deleted_thing", "Alice", event_type="delete"),
        row(wiki_db="enwiki", event_entity="user", event_type="create",
            event_timestamp="2026-11-30 12:11:00.0"),
        # 15: too few columns
        "enwiki\trevision\tcreate",
        # 16-18: time bounds (start 2026-11-01, end 2026-12-01 in the tests)
        rev("eswiki", 5016, "2026-11-30 23:59:59.0", "Ultimo_dia", "Dora"),
        rev("eswiki", 5017, "2026-12-01 00:00:00.0", "Primer_dia_siguiente", "Dora"),
        rev("enwiki", 1018, "2026-10-31 23:59:59.0", "Day_before", "Alice"),
        # 19: exact duplicate of line 1 (a dump should not have one; the job must still emit one row)
        rev("enwiki", 1001, "2026-11-30 12:00:05.0", "2026_Example_Earthquake", "Alice",
            revision_text_bytes_diff="600", event_comment="update casualty figures"),
        # 20: no parent revision id at all: treated as a page creation, like parent 0
        rev("enwiki", 1020, "2026-11-30 12:12:00.0", "Empty_parent", "Alice", revision_parent_id=""),
    ]
    return g


def filler(n: int, rng: random.Random) -> list[str]:
    wikis = ["enwiki"] * 50 + ["dewiki"] * 15 + ["frwiki"] * 15 + ["eswiki"] * 12 + ["itwiki"] * 5
    wikis += ["enwikinews"] * 3
    users = [f"User{i}" for i in range(40)] + ["192.0.2.7", "2001:db8::1"]
    titles = ["Earthquake_in_X", "Election_2026", "List_of_Y", "Paris", "Ünïcode_Tïtle",
              "A_B_C", "Python_(language)", "O'Brien", "100%_Wool", "Tab\\Slash"]
    lines = []
    rev_id = 100_000
    for _ in range(n):
        rev_id += rng.randint(1, 9)
        kind = rng.random()
        ts = f"2026-11-{rng.choice([29, 30])} {rng.randint(0, 23):02d}:{rng.randint(0, 59):02d}:00.0"
        if rng.random() < 0.1:
            ts = f"2026-12-01 0{rng.randint(0, 2)}:{rng.randint(0, 59):02d}:00.0"
        wiki = rng.choice(wikis)
        if kind < 0.08:
            lines.append(row(wiki_db=wiki, event_entity="page", event_type=rng.choice(["create", "move"]),
                             event_timestamp=ts, page_namespace_historical="0"))
        elif kind < 0.15:
            lines.append(row(wiki_db=wiki, event_entity="user", event_type="create", event_timestamp=ts))
        else:
            bot = rng.random() < 0.1
            lines.append(rev(
                wiki, rev_id, ts, rng.choice(titles), rng.choice(users),
                page_namespace_historical=rng.choice(["0"] * 7 + ["1", "2", "14"]),
                revision_parent_id="0" if rng.random() < 0.15 else str(rev_id - 1),
                revision_text_bytes_diff=str(rng.randint(-2000, 8000)),
                event_user_is_bot_by_historical="array(bot)" if bot else rng.choice(["array()", ""]),
                event_comment=rng.choice(["", "fix typo", "Undid revision 123 by [[User:X]]", "ünïcode"]),
            ))
    return lines


def main() -> None:
    lines = golden()
    lines += filler(LINES - len(lines), random.Random(7))
    OUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"wrote {len(lines)} lines to {OUT}")


if __name__ == "__main__":
    main()
