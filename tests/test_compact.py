from datetime import UTC, datetime

import pyarrow.dataset as ds

from ingest.archiver import write_batch
from ingest.compact import compact_old_days, compact_partition


def _ev(i, time, lang="en"):
    return {"event_id": f"e{i}", "source": "wikipedia", "event_time": time, "ingest_time": time,
            "lang": lang, "topic": "T", "topic_id": None, "user": "u", "is_bot": False,
            "action": "edit", "size_delta": 1, "text": None, "url": None}


def _rows(root):
    return ds.dataset(root, format="parquet", partitioning="hive").to_table().to_pylist()


def _files(root):
    return sorted(p.relative_to(root).as_posix() for p in root.rglob("*.parquet"))


def _fill(tmp_path):
    # Three small files for 2026-12-01 (one overlapping duplicate) and one for the current day.
    write_batch([_ev(2, "2026-12-01T10:00:00Z"), _ev(1, "2026-12-01T09:00:00Z")], tmp_path)
    write_batch([_ev(2, "2026-12-01T10:00:00Z"), _ev(3, "2026-12-01T11:00:00Z")], tmp_path)
    write_batch([_ev(4, "2026-12-01T12:00:00Z", lang="fr"), _ev(5, "2026-12-01T13:00:00Z", lang="fr")], tmp_path)
    write_batch([_ev(6, "2026-12-03T01:00:00Z")], tmp_path)


def test_finished_days_become_one_sorted_deduplicated_file(tmp_path):
    _fill(tmp_path)
    now = datetime(2026, 12, 3, 2, 0, tzinfo=UTC)          # day 12-01 ended 26 h ago; 12-03 is current
    assert compact_old_days(tmp_path, grace_hours=6, now=now) == (1, 2)   # only en/12-01 had >1 file
    en = tmp_path / "source=wikipedia" / "lang=en" / "date=2026-12-01"
    assert len(list(en.glob("*.parquet"))) == 1 and not list(tmp_path.rglob("*.tmp"))
    en_rows = [r for r in _rows(tmp_path) if r["lang"] == "en" and str(r["date"]) == "2026-12-01"]
    assert [r["event_id"] for r in en_rows] == ["e1", "e2", "e3"]          # sorted, e2 once
    assert len(_rows(tmp_path)) == 6                                        # nothing lost overall


def test_current_day_and_grace_period_are_left_alone(tmp_path):
    _fill(tmp_path)
    before = _files(tmp_path)
    # Within the grace period of 12-01 (ended 12-02 00:00; +6h = 06:00) and 12-03 is not over.
    assert compact_old_days(tmp_path, grace_hours=6, now=datetime(2026, 12, 2, 5, 0, tzinfo=UTC)) == (0, 0)
    assert _files(tmp_path) == before


def test_compaction_is_idempotent_and_merges_late_files_again(tmp_path):
    _fill(tmp_path)
    now = datetime(2026, 12, 3, 2, 0, tzinfo=UTC)
    compact_old_days(tmp_path, now=now)
    assert compact_old_days(tmp_path, now=now) == (0, 0)                     # single files: nothing to do
    write_batch([_ev(7, "2026-12-01T23:59:00Z")], tmp_path)                  # a late event arrives
    assert compact_old_days(tmp_path, now=now) == (1, 2)
    en = tmp_path / "source=wikipedia" / "lang=en" / "date=2026-12-01"
    assert len(list(en.glob("*.parquet"))) == 1 and len(_rows(tmp_path)) == 7


def test_partition_with_a_single_file_is_untouched(tmp_path):
    write_batch([_ev(1, "2026-12-01T09:00:00Z")], tmp_path)
    (part,) = tmp_path.glob("source=*/lang=*/date=*")
    assert compact_partition(part) == 0


def test_the_compaction_temporary_file_is_hidden_so_readers_skip_it(tmp_path, monkeypatch):
    from pathlib import Path

    import pyarrow.parquet as pq

    _fill(tmp_path)
    seen = []
    real = pq.write_table
    monkeypatch.setattr(pq, "write_table", lambda table, where, **kw: (seen.append(Path(where).name), real(table, where, **kw))[1])
    compact_old_days(tmp_path, grace_hours=6, now=datetime(2026, 12, 3, tzinfo=UTC))
    assert seen and all(name.startswith(".") and name.endswith(".tmp") for name in seen)
