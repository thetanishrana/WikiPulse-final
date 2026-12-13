import json
from pathlib import Path

import pyarrow.dataset as ds
import pyarrow.parquet as pq

from common.config import load_config
from ingest.archiver import write_batch
from ingest.wikipedia import to_text_event

FIXTURE = Path(__file__).parent / "fixtures" / "recentchange.jsonl"


def _event_dicts():
    cfg = load_config()
    out = []
    for line in FIXTURE.read_text().splitlines():
        e = to_text_event(json.loads(line), salt="s", ingest_time="2026-11-01T12:00:30Z", cfg=cfg)
        if e:
            out.append(e.to_dict())
    return out


def test_partitions_and_round_trip(tmp_path):
    events = _event_dicts()
    files = write_batch(events, tmp_path)
    rel = sorted(str(f.parent.relative_to(tmp_path)) for f in files)
    assert rel == [
        "source=wikipedia/lang=en/date=2026-11-01",
        "source=wikipedia/lang=fr/date=2026-11-01",
    ]
    table = ds.dataset(tmp_path, format="parquet", partitioning="hive").to_table()
    assert table.num_rows == 3
    assert {"source", "lang", "date", "event_id", "user", "size_delta"} <= set(table.column_names)
    en = pq.read_table(files[0] if "lang=en" in str(files[0]) else files[1]).to_pylist()
    assert {r["event_id"] for r in en} == {"aaaaaaaa-0001", "aaaaaaaa-0003"}


def test_dedupes_within_batch_and_leaves_no_tmp_files(tmp_path):
    events = _event_dicts()
    write_batch(events + events, tmp_path)
    table = ds.dataset(tmp_path, format="parquet", partitioning="hive").to_table()
    assert table.num_rows == 3
    assert not list(tmp_path.rglob("*.tmp"))


def test_the_temporary_file_is_hidden_so_readers_skip_it(tmp_path, monkeypatch):
    # While a file is being written (or after a crash) it must not look like a Parquet part to Spark or pyarrow.
    seen = []
    real = pq.write_table
    monkeypatch.setattr(pq, "write_table", lambda table, where, **kw: (seen.append(Path(where).name), real(table, where, **kw))[1])
    write_batch(_event_dicts(), tmp_path)
    assert seen and all(name.startswith(".") and name.endswith(".tmp") for name in seen)
