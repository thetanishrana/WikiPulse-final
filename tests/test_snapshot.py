import io
import json
import tarfile

import pytest

from common.snapshot import export_snapshot, import_snapshot


def _data(tmp_path):
    d = tmp_path / "data"
    (d / "events" / "source=wikipedia" / "lang=en" / "date=2026-12-01").mkdir(parents=True)
    (d / "events" / "source=wikipedia" / "lang=en" / "date=2026-12-01" / "part-1.parquet").write_bytes(b"PAR1-events")
    (d / "ground_truth").mkdir()
    (d / "ground_truth" / "part-0.parquet").write_bytes(b"PAR1-truth")
    (d / "baselines").mkdir()
    (d / "checkpoints").mkdir()
    (d / "checkpoints" / "secret-state").write_text("must not be exported")
    return d


def test_round_trip_restores_tables_and_alerts_and_skips_everything_else(tmp_path):
    alerts = [{"run_id": "live", "alert_id": "a|1", "topic": "Tokyo", "score": 8.5}]
    counts = export_snapshot(tmp_path / "snap.tar.gz", _data(tmp_path), alerts)
    assert counts == {"events": 1, "ground_truth": 1, "baselines": 0, "alerts": 1}
    target = tmp_path / "other"
    assert import_snapshot(tmp_path / "snap.tar.gz", target) == alerts
    assert (target / "events/source=wikipedia/lang=en/date=2026-12-01/part-1.parquet").read_bytes() == b"PAR1-events"
    assert (target / "ground_truth/part-0.parquet").read_bytes() == b"PAR1-truth"
    assert not (target / "checkpoints").exists()           # only the three tables travel


def _evil(tmp_path, name, kind=tarfile.REGTYPE):
    path = tmp_path / "evil.tar.gz"
    with tarfile.open(path, "w:gz") as tar:
        info = tarfile.TarInfo(name)
        info.type = kind
        info.linkname = "/etc/passwd" if kind == tarfile.SYMTYPE else ""
        data = b"x"
        info.size = len(data) if kind == tarfile.REGTYPE else 0
        tar.addfile(info, io.BytesIO(data) if kind == tarfile.REGTYPE else None)
    return path


@pytest.mark.parametrize("name", ["../escape.parquet", "/abs/path.parquet", "other/file.parquet", "events/../../x"])
def test_unexpected_or_escaping_paths_are_refused(tmp_path, name):
    with pytest.raises((ValueError, tarfile.TarError)):
        import_snapshot(_evil(tmp_path, name), tmp_path / "out")
    assert not (tmp_path / "escape.parquet").exists()


def test_links_are_refused(tmp_path):
    with pytest.raises(ValueError):
        import_snapshot(_evil(tmp_path, "events/link", tarfile.SYMTYPE), tmp_path / "out")


def test_alerts_file_is_jsonl(tmp_path):
    export_snapshot(tmp_path / "s.tar.gz", _data(tmp_path), [{"a": 1}, {"a": 2}])
    with tarfile.open(tmp_path / "s.tar.gz") as tar:
        lines = tar.extractfile("alerts.jsonl").read().decode().splitlines()
    assert [json.loads(line) for line in lines] == [{"a": 1}, {"a": 2}]
