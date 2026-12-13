"""The benchmark harness, run against a stand-in `hadoop` program (no Hadoop needed in CI).

The stand-in understands just what `hadoop jar ... -D -files -input -output -mapper -reducer` needs:
it copies the -files into a task directory, runs the mapper there, sorts, runs the reducer and writes
part-00000. That checks the harness, the command line it builds and that the mapper works when
shipped alone with history_format.py, but it does NOT check real Hadoop: that is what the benchmark
run on a laptop with Hadoop installed is for.
"""
import json
import stat
import sys
from pathlib import Path

import pytest

from batch import history_bench

FIXTURE = Path(__file__).parent / "fixtures" / "history_sample.tsv"

FAKE_HADOOP = """#!{python}
import os, shutil, subprocess, sys, tempfile
from urllib.parse import unquote, urlparse

args = sys.argv[1:]
if args[0] == "version":
    print("Hadoop 0.0 (test stand-in)")
    sys.exit(0)
assert args[0] == "jar", args
opts = {{}}
i = 2
while i < len(args):
    opts.setdefault(args[i], []).append(args[i + 1])
    i += 2
keys = list(opts)
assert keys.index("-D") < keys.index("-files") < keys.index("-input"), "generic options come first"
inp = unquote(urlparse(opts["-input"][0]).path)
out = unquote(urlparse(opts["-output"][0]).path)
assert not os.path.exists(out), "Hadoop refuses an existing output directory"
task = tempfile.mkdtemp()
for f in opts["-files"][0].split(","):
    shutil.copy(f, task)
mapped = subprocess.run(opts["-mapper"][0], shell=True, cwd=task, input=open(inp, "rb").read(),
                        capture_output=True, check=True).stdout
shuffled = b"\\n".join(sorted(mapped.split(b"\\n")[:-1])) + b"\\n"
reduced = subprocess.run(opts["-reducer"][0], shell=True, cwd=task, input=shuffled,
                         capture_output=True, check=True).stdout
os.makedirs(out)
open(os.path.join(out, "part-00000"), "wb").write(reduced)
open(os.path.join(out, "_SUCCESS"), "wb").close()
"""


@pytest.fixture
def fake_hadoop(tmp_path) -> Path:
    path = tmp_path / "hadoop"
    path.write_text(FAKE_HADOOP.format(python=sys.executable), encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return path


def test_hadoop_command_puts_generic_options_before_job_options(tmp_path):
    cmd = history_bench.hadoop_cmd(
        "hadoop", "x.jar", tmp_path / "in.tsv.bz2", tmp_path / "out", "de", "2026-11-01", "2026-12-01",
        slots=8, reducers=4,
    )
    assert cmd[:3] == ["hadoop", "jar", "x.jar"]
    assert cmd.index("-files") < cmd.index("-input") < cmd.index("-mapper")
    assert cmd.index("-D") < cmd.index("-files")
    assert cmd[cmd.index("-input") + 1].startswith("file:///")
    mapper = cmd[cmd.index("-mapper") + 1]
    assert "--langs de" in mapper and "--start 2026-11-01" in mapper and "WIKIPULSE_SALT" not in mapper


def test_harness_runs_both_jobs_compares_and_writes_the_doc(tmp_path, monkeypatch, fake_hadoop):
    monkeypatch.setenv("WIKIPULSE_SALT", "s")
    doc = tmp_path / "benchmarks.md"
    doc.write_text("x\n<!-- BENCH:START -->\nSTALE-MARKER\n<!-- BENCH:END -->\n", encoding="utf-8")
    res_json = tmp_path / "res.json"
    code = history_bench.main([
        "--input", str(FIXTURE), "--lang", "en", "--start", "2026-11-01", "--end", "2026-12-01",
        "--runs", "2", "--work-dir", str(tmp_path / "work"), "--hadoop", str(fake_hadoop),
        "--streaming-jar", "unused.jar", "--hardware", "test machine",
        "--doc", str(doc), "--json", str(res_json),
    ])
    assert code == 0
    res = json.loads(res_json.read_text(encoding="utf-8"))
    assert len(res["runs_seconds"]["spark"]) == len(res["runs_seconds"]["mapreduce"]) == 2
    assert res["comparison"]["id_mismatches"] == 0
    assert res["comparison"]["spark_rows"] == res["comparison"]["mapreduce_rows"] > 50
    text = doc.read_text(encoding="utf-8")
    assert "test machine" in text and "| MapReduce (Hadoop Streaming" in text and "STALE-MARKER" not in text
    assert "WIKIPULSE_SALT" not in text and "--salt" not in text  # the salt is never written down


def test_dry_run_prints_commands_without_running(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("WIKIPULSE_SALT", "s")
    code = history_bench.main(["--input", str(FIXTURE), "--lang", "en", "--streaming-jar", "x.jar",
                               "--dry-run", "--work-dir", str(tmp_path / "w")])
    out = capsys.readouterr().out
    assert code == 0 and "batch.history" in out and "hadoop jar x.jar" in out
    assert not (tmp_path / "w").exists()


def test_needs_the_salt(monkeypatch):
    monkeypatch.delenv("WIKIPULSE_SALT", raising=False)
    with pytest.raises(SystemExit, match="WIKIPULSE_SALT"):
        history_bench.main(["--input", str(FIXTURE), "--lang", "en", "--streaming-jar", "x.jar"])


def _res(spark: float, mr: float) -> dict:
    return {
        "input": "f.tsv.bz2", "input_mb": 1.0, "lang": "en", "start": None, "end": None,
        "hardware": "h", "date": "2026-12-09",
        "runs_seconds": {"spark": [spark] * 3, "mapreduce": [mr] * 3},
        "median_seconds": {"spark": spark, "mapreduce": mr},
        "comparison": {"spark_rows": 1, "mapreduce_rows": 1, "id_mismatches": 0,
                       "rows_with_different_values": 0},
        "versions": {"python": "3", "pyspark": "4", "hadoop": "Hadoop 3"},
        "commands": {"spark": "a", "mapreduce": "b"},
    }


def test_a_tie_is_not_reported_as_a_win():
    text = history_bench.render(_res(47.2, 47.6))
    assert "no meaningful difference" in text and "faster" not in text
    assert "MapReduce is 2.0x faster" in history_bench.render(_res(100.0, 50.0))
    assert "Spark is 2.0x faster" in history_bench.render(_res(50.0, 100.0))


def test_from_json_rewrites_the_section_and_runs_nothing(tmp_path):
    doc = tmp_path / "b.md"
    doc.write_text("<!-- BENCH:START -->\nSTALE-MARKER\n<!-- BENCH:END -->\n", encoding="utf-8")
    src = tmp_path / "r.json"
    src.write_text(json.dumps(_res(47.2, 47.6)), encoding="utf-8")
    code = history_bench.main(["--from-json", str(src), "--doc", str(doc), "--note", "A note."])
    text = doc.read_text(encoding="utf-8")
    assert code == 0 and "A note." in text and "STALE-MARKER" not in text
    assert json.loads(src.read_text(encoding="utf-8"))["note"] == "A note."


def test_commands_written_to_the_doc_are_copyable_and_have_no_local_paths(tmp_path):
    cmd = history_bench.hadoop_cmd(
        "hadoop", "x.jar", Path("data/in.tsv.bz2"), Path("data/out"), "en", "2026-11-01", "2026-12-01",
        slots=2, reducers=1,
    )
    text = history_bench.shown(cmd)
    assert str(history_bench.ROOT) not in text and sys.executable not in text
    assert "-input file://$PWD/data/in.tsv.bz2" in text and "-output file://$PWD/data/out" in text
    assert '-mapper \'python mapper.py --langs en --start 2026-11-01 --end 2026-12-01\'' in text
    assert "-reducer 'python reducer.py'" in text
    assert "-files batch/mr/mapper.py,batch/mr/reducer.py,batch/history_format.py" in text
