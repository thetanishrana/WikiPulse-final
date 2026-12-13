"""Benchmark: MediaWiki history conversion with Spark vs Hadoop Streaming (MapReduce).

Runs both jobs N times on the SAME dump file, language and time window, then checks that the two
outputs hold identical event ids and rows, and writes the median run times to docs/benchmarks.md
(between the BENCH markers) and docs/results/*.json. Run times are wall-clock for the whole
command, including JVM start-up, as a user would experience them.

  export WIKIPULSE_SALT=...          # same value for every run; the benchmark never prints it
  python -m batch.history_bench --input data/dumps/2026-11.dewiki.2026-11.tsv.bz2 --lang de \
      --start 2026-11-01 --end 2026-12-01 --hardware "Apple M5, 24 GB, macOS 26.2"

Both jobs run on one machine: Spark in local[*] mode, Hadoop in local (single-JVM) mode with the
same number of parallel map slots. This compares the two programming models and their per-record
cost on one machine; it says nothing about scaling out on a cluster.
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import platform
import shlex
import shutil
import statistics
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from batch.history_check import compare_outputs, replace_section, write_json

ROOT = Path(__file__).resolve().parent.parent
MR_FILES = ("batch/mr/mapper.py", "batch/mr/reducer.py", "batch/history_format.py")
JAR_GLOBS = (
    "{home}/share/hadoop/tools/lib/hadoop-streaming-*.jar",
    "/opt/homebrew/opt/hadoop/libexec/share/hadoop/tools/lib/hadoop-streaming-*.jar",
    "/usr/local/opt/hadoop/libexec/share/hadoop/tools/lib/hadoop-streaming-*.jar",
)


def find_streaming_jar(explicit: str | None) -> str:
    if explicit:
        return explicit
    home = os.environ.get("HADOOP_HOME") or os.environ.get("HADOOP_PREFIX") or ""
    for pattern in JAR_GLOBS:
        found = sorted(glob.glob(pattern.format(home=home)))
        if found:
            return found[-1]
    raise SystemExit("hadoop-streaming jar not found: pass --streaming-jar or set HADOOP_HOME")


def spark_cmd(inp: str, out: Path, lang: str, start: str | None, end: str | None) -> list[str]:
    cmd = [sys.executable, "-m", "batch.history", "--input", inp, "--output", str(out), "--lang", lang]
    return cmd + (["--start", start] if start else []) + (["--end", end] if end else [])


def hadoop_cmd(
    hadoop: str, jar: str, inp: Path, out: Path, lang: str, start: str | None, end: str | None,
    *, slots: int, reducers: int,
) -> list[str]:
    """Hadoop Streaming in local mode. Generic options (-D, -files) must precede the job options."""
    mapper = f"{sys.executable} mapper.py --langs {lang}"
    mapper += (f" --start {start}" if start else "") + (f" --end {end}" if end else "")
    return [
        hadoop, "jar", jar,
        "-D", f"mapreduce.job.reduces={reducers}",
        "-D", f"mapreduce.local.map.tasks.maximum={slots}",
        "-files", ",".join(str(ROOT / f) for f in MR_FILES),
        "-input", inp.resolve().as_uri(),
        "-output", out.resolve().as_uri(),
        "-mapper", mapper,
        "-reducer", f"{sys.executable} reducer.py",
    ]


def shown(cmd: list[str]) -> str:
    """The command as it is written into the doc: copy-paste runnable from the repo root, with no
    local home path (file URIs become file://$PWD/..., the interpreter becomes plain python)."""
    text = shlex.join(cmd).replace("file://" + str(ROOT) + "/", "file://$PWD/")
    return text.replace(sys.executable, "python").replace(str(ROOT) + "/", "")


def timed(cmd: list[str], env: dict[str, str]) -> float:
    t0 = time.monotonic()
    proc = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, check=False)
    elapsed = time.monotonic() - t0
    if proc.returncode != 0:
        tail = "\n".join((proc.stdout + proc.stderr).splitlines()[-25:])
        raise SystemExit(f"command failed ({proc.returncode}): {' '.join(cmd[:4])} ...\n{tail}")
    return elapsed


def warm_cache(path: Path) -> None:
    """Read the input once so no run pays for a cold disk cache."""
    with open(path, "rb") as f:
        while f.read(1 << 24):
            pass


def first_line(cmd: list[str], env: dict[str, str]) -> str:
    try:
        out = subprocess.run(cmd, env=env, capture_output=True, text=True, check=False).stdout
        return out.splitlines()[0] if out else "unknown"
    except OSError:
        return "unknown"


def render(res: dict[str, Any]) -> str:
    def row(label: str, key: str) -> str:
        runs = res["runs_seconds"][key]
        cells = " | ".join(f"{t:.1f} s" for t in runs)
        return f"| {label} | {cells} | **{res['median_seconds'][key]:.1f} s** |"

    n = len(res["runs_seconds"]["spark"])
    head = " | ".join(f"run {i + 1}" for i in range(n))
    cmp = res["comparison"]
    sp, mr = res["median_seconds"]["spark"], res["median_seconds"]["mapreduce"]
    ratio = mr / sp
    if 0.95 <= ratio <= 1.05:  # within 5%: do not name a winner
        verdict = f"Median: no meaningful difference on this input and machine (within 5%: {sp:.1f} s vs {mr:.1f} s)."
    else:
        faster, factor = ("Spark", ratio) if ratio > 1 else ("MapReduce", 1 / ratio)
        verdict = f"Median: {faster} is {factor:.1f}x faster on this input and machine."
    note = [res["note"], ""] if res.get("note") else []
    return "\n".join([
        (f"Input: `{res['input']}` ({res['input_mb']:.0f} MB compressed), wiki language "
         f"`{res['lang']}`, window {res['start'] or '-'} to {res['end'] or '-'}. "
         f"Run on {res['hardware']} ({res['date']})."),
        "",
        f"| job | {head} | median |",
        "|---" * (n + 2) + "|",
        row("Spark (`batch/history.py`, local[*])", "spark"),
        row("MapReduce (Hadoop Streaming, local mode)", "mapreduce"),
        "",
        verdict,
        "",
        *note,
        (f"Output check (`batch.history_check compare`): Spark wrote {cmp['spark_rows']:,} events, "
         f"MapReduce {cmp['mapreduce_rows']:,}; {cmp['id_mismatches']} event id mismatches, "
         f"{cmp['rows_with_different_values']} rows with different values."),
        "",
        (
            f"Versions: Python {res['versions']['python']}, PySpark {res['versions']['pyspark']}, "
            f"{res['versions']['hadoop']}."
        ),
        "",
        "Commands (the salt is read from the environment and not shown):",
        "```",
        res["commands"]["spark"],
        res["commands"]["mapreduce"],
        "```",
    ])


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--input", help="one dump file (.tsv.bz2)")
    p.add_argument("--lang", help="the one language of that file, e.g. de")
    p.add_argument("--from-json", help="re-render the doc section from a saved results file; runs nothing")
    p.add_argument("--note", help="one paragraph of context added under the table")
    p.add_argument("--start")
    p.add_argument("--end")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--work-dir", default="data/bench")
    p.add_argument("--hadoop", default="hadoop")
    p.add_argument("--streaming-jar")
    p.add_argument("--reducers", type=int, default=4)
    p.add_argument("--map-slots", type=int, default=os.cpu_count() or 4)
    p.add_argument("--hadoop-java-home", help="JAVA_HOME for the Hadoop runs, if Hadoop needs another JDK")
    p.add_argument("--hardware", default=platform.platform())
    p.add_argument("--doc", default="docs/benchmarks.md")
    p.add_argument("--json", default=None, help="default: docs/results/history_benchmark_<file>.json")
    p.add_argument("--dry-run", action="store_true", help="print the commands and stop")
    args = p.parse_args(argv)

    if args.from_json:
        res = json.loads(Path(args.from_json).read_text(encoding="utf-8"))
        if args.note:
            res["note"] = args.note
            write_json(args.from_json, res)
        replace_section(args.doc, "BENCH", render(res))
        print(f"rewrote the BENCH section of {args.doc} from {args.from_json}")
        return 0
    if not args.input or not args.lang:
        raise SystemExit("--input and --lang are required (or use --from-json)")
    inp = Path(args.input)
    if not inp.is_file():
        raise SystemExit(f"input not found: {inp}")
    if not os.environ.get("WIKIPULSE_SALT"):
        raise SystemExit("set WIKIPULSE_SALT first (same value for both jobs)")
    work = Path(args.work_dir)
    jar = find_streaming_jar(args.streaming_jar)
    spark_out, mr_out = work / "spark", work / "mapreduce"
    s_cmd = spark_cmd(str(inp), spark_out, args.lang, args.start, args.end)
    h_cmd = hadoop_cmd(args.hadoop, jar, inp, mr_out, args.lang, args.start, args.end,
                       slots=args.map_slots, reducers=args.reducers)
    if args.dry_run:
        print(" ".join(s_cmd), "\n", " ".join(h_cmd), sep="\n")
        return 0

    env = dict(os.environ)
    hadoop_env = {**env, **({"JAVA_HOME": args.hadoop_java_home} if args.hadoop_java_home else {})}
    runs: dict[str, list[float]] = {"spark": [], "mapreduce": []}
    warm_cache(inp)
    for i in range(args.runs):
        for key, cmd, out, run_env in (
            ("spark", s_cmd, spark_out, env),
            ("mapreduce", h_cmd, mr_out, hadoop_env),
        ):
            shutil.rmtree(out, ignore_errors=True)  # Hadoop refuses an existing output dir
            work.mkdir(parents=True, exist_ok=True)
            runs[key].append(timed(cmd, run_env))
            print(f"{key} run {i + 1}: {runs[key][-1]:.1f} s", flush=True)

    import pyspark

    res: dict[str, Any] = {
        "input": inp.name,
        "input_mb": inp.stat().st_size / 1e6,
        "lang": args.lang,
        "start": args.start,
        "end": args.end,
        "hardware": args.hardware,
        "date": datetime.now(UTC).strftime("%Y-%m-%d"),
        "runs_seconds": runs,
        "median_seconds": {k: statistics.median(v) for k, v in runs.items()},
        "comparison": compare_outputs(spark_out, mr_out),
        "versions": {
            "python": platform.python_version(),
            "pyspark": pyspark.__version__,
            "hadoop": first_line([args.hadoop, "version"], hadoop_env),
        },
        "commands": {"spark": shown(s_cmd), "mapreduce": shown(h_cmd)},
        "note": args.note,
        "map_slots": args.map_slots,
        "reducers": args.reducers,
    }
    write_json(args.json or f"docs/results/history_benchmark_{inp.name.split('.tsv')[0]}.json", res)
    replace_section(args.doc, "BENCH", render(res))
    print(json.dumps({"median_seconds": res["median_seconds"], "comparison": res["comparison"]}, indent=2))
    cmp = res["comparison"]
    return 1 if cmp["id_mismatches"] or cmp["rows_with_different_values"] else 0


if __name__ == "__main__":
    sys.exit(main())
