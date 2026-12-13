# History conversion: MapReduce vs Spark

T2 converts MediaWiki history dumps (tab-separated, one row per event) into the shared `TextEvent`
Parquet table, twice: once as a Spark job (`batch/history.py`) and once as Hadoop Streaming
programs (`batch/mr/mapper.py`, `batch/mr/reducer.py`). Both apply the rules in
`batch/history_format.py` (articles only, page edits and creations, hashed users) and must produce
the same events. The tables in the Coverage, Fidelity and benchmark sections are written by the commands shown; do not
edit them by hand. The notes at the end are hand-written.

## Reproduce

Needs Python 3.11 with the repo's pinned dependencies, Java 17 or 21, and Hadoop 3.x
(`brew install hadoop`; the jar is found under `$(brew --prefix hadoop)/libexec`).

```bash
export WIKIPULSE_SALT=...        # any value, the same for every run; never committed
# 0. download (English has one file per month; German, Spanish and French have one file per year)
B=https://dumps.wikimedia.org/other/mediawiki_history/2026-11
mkdir -p data/dumps && cd data/dumps
curl -L -C - -O $B/enwiki/2026-11.enwiki.2026-11.tsv.bz2
curl -L -C - -O $B/eswiki/2026-11.eswiki.2026.tsv.bz2
curl -L -C - -O $B/dewiki/2026-11.dewiki.2026.tsv.bz2
curl -L -C - -O $B/frwiki/2026-11.frwiki.2026.tsv.bz2
cd ../..
# 1. check the column layout against the real file (the dump has no header row)
python -m batch.history_check columns data/dumps/2026-11.dewiki.2026.tsv.bz2
# 2. convert November 2026 with Spark (own directory, never the live archive)
python -m batch.history --input data/dumps/2026-11.enwiki.2026-11.tsv.bz2 \
    data/dumps/2026-11.eswiki.2026.tsv.bz2 data/dumps/2026-11.dewiki.2026.tsv.bz2 \
    data/dumps/2026-11.frwiki.2026.tsv.bz2 \
    --lang en --lang es --lang de --lang fr --start 2026-11-01 --end 2026-12-01
# 3. validate it and report coverage
python -m batch.history_check validate --events data/events_history \
    --json docs/results/history_validate.json --doc docs/benchmarks.md
# 4. compare with the live archive: unpack the events/ partitions for date=2026-11-30 from a
#    data snapshot release into <live>/events, then
python -m batch.history_check fidelity --history data/events_history --live <live>/events \
    --date 2026-11-30 --lang en --lang es --lang de --lang fr \
    --json docs/results/history_fidelity_2026-11-30.json --doc docs/benchmarks.md
# 5. benchmark MapReduce against Spark on one file (3 runs each) and compare the outputs
PYSPARK_SUBMIT_ARGS="--driver-memory 12g pyspark-shell" python -m batch.history_bench \
    --input data/dumps/2026-11.enwiki.2026-11.tsv.bz2 --lang en \
    --start 2026-11-01 --end 2026-12-01 --runs 3 --hardware "<machine>"
```

## Coverage and schema

<!-- COVERAGE:START -->
Command: `python -m batch.history_check validate --events data/events_history`

5,360,988 rows, 0 invalid (100.0% valid), 0 duplicate event ids.

| lang | rows | days | first day | last day | longest run of consecutive days |
|---|---:|---:|---|---|---:|
| de | 500,961 | 30 | 2026-11-01 | 2026-11-30 | 30 |
| en | 3,860,506 | 30 | 2026-11-01 | 2026-11-30 | 30 |
| es | 348,537 | 30 | 2026-11-01 | 2026-11-30 | 30 |
| fr | 650,984 | 30 | 2026-11-01 | 2026-11-30 | 30 |
<!-- COVERAGE:END -->

## Fidelity against the live archive

<!-- FIDELITY:START -->
Command: `python -m batch.history_check fidelity --history data/events_history --live /tmp/live/events --date 2026-11-30 --lang en --lang es --lang de --lang fr`

Window: 2026-11-30T02:12:00Z to 2026-12-01T00:00:00Z (the part of 2026-11-30 UTC that the live archive covers; it started mid-day). Tolerance: 5.0%.

| lang | live archive | history dump | difference | within tolerance |
|---|---:|---:|---:|---|
| en | 97,415 | 98,188 | +0.79% | yes |
| es | 11,179 | 11,253 | +0.66% | yes |
| de | 15,281 | 15,393 | +0.73% | yes |
| fr | 20,889 | 21,037 | +0.71% | yes |
<!-- FIDELITY:END -->

## MapReduce vs Spark

<!-- BENCH:START -->
Input: `2026-11.enwiki.2026-11.tsv.bz2` (611 MB compressed), wiki language `en`, window 2026-11-01 to 2026-12-01. Run on Apple M5, 24 GB memory, macOS 26.2 (2026-12-09).

| job | run 1 | run 2 | run 3 | median |
|---|---|---|---|---|
| Spark (`batch/history.py`, local[*]) | 52.2 s | 51.8 s | 53.0 s | **52.2 s** |
| MapReduce (Hadoop Streaming, local mode) | 50.8 s | 50.7 s | 48.6 s | **50.7 s** |

Median: no meaningful difference on this input and machine (within 5%: 52.2 s vs 50.7 s).

Reference measurement: decompressing this file on one thread with bzcat takes 80.6 s, and the file holds 6,983,136 rows of which 3,860,506 are kept. Both jobs finished in about 50 s, so neither is limited by one decompression thread. The two medians are within 3% of each other; the reason was not investigated further, and this run does not show that either programming model is faster in general.

Output check (`batch.history_check compare`): Spark wrote 3,860,506 events, MapReduce 3,860,506; 0 event id mismatches, 0 rows with different values.

Versions: Python 3.11.15, PySpark 4.3.0, Hadoop 3.5.0.

Commands (the salt is read from the environment and not shown):
```
python -m batch.history --input data/dumps/2026-11.enwiki.2026-11.tsv.bz2 --output data/bench/spark --lang en --start 2026-11-01 --end 2026-12-01
hadoop jar /opt/homebrew/opt/hadoop/libexec/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar -D mapreduce.job.reduces=4 -D mapreduce.local.map.tasks.maximum=10 -files batch/mr/mapper.py,batch/mr/reducer.py,batch/history_format.py -input file://$PWD/data/dumps/2026-11.enwiki.2026-11.tsv.bz2 -output file://$PWD/data/bench/mapreduce -mapper 'python mapper.py --langs en --start 2026-11-01 --end 2026-12-01' -reducer 'python reducer.py'
```
<!-- BENCH:END -->

How to read the benchmark: both jobs run on one machine (Spark in `local[*]`, Hadoop in local
single-JVM mode with the same number of parallel map slots), so it compares the two programming
models and their per-record costs on this input, not scale-out on a cluster. The MapReduce mapper
is plain Python and Spark runs on the JVM.
Times are wall clock for the whole command, including start-up, with the input file already read
once so no run pays for a cold disk cache.

## Notes on the conversion

- The dump has 78 columns (checked against the real 2026-11 files with `history_check columns`);
  column 2 is empty in every row we looked at and is not used. The layout is in
  `batch/history_format.py`.
- `event_id` is `hist-<wiki>-<revision id>` (the dump has no stream `meta.id`), `ingest_time` equals
  `event_time`, `url` and `topic_id` are null. Everything else follows `docs/CONTRACTS.md` section 1.
- History is written to `data/events_history/`, not the live `data/events/`, because live and history
  event ids differ and the two overlap on days the live collector was running.
- `topic` comes from the title at the time of the edit (`page_title_historical`), underscores
  replaced by spaces, and only namespace 0 (articles) is kept, as at the time of the edit.
- Rows with no user name (suppressed by an administrator), no title, a malformed revision id or too few
  columns are dropped. `text` is the edit comment with the dump's escapes (backslash-n, -t, -r)
  turned back into real newline, tab and carriage-return characters; backslashes are not doubled in the dump.
- Users are hashed with the `WIKIPULSE_SALT` of the run. The converted data (and so the coverage and
  fidelity tables) uses the team's salt, so user hashes match the live archive: on 2026-11-30 every
  live user in each language also appears in the history. The benchmark runs used a different salt,
  the same for both jobs; it does not affect timings or the id comparison. Event counts and ids do
  not depend on the salt.

## Scope and limits

- Converted: 2026-11-01 to 2026-11-30 (30 consecutive days) for en, es, de and fr. The German,
  Spanish and French files cover the whole of 2026 and are filtered to that window.
- Fidelity: history had 0.66% to 0.79% more events than the live archive in each language on the
  part of 2026-11-30 that the live archive covers. We did not investigate the cause of the difference.
- The benchmark is one file (English, November), one machine, Hadoop in local mode. It compares the
  two programming models on a laptop and says nothing about running on a cluster.
- Hadoop ran in local mode on the local file system. HDFS was not used and there was no cluster; the
  proposal lists HDFS for storage at scale, which is not part of the T2 task.

## Checks with the existing tools (run on 2026-12-10)

- `python -m batch.baselines --input data/events_history --output data/baselines_history
  --start 2026-11-01 --end 2026-11-15` read the history (1,344 buckets of 15 minutes) and wrote 69,203
  topic baselines for the four languages. The split is our default: learn from Nov 1 to 14, leave Nov 15 to 30 to be scored.
  The output went to a separate folder so the live baselines were not touched.
- `eval.replay.iter_events("data/events_history", start="2026-11-30", end="2026-12-01", langs=["de"])`
  returned 15,925 events in event-time order with unique ids.
