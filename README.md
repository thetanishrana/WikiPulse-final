# WikiPulse

Real-time detection of breaking world events from Wikipedia's live edit stream.
NYU CS-GY 6513 Big Data, Fall 2026 final project.

Wikipedia edits flow through Kafka into a Spark Structured Streaming job that counts activity per
topic in sliding windows, scores spikes against baselines, and writes alerts to MongoDB for a
Streamlit dashboard. History is replayed through the same job to measure how well it works.

## Team

| Name | Worked on |
|---|---|
| Tanish Rana | Team lead; live pipeline, evaluation and backtest metrics |
| Het Somaiya | History dumps to Parquet; MapReduce vs Spark benchmark |
| Neha G. | Insights, labeling and the report |
| Gavin Zhao | Threshold tuning sweep, demo and runbook |

Read first: [`docs/PLAN.md`](docs/PLAN.md) (scope and phases), [`docs/CONTRACTS.md`](docs/CONTRACTS.md)
(data formats every component must follow), [`docs/TASKS.md`](docs/TASKS.md) (who builds what).

## Layout

| Directory | What it does |
|---|---|
| `ingest/` | Wikipedia stream -> Kafka (`wikipedia.py`), Kafka -> Parquet archive (`archiver.py`), daily file compaction (`compact.py`) |
| `streaming/` | Spark job: windowed counts, spike scores, alerts to Kafka and MongoDB (`detect.py`); alert backfill (`enrich_alerts.py`) |
| `batch/` | Baselines from the events archive (`baselines.py`); MediaWiki history dump to Parquet (`history.py`, plus a Hadoop Streaming version in `mr/`); checks and benchmark (`history_check.py`, `history_bench.py`, results in `docs/benchmarks.md`) |
| `eval/` | Replayer for backtests (`replay.py`), Current Events portal parser (`portal.py`), metrics and the edit-count baseline (`metrics.py`), tuning sweep (`sweep.py`), labeling tool (`labeling.py`), insights (`insights.py`), revert filter against labels (`filter_vs_labels.py`) |
| `web/` | The web page: live stories ranked by heat (FastAPI + plain HTML/CSS/JS), served on http://localhost:8000 |
| `dashboard/` | Story grouping used by the web page (`stories.py`) and the earlier Streamlit app |
| `common/` | `TextEvent` schema, config, Kafka and HTTP helpers, Wikidata lookup, Spark session |
| `tests/` | Tests; they run on `tests/fixtures/` with no Kafka and no internet |

## Setup

Needs Docker, [uv](https://docs.astral.sh/uv/), and a JDK 17 or 21 for Spark.

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python --require-hashes -r requirements-dev.lock
cp .env.example .env            # then fill in WIKIPULSE_SALT and WIKIPULSE_CONTACT_EMAIL
git config core.hooksPath .githooks   # local check: no secrets
source .venv/bin/activate             # the commands below use this environment's python
```

`.env` is git-ignored. Wikimedia requires a real contact email in the User-Agent, so use your own.

The recorded data (events archive, ground truth, baselines, alerts) is not in this repository: it contains
raw edit comments from Wikipedia and stays private. The tests run on the small fixtures in `tests/fixtures/`.
To collect your own data, start the stack (`docker compose up -d --build`); the collector begins filling the archive
at once. Data from a teammate can be loaded with `python -m common.snapshot import <file>.tar.gz`.

## Run

```bash
docker compose up -d --build   # Kafka, MongoDB, collector, archiver, detector (data in ./data)
open http://localhost:8000     # the web page (a `web` service in the stack); ?run=<name> shows a replay or backtest run
streamlit run dashboard/app.py # the earlier Streamlit dashboard on http://localhost:8501
docker compose logs -f collector
docker compose down            # stop (data volumes are kept)
```

Live demo: `scripts/demo_replay.sh` replays a recorded hour at 60x into a separate run shown at
http://localhost:8000/?run=demo, with no internet needed. Start, stop, recovery and network failures: [`docs/RUNBOOK.md`](docs/RUNBOOK.md).

Kafka and MongoDB listen on `127.0.0.1` only and have no authentication. Do not publish them.
The app containers run as uid 1000; on Linux, `./data` must be writable by that user (`chown -R 1000 data`).

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 21)   # macOS; Spark needs JDK 17 or 21
python -m eval.replay --start 2026-11-01 --end 2026-11-08            # history -> events.replay
python -m streaming.detect --run-id my-run --events-topic events.replay --starting-offsets earliest --no-wikidata
python -m dashboard.load_fixture                                     # sample alerts for the dashboard
python -m eval.portal --start 2026-11-01 --end 2026-11-30            # Current Events portal -> data/ground_truth
python -m batch.baselines --end 2026-12-01                           # normal activity per topic -> data/baselines
python -m batch.history --input data/dumps/<file>.tsv.bz2 --lang de --start 2026-11-01 --end 2026-12-01   # history dump -> data/events_history
python -m batch.history_check validate --events data/events_history                                         # validity and coverage
python -m batch.history_bench --input data/dumps/<file>.tsv.bz2 --lang en                                   # Spark vs Hadoop Streaming (docs/benchmarks.md)
python -m eval.metrics --run-id live --start 2026-12-01 --end 2026-12-04   # recall, delay, volume vs the edit-count baseline -> docs/results.md
python -m streaming.enrich_alerts --run-id live                      # fill country/topic_id on stored alerts
python -m ingest.compact                                             # merge small Parquet files (the archiver does this hourly)
python -m common.snapshot export snapshots/wikipulse.tar.gz          # share data: events, ground truth, baselines, alerts
python -m common.snapshot import snapshots/wikipulse.tar.gz          # load a teammate's snapshot (needs MongoDB up)
scripts/refresh_baselines.sh                                         # rebuild baselines from complete days and restart the detector
scripts/daily.sh                                                     # all of the daily upkeep: alert backfill, baselines, fresh snapshot
scripts/system_test.sh                                               # end-to-end test: history -> Kafka -> Spark job -> MongoDB, compared with the replay (own topic and run id)
```

The detector reads baselines at startup, so restart it after regenerating them (the refresh script does).

To stop counting revert-like edits (undo, rollback, vandalism cleanup; see `common/reverts.py`), set `detection.ignore_revert_edits: true` in `config.yaml` and restart the detector. It is on in `config.yaml` (the live run since 2026-12-08); set it to `false` to count them again. `python -m eval.sweep grid --start D --end D --ignore-reverts` (or `--no-ignore-reverts`, since the default follows `config.yaml`) shows what it would do to alert volume, recall and delay, and `python -m eval.sweep check --day D --ignore-reverts` confirms the sweep still matches the Spark job with it on. For a run made with it on, pass `--ignore-reverts` to `python -m eval.metrics` too, so delay is replayed the way the detector counted.

## Develop

```bash
ruff check .
pytest -q
pytest tests/test_detect.py -k <name>   # a single test
```

- All settings (thresholds, windows, languages, topics, URLs) live in `config.yaml`.
- Follow `docs/CONTRACTS.md`; propose contract changes in the PR description and get them approved first.
- Pin every dependency version. After editing a `requirements*.txt`, run `scripts/lock.sh` and commit the
  `.lock` files (every transitive dependency, with hashes); CI fails if they are stale.
- Python 3.11, type hints, `ruff` for linting.
- Never commit secrets or `.env`.

## Contributing

Work on a branch and open a pull request into `main`. CI runs lint and tests on every PR, and
checks that no secrets are committed. Merge once CI is green and a teammate has reviewed.
