# Tasks

Updated Dec 4. Presentation: Wed Dec 9. Phase 2 and 3 of `docs/PLAN.md` are what is left: four open tasks, one per person.

Ground rules for every task:
- Work on a branch, open a pull request, CI must be green (`ruff`, `pytest`, repo checks), a teammate reviews, then merge.
- Tests run on fixtures in `tests/fixtures/`, not on the live system. Formats follow `docs/CONTRACTS.md`; propose changes in the PR description and wait for approval.
- Every number in the report must come from a command or results file someone can re-run.
- Targets below are proposals. Re-check them with the first real measurement and change them in this file, in a PR, if they turn out unrealistic.

## Who does what

| Task | Owner |
|---|---|
| T2 History to Parquet + MapReduce benchmark | Het |
| T4 Insights, labeling and report | Neha |
| T5 Evaluation and backtest metrics | Tanish |
| T6 Tuning sweep and demo reliability | Gavin |

Owners can swap by agreement; note any change here.

Tanish also keeps the team-lead duties:
- Run `scripts/daily.sh` once a day (fills missing Wikidata fields on alerts, rebuilds baselines, exports a fresh snapshot), then publish the snapshot as a GitHub release for the team.
- Keep the collector, archiver and detector running on a machine that does not sleep. Success metric: English archive gaps total at most 5 minutes from Dec 4 to Dec 9.
- Review and merge pull requests promptly (a teammate's PR waits no longer than half a day).

## Where we are

| Done | What exists |
|---|---|
| **T0 Backbone** | Collector, archiver (with daily compaction), Spark detection job, MongoDB + Kafka sinks, replayer, Docker Compose. Running since Nov 30, no data gap longer than 14 s in English. |
| **T1 Portal parser** | `python -m eval.portal`. Ground truth for Nov 1 to Dec 2 (3,255 rows; 356 are ongoing-story labels where `text == title`). |
| **T3 Dashboard + Wikidata** | Streamlit dashboard; `common/wikidata.py` fills `topic_id` and `country` on alerts; `streaming.enrich_alerts` backfills. |
| **Baselines job** | `python -m batch.baselines`; live since 2026-12-04T21:46Z (alerts before that used the default baseline). `scripts/refresh_baselines.sh` rebuilds them. |

Numbers to know (as of Dec 4, one laptop's data):
- Live archive: 778k events, Nov 30 to Dec 4, languages en, es, de, fr.
- The live run emits 100 to 150 alert topics per day across the four languages (66 to 125 in English).
- First recall check (English, Dec 1, all portal links): 2 of 95 portal articles got an alert. Only 6 of 95 had any burst of 3 edits by 2 people in 15 minutes. So the portal as it stands is a poor ground truth: most links are background concepts (Oil tanker, Measles) or always-busy ongoing stories. T5 defines a fairer measure.
- 1 percent of that day's alerts were in the portal; many alerts are sports-season and list pages. Nobody has hand-checked precision yet (T4).

### Getting the data

All data lives on Tanish's machine. Tanish publishes a snapshot (`python -m common.snapshot export ...`, about 75 MB: events, ground truth, baselines, alerts) to the team's shared drive by **Fri Dec 4 evening**, refreshed daily. Everyone else:

```bash
python -m common.snapshot import snapshots/wikipulse-2026-12-04.tar.gz   # needs docker compose up -d mongo
```

## Schedule

| Day | Milestone |
|---|---|
| Fri Dec 4 | Task owners assigned. Snapshot shared. T4 outline with placeholder charts shared. |
| Sat Dec 5 | T5 metrics command works on live data. T6 sweep reproduces the Spark job. |
| Sun Dec 6 | T2 month of history in Parquet. T4 100 alerts labeled. T5 results table (live days). |
| Mon Dec 7 | Backtest on the history month. T6 operating point chosen. T4 insights charts and report draft. |
| Tue Dec 8 | Final numbers into the report. Demo dry runs. Everything merged. |
| Wed Dec 9 | Presentation. |

Dependencies: T2 gives the backtest month and real baselines. T5 gives the metrics T6 tunes against and T4 reports. T4's labels give T5 its precision number. If T2 is not done by Sun Dec 6, the backtest uses the live archive (Nov 30 to Dec 6) instead, and T2's remaining time goes to the benchmark.


---

## T2. History to Parquet + MapReduce benchmark (owner: Het)

Brings in a month of history and benchmarks MapReduce against Spark. If the history is late, the backtest uses the live archive instead (see Schedule). Questions about `eval.replay` and `batch.baselines`: ask Tanish.

Build:
- Download one month of MediaWiki History dumps (the month to backtest, ideally November 2026; if it is not published yet, use October and run `python -m eval.portal` for those days) for English and at least two of es, de, fr.
- Spark job `batch/history.py`: convert dump rows to TextEvent rows with the same filters as the live collector (articles only, edits and creations, hashed users), write the `events/` table. Check column names against the official dump README before mapping.
- MapReduce (Hadoop Streaming) mapper and reducer doing the same conversion for one language. Record run times for both in `docs/benchmarks.md`.
- With the history in place, run `python -m batch.baselines --end <first day of the backtest>` so the backtest never learns from the days it scores.

Success metrics:
- Coverage: at least 30 consecutive days for English plus 2 other languages, in `events/` Parquet, readable by `eval.replay`.
- Fidelity: for the overlap with our live archive (Nov 30 UTC), per-language event counts within 5 percent of the live archive. Report the actual percentages.
- Schema: 100 percent of rows valid (required fields present, `event_time` ISO UTC ending in Z, `action` is edit or new, namespace 0 only), checked by a test.
- Benchmark: MapReduce vs Spark on the same language and month, 3 runs each, median run times in `docs/benchmarks.md`, and the two outputs have identical event ID sets (0 mismatches).
- Tests pass on a 1,000-line fixture dump with no network.

Due: Spark conversion and one month of Parquet by Sun Dec 6 noon; benchmark table by Mon Dec 7.

## T4. Insights, labeling and report (owner: Neha)

Labels alerts, analyses the results and writes the report and slides. Everyone contributes sections from Dec 6. Two people label independently; agree who by Sat Dec 5.

Build:
- Outline with placeholder charts shared with the team (due Dec 4).
- Labeling tool: `python -m eval.labeling export --n 100 --seed 7` samples random alerted topics from the live run (first alert Dec 1 to Dec 4) into a CSV (topic, language, article link, first window, score, blank label column); `import` reads two labelers' CSVs and prints precision and agreement. Two people label independently as real event / not an event / unsure.
- Insights from `eval/insights.py`, each with a chart saved under `docs/figures/` and a 2 to 3 sentence takeaway: (1) which event types (portal categories) get alerted fastest, (2) which language alerts first for topics alerted in more than one language, (3) which countries get the most attention (from Wikidata `country`).
- The report (`docs/report.md`, exported to PDF): executive summary, problem and market, why Wikipedia, solution, architecture, results, insights, limitations, next steps, and how the shared TextEvent format lets other text streams (for example Bluesky) plug in. Plus slides.

Success metrics:
- Precision: 100 alerts labeled by 2 people, agreement of at least 80 percent (report Cohen's kappa too), precision reported with a 95 percent confidence interval.
- Insights: 3 analyses, each reproducible with one command on at least 5 days of data.
- Report: all sections complete by Mon Dec 7 end of day. Spot check of 10 numbers against their source commands finds 0 mismatches. Read through by 2 teammates.
- Slides: at most 12 (confirm the slot length), timed dry run within the slot, plus a backup PDF.

Due: outline Fri Dec 4; labels Sun Dec 6; insights and report draft Mon Dec 7; final Tue Dec 8.

## T5. Evaluation and backtest metrics (owner: Tanish)

Turns "does it work?" into numbers. Hands off to: Gavin (metrics to tune against), Neha (numbers and labels for the report).

Build:
- `eval/metrics.py` with a command `python -m eval.metrics --run-id live --start 2026-12-01 --end 2026-12-03 [--lang en]` that prints and saves JSON for:
  - Recall: share of ground-truth articles that got an alert on the portal date or the next UTC day. Report it two ways: over all rows excluding ongoing-story labels (`text == title`), and over only the "detectable" rows (the article had at least 1 edit that day in the archive).
  - Precision: read the labeled sample from T4 and compute it; until labels exist, report the share of alerted topics that are in the portal as a proxy, and say so.
  - Delay: minutes between the first edit of the topic in the alert's window and the edit that made the alert fire, computed from the archive in event time (the alert documents do not store a wall-clock time). State the definition in the output.
  - Alert volume: alert topics per day, per language.
- Title matching that resolves redirects and normalization: match on Wikidata item (`topic_id`) when both sides have one, else on normalized title. List unmatched ground-truth titles.
- English-only edit-count baseline in `eval/baseline_detector.py`: alert when an English topic has at least N edits in 15 minutes, with N chosen so its alerts per day match WikiPulse's English alerts per day within 10 percent.
- `docs/results.md`: WikiPulse vs the baseline on the same days, recall (both ways), delay (median and 90th percentile), alerts per day.

Success metrics:
- One command regenerates every number in `docs/results.md`; running it twice on the same data gives identical output (a test checks this).
- At least 8 unit tests (redirect matching, same-day and next-day rule, ongoing-story exclusion, detectable subset, delay definition); CI green.
- At least 95 percent of ground-truth titles resolve to a Wikidata item or canonical title; the rest are listed.
- Comparison covers at least 5 full days at equal alert volume (within 10 percent), with a one-sentence verdict. Proposed bar: WikiPulse recall is not lower than the baseline's. If it is, say so; that is a result too.
- Backtest numbers repeated on the T2 history month when it exists.

Due: metrics command Sat Dec 5 noon; results table Sun Dec 6; backtest numbers Mon Dec 7.

## T6. Tuning sweep and demo reliability (owner: Gavin)

Chooses what the live demo shows and makes it dependable. The sweep tool and demo script need no T5 numbers, so start them now; choose the operating point once the metrics command works (Sat Dec 5). Pipeline questions: ask Tanish.

Build:
- `eval/sweep.py`: recompute alerts from the Parquet archive for a grid of settings (minimum editors, minimum score, window) without Kafka or Spark, fast enough to try dozens of combinations. First check it against the Spark job: it must produce the same alert set on one full day.
- Using T5's metrics, choose the operating point and update `config.yaml`. Evaluate simple alert-quality filters (for example excluding list and sports-season pages) against the T4 labels, and keep one only if it raises precision without hurting recall much.
- Demo: `scripts/demo_replay.sh` replays a recorded hour at 60x through the same pipeline into a separate run shown on the dashboard, and `docs/RUNBOOK.md` covers start, stop, recovery, and what to do if the network fails.

Success metrics:
- A results table of at least 12 settings combinations (alert topics per day against recall) from the sweep, and the sweep reproduces the Spark job's alerts exactly on one day.
- Proposed operating point: at most 60 alert topics per day (today 100 to 150) while recall on detectable rows drops by no more than 10 percent relative to today's settings. Revisit once T5 numbers exist.
- Demo: the recorded-hour replay finishes in 2 minutes or less and shows at least 3 alerts on the dashboard, 3 dry runs in a row without manual fixes.
- Fresh clone: on Gavin's own machine, following only the README, `docker compose up -d --build` produces the first live alert in MongoDB within 20 minutes. Fix the README wherever it was wrong.

Due: sweep Sat Dec 5; operating point Mon Dec 7; demo and runbook Tue Dec 8.

---

## Stretch: Bluesky collector

Only if all four tasks are done. Connect to the public Jetstream feed for posts, turn hashtags into TextEvents, write to `events.text`. Done when Bluesky alerts show up in the dashboard next to Wikipedia alerts.

## Open decisions (waiting on Tanish)

- Whether to add an `is_lead` column to `ground_truth/` (the main subject of each news item) so recall can focus on event articles. Contract change, so on hold. T5 works without it.
- Whether to add clarifications to `docs/CONTRACTS.md` describing current behavior (replay topic, raw topic scope, alert enrichment timing). On hold.
- MongoDB and Kafka have no authentication and listen on `127.0.0.1` only. Revisit before anything is exposed to a network.
