# Where each headline number comes from

Every figure that appears in the report or slides, with the command that produces it and the file that holds the
result. As of 2026-12-09, from the archive recorded since 2026-11-30T02:11Z. Re-run the command to check a number;
if it has moved (the archive and the portal both keep changing), the file is the record of what was reported.

Run commands from the repo root with `JAVA_HOME` set to JDK 21 and `set -a; . ./.env; set +a` for the contact email.

## Live run, 6 days (Dec 1 to Dec 6, English)

`python -m eval.metrics --run-id live --start 2026-12-01 --end 2026-12-06 --labels labels/labels_neha.csv labels/labels_partner.csv`
writes `docs/results.md` and `docs/results/live_2026-12-01_2026-12-06.json`. These alerts were made before
`ignore_revert_edits` was switched on (2026-12-08T15:50Z).

| Number | Value | Where in the JSON |
|---|---|---|
| Recall, all portal articles | 0.7% (3 of 441) | `wikipulse.recall_all` |
| Recall, detectable articles | 1.8% (3 of 169) | `wikipulse.recall_detectable` |
| Alert topics per day (English) | 101.2 | `wikipulse.alerts_per_day` |
| Delay, all alerts, median / 90th percentile | 6.4 / 11.9 min (n=607) | `wikipulse.delay_minutes_all` |
| Delay, portal-confirmed alerts | 10.6 / 13.2 min (n=3, anecdotal) | `wikipulse.delay_minutes_portal_hits` |
| Alerts that are on the portal | 1.7% | `wikipulse.portal_match_rate` |
| Edit-count baseline, 9+ edits | 125.2 topics/day (+24%), recall 0.4% / 1.2% detectable, delay median 9.0 min | `baselines[0]` |
| Edit-count baseline, 10+ edits | 87.2 topics/day (-14%), recall 0.2% / 0.6% detectable, delay median 9.3 min | `baselines[1]` |
| Portal articles with at least 1 / 3 / 5 edits in 15 minutes | 169 (38.3%) / 33 (7.5%) / 10 (2.3%) | `ceiling` |
| Precision from labels, both labelers, **English topics only** | 22.6% (12 real, 41 not an event, 21 unsure of 74 labeled; 95% CI 13.5% to 35.5%) | `precision_from_labels` |

The detectable count grew from 164 (first run, Dec 7 morning) to 169 because Dec 7 was incomplete then. Figures quoted
before 2026-12-09 may show 164 and 7.3%.

## Labeling study (100 sampled alerts, Dec 1 to Dec 4, all languages)

`python -m eval.labeling import --a labels/labels_neha.csv --b labels/labels_partner.csv [--drop-unsure]`
(`labels_partner.csv` holds Tanish's labels.)

| Rule | Value | File |
|---|---|---|
| Agree, else unsure | precision 13/60 = 21.7%; agreement 60%, kappa 0.28 on all 100 | `labels/labeling_results.json` |
| Drop rows where either labeler said unsure | precision 13/70 = 18.6% (95% CI 11.2% to 29.2%); agreement 85.7%, kappa 0.63 on the 70 kept | `labels/labeling_results_drop_unsure.json` |

All 30 dropped rows are Tanish's "unsure" answers; Neha's file has none, so part of the agreement gain is the two
labelers using "unsure" differently. `eval.metrics` uses the agree-else-unsure rule on English topics only, which is
why its row above (22.6%) differs from both.

## What the revert filter does to precision (a replay; see the direct measurement below, which disagrees)

`python -m eval.filter_vs_labels --start 2026-12-01 --end 2026-12-05 --labels labels/labels_neha.csv labels/labels_partner.csv`
writes `docs/results/filter_vs_labels_2026-12-01_2026-12-05.json`. It replays the archive with and without revert-like
edits (default baseline, the same rule as the live run before Dec 4 21:46Z) and splits the labeled sample into alerts
the filter keeps (28) and drops (72). All 100 first windows are reproduced by the unfiltered replay.

| Labels | Kept by the filter | Dropped by the filter | All |
|---|---|---|---|
| Neha alone | 18/28 = 64% | 7/72 = 10% | 25/100 = 25% |
| Tanish alone | 11/18 = 61% (10 unsure) | 5/52 = 10% (20 unsure) | 16/70 = 23% |
| Both, agree else unsure | 11/15 = 73% (13 unsure) | 2/45 = 4% (27 unsure) | 13/60 = 22% |

Intervals are wide (for example 48% to 89% for 11/15). This is a replay on a sample, not a measurement of the live run
after the switch.

## Precision of the filtered detector, measured directly (Dec 8 to Dec 10)

`labels/labels_template_filtered.csv` is every topic whose first alert fell between 2026-12-08T16:15Z and 2026-12-10T17:00Z, with
`ignore_revert_edits` on: 65 topics (en 37, de 18, fr 6, es 4). The whole pool, not a sample. One labeler so far
(`labels/labels_filtered_tanish.csv`, who could not judge most non-English topics and marked them unsure).

`python -m eval.live_precision --labels labels/labels_filtered_tanish.csv --start 2026-12-08 --end 2026-12-10`
writes `docs/results/live_precision_2026-12-08_2026-12-10.json`.

| Group | Topics | Real | Not an event | Unsure | Precision of those judged (95% CI) |
|---|---|---|---|---|---|
| All | 65 | 5 | 26 | 34 | 5 of 31 = 16% (7% to 33%) |
| English only | 37 | 5 | 23 | 9 | 5 of 28 = 18% (8% to 36%) |
| Same first alert as without the filter | 54 | 5 | 18 | 31 | 5 of 23 = 22% (10% to 42%) |
| Delayed by the filter (it would have alerted earlier on a revert-driven window) | 11 | 0 | 8 | 3 | 0 of 8 = 0% (0% to 32%) |

This contradicts the replay estimate above (61% to 73% for kept alerts). The replay counted a topic as kept only when its first
window was unchanged, which left out the delayed topics (none of 8 judged real); that does not account for all of the gap (the
same-first-window group is 22%). Other likely contributors: a different period, one labeler with half the answers unsure,
inconsistent judgments on tournament and season pages. The claim that the filter raises precision is therefore not made. Still
solid: the volume cut (58% to 68%), recall mostly kept (23 of 26 in the backtest), and the on-portal share doubling (2.7% to 6.1%).
A second labeler on the same file would settle how much is one person's judgment.

## Tuning sweep and the revert filter (Nov 30 to Dec 4)

`python -m eval.sweep grid --start 2026-11-30 --end 2026-12-04 --window 10,15,30 --min-users 2,3,4,5 --min-score 4,5,6,8,10`
writes `docs/sweep.md` and `docs/results/sweep_2026-11-30_2026-12-04.json` when run with `--no-ignore-reverts` (the sweep's
default follows `detection.ignore_revert_edits` in `config.yaml`, which is on for the live run, so say it explicitly). With
`--ignore-reverts` it writes `docs/sweep_no_reverts.md` (its grid is the default one, so fewer rows).

| Number | Value |
|---|---|
| Current settings (15 min, 3 editors, score 4), alert topics per day, all languages | 132.6 counting reverts, 41.8 ignoring them (-68%) |
| Recall, detectable (English) | 1 of 134 in both |
| Delay median / 90th percentile | 6.5 / 12.1 min counting reverts, 10.0 / 12.8 min ignoring them |

`python -m eval.sweep check --day 2026-12-05 --ignore-reverts` (or `--no-ignore-reverts`) confirms the sweep gives the same alerts as the Spark
job (267 and 267 on Dec 5); the committed reports are `docs/results/sweep_check_*_no_reverts.json`.

## Backtest on a month of history (Nov 15 to Nov 29, 15 days)

History comes from the MediaWiki history dumps, converted by `batch.history` (release `history-2026-11`: 5,360,988 rows,
en/es/de/fr, users hashed with the team salt; on Nov 30 every live editor hash also appears in the history, so the salt
matches). Baselines are learned from Nov 1 to Nov 14 only; the scored days are never seen by them.

```bash
python -m batch.baselines --input data/events_history --start 2026-11-01 --end 2026-11-15 --output data/baselines_nov
python -m eval.backtest --events data/events_history --baselines data/baselines_nov --start 2026-11-15 --end 2026-11-29
python -m eval.backtest --events data/events_history --baselines data/baselines_nov --start 2026-11-15 --end 2026-11-29 --ignore-reverts
python -m eval.sweep check --day 2026-11-20 --events data/events_history --baselines data/baselines_nov --no-ignore-reverts   # and --ignore-reverts
```

They write `docs/backtest.md` and `docs/backtest_no_reverts.md`, and `docs/results/backtest_2026-11-15_2026-11-29[_no_reverts].json`.
The Spark job and the sweep give identical alerts on Nov 20: 210 and 210 counting reverts, 89 and 89 ignoring them.

| Measure (English portal, 1,430 articles; 518 detectable) | Reverts counted | Reverts ignored |
|---|---|---|
| Alert topics per day, English | 74.7 | 31.5 |
| Recall, all portal articles | 1.8% (26 of 1,430) | 1.6% (23 of 1,430) |
| Recall, detectable | 5.0% (26 of 518) | 4.4% (23 of 518) |
| Edit-count baseline at matched volume | 10+ edits (+20% volume): 0.6% / 1.5% (8 hits); 11+ edits (-17%): 0.4% / 1.0% (5 hits) | 13+ edits (+9%): 0.1% / 0.2% (1 hit) |
| Delay, all alerts, median / 90th percentile | 7.8 / 12.1 min (n=1,121) | 9.6 / 12.5 min (n=473) |
| Alerts that are on the portal (lower bound of precision) | 2.7% | 6.1% |

Portal articles with at least 1 / 3 / 5 / 8 edits in 15 minutes: 518 (36.2%) / 121 (8.5%) / 49 (3.4%) / 19 (1.3%). Titles
resolved: 1,320 of 1,321. Caveats: no labels exist for November, so there is no precision figure, only the on-portal rate (a
lower bound); the portal is an incomplete ground truth; history flags bots from the dump's historical field (29% of rows), the
live collector from the stream's `bot` flag; Het's own check puts the history within 0.71% of the live archive on Nov 30.

## System test: the streaming job on history (Nov 15 to Nov 17)

`scripts/system_test.sh` replays three days of history (535,728 events) through Kafka into the real Spark job and compares
what it stores in MongoDB with the pandas replay (`eval/system_check.py`). It uses its own topic, run id and checkpoint, so
the live run is untouched, and it cleans up. It ends with `SYSTEM TEST OK` or `SYSTEM TEST FAILED: <reason>`
(`docs/results/system_test_2026-11-15_2026-11-17.json` holds the last report).

| Check | Result |
|---|---|
| Alert windows, replay vs streaming job | 420 and 420, identical: same windows, event counts, editor counts and scores |
| Micro-batches of at most 50,000 events (config default) | identical |
| Micro-batches of at most 3,000 events (about 180 batches, a hard test of the watermark) | identical |
| Events delivered to Kafka | 535,728 of 535,728 (the topic offsets add up) |

The first run of this test crashed the job with `OutOfMemoryError`: it read the whole backlog as one micro-batch and
535,000 events overflowed the 1 GB JVM heap. The same would have happened after a long outage on the live detector. The
source now reads at most `detection.max_offsets_per_trigger` (50,000) events per batch; a live batch holds about 60.

## Failure tests on the live stack (2026-12-10, 18:13Z to 18:34Z)

Four disruptions in 20 minutes, with the collector, archiver, detector, Kafka, MongoDB and web page running:

| Disruption | What happened |
|---|---|
| Detector killed with SIGKILL and left down for about 5 minutes | The page showed "Detector not responding, last seen 6 min ago" (the heartbeat warning, in a real browser). On start the job resumed from its checkpoint at the next batch number (18,811 then 18,812), read the backlog and was healthy within a minute. |
| Collector killed and left down for 90 seconds | It restarted with "resume id: yes" and reconnected. No gap in the archive. |
| Kafka restarted | Back healthy in 7 seconds. The collector and detector kept running with no errors; the archiver kept writing. |
| MongoDB restarted | Back healthy in 7 seconds. The detector kept running (0 restarts, 0 errors) and the web page answered right after. |

After all four: the archive had no gap longer than 3 seconds and no quiet minute from 18:00Z; the live job's stored alerts for the windows that span the disruptions matched a replay of the archive (3 and 3, identical); no duplicate `(run_id, alert_id)` in MongoDB. The archive held 22 duplicate event ids, which is the documented at-least-once behavior: the restarted collector re-sends events since its last saved ID. The detector drops them by `event_id` (its alerts matched the replay) and the daily compaction removes them from the archive.

What this does not show: only 3 alert windows fell in the compared range (a quiet half hour), so the alert comparison is weak evidence; the data path (no gap, no loss, no duplicate alerts) is the stronger result. Docker's restart policy was not exercised: `docker kill` is treated as a manual stop and does not restart a container, and a process cannot kill a container's init from inside it, so after a manual kill start it with `docker compose start <service>`.

## Baselines barely matter

`data/baselines` (rebuilt 2026-12-10) has 45,763 rows and only 48 have `std_count` above the detector's `min_std` of 1.0 (the 2026-12-07 build had 29,856 rows and 60). The counts move with each rebuild; the conclusion does not:

```bash
.venv/bin/python -I -c "import pyarrow.dataset as ds; b=ds.dataset('data/baselines',format='parquet',partitioning='hive').to_table().to_pandas(); print(len(b), int((b.std_count>1).sum()))"
```

With the default baseline (mean 0.5, std 1.0) a score of 4 needs at least 5 edits, so the effective rule is at least
5 edits and 3 human editors in 15 minutes for almost every topic. The smallest alert in MongoDB has 5 edits.

## Not from a command in this repo

Market sizing and pricing in the report are external sources, not WikiPulse results. The demo hour
(Dec 1, 17:00 to 18:00 UTC) was chosen because 4 of its 5 alerts were labeled real: it illustrates, it does not measure.

## Audit, 2026-12-10

Every figure in `docs/report.md` and the deck (`slides/presentation.pptx`, as of #28) was checked against the files above.

- **Matches its source:** the results table in 6.1, the ceiling table, the sweep table in 6.4, the precision and agreement figures, the filter-versus-labels table, section 7 (insights), the deck's recall, delay, volume, precision and ceiling charts, and the "real alert" example on slide 6 (Cade Klubnik, en, 2026-11-30: peak 6 edits by 3 people, score 5.5).
- **Out of date when checked, fixed here:** the staleness badge is 90 minutes, not 45 (report 4 and the runbook); the baselines counts moved after the 2026-12-10 rebuild.
- **Out of date, owned by others:** test count 216 is now 293 (report line 87; deck slides 1 and 7); "4.7M history rows" becomes 5.36M once the French rows are in `docs/benchmarks.md` (slide 7); report lines about history conversion not being built (sections 8 and 9); deck slide 5 (baselines count) and slide 6 ("45 minutes").
- **Cannot be checked from the repo:** the market sizing, vendor pricing and competitor claims (report section 2 and deck slide 3).
