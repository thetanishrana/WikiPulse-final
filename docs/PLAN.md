# Plan

Goal for Dec 9: a live demo that flags breaking events from the Wikipedia edit stream, plus a backtest
showing how well it works against the Current Events portal, written up as a business report.

## In scope
- Sources: Wikipedia, in English plus 2 to 4 other languages (set in `config.yaml`).
- Live pipeline: collector -> Kafka -> Spark Structured Streaming -> MongoDB -> Streamlit dashboard.
- Batch: one month or more of history converted to TextEvent Parquet; per-topic baselines; one MapReduce job benchmarked against Spark.
- Backtest: replay one past month through the same streaming job; score against the Current Events portal.
- Wikidata lookups only for alerted topics (topic ID + country), cached in MongoDB.

## Out of scope (only if everything above is done)
- Bluesky collector (answers the TA's question about other text streams; the contract already supports it).
- Spark ML classifier, story grouping, map view, pageviews.

## Detection, version 1 (keep it simple, tune later)
- Sliding window of 15 minutes, moving every 5 minutes, per `(source, lang, topic)`.
- Count events and distinct non-bot users.
- `score = (event_count - baseline_mean) / max(baseline_std, min_std)`.
- Topics with no history (for example, a brand-new article) use a global default baseline from config.
- Alert when `unique_users >= 3` AND `score >= 4`. Both numbers live in config and get tuned in the backtest.

## Phases

| Dates | Phase | Done when |
|---|---|---|
| Nov 29 – 30 | 0. Setup | Repo, contracts, fixtures and config committed; Kafka + MongoDB run in Docker; live collector and archiver running and recording |
| Nov 30 – Dec 2 | 1. Backbone (Tanish) | Live events flow end to end and alerts appear on a basic dashboard |
| Dec 1 – 4 | 2. Parallel tasks (team) | Every task in TASKS.md passes its "done" check |
| Dec 4 – 6 | 3. Integrate + backtest | Baselines feed the streaming job; one month replayed; metrics computed |
| Dec 6 – 8 | 4. Report + demo | Charts, report, slides; demo rehearsed with a replay backup |

## Metrics for the report
- Recall: share of Current Events portal articles that WikiPulse alerted on, same day or the day after.
- Precision: share of a random sample of about 100 alerts that hand-checking confirms as real events.
- Delay: minutes from the first edit in the alert window to the alert.
- Comparison: the same metrics for an English-only edit-count baseline.
- Analysis: which event types surface fastest, which languages react first, how attention differs by region.

## Risks
- Laptop sleeps and the recording has gaps -> run the collector on an always-on machine; the stream can replay about 7 days.
- Dataproc is busy near deadlines -> keep history small enough (one month) to run locally too.
- Live demo network fails -> replay a recorded hour through the same pipeline.
