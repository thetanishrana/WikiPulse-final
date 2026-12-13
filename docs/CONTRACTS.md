# Data contracts

Every component reads and writes these formats. Change them only with Tanish's approval.
The point: any text source (Wikipedia, Bluesky, ...) plugs in by writing a collector that outputs `TextEvent`.

## 1. TextEvent (the shared format)

One activity on one topic from one source. JSON in Kafka, the same columns in Parquet.

| Field | Type | Required | Wikipedia | Bluesky (stretch) |
|---|---|---|---|---|
| `event_id` | string | yes | `meta.id` of the stream event | `did` + `rkey` |
| `source` | string | yes | `"wikipedia"` | `"bluesky"` |
| `event_time` | string, ISO-8601 UTC | yes | from `timestamp` | from `time_us` |
| `ingest_time` | string, ISO-8601 UTC | yes | when the collector received it | same |
| `lang` | string | yes | from `wiki`, e.g. `enwiki` -> `en` | post language tag, else `"und"` |
| `topic` | string | yes | article title | hashtag or keyword, lowercased |
| `topic_id` | string or null | no | Wikidata ID (e.g. `Q42`), filled later | null |
| `user` | string | yes | editor name (hashed, see below) | account DID (hashed) |
| `is_bot` | bool | yes | `bot` flag | `false` |
| `action` | string | yes | `"edit"` or `"new"` | `"post"` |
| `size_delta` | int or null | no | `length.new - length.old` | null |
| `text` | string or null | no | edit comment | post text |
| `url` | string or null | no | article URL | post URL |

Rules:
- Hash `user` with SHA-256 + a project salt from config. We count distinct users; we never need names.
- Wikipedia: keep only `namespace == 0` (articles) and `type in ("edit", "new")`. Drop everything else in the collector.
- `topic` for Wikipedia is the title exactly as the stream gives it (spaces, not underscores).
- Topics are compared per language: the key is `(source, lang, topic)`.

## 2. Kafka topics

| Topic | Key | Value | Written by | Read by |
|---|---|---|---|---|
| `raw.wikipedia` | none | raw stream JSON, untouched | `ingest/wikipedia.py` | archiver (debugging) |
| `events.text` | `source|lang|topic` | TextEvent JSON | all collectors, `eval/replay.py` | `streaming/detect.py`, archiver |
| `alerts` | `source|lang|topic` | Alert JSON (section 4) | `streaming/detect.py` | MongoDB sink |

Keying by topic keeps all events for one topic in one partition.

## 3. Parquet tables (local `data/` or HDFS/GCS on Dataproc)

| Table | Contents | Partitioned by |
|---|---|---|
| `events/` | TextEvent rows: live archive AND converted history | `source`, `lang`, `date` (from `event_time`) |
| `baselines/` | one row per `(source, lang, topic)` | `source`, `lang` |
| `ground_truth/` | Current Events portal: `date`, `title`, `lang="en"`, `category` (if available), `text` | none |

`baselines/` columns:
`source, lang, topic, window_minutes, mean_count, std_count, mean_users, days_observed, computed_at`

## 4. Alert (Kafka `alerts` and MongoDB collection `alerts`)

| Field | Type | Meaning |
|---|---|---|
| `alert_id` | string | `source|lang|topic|window_start` |
| `run_id` | string | `"live"` or a backtest run name |
| `source`, `lang`, `topic`, `topic_id` | | as in TextEvent |
| `window_start`, `window_end` | ISO-8601 UTC | the window that fired |
| `event_count` | int | events in the window |
| `unique_users` | int | distinct non-bot users |
| `baseline_mean`, `baseline_std` | float | from `baselines/`, or the global default |
| `score` | float | spike score (see PLAN.md) |
| `first_seen` | ISO-8601 UTC | first window this topic alerted in this run |
| `country` | string or null | filled later by the Wikidata lookup |

MongoDB: database `wikipulse`, collection `alerts`, unique index on `(run_id, alert_id)`, index on `window_end`.
Upsert on `(run_id, alert_id)` so replays and retries never create duplicates.
