# Runbook

How to start, stop, check and recover WikiPulse, and how to run the live demo, including when the network fails.
All commands run from the repo root. Setup (Docker, `.venv`, `.env`) is in the README.

## At a glance

| I want to | Command |
|---|---|
| Start everything | `docker compose up -d --build` |
| See what is running | `docker compose ps` |
| Open the page | http://localhost:8000 (live) or http://localhost:8000/?run=demo (demo) |
| Run the demo | `scripts/demo_replay.sh` |
| Stop everything (keeps data) | `docker compose down` |
| Follow a service's log | `docker compose logs -f collector` (or `archiver`, `detector`, `web`) |

## Start

```bash
open -a Docker                  # macOS: Docker Desktop must be running
docker compose up -d --build
docker compose ps               # kafka, mongo, web: healthy; collector, archiver, detector: running.
                                # kafka-init and mongo-init exit with code 0 when done; that is normal.
```

Healthy within a few minutes:
- `docker compose logs --tail 20 collector` shows `connected` and then `seen=... kept=...` lines.
- `docker compose logs --tail 20 detector` shows `query started (run live)`, then `batch N: K alert rows` every 30 s.
- The first live alert usually arrives within 10 to 20 minutes (a 15-minute window has to fill, and an article has to get busy).
  Check it with `docker exec wikipulse-mongo mongosh --quiet wikipulse --eval 'db.alerts.find({run_id:"live"}).sort({window_end:-1}).limit(1)'`.

## Stop

```bash
docker compose down             # stops and removes the containers; Kafka and MongoDB volumes and ./data are kept
docker compose stop detector    # stop one service (start it again with: docker compose start detector)
```

Never use `docker compose down -v` unless you mean to delete every stored alert and Kafka message.
The collector saves its position in `data/state/`, so after a restart it resumes where it stopped (Wikimedia keeps
about a week of history), and the detector resumes from its checkpoint in `data/checkpoints/live`.

## The live demo

```bash
scripts/demo_replay.sh
```

What it does, in about 2.5 minutes in all: about 75 s from the first replayed event to the last alert, after the detector has started (prints `DEMO OK` or `DEMO FAILED` with the reason):
1. Checks Docker, `.env`, `.venv` and that the recorded hour is in `data/events/`.
2. Starts only Kafka, MongoDB and the web page (no internet needed).
3. Resets the `demo` run: deletes its old alerts and checkpoint and recreates the `events.demo` topic. Safe to re-run any number of times; the live run is never touched.
4. Starts a second detector (the same Spark job, run id `demo`, checking every 5 s, no Wikidata lookup) and waits until it is ready (up to 2 minutes on a cold machine).
5. Replays Dec 1, 17:00 to 18:00 UTC at 60x (about 60 s) into `events.demo`. Event times are shifted so the hour ends just before now, so the page shows the stories as fresh.
6. Waits until the detector has counted every replayed event, prints the stories and the timing, and stops the demo detector.

The recorded hour has 5 alerted articles, 4 of them labeled real events by the team: Michael Caine (English, Spanish
and French), the 2026 Senate Democratic Caucus leadership election, and India's Delimitation Bill.

**Presenting:** open http://localhost:8000/?run=demo before you press Enter; stories appear while the replay runs.
Run the script once before the talk, so the images are built and Spark's start is warm.

Options: `--start 2026-12-04T19:00:00` replays the backup hour (4 alerted articles, 3 labeled real); `--keep` leaves
the demo detector running; `--speed 120` halves the replay time.

## When something goes wrong

A service that was stopped by hand (`docker stop`, `docker kill`, `docker compose stop`) is not restarted by Docker; only one that crashes by itself is. After stopping or killing one, start it again with `docker compose start <service>`. The pipeline recovers on its own after that: the collector resumes from its saved event ID, the archiver and the detector resume from their committed Kafka positions and checkpoint (tested 2026-12-10, see `docs/numbers.md`), and a Kafka or MongoDB restart of a few seconds is ridden out by the others.

| Symptom | Likely cause | Fix |
|---|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop not running | `open -a Docker`, wait for it, retry |
| `docker compose` complains that `.env` is missing | no `.env` | `cp .env.example .env` and fill in both values |
| `port is already allocated` (9092, 27017 or 8000) | another Kafka, MongoDB or app is using the port | stop it (`lsof -i :9092`), or `docker compose down` an old copy of the stack |
| Page badge says "Detector not responding" or "No new edits for N min" on the live run | the detector has not reported in for 3 minutes (`web.stale_detector_seconds`), or the newest edit it has read is over 10 minutes old (`web.stale_event_minutes`): detector, collector or network stopped. Quiet alert periods do not trigger it | check `docker compose ps` and `docker compose logs detector collector`
| Collector logs `cannot read the stream ... retrying` | network or Wikimedia problem | nothing to do: it retries with backoff (up to 60 s) and resumes from its last event ID; see "Network failure" |
| Detector keeps restarting (`docker compose ps` shows Restarting) | see `docker compose logs --tail 100 detector` | Kafka not ready: wait, it retries. Out of memory: close other apps, or stop the demo detector. Corrupt checkpoint after a crash: see below |
| Detector runs but no `batch` lines | Kafka has no new events | check the collector; `docker compose restart collector` |
| No alerts on the page for a demo run | the demo detector failed | run `scripts/demo_replay.sh` again; it prints the detector's last log lines if it exits |
| `DEMO FAILED: no archived events for ...` | the snapshot is not imported | `python -m common.snapshot import snapshots/<file>.tar.gz` (MongoDB must be up) |
| Alerts missing `country` | Wikidata was unreachable | `python -m streaming.enrich_alerts --run-id live` fills them later; alerts are never blocked by it |

**Corrupt or incompatible detector checkpoint** (the detector log shows a checkpoint or offset error at startup, for
example after changing window settings): stop the detector, move the checkpoint aside, start it again. It then
starts from the newest Kafka events, so windows in progress are lost but nothing else is.

```bash
docker compose stop detector
mv data/checkpoints/live "data/checkpoints/live.broken.$(date +%s)"
docker compose start detector
```

**Kafka or MongoDB will not start:** `docker compose logs kafka` (or `mongo`). A disk-full Docker VM is the usual
cause: `docker system df`, then `docker image prune`. Do not delete the `kafka-data` or `mongo-data` volumes.

**After changing `config.yaml` or the baselines:** `docker compose restart detector` (it reads both at startup).

## Network failure

What keeps working without internet:
- The demo. `scripts/demo_replay.sh` uses only the local archive, Kafka, MongoDB and the web page. The page loads no
  outside resources. This is the plan for the presentation if the room's network is unreliable.
- Stored alerts. The page still shows the live run's earlier alerts (last 24 hours).

What stops:
- New live alerts. The collector cannot reach `stream.wikimedia.org`; it retries with backoff and logs
  `cannot read the stream`. When the network returns it resumes from its last event ID, so the gap is filled
  automatically if the outage was shorter than about a week.
- Wikidata lookups (country, cross-language grouping). Alerts are stored anyway; run
  `python -m streaming.enrich_alerts --run-id live` once the network is back.

During the talk, if the network fails:
1. Do not restart anything; the live system recovers by itself.
2. Switch to the demo: `scripts/demo_replay.sh` and http://localhost:8000/?run=demo.
3. If Docker itself fails, use the backup slides (screenshots of the page and the results tables).

## Daily upkeep (team lead)

`scripts/daily.sh` fills missing Wikidata fields, rebuilds baselines from complete days and restarts the detector,
and exports a fresh snapshot to `snapshots/`. See the README for the individual commands.
