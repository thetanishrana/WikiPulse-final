#!/usr/bin/env bash
# Live demo: replay one recorded hour at 60x through the real detection job into a separate run, `demo`,
# and show it on the web page at http://localhost:8000/?run=demo
#
#   scripts/demo_replay.sh                          # the default hour (see START below)
#   scripts/demo_replay.sh --start 2026-12-04T19:00:00
#   scripts/demo_replay.sh --keep                   # leave the demo detector running afterwards
#
# Every run starts clean (old `demo` alerts, its checkpoint and the demo Kafka topic are reset), so it can be
# re-run any number of times. Needs no internet: it starts only Kafka, MongoDB and the web page, and the
# demo detector skips the Wikidata lookup. See docs/RUNBOOK.md for what to do when something goes wrong.
#
# Event times are shifted so the recorded hour ends just before now (eval.replay --shift-to-now): the page
# shows the last 24 hours, and the shift is a whole number of 5-minute slides, so the alerts are the same.
# The demo detector checks for new events every 5 s instead of 30 s so alerts appear while the replay runs.
set -euo pipefail
cd "$(dirname "$0")/.."

# Dec 1, 17:00-18:00 UTC: 5 alert topics, 4 of them labeled real events (Michael Caine in en/es/fr,
# the Senate Democratic Caucus leadership election, India's Delimitation Bill). Backup: 2026-12-04T19:00:00.
START=2026-12-01T17:00:00
SPEED=60
KEEP=0
while [ $# -gt 0 ]; do
  case "$1" in
    --start) START="$2"; shift 2 ;;
    --speed) SPEED="$2"; shift 2 ;;
    --keep) KEEP=1; shift ;;
    -h|--help) sed -n '2,16p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

RUN_ID=demo
TOPIC=events.demo
DETECTOR=wikipulse-demo-detector
TRIGGER_SECONDS=5
MIN_STORIES=3         # success: at least this many stories on the web page
MAX_SECONDS=120       # success: replay plus the last alerts within this many seconds
PY=.venv/bin/python
URL="http://localhost:8000/?run=$RUN_ID"

say() { printf '\n== %s\n' "$*"; }
fail() { printf '\nDEMO FAILED: %s\nSee docs/RUNBOOK.md.\n' "$*" >&2; exit 1; }
kt() { docker exec wikipulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 "$@"; }
mongo() { docker exec wikipulse-mongo mongosh --quiet wikipulse --eval "$1"; }

say "Preflight"
docker info >/dev/null 2>&1 || fail "Docker is not running (start Docker Desktop)"
[ -f .env ] || fail ".env is missing (cp .env.example .env and fill it in; see README)"
[ -x "$PY" ] || fail "$PY not found (set up the virtualenv; see README)"
END=$("$PY" -c "import sys; from datetime import datetime, timedelta; print((datetime.fromisoformat(sys.argv[1]) + timedelta(hours=1)).isoformat())" "$START")
for d in $(printf '%s\n%s\n' "${START%%T*}" "${END%%T*}" | sort -u); do
  [ -d "data/events/source=wikipedia/lang=en/date=$d" ] || fail "no archived events for $d in data/events (import the snapshot; see README)"
done
echo "hour: $START to $END UTC, speed ${SPEED}x"
# Load the replayer's libraries once before anything is timed. The first import from a new virtualenv can take
# minutes (macOS checks every new native library once); afterwards it takes about a second.
echo "loading Python libraries (the first run after setup can take a few minutes)"
"$PY" -c "import confluent_kafka, pandas, pyarrow.dataset, eval.replay" || fail "the virtualenv is broken (see README Setup)"

say "Starting Kafka, MongoDB and the web page (the live collector and detector are not needed)"
docker compose up -d --wait kafka mongo web >/dev/null
docker compose up kafka-init mongo-init >/dev/null 2>&1 || fail "creating Kafka topics or MongoDB indexes failed"

say "Resetting run '$RUN_ID'"
docker rm -f "$DETECTOR" >/dev/null 2>&1 || true
mongo "print('removed ' + db.alerts.deleteMany({run_id: '$RUN_ID'}).deletedCount + ' old alerts')"
docker compose run --rm --no-deps --entrypoint rm detector -rf "/app/data/checkpoints/$RUN_ID" >/dev/null 2>&1
kt --delete --if-exists --topic "$TOPIC" >/dev/null
for _ in $(seq 60); do kt --list | grep -qx "$TOPIC" || break; sleep 1; done   # deletion is asynchronous
kt --create --topic "$TOPIC" --partitions 3 --replication-factor 1 >/dev/null || fail "could not create $TOPIC"

say "Starting the demo detector"
docker compose run -d --rm --no-deps --name "$DETECTOR" detector \
  python -m streaming.detect --run-id "$RUN_ID" --events-topic "$TOPIC" --starting-offsets earliest \
  --no-wikidata --trigger-seconds "$TRIGGER_SECONDS" >/dev/null
for i in $(seq 120); do
  docker logs "$DETECTOR" 2>&1 | grep -q "query started" && break
  docker ps -q -f "name=^${DETECTOR}$" | grep -q . || { docker logs --tail 30 "$DETECTOR" 2>&1 || true; fail "the demo detector exited"; }
  [ "$i" = 120 ] && fail "the demo detector did not start within 120 s (docker logs $DETECTOR)"
  sleep 1
done
echo "ready. Open $URL"

say "Replaying (about $((3600 / ${SPEED%.*})) s)"
T0=$(date +%s)
"$PY" -m eval.replay --start "$START" --end "$END" --speed "$SPEED" --topic "$TOPIC" --shift-to-now 2>&1 \
  | grep -E "shifting|done" || fail "the replay failed"
T_REPLAY=$(date +%s)

# Done when the detector has finished a micro-batch that read up to the end of the demo topic: every replayed
# event is then counted and its alerts are stored (Spark writes the commit file after foreachBatch returns).
ENDS=$(docker exec wikipulse-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:19092 --topic "$TOPIC")
"$PY" - "data/checkpoints/$RUN_ID" "$ENDS" <<'PYEOF' || fail "the detector did not catch up within 60 s (docker logs $DETECTOR)"
import json, sys, time
from pathlib import Path
root, ends = Path(sys.argv[1]), {l.split(":")[1]: int(l.split(":")[2]) for l in sys.argv[2].split()}
deadline = time.time() + 60
while time.time() < deadline:
    done = sorted(int(p.name) for p in (root / "commits").glob("[0-9]*"))
    if done:
        offsets = json.loads((root / "offsets" / str(done[-1])).read_text().splitlines()[2])
        read = next(iter(offsets.values()))
        if all(read.get(part, 0) >= n for part, n in ends.items()):
            sys.exit(0)
    time.sleep(1)
sys.exit(1)
PYEOF
T_DONE=$(date +%s)
ELAPSED=$((T_DONE - T0))

say "Result"
mongo "db.alerts.aggregate([{\$match: {run_id: '$RUN_ID'}}, {\$group: {_id: {lang: '\$lang', topic: '\$topic'}, windows: {\$sum: 1}, peak: {\$max: '\$score'}}}, {\$sort: {peak: -1}}]).forEach(r => print('  ' + r._id.lang + '  ' + r._id.topic + '  (' + r.windows + ' windows, peak score ' + r.peak + ')'))"
# What the web page shows for this run (alerts grouped into stories).
STORIES=$(curl -fsS "http://localhost:8000/api/stories?run=$RUN_ID&hours=24" \
  | "$PY" -c "import json, sys; s = json.load(sys.stdin)['stories']; [print('  story:', x['title'], x['languages'], file=sys.stderr) for x in s]; print(len(s))") \
  || fail "the web page did not answer (docker compose logs web)"
echo "stories on the page: $STORIES   replay: $((T_REPLAY - T0)) s   replay + last alerts: $ELAPSED s"

if [ "$KEEP" = 0 ]; then
  docker stop -t 30 "$DETECTOR" >/dev/null 2>&1 || true
else
  echo "demo detector left running: docker stop $DETECTOR"
fi

[ "$STORIES" -ge "$MIN_STORIES" ] || fail "only $STORIES stories on the page (need $MIN_STORIES)"
[ "$ELAPSED" -le "$MAX_SECONDS" ] || fail "took $ELAPSED s (limit $MAX_SECONDS s)"
printf '\nDEMO OK: %s stories in %s s. %s\n' "$STORIES" "$ELAPSED" "$URL"
