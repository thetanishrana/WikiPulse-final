"""Replayer: Parquet `events/` table -> Kafka, in event-time order.

Feeds recorded or converted history through the SAME streaming job as live data.
Events are emitted sorted by `event_time` (the job's watermark assumes roughly ordered input),
deduplicated by `event_id`, and paced by --speed:
  --speed 0   as fast as possible (default; use for backtests)
  --speed N   N times real time, e.g. 60 replays one hour per minute (use for demos)

By default events go to the separate replay topic (config kafka.topics.replay) so history never
mixes with live events; point the job at it with `python -m streaming.detect --events-topic
events.replay --starting-offsets earliest --run-id <name>`. Pass `--topic events.text` to replay
into the live topic instead.

--shift-to-now moves every event time forward so the replayed range ends just before the moment the replay
starts (used by scripts/demo_replay.sh, so a recorded hour shows up as fresh stories on the web page). The
shift is a whole number of window slides, so events fall into the same windows and produce the same alerts.

Run: python -m eval.replay --start 2026-11-01 --end 2026-11-08
"""
from __future__ import annotations

import argparse
import json
import logging
import time
from collections.abc import Callable, Iterable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow.dataset as ds

from common.kafka import Sink
from common.schema import TextEvent

log = logging.getLogger("eval.replay")

EVENT_FIELDS = [f for f in TextEvent.__dataclass_fields__]  # contract column order
ISO_FMT = "%Y-%m-%dT%H:%M:%SZ"


def parse_bound(value: str) -> str:
    """'2026-11-01' or '2026-11-01T06:30:00' -> normalized UTC ISO string for comparisons."""
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC)
    return dt.strftime(ISO_FMT)


def _dates(input_dir: Path) -> list[str]:
    return sorted({p.name.removeprefix("date=") for p in input_dir.glob("source=*/lang=*/date=*")})


def iter_events(
    input_dir: Path | str,
    *,
    start: str | None = None,
    end: str | None = None,
    langs: Iterable[str] | None = None,
    sources: Iterable[str] | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield TextEvent dicts in event_time order. `start` inclusive, `end` exclusive.

    One day is loaded at a time, so a month of history never has to fit in memory.
    """
    root = Path(input_dir)
    dataset = ds.dataset(root, format="parquet", partitioning="hive")
    lo = parse_bound(start) if start else None
    hi = parse_bound(end) if end else None
    for date in _dates(root):
        if (lo and date < lo[:10]) or (hi and date > hi[:10]):
            continue
        flt = ds.field("date") == date
        if langs:
            flt &= ds.field("lang").isin(list(langs))
        if sources:
            flt &= ds.field("source").isin(list(sources))
        rows = dataset.to_table(filter=flt).to_pylist()
        by_id: dict[str, dict[str, Any]] = {r["event_id"]: r for r in rows}  # archive is at-least-once
        for r in sorted(by_id.values(), key=lambda r: (r["event_time"], r["event_id"])):
            if (lo and r["event_time"] < lo) or (hi and r["event_time"] >= hi):
                continue
            yield {f: r.get(f) for f in EVENT_FIELDS}


def shift_times(events: Iterable[dict[str, Any]], delta: timedelta) -> Iterator[dict[str, Any]]:
    """The same events with `event_time` moved by `delta` (ingest_time is left as recorded)."""
    for ev in events:
        ts = datetime.fromisoformat(ev["event_time"]) + delta
        yield {**ev, "event_time": ts.astimezone(UTC).strftime(ISO_FMT)}


def shift_to_now(end: str, now: datetime, step_minutes: int) -> timedelta:
    """The largest whole number of `step_minutes` that moves `end` to at most `now`."""
    gap = now - datetime.fromisoformat(parse_bound(end))
    step = timedelta(minutes=step_minutes)
    return (gap // step) * step


def replay(
    events: Iterable[dict[str, Any]],
    sink: Sink,
    topic: str,
    *,
    speed: float = 0.0,
    now: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    progress_every: int = 50_000,
) -> int:
    """Send events to `topic`. Returns the number sent.

    Pacing starts at the first event, not when this is called: `events` loads lazily, and the time spent
    loading must not put every event behind schedule (which would send them all in one burst).
    """
    sent = 0
    t0_event: datetime | None = None
    t0_wall = 0.0
    for ev in events:
        if speed > 0:
            ts = datetime.fromisoformat(ev["event_time"])
            if t0_event is None:
                t0_event, t0_wall = ts, now()
            due = t0_wall + (ts - t0_event).total_seconds() / speed
            if (wait := due - now()) > 0:
                sleep(wait)
        key = f"{ev['source']}|{ev['lang']}|{ev['topic']}"
        sink.send(topic, key, json.dumps(ev, ensure_ascii=False))
        sent += 1
        if sent % progress_every == 0:
            log.info("sent %d events (at %s)", sent, ev["event_time"])
    return sent


def main() -> None:
    from common.config import load_config
    from common.kafka import KafkaSink

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--input", default=cfg["replay"]["input_dir"], help="Parquet events/ directory")
    p.add_argument("--start", help="UTC date or datetime, inclusive")
    p.add_argument("--end", help="UTC date or datetime, exclusive")
    p.add_argument("--lang", action="append", help="repeatable; default all")
    p.add_argument("--source", action="append", help="repeatable; default all")
    p.add_argument("--speed", type=float, default=0.0, help="0 = as fast as possible")
    p.add_argument("--topic", default=cfg["kafka"]["topics"]["replay"], help="Kafka topic to write")
    p.add_argument("--shift-to-now", action="store_true",
                   help="move event times so the range ends just before now (needs --end; for demos)")
    args = p.parse_args()
    if args.shift_to_now and not args.end:
        p.error("--shift-to-now needs --end")

    live_topic = cfg["kafka"]["topics"]["events"]
    if args.topic == live_topic:
        log.warning("replaying into the live topic %s; replayed and live events will mix", live_topic)
    sink = KafkaSink(cfg["kafka"]["bootstrap_servers"])
    events = iter_events(args.input, start=args.start, end=args.end, langs=args.lang, sources=args.source)
    if args.shift_to_now:
        delta = shift_to_now(args.end, datetime.now(UTC), int(cfg["detection"]["slide_minutes"]))
        log.info("shifting event times by %s", delta)
        events = shift_times(events, delta)
    try:
        sent = replay(events, sink, args.topic, speed=args.speed)
    finally:
        sink.flush()
    log.info("done: %d events -> %s", sent, args.topic)


if __name__ == "__main__":
    main()
