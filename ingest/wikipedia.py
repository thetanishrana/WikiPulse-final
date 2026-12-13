"""Wikipedia collector: Wikimedia recentchange SSE stream -> Kafka.

Writes filtered raw events to `raw.wikipedia` and TextEvents to `events.text`.
Resumes from the last seen event ID after disconnects (the server closes the
connection about every 15 minutes) and across restarts (state file).

Run: python -m ingest.wikipedia
"""
from __future__ import annotations

import json
import logging
import signal
import time
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import requests

from common.config import get_salt, get_user_agent, load_config
from common.kafka import KafkaSink, Sink
from common.schema import TextEvent, hash_user

log = logging.getLogger("ingest.wikipedia")


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=UTC).isoformat().replace("+00:00", "Z")


def to_text_event(
    raw: dict[str, Any], *, salt: str, ingest_time: str, cfg: dict[str, Any]
) -> TextEvent | None:
    """Return a TextEvent, or None if the event is filtered out (contract: articles, edit/new)."""
    src = cfg["sources"]["wikipedia"]
    if raw.get("type") not in src["types"] or raw.get("namespace") not in src["namespaces"]:
        return None
    wiki = raw.get("wiki", "")
    if not wiki.endswith("wiki"):
        return None
    lang = wiki[: -len("wiki")]
    if lang not in src["languages"]:
        return None
    length = raw.get("length") or {}
    old, new = length.get("old"), length.get("new")
    size_delta = new - (old or 0) if new is not None and (old is not None or raw["type"] == "new") else None
    return TextEvent(
        event_id=raw["meta"]["id"],
        source="wikipedia",
        event_time=_iso(raw["timestamp"]),
        ingest_time=ingest_time,
        lang=lang,
        topic=raw["title"],
        user=hash_user(raw["user"], salt),
        is_bot=bool(raw.get("bot", False)),
        action="new" if raw["type"] == "new" else "edit",
        size_delta=size_delta,
        text=raw.get("comment"),
        url=raw.get("title_url"),
    )


# ---------------------------------------------------------------- SSE parsing


def parse_sse(lines: Iterable[str]) -> Iterator[tuple[str | None, str]]:
    """Yield (event_id, data) for each dispatched SSE message. Comments are ignored."""
    event_id: str | None = None
    data: list[str] = []
    for line in lines:
        if line == "":
            if data:
                yield event_id, "\n".join(data)
            data = []
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if field == "data":
            data.append(value)
        elif field == "id":
            event_id = value


# ------------------------------------------------------------------- handling


def handle_message(data: str, *, sink: Sink, salt: str, cfg: dict[str, Any]) -> bool:
    """Process one SSE data payload. Returns True if it produced a TextEvent."""
    try:
        raw = json.loads(data)
    except json.JSONDecodeError:
        log.warning("skipping malformed JSON: %.100s", data)
        return False
    if not isinstance(raw, dict):
        return False
    ingest_time = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    try:
        event = to_text_event(raw, salt=salt, ingest_time=ingest_time, cfg=cfg)
    except (KeyError, TypeError, ValueError):
        log.warning("skipping unmappable event: %.100s", data)
        return False
    if event is None:
        return False
    topics = cfg["kafka"]["topics"]
    # Raw topic holds only events that pass the filter, otherwise it would be the
    # whole multi-wiki firehose.
    sink.send(topics["raw_wikipedia"], None, data)
    sink.send(topics["events"], event.kafka_key(), json.dumps(event.to_dict(), ensure_ascii=False))
    return True


# ------------------------------------------------------------------- the loop


def _read_state(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8").strip() or None
    except FileNotFoundError:
        return None


def _write_state(path: Path, event_id: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(event_id, encoding="utf-8")
    tmp.replace(path)


def run(cfg: dict[str, Any], sink: Sink, *, salt: str, user_agent: str) -> None:
    col = cfg["collector"]
    state_path = Path(col["state_file"])
    last_id = _read_state(state_path)
    backoff = col["min_backoff_seconds"]
    count = kept = 0
    log.info("starting; resume id: %s", "yes" if last_id else "none")
    while True:
        headers = {"User-Agent": user_agent, "Accept": "text/event-stream"}
        if last_id:
            headers["Last-Event-ID"] = last_id
        got_any = False
        try:
            with requests.get(
                cfg["sources"]["wikipedia"]["stream_url"],
                headers=headers,
                stream=True,
                timeout=(col["connect_timeout_seconds"], col["read_timeout_seconds"]),
            ) as resp:
                resp.raise_for_status()
                log.info("connected")
                lines = (ln for ln in resp.iter_lines(decode_unicode=True) if ln is not None)
                for event_id, data in parse_sse(lines):
                    got_any = True
                    backoff = col["min_backoff_seconds"]
                    count += 1
                    kept += handle_message(data, sink=sink, salt=salt, cfg=cfg)
                    if event_id:
                        last_id = event_id
                    if count % col["state_every"] == 0:
                        if last_id:
                            _write_state(state_path, last_id)
                        log.info("seen=%d kept=%d", count, kept)
            if got_any:
                log.info("stream closed by server; reconnecting")
            else:
                # Closed without sending anything: do not hammer the server.
                log.warning("stream closed with no events; retrying in %ss", backoff)
                time.sleep(backoff)
                backoff = min(backoff * 2, col["max_backoff_seconds"])
        except (requests.RequestException, OSError) as exc:
            if got_any:  # the server drops long-lived streams all the time; resuming is routine
                log.info("stream dropped (%s); resuming from the last event ID in %ss", exc, backoff)
            else:
                log.warning("cannot read the stream (%s); retrying in %ss", exc, backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, col["max_backoff_seconds"])
        finally:
            if last_id:
                _write_state(state_path, last_id)
            flush = getattr(sink, "flush", None)
            if flush:
                flush()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config()
    sink = KafkaSink(cfg["kafka"]["bootstrap_servers"])
    # Treat SIGTERM like Ctrl-C so the finally block saves the resume ID and flushes Kafka.
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        run(cfg, sink, salt=get_salt(cfg), user_agent=get_user_agent(cfg))
    except KeyboardInterrupt:
        log.info("stopped")


if __name__ == "__main__":
    main()
