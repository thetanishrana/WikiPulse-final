"""WikiPulse web app: the live story feed, read from the alerts in MongoDB.

  python -m web.app            # http://127.0.0.1:8000

Read-only. `GET /` is the page; `GET /api/stories` is its data. Alert titles come from Wikipedia and are
untrusted text: this API only returns JSON, and the page builds its elements with textContent (never innerHTML).
"""
from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any

import pandas as pd
from fastapi import FastAPI, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from dashboard.data import to_frame
from dashboard.stories import build_stories, story_timeline

STATIC = Path(__file__).parent / "static"
RUN_PATTERN = r"^[A-Za-z0-9_.-]{1,64}$"
SECURITY_HEADERS = {
    # Only our own files; no inline script or style, no framing, no referrer leaks.
    "Content-Security-Policy": ("default-src 'self'; img-src 'self' data:; connect-src 'self'; "
                                "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"),
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "DENY",
}
AlertSource = Callable[[str, datetime], list[dict[str, Any]]]  # (run id, newest-since) -> alert documents
HealthSource = Callable[[str], dict[str, Any] | None]          # run id -> the detector's heartbeat document, if any


def mongo_source(cfg: dict[str, Any]) -> AlertSource:
    from pymongo import MongoClient

    coll = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]][cfg["mongo"]["alerts_collection"]]

    def fetch(run_id: str, since: datetime) -> list[dict[str, Any]]:
        flt = {"run_id": run_id, "window_end": {"$gte": since.strftime("%Y-%m-%dT%H:%M:%SZ")}}
        return list(coll.find(flt, {"_id": 0}))

    return fetch


def mongo_health(cfg: dict[str, Any]) -> HealthSource:
    """The detector's heartbeat for a run. Any database error reads as "no heartbeat": the page then falls back."""
    from pymongo import MongoClient
    from pymongo.errors import PyMongoError

    coll = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["database"]][cfg["mongo"]["heartbeat_collection"]]

    def fetch(run_id: str) -> dict[str, Any] | None:
        try:
            return coll.find_one({"_id": run_id}, {"_id": 0})
        except PyMongoError:
            return None

    return fetch


def _iso(ts: pd.Timestamp) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def story_payload(alerts: pd.DataFrame, now: datetime, limit: int) -> list[dict[str, Any]]:
    out = []
    for s in build_stories(alerts, now).head(limit).itertuples():
        tl = story_timeline(alerts, s.story_id)
        out.append({
            "id": s.story_id, "title": s.title, "languages": s.languages, "titles": s.titles, "urls": s.urls,
            "country": s.country, "wikidata": s.topic_id, "editors": s.peak_editors, "edits": s.peak_edits,
            "normalEdits": s.normal_edits, "score": s.peak_score, "heat": s.heat, "routine": bool(s.routine),
            "windows": s.windows, "firstSeen": _iso(s.first_seen), "lastAlert": _iso(s.last_alert),
            "timeline": [{"t": _iso(t), "editors": int(r.editors), "edits": int(r.edits)} for t, r in tl.iterrows()],
        })
    return out


def create_app(
    source: AlertSource,
    *,
    languages: list[str],
    default_run: str = "live",
    cache_seconds: float = 5.0,
    stale_minutes: float = 45.0,
    health: HealthSource | None = None,
    stale_event_minutes: float = 10.0,
    stale_detector_seconds: float = 180.0,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    clock: Callable[[], float] = time.monotonic,
) -> FastAPI:
    app = FastAPI(title="WikiPulse", docs_url=None, redoc_url=None, openapi_url=None)
    cache: dict[tuple[str, int, int], tuple[float, dict[str, Any]]] = {}

    @app.middleware("http")
    async def headers(request: Request, call_next):
        response = await call_next(request)
        for k, v in SECURITY_HEADERS.items():
            response.headers[k] = v
        return response

    @app.api_route("/healthz", methods=["GET", "HEAD"])
    def healthz() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/api/stories")
    def stories(
        hours: Annotated[int, Query(ge=1, le=168)] = 24,
        run: Annotated[str, Query(pattern=RUN_PATTERN)] = default_run,
        limit: Annotated[int, Query(ge=1, le=200)] = 100,
    ) -> JSONResponse:
        key = (run, hours, limit)
        hit = cache.get(key)
        if hit and clock() - hit[0] < cache_seconds:
            return JSONResponse(hit[1], headers={"Cache-Control": "no-store"})
        moment = now()
        beat = health(run) if health and run == default_run else None
        alerts = to_frame(source(run, moment - timedelta(hours=hours)))
        body = {
            "generated": moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "run": run,
            "live": run == default_run,
            "hours": hours,
            "staleMinutes": stale_minutes,
            "health": {"detectorAt": beat.get("at"), "newestEvent": beat.get("newest_event"),
                       "staleEventMinutes": stale_event_minutes, "staleDetectorSeconds": stale_detector_seconds} if beat else None,
            "languages": languages,
            "alertWindows": len(alerts),
            "lastAlert": _iso(alerts["window_end"].max()) if len(alerts) else None,
            "stories": story_payload(alerts, moment, limit) if len(alerts) else [],
        }
        for k in [k for k, (t, _) in cache.items() if clock() - t >= cache_seconds]:
            del cache[k]                       # the cache never holds more than a few seconds of entries
        cache[key] = (clock(), body)
        return JSONResponse(body, headers={"Cache-Control": "no-store"})

    @app.api_route("/", methods=["GET", "HEAD"])
    def index() -> FileResponse:
        return FileResponse(STATIC / "index.html")

    app.mount("/static", StaticFiles(directory=STATIC), name="static")
    return app


def main() -> None:
    import argparse

    import uvicorn

    from common.config import load_config

    cfg = load_config()
    web = cfg["web"]
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--host", default=web["host"])
    p.add_argument("--port", type=int, default=web["port"])
    args = p.parse_args()
    langs = list(cfg["sources"]["wikipedia"]["languages"])
    uvicorn.run(create_app(mongo_source(cfg), languages=langs, default_run=web["run"], cache_seconds=web["cache_seconds"],
                              stale_minutes=web["stale_alert_minutes"], health=mongo_health(cfg),
                              stale_event_minutes=web["stale_event_minutes"], stale_detector_seconds=web["stale_detector_seconds"]),
                host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
