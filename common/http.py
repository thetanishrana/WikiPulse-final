"""Polite JSON-over-HTTP helper for Wikimedia APIs: retries on rate limits, 5xx and server lag."""
from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

import requests

log = logging.getLogger("common.http")
RETRY_STATUSES = (429, 500, 502, 503, 504)


def get_json(
    session: Any,
    url: str,
    params: dict[str, str],
    user_agent: str,
    *,
    max_retries: int,
    timeout: float = 30,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """GET and decode JSON. Retries with backoff (honouring Retry-After) when the API is busy."""
    for attempt in range(max_retries + 1):
        try:
            resp = session.get(url, params=params, headers={"User-Agent": user_agent}, timeout=timeout)
        except (requests.Timeout, requests.ConnectionError) as exc:  # slow or unreachable: back off and retry
            log.warning("request failed (attempt %d): %s", attempt + 1, type(exc).__name__)
            sleep(2**attempt)
            continue
        retryable = resp.status_code in RETRY_STATUSES
        body: dict[str, Any] = {}
        if not retryable:
            resp.raise_for_status()
            body = resp.json()
            retryable = body.get("error", {}).get("code") == "maxlag"  # MediaWiki: servers are lagging
        if not retryable:
            if "error" in body:
                raise RuntimeError(f"API error from {url}: {body['error']}")
            return body
        wait = float(resp.headers.get("Retry-After", 2**attempt))
        log.warning("API busy (attempt %d); waiting %.0fs", attempt + 1, wait)
        sleep(wait)
    raise RuntimeError(f"{url} still busy after {max_retries} retries")
