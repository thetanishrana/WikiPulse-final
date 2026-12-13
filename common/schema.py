"""The shared TextEvent format. Field names and meanings follow docs/CONTRACTS.md section 1."""
from __future__ import annotations

import hashlib
from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class TextEvent:
    event_id: str
    source: str
    event_time: str            # ISO-8601 UTC
    ingest_time: str           # ISO-8601 UTC
    lang: str
    topic: str
    user: str                  # salted SHA-256 hex digest
    is_bot: bool
    action: str                # "edit" | "new" | "post"
    topic_id: str | None = None
    size_delta: int | None = None
    text: str | None = None
    url: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def kafka_key(self) -> str:
        return f"{self.source}|{self.lang}|{self.topic}"


def hash_user(user: str, salt: str) -> str:
    return hashlib.sha256((salt + user).encode("utf-8")).hexdigest()
