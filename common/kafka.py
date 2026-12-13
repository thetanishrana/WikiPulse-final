"""Kafka producer wrapper shared by the collector, replayer and alert sink."""
from __future__ import annotations

import logging
from typing import Any, Protocol

log = logging.getLogger("common.kafka")


class Sink(Protocol):
    def send(self, topic: str, key: str | None, value: str) -> None: ...


class KafkaSink:
    def __init__(self, bootstrap_servers: str) -> None:
        from confluent_kafka import Producer

        self._producer = Producer({"bootstrap.servers": bootstrap_servers, "linger.ms": 50})
        self.failed = 0   # messages the broker did not accept; produce() alone cannot tell

    def _delivered(self, err: Any, msg: Any) -> None:
        if err is not None:
            self.failed += 1
            log.error("Kafka did not accept a message for %s: %s (%d failed so far)", msg.topic(), err, self.failed)

    def send(self, topic: str, key: str | None, value: str) -> None:
        while True:
            try:
                self._producer.produce(topic, key=key, value=value.encode("utf-8"), on_delivery=self._delivered)
                break
            except BufferError:  # local queue full (fast replays): let it drain, then retry
                self._producer.poll(1.0)
        self._producer.poll(0)

    def flush(self) -> None:
        left = self._producer.flush(30)
        if left:
            log.error("%d messages were still waiting for Kafka after 30 s", left)
