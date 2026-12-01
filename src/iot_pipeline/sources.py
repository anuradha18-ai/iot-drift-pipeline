"""Message-queue adapters. The pipeline only depends on the ``Source`` protocol."""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Iterator, Protocol

from .models import RawMessage

log = logging.getLogger(__name__)


class Source(Protocol):
    def poll_batch(self, max_messages: int, timeout_s: float) -> list[RawMessage]: ...
    def commit(self) -> None: ...
    def close(self) -> None: ...


class KafkaSource:
    """At-least-once consumer: offsets are committed manually, only after the sink succeeds."""

    def __init__(self, bootstrap_servers: str, topic: str, group_id: str):
        from confluent_kafka import Consumer  # imported lazily so tests need no broker client

        self._consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
        })
        self._consumer.subscribe([topic])
        log.info("subscribed to %s as group %s", topic, group_id)

    def poll_batch(self, max_messages: int, timeout_s: float) -> list[RawMessage]:
        from confluent_kafka import KafkaException

        out: list[RawMessage] = []
        # consume() returns when max_messages arrive OR timeout elapses -> natural micro-batch.
        for m in self._consumer.consume(num_messages=max_messages, timeout=timeout_s):
            if m.error():
                if m.error().fatal():
                    raise KafkaException(m.error())
                log.warning("transient consumer error: %s", m.error())
                continue
            headers = {k: v.decode("utf-8", "replace") for k, v in (m.headers() or []) if v is not None}
            out.append(RawMessage(
                topic=m.topic(), partition=m.partition(), offset=m.offset(), value=m.value() or b"",
                key=m.key().decode("utf-8", "replace") if m.key() else None, headers=headers))
        return out

    def commit(self) -> None:
        self._consumer.commit(asynchronous=False)

    def close(self) -> None:
        self._consumer.close()


class FileSource:
    """JSON-lines replay source: run the whole pipeline locally without a broker."""

    def __init__(self, path: Path | str, topic: str = "file"):
        self._topic = topic
        self._lines: Iterator[tuple[int, bytes]] = self._read(Path(path))

    @staticmethod
    def _read(path: Path) -> Iterator[tuple[int, bytes]]:
        with open(path, "rb") as fh:
            for lineno, line in enumerate(fh):
                if line.strip():
                    yield lineno, line.rstrip(b"\r\n")

    def poll_batch(self, max_messages: int, timeout_s: float) -> list[RawMessage]:
        batch = []
        for lineno, line in self._lines:
            batch.append(RawMessage(self._topic, 0, lineno, line))
            if len(batch) >= max_messages:
                break
        return batch

    def commit(self) -> None:  # replay source has no offsets to persist
        pass

    def close(self) -> None:
        pass
