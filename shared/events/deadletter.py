"""Dead-letter handling for messages that fail validation at a boundary.

Messages that cannot be parsed into a valid envelope, or whose payload
does not match the registered schema (unknown type, unsupported major,
bad fields) are appended to a :class:`DeadLetterQueue` instead of being
silently dropped or crashing the consumer.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

from shared.events.envelope import Envelope
from shared.events.errors import EventSchemaError


@dataclass(frozen=True)
class DeadLetter:
    """A record of a message that failed validation."""

    raw: str
    error: str
    error_type: str
    event_type: str | None = None
    version: str | None = None
    ts_ns: int = field(default_factory=lambda: time.time_ns())

    def to_json(self) -> str:
        return json.dumps(
            {
                "raw": self.raw,
                "error": self.error,
                "error_type": self.error_type,
                "event_type": self.event_type,
                "version": self.version,
                "ts_ns": self.ts_ns,
            },
            ensure_ascii=False,
        )

    @classmethod
    def from_json(cls, line: str) -> "DeadLetter":
        d = json.loads(line)
        return cls(**d)


class DeadLetterQueue(Protocol):
    def append(self, record: DeadLetter) -> None: ...


@dataclass
class InMemoryDeadLetterQueue:
    """Queue that keeps records in memory (tests, single-process tools)."""

    records: list[DeadLetter] = field(default_factory=list)

    def append(self, record: DeadLetter) -> None:
        self.records.append(record)


class FileDeadLetterQueue:
    """Append-only JSONL dead-letter file. One record per line."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, record: DeadLetter) -> None:
        with self.path.open("a", encoding="utf-8") as f:
            f.write(record.to_json() + "\n")

    def read(self) -> list[DeadLetter]:
        if not self.path.exists():
            return []
        with self.path.open(encoding="utf-8") as f:
            return [DeadLetter.from_json(line) for line in f if line.strip()]


def _safe_describe(raw: bytes | str) -> tuple[str, str | None, str | None]:
    """Best-effort extraction of event_type/version from a bad message."""
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    try:
        d = json.loads(text)
        if isinstance(d, dict):
            return text, d.get("type"), d.get("v")
    except (json.JSONDecodeError, TypeError):
        pass
    return text, None, None


def receive_or_deadletter(
    registry,
    raw: bytes | str,
    dlq: DeadLetterQueue,
) -> tuple[Envelope, object] | None:
    """Validate a message; on failure record it in ``dlq`` and return None.

    ``registry`` is any object with a ``lookup(event_type, version)``
    method (e.g. :data:`shared.events.registry.DEFAULT_REGISTRY`).
    """
    try:
        from shared.events.registry import decode

        return decode(registry, raw)
    except EventSchemaError as e:
        text, event_type, version = _safe_describe(raw)
        dlq.append(
            DeadLetter(
                raw=text,
                error=str(e),
                error_type=type(e).__name__,
                event_type=event_type,
                version=version,
            )
        )
        return None
