"""Minimal NATS bus client implementing the service contract."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

import nats
from nats.aio.client import Client as NatsClient
from nats.aio.msg import Msg
from nats.aio.subscription import Subscription
from pydantic import BaseModel

from shared.bus.subjects import event_filter, event_subject
from shared.events import (
    DEFAULT_REGISTRY,
    Envelope,
    EventRegistry,
    EventSchemaError,
    decode,
    encode,
)
from shared.events.deadletter import DeadLetter, DeadLetterQueue, InMemoryDeadLetterQueue
from shared.observability import StageTimer

EventHandler = Callable[[Envelope, BaseModel], Awaitable[None] | None]


class Bus(Protocol):
    """Small async publish/subscribe interface used by services."""

    async def connect(self) -> None: ...

    async def close(self, timeout: float = 5.0) -> None: ...

    async def publish(
        self,
        model: BaseModel,
        *,
        source: str,
        correlation_id: str | None = None,
        confidence: float | None = None,
        provenance: Any = None,
    ) -> dict[str, Any]: ...

    async def subscribe(
        self,
        pattern: str,
        handler: EventHandler,
        *,
        queue: str | None = None,
    ) -> Subscription: ...


def _raw_description(raw: bytes | str) -> tuple[str, str | None, str | None]:
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    try:
        data = json.loads(text)
        if isinstance(data, dict):
            event_type = data.get("type")
            version = data.get("v")
            return (
                text,
                event_type if isinstance(event_type, str) else None,
                version if isinstance(version, str) else None,
            )
    except (json.JSONDecodeError, TypeError):
        pass
    return text, None, None


class NatsBus:
    """NATS implementation of the event bus contract."""

    def __init__(
        self,
        url: str = "nats://127.0.0.1:4222",
        *,
        prefix: str = "steve",
        registry: EventRegistry = DEFAULT_REGISTRY,
        dlq: DeadLetterQueue | None = None,
        logger: logging.Logger | None = None,
        on_invalid: Callable[[], None] | None = None,
        name: str | None = None,
        stage_timer: StageTimer | None = None,
    ) -> None:
        self.url = url
        self.prefix = prefix
        self.registry = registry
        self.dlq: DeadLetterQueue = dlq or InMemoryDeadLetterQueue()
        self.logger = logger or logging.getLogger("steve.bus")
        self.on_invalid = on_invalid
        self.name = name
        self.stage_timer = stage_timer
        self._nc: NatsClient | None = None

    @property
    def connected(self) -> bool:
        return self._nc is not None and self._nc.is_connected

    async def connect(self) -> None:
        """Connect to NATS, failing fast if the server is unavailable."""
        if self.connected:
            return
        kwargs: dict[str, Any] = {}
        if self.name:
            kwargs["name"] = self.name
        self._nc = await nats.connect(self.url, **kwargs)

    async def close(self, timeout: float = 5.0) -> None:
        """Drain subscriptions and close the connection."""
        nc = self._nc
        self._nc = None
        if nc is None:
            return
        try:
            if nc.is_connected:
                await asyncio.wait_for(nc.drain(), timeout=timeout)
            else:
                await nc.close()
        except Exception:
            with contextlib.suppress(Exception):
                await nc.close()

    async def flush(self, timeout: float = 5.0) -> None:
        """Flush any buffered publishes to the server."""
        if self._nc is None:
            raise RuntimeError("bus is not connected")
        await asyncio.wait_for(self._nc.flush(), timeout=timeout)

    async def publish(
        self,
        model: BaseModel,
        *,
        source: str,
        correlation_id: str | None = None,
        confidence: float | None = None,
        provenance: Any = None,
    ) -> dict[str, Any]:
        """Encode ``model`` into an event envelope and publish it."""
        if self._nc is None or not self._nc.is_connected:
            raise RuntimeError("bus is not connected")
        event = encode(
            self.registry,
            model,
            source,
            correlation_id=correlation_id,
            confidence=confidence,
            provenance=provenance,
        )
        subject = event_subject(str(event["type"]), self.prefix)
        payload = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        await self._nc.publish(subject, payload)
        return event

    async def subscribe(
        self,
        pattern: str,
        handler: EventHandler,
        *,
        queue: str | None = None,
    ) -> Subscription:
        """Subscribe to events matching ``pattern`` and dispatch validated events.

        Failed decodes are recorded in the configured dead-letter queue and
        logged; handler errors are logged and do not tear down the service.
        """
        if self._nc is None or not self._nc.is_connected:
            raise RuntimeError("bus is not connected")
        subject = event_filter(pattern, self.prefix)

        async def _callback(msg: Msg) -> None:
            decode_fields: dict[str, Any] = {}
            try:
                if self.stage_timer is not None:
                    with self.stage_timer.stage("bus.decode", fields=decode_fields):
                        envelope, payload = decode(self.registry, msg.data)
                        decode_fields["event_type"] = envelope.type
                        decode_fields["event_id"] = envelope.id
                        decode_fields["correlation_id"] = envelope.correlation_id
                else:
                    envelope, payload = decode(self.registry, msg.data)
            except EventSchemaError as exc:
                text, event_type, version = _raw_description(msg.data)
                self.dlq.append(
                    DeadLetter(
                        raw=text,
                        error=str(exc),
                        error_type=type(exc).__name__,
                        event_type=event_type,
                        version=version,
                    )
                )
                self.logger.warning(
                    "invalid event message",
                    extra={"fields": {"subject": msg.subject, "error": str(exc)}},
                )
                if self.on_invalid is not None:
                    self.on_invalid()
                return

            try:
                result = handler(envelope, payload)
                if inspect.isawaitable(result):
                    await result
            except Exception as exc:  # keep service alive on handler failures
                self.logger.exception(
                    "event handler failed",
                    extra={"fields": {"event_type": envelope.type, "error": str(exc)}},
                )

        kwargs: dict[str, Any] = {"cb": _callback}
        if queue:
            kwargs["queue"] = queue
        return await self._nc.subscribe(subject, **kwargs)


__all__ = ["Bus", "EventHandler", "NatsBus"]
