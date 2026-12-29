"""Service lifecycle runtime implementing the service contract."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import signal
import time
from collections.abc import Coroutine
from typing import Any, TypeVar

from pydantic import BaseModel

from shared.bus import Bus, NatsBus
from shared.events import DEFAULT_REGISTRY, Envelope, Provenance
from shared.events.deadletter import (
    DeadLetter,
    DeadLetterQueue,
    FileDeadLetterQueue,
    InMemoryDeadLetterQueue,
)
from shared.events.types.system import SystemHeartbeat
from shared.observability import StageTimer
from shared.service.config import ServiceConfig
from shared.service.logging import configure_logging
from shared.service.metrics import MetricsEndpoints, MetricsServer, ServiceMetrics

T = TypeVar("T")


class ServiceRuntime:
    """Owns config, bus, heartbeat, signals, metrics, logs, and shutdown."""

    def __init__(
        self,
        config: ServiceConfig,
        *,
        bus: Bus | None = None,
        metrics: ServiceMetrics | None = None,
        dlq: DeadLetterQueue | None = None,
    ) -> None:
        self.config = config
        self.logger = configure_logging(config.service_name, config.log_level)
        self.dlq: DeadLetterQueue
        if dlq is not None:
            self.dlq = dlq
        elif config.dlq_path:
            self.dlq = FileDeadLetterQueue(config.dlq_path)
        else:
            self.dlq = InMemoryDeadLetterQueue()
        self.metrics = metrics or ServiceMetrics(config.service_name)
        self.timing = StageTimer(config.service_name, self.metrics, self.logger)
        self.metrics_endpoints = MetricsEndpoints(
            self.metrics.registry,
            snapshot_provider=self.metrics.snapshot,
            stream_interval_s=config.live_metrics_interval_s,
            path_prefix=config.metrics_path_prefix,
        )
        self.metrics_server = MetricsServer(
            config.metrics_host,
            config.metrics_port,
            self.metrics.registry,
            endpoints=self.metrics_endpoints,
        )
        self.bus: Bus = bus or NatsBus(
            config.nats_url,
            prefix=config.subject_prefix,
            registry=DEFAULT_REGISTRY,
            dlq=self.dlq,
            logger=logging.getLogger("steve.bus"),
            on_invalid=self.metrics.record_invalid,
            name=config.service_name,
            stage_timer=self.timing,
        )
        self._shutdown_event = asyncio.Event()
        self._tasks: set[asyncio.Task[Any]] = set()
        self._started_monotonic = time.monotonic()
        self._started_wall = time.time()

    def request_shutdown(self) -> None:
        self._shutdown_event.set()

    @property
    def shutdown_requested(self) -> bool:
        return self._shutdown_event.is_set()

    async def setup(self) -> None:
        """Override to subscribe to events or start service-specific resources."""

    async def on_shutdown(self) -> None:
        """Override to release service-specific resources before the bus closes."""

    def spawn(self, coro: Coroutine[Any, Any, T], *, name: str | None = None) -> asyncio.Task[T]:
        """Start a tracked background task that is cancelled during shutdown."""
        task: asyncio.Task[T] = asyncio.create_task(coro, name=name)
        self._tasks.add(task)

        def _done(finished: asyncio.Task[Any]) -> None:
            self._tasks.discard(finished)
            if finished.cancelled():
                return
            exc = finished.exception()
            if exc is not None:
                self.logger.error(
                    "background task failed",
                    extra={"fields": {"task": finished.get_name(), "error": str(exc)}},
                    exc_info=exc,
                )

        task.add_done_callback(_done)
        return task

    async def publish(
        self,
        model: BaseModel,
        *,
        provenance: Provenance | str | None = None,
        correlation_id: str | None = None,
        confidence: float | None = None,
    ) -> dict[str, Any]:
        """Publish a registered payload model with standard envelope metadata."""
        event_type = DEFAULT_REGISTRY.event_type_for_model(type(model))
        publish_fields: dict[str, Any] = {"event_type": event_type}
        with self.timing.stage(
            "bus.publish",
            event_type=event_type,
            fields=publish_fields,
        ):
            event = await self.bus.publish(
                model,
                source=self.config.service_name,
                provenance=provenance,
                correlation_id=correlation_id,
                confidence=confidence,
            )
            publish_fields["event_type"] = str(event.get("type", event_type or ""))
            publish_fields["event_id"] = event.get("id")
            publish_fields["correlation_id"] = event.get("correlation_id")
        event_type = str(event.get("type", ""))
        self.metrics.record_published(event_type)
        return event

    async def subscribe(
        self,
        pattern: str,
        handler: Any,
        *,
        queue: str | None = None,
    ) -> Any:
        """Subscribe to an event pattern and track received-event metrics."""

        async def _wrapped(envelope: Envelope, payload: BaseModel) -> None:
            self.metrics.record_received(envelope.type)
            e2e_seconds = self.timing.record_e2e(envelope.type, envelope.ts_ns)
            handler_fields = {"e2e_ms": round(e2e_seconds * 1000.0, 3)}
            with self.timing.stage(
                "handler",
                event_type=envelope.type,
                event_id=envelope.id,
                correlation_id=envelope.correlation_id,
                fields=handler_fields,
            ):
                result = handler(envelope, payload)
                if inspect.isawaitable(result):
                    await result

        return await self.bus.subscribe(pattern, _wrapped, queue=queue)

    def record_invalid(
        self,
        raw: str,
        error: Exception | str,
        *,
        event_type: str | None = None,
        version: str | None = None,
    ) -> None:
        """Record an invalid payload/message in the DLQ and metrics."""
        error_message = str(error)
        error_type = type(error).__name__ if isinstance(error, Exception) else "InvalidMessage"
        self.dlq.append(
            DeadLetter(
                raw=raw,
                error=error_message,
                error_type=error_type,
                event_type=event_type,
                version=version,
            )
        )
        self.metrics.record_invalid()
        self.logger.warning(
            "invalid service output",
            extra={"fields": {"error": error_message, "error_type": error_type}},
        )

    async def _heartbeat_loop(self) -> None:
        interval = self.config.heartbeat_interval_s
        while not self._shutdown_event.is_set():
            uptime = time.monotonic() - self._started_monotonic
            heartbeat = SystemHeartbeat(
                service=self.config.service_name,
                status="ok",
                uptime_seconds=max(0.0, uptime),
            )
            try:
                await self.publish(heartbeat, provenance=Provenance.observed)
                self.metrics.record_heartbeat()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.error(
                    "heartbeat publish failed",
                    extra={"fields": {"error": str(exc)}},
                )
            try:
                await asyncio.wait_for(self._shutdown_event.wait(), timeout=interval)
            except TimeoutError:
                continue

    async def _shutdown_cleanup(self) -> None:
        async with asyncio.timeout(self.config.shutdown_timeout_s):
            try:
                await self.on_shutdown()
            except Exception as exc:
                self.logger.error(
                    "shutdown hook failed",
                    extra={"fields": {"error": str(exc)}},
                )
            tasks = [task for task in self._tasks if not task.done()]
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            try:
                await self.bus.close(timeout=self.config.shutdown_timeout_s)
            except Exception as exc:
                self.logger.error(
                    "bus close failed",
                    extra={"fields": {"error": str(exc)}},
                )

    async def run(self) -> None:
        """Run the service until SIGTERM/SIGINT, then shut down cleanly."""
        loop = asyncio.get_running_loop()
        installed_signals: list[signal.Signals] = []
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.request_shutdown)
                installed_signals.append(sig)
            except (NotImplementedError, RuntimeError, ValueError):
                pass

        self._started_monotonic = time.monotonic()
        self._started_wall = time.time()
        self.metrics.mark_started()
        if self.config.metrics_standalone:
            self.metrics_server.start()
        try:
            await self.bus.connect()
            await self.setup()
            self.spawn(self._heartbeat_loop(), name="heartbeat")
            self.logger.info(
                "service started",
                extra={
                    "fields": {
                        "nats_url": self.config.nats_url,
                        "subject_prefix": self.config.subject_prefix,
                        "metrics_port": self.config.metrics_port,
                        "started_at": self._started_wall,
                    }
                },
            )
            await self._shutdown_event.wait()
            self.logger.info("shutdown requested")
        finally:
            try:
                await self._shutdown_cleanup()
            except TimeoutError:
                self.logger.error("graceful shutdown timed out")
            finally:
                self.metrics.mark_stopped()
                self.metrics_server.stop()
                for sig in installed_signals:
                    with contextlib.suppress(NotImplementedError, RuntimeError, ValueError):
                        loop.remove_signal_handler(sig)
                self.logger.info("service stopped")


__all__ = ["ServiceRuntime"]
