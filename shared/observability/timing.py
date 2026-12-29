"""Stage-level latency instrumentation for services.

Durations use a monotonic clock so they are immune to wall-clock jumps.
The start timestamp is also recorded using wall-clock nanoseconds so events
can be placed on a shared timeline across services and nodes (assuming
clocks are synchronized, e.g. with chrony).
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator, MutableMapping
from contextlib import contextmanager
from typing import Any, Protocol


class StageMetrics(Protocol):
    """Metrics sink required by :class:`StageTimer`."""

    def record_stage_latency(self, stage: str, event_type: str | None, seconds: float) -> None: ...

    def record_e2e_latency(self, event_type: str, seconds: float) -> None: ...


class StageTimer:
    """Measure, log, and record latency for named pipeline stages."""

    def __init__(
        self,
        service_name: str,
        metrics: StageMetrics,
        logger: logging.Logger,
        *,
        monotonic_ns: Callable[[], int] = time.monotonic_ns,
        wall_time_ns: Callable[[], int] = time.time_ns,
    ) -> None:
        self.service_name = service_name
        self._metrics = metrics
        self._logger = logger
        self._monotonic_ns = monotonic_ns
        self._wall_time_ns = wall_time_ns

    @contextmanager
    def stage(
        self,
        stage: str,
        *,
        event_type: str | None = None,
        event_id: str | None = None,
        correlation_id: str | None = None,
        fields: MutableMapping[str, Any] | None = None,
    ) -> Iterator[MutableMapping[str, Any]]:
        """Time a block and emit both a histogram observation and JSON log field.

        ``fields`` may be populated inside the block (for example with the
        ``event_id`` returned by ``publish``) and is included in the stage
        log entry when the block exits. Exceptions are recorded with their
        type and re-raised unchanged.
        """
        extra: MutableMapping[str, Any] = {} if fields is None else fields
        started_monotonic = self._monotonic_ns()
        started_wall = self._wall_time_ns()
        error_type: str | None = None
        try:
            yield extra
        except BaseException as exc:
            error_type = type(exc).__name__
            raise
        finally:
            duration_s = max(0.0, (self._monotonic_ns() - started_monotonic) / 1_000_000_000)
            extra_event_type = extra.get("event_type")
            resolved_event_type = (
                event_type
                or (extra_event_type if isinstance(extra_event_type, str) else None)
                or "unknown"
            )
            self._metrics.record_stage_latency(stage, resolved_event_type, duration_s)

            log_fields: dict[str, Any] = {
                "stage": stage,
                "stage_started_at_ns": started_wall,
                "duration_ms": round(duration_s * 1000.0, 3),
                "event_type": resolved_event_type,
            }
            if event_id is not None:
                log_fields["event_id"] = event_id
            if correlation_id is not None:
                log_fields["correlation_id"] = correlation_id
            for key, value in extra.items():
                if value is not None:
                    log_fields[key] = value
            if error_type is not None:
                log_fields["error_type"] = error_type
            self._logger.info("stage completed", extra={"fields": log_fields})

    def record_e2e(self, event_type: str, event_ts_ns: int) -> float:
        """Record end-to-end latency from an envelope timestamp to now."""
        duration_s = max(0.0, (self._wall_time_ns() - event_ts_ns) / 1_000_000_000)
        self._metrics.record_e2e_latency(event_type, duration_s)
        return duration_s


__all__ = ["StageMetrics", "StageTimer"]
