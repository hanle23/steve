"""Tests for stage timing, latency metrics, and service instrumentation."""

from __future__ import annotations

import asyncio
import logging
import time
import unittest
from typing import Any

from pydantic import BaseModel

from shared.events import DEFAULT_REGISTRY, Envelope
from shared.events.types.system import SystemHeartbeat
from shared.events.types.vision import PersonEntered
from shared.observability import StageTimer
from shared.service import ServiceConfig, ServiceMetrics, ServiceRuntime


class _RecordingMetrics:
    def __init__(self) -> None:
        self.stages: list[tuple[str, str | None, float]] = []
        self.e2e: list[tuple[str, float]] = []

    def record_stage_latency(self, stage: str, event_type: str | None, seconds: float) -> None:
        self.stages.append((stage, event_type, seconds))

    def record_e2e_latency(self, event_type: str, seconds: float) -> None:
        self.e2e.append((event_type, seconds))


class _FakeBus:
    def __init__(self) -> None:
        self.handler: Any = None
        self.published: list[BaseModel] = []

    async def connect(self) -> None:
        return None

    async def close(self, timeout: float = 5.0) -> None:
        return None

    async def publish(
        self,
        model: BaseModel,
        *,
        source: str,
        correlation_id: str | None = None,
        confidence: float | None = None,
        provenance: Any = None,
    ) -> dict[str, Any]:
        self.published.append(model)
        event_type = DEFAULT_REGISTRY.event_type_for_model(type(model)) or ""
        return {
            "id": "published-event-id",
            "type": event_type,
            "source": source,
            "correlation_id": correlation_id,
        }

    async def subscribe(self, pattern: str, handler: Any, *, queue: str | None = None) -> None:
        self.handler = handler


class TestStageTimer(unittest.TestCase):
    def test_stage_records_metrics_and_structured_fields(self) -> None:
        metrics = _RecordingMetrics()
        logger = logging.getLogger("steve.test.timing")
        monotonic = iter([1_000_000_000, 1_250_000_000])
        timer = StageTimer(
            "test-service",
            metrics,
            logger,
            monotonic_ns=lambda: next(monotonic),
            wall_time_ns=lambda: 1_700_000_000_123_456_789,
        )
        fields: dict[str, Any] = {}
        with (
            self.assertLogs(logger, level="INFO") as captured,
            timer.stage(
                "handler",
                event_type="vision.person_entered",
                event_id="evt-1",
                correlation_id="corr-1",
                fields=fields,
            ) as current_fields,
        ):
            current_fields["detail"] = "processed"

        self.assertEqual(metrics.stages, [("handler", "vision.person_entered", 0.25)])
        payload = captured.records[0].fields
        self.assertEqual(payload["stage"], "handler")
        self.assertEqual(payload["duration_ms"], 250.0)
        self.assertEqual(payload["event_type"], "vision.person_entered")
        self.assertEqual(payload["event_id"], "evt-1")
        self.assertEqual(payload["correlation_id"], "corr-1")
        self.assertEqual(payload["detail"], "processed")
        self.assertEqual(payload["stage_started_at_ns"], 1_700_000_000_123_456_789)

    def test_stage_records_exception_and_reraises(self) -> None:
        metrics = _RecordingMetrics()
        logger = logging.getLogger("steve.test.timing.errors")
        monotonic = iter([10, 30])
        timer = StageTimer(
            "test-service",
            metrics,
            logger,
            monotonic_ns=lambda: next(monotonic),
            wall_time_ns=lambda: 100,
        )
        with (
            self.assertLogs(logger, level="INFO") as captured,
            self.assertRaisesRegex(ValueError, "boom"),
            timer.stage("adapter.parse", event_type="vision.person_entered"),
        ):
            raise ValueError("boom")

        self.assertEqual(len(metrics.stages), 1)
        payload = captured.records[0].fields
        self.assertEqual(payload["error_type"], "ValueError")
        self.assertIn("duration_ms", payload)

    def test_record_e2e_clamps_negative_clock_skew(self) -> None:
        metrics = _RecordingMetrics()
        timer = StageTimer(
            "test-service",
            metrics,
            logging.getLogger("steve.test.timing.e2e"),
            wall_time_ns=lambda: 1_000_000_000,
        )
        self.assertEqual(timer.record_e2e("vision.person_entered", 1_500_000_000), 0.0)
        self.assertEqual(metrics.e2e, [("vision.person_entered", 0.0)])


class TestServiceMetrics(unittest.TestCase):
    def test_latency_histograms_are_exported(self) -> None:
        metrics = ServiceMetrics("metrics-test")
        metrics.record_stage_latency("handler", "vision.person_entered", 0.125)
        metrics.record_e2e_latency("vision.person_entered", 0.25)

        registry = metrics.registry
        self.assertEqual(
            registry.get_sample_value(
                "steve_stage_latency_seconds_count",
                {
                    "service": "metrics-test",
                    "stage": "handler",
                    "event_type": "vision.person_entered",
                },
            ),
            1.0,
        )
        self.assertEqual(
            registry.get_sample_value(
                "steve_event_e2e_latency_seconds_count",
                {"service": "metrics-test", "event_type": "vision.person_entered"},
            ),
            1.0,
        )


class TestRuntimeInstrumentation(unittest.TestCase):
    def test_publish_and_subscribe_record_stage_and_e2e_metrics(self) -> None:
        async def scenario() -> None:
            config = ServiceConfig(
                service_name="instrumented-test",
                log_level="ERROR",
            )
            bus = _FakeBus()
            runtime = ServiceRuntime(config, bus=bus)  # type: ignore[arg-type]

            await runtime.publish(
                SystemHeartbeat(service="instrumented-test", status="ok", uptime_seconds=1.0)
            )
            self.assertEqual(len(bus.published), 1)

            received: list[object] = []

            async def handler(envelope: Envelope, payload: BaseModel) -> None:
                received.append(payload)

            await runtime.subscribe("vision.person_entered", handler)
            envelope = Envelope(
                id="evt-in",
                type="vision.person_entered",
                v="1.0.0",
                ts_ns=time.time_ns() - 2_000_000,
                source="source-service",
                correlation_id="corr-in",
                payload={"zone": "front_door", "camera": "cam", "confidence": 0.9},
            )
            payload = PersonEntered(zone="front_door", camera="cam", confidence=0.9)
            await bus.handler(envelope, payload)

            self.assertEqual(len(received), 1)
            registry = runtime.metrics.registry
            publish_count = registry.get_sample_value(
                "steve_stage_latency_seconds_count",
                {
                    "service": "instrumented-test",
                    "stage": "bus.publish",
                    "event_type": "system.heartbeat",
                },
            )
            handler_count = registry.get_sample_value(
                "steve_stage_latency_seconds_count",
                {
                    "service": "instrumented-test",
                    "stage": "handler",
                    "event_type": "vision.person_entered",
                },
            )
            e2e_count = registry.get_sample_value(
                "steve_event_e2e_latency_seconds_count",
                {
                    "service": "instrumented-test",
                    "event_type": "vision.person_entered",
                },
            )
            self.assertEqual(publish_count, 1.0)
            self.assertEqual(handler_count, 1.0)
            self.assertEqual(e2e_count, 1.0)

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
