"""Tests for stage timing, latency metrics, and service instrumentation."""

from __future__ import annotations

import asyncio
import json
import logging
import socket
import threading
import time
import unittest
import urllib.request
from typing import Any

from pydantic import BaseModel

from shared.events import DEFAULT_REGISTRY, Envelope
from shared.events.types.system import SystemHeartbeat
from shared.events.types.vision import PersonEntered
from shared.observability import StageTimer
from shared.service import (
    MetricsEndpoints,
    MetricsServer,
    ServiceConfig,
    ServiceMetrics,
    ServiceRuntime,
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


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


class TestLiveMetricsExport(unittest.TestCase):
    def test_snapshot_exposes_stack_neutral_metric_samples(self) -> None:
        metrics = ServiceMetrics("snapshot-test")
        metrics.mark_started()
        metrics.record_stage_latency("handler", "vision.person_entered", 0.125)
        metrics.record_e2e_latency("vision.person_entered", 0.25)

        snapshot = metrics.snapshot()
        self.assertEqual(snapshot["schema_version"], 1)
        self.assertEqual(snapshot["service"], "snapshot-test")
        self.assertTrue(snapshot["timestamp"].endswith("Z"))
        self.assertIsInstance(snapshot["timestamp_ns"], int)
        json.dumps(snapshot, allow_nan=False)

        families = snapshot["metrics"]
        self.assertEqual(families["steve_service_up"]["type"], "gauge")
        self.assertEqual(
            families["steve_service_up"]["samples"],
            [{"labels": {"service": "snapshot-test"}, "value": 1.0}],
        )

        stage = families["steve_stage_latency_seconds"]
        self.assertEqual(stage["type"], "histogram")
        sample = next(item for item in stage["samples"] if item["labels"].get("stage") == "handler")
        self.assertEqual(
            sample["labels"],
            {
                "service": "snapshot-test",
                "stage": "handler",
                "event_type": "vision.person_entered",
            },
        )
        self.assertEqual(sample["count"], 1.0)
        self.assertAlmostEqual(sample["sum"], 0.125)
        self.assertEqual(sample["buckets"][-1], {"le": "+Inf", "count": 1.0})

        e2e = families["steve_event_e2e_latency_seconds"]
        self.assertEqual(e2e["samples"][0]["count"], 1.0)
        self.assertAlmostEqual(e2e["samples"][0]["sum"], 0.25)

    def test_metrics_server_exposes_json_and_sse_live_snapshots(self) -> None:
        metrics = ServiceMetrics("live-test")
        metrics.mark_started()
        metrics.record_stage_latency("handler", "vision.person_entered", 0.125)
        port = _free_port()
        server = MetricsServer(
            "127.0.0.1",
            port,
            metrics.registry,
            snapshot_provider=metrics.snapshot,
            stream_interval_s=0.05,
        )
        server.start()
        try:
            base_url = f"http://127.0.0.1:{port}"
            with urllib.request.urlopen(f"{base_url}/metrics.json", timeout=2.0) as response:
                self.assertEqual(response.status, 200)
                self.assertIn("application/json", response.headers["Content-Type"])
                snapshot = json.loads(response.read())
            self.assertEqual(snapshot["service"], "live-test")
            self.assertIn("steve_stage_latency_seconds", snapshot["metrics"])

            with urllib.request.urlopen(f"{base_url}/metrics/stream", timeout=2.0) as response:
                self.assertEqual(response.status, 200)
                self.assertIn("text/event-stream", response.headers["Content-Type"])
                event = ""
                data: dict[str, Any] | None = None
                for _ in range(10):
                    raw = response.readline()
                    if not raw:
                        break
                    line = raw.decode("utf-8").rstrip("\r\n")
                    if line.startswith("event:"):
                        event = line.partition(":")[2].strip()
                    elif line.startswith("data:"):
                        data = json.loads(line.partition(":")[2].strip())
                        break
                self.assertEqual(event, "metrics")
                self.assertIsNotNone(data)
                assert data is not None
                self.assertEqual(data["service"], "live-test")
                self.assertIn("steve_stage_latency_seconds", data["metrics"])

            with urllib.request.urlopen(f"{base_url}/metrics", timeout=2.0) as response:
                self.assertEqual(response.status, 200)
                self.assertIn("steve_stage_latency_seconds", response.read().decode())
        finally:
            server.stop()

    def test_metrics_endpoints_can_be_mounted_under_a_path_prefix(self) -> None:
        metrics = ServiceMetrics("mounted-test")
        metrics.mark_started()
        metrics.record_stage_latency("handler", "vision.person_entered", 0.125)
        endpoints = MetricsEndpoints(
            metrics.registry,
            snapshot_provider=metrics.snapshot,
            path_prefix="/steve",
        )

        self.assertEqual(endpoints.prometheus_path, "/steve/metrics")
        self.assertEqual(endpoints.snapshot_path, "/steve/metrics.json")
        self.assertEqual(endpoints.stream_path, "/steve/metrics/stream")
        self.assertEqual(endpoints.health_path, "/steve/healthz")

        snapshot = json.loads(endpoints.render_snapshot())
        self.assertEqual(snapshot["service"], "mounted-test")
        self.assertIn("steve_stage_latency_seconds", snapshot["metrics"])
        self.assertIn(b"steve_service_up", endpoints.render_prometheus())
        self.assertEqual(endpoints.render_health(), b"ok\n")

        stop_event = threading.Event()
        stream = endpoints.stream_chunks(stop_event)
        chunk = next(stream)
        stop_event.set()
        stream.close()
        self.assertTrue(chunk.startswith(b"event: metrics\ndata: "))
        streamed = json.loads(chunk.partition(b"data: ")[2].strip())
        self.assertEqual(streamed["service"], "mounted-test")


if __name__ == "__main__":
    unittest.main()
