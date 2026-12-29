"""Tests for stage timing, latency metrics, and service instrumentation."""

from __future__ import annotations

import asyncio
import json
import logging
import socket
import threading
import time
import unittest
import urllib.error
import urllib.request
from types import SimpleNamespace
from typing import Any

from prometheus_client import CollectorRegistry, Gauge, Summary
from pydantic import BaseModel

from shared.bus import NatsBus
from shared.events import DEFAULT_REGISTRY, Envelope, encode
from shared.events.deadletter import InMemoryDeadLetterQueue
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
from shared.service.metrics import build_snapshot, normalize_metrics_path_prefix


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _read_sse_json(response: Any) -> tuple[str, dict[str, Any]]:
    event = ""
    for _ in range(20):
        raw = response.readline()
        if not raw:
            break
        line = raw.decode("utf-8").rstrip("\r\n")
        if line.startswith("event:"):
            event = line.partition(":")[2].strip()
        elif line.startswith("data:"):
            return event, json.loads(line.partition(":")[2].strip())
    raise AssertionError("stream ended before a metrics SSE event was received")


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
        self.publish_error: Exception | None = None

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
        if self.publish_error is not None:
            raise self.publish_error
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


class _FakeNatsClient:
    def __init__(self) -> None:
        self.is_connected = True
        self.subject: str | None = None
        self.callback: Any = None

    async def subscribe(self, subject: str, **kwargs: Any) -> object:
        self.subject = subject
        self.callback = kwargs["cb"]
        return object()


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

    def test_stage_clamps_negative_monotonic_delta_and_reads_event_type_from_fields(self) -> None:
        metrics = _RecordingMetrics()
        logger = logging.getLogger("steve.test.timing.drift")
        monotonic = iter([100, 50])
        timer = StageTimer(
            "test-service",
            metrics,
            logger,
            monotonic_ns=lambda: next(monotonic),
            wall_time_ns=lambda: 42,
        )
        fields: dict[str, Any] = {
            "event_type": "vision.person_entered",
            "event_id": "evt-from-fields",
            "dropped": None,
        }
        with (
            self.assertLogs(logger, level="INFO") as captured,
            timer.stage("handler", fields=fields),
        ):
            pass

        self.assertEqual(metrics.stages, [("handler", "vision.person_entered", 0.0)])
        payload = captured.records[0].fields
        self.assertEqual(payload["duration_ms"], 0.0)
        self.assertEqual(payload["event_type"], "vision.person_entered")
        self.assertEqual(payload["event_id"], "evt-from-fields")
        self.assertNotIn("dropped", payload)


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

    def test_stopped_service_and_unknown_negative_stage_observations(self) -> None:
        metrics = ServiceMetrics("edge-metrics")
        metrics.mark_started()
        metrics.mark_stopped()
        metrics.record_stage_latency("handler", None, -0.5)

        snapshot = metrics.snapshot()
        families = snapshot["metrics"]
        self.assertEqual(
            families["steve_service_up"]["samples"],
            [{"labels": {"service": "edge-metrics"}, "value": 0.0}],
        )
        start_time = families["steve_service_start_time_seconds"]["samples"][0]["value"]
        self.assertGreater(start_time, 0.0)
        stage = families["steve_stage_latency_seconds"]["samples"][0]
        self.assertEqual(stage["labels"]["event_type"], "unknown")
        self.assertEqual(stage["count"], 1.0)
        self.assertEqual(stage["sum"], 0.0)
        self.assertEqual(stage["buckets"][-1], {"le": "+Inf", "count": 1.0})
        self.assertNotIn("steve_event_e2e_latency_seconds", families)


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

    def test_publish_failure_records_stage_metrics_without_published_counter(self) -> None:
        async def scenario() -> None:
            config = ServiceConfig(service_name="publish-fail", log_level="ERROR")
            bus = _FakeBus()
            bus.publish_error = RuntimeError("broker down")
            runtime = ServiceRuntime(config, bus=bus)  # type: ignore[arg-type]

            with self.assertRaisesRegex(RuntimeError, "broker down"):
                await runtime.publish(
                    SystemHeartbeat(service="publish-fail", status="ok", uptime_seconds=1.0)
                )

            registry = runtime.metrics.registry
            self.assertEqual(
                registry.get_sample_value(
                    "steve_stage_latency_seconds_count",
                    {
                        "service": "publish-fail",
                        "stage": "bus.publish",
                        "event_type": "system.heartbeat",
                    },
                ),
                1.0,
            )
            self.assertIsNone(
                registry.get_sample_value(
                    "steve_service_events_published_total",
                    {"service": "publish-fail", "event_type": "system.heartbeat"},
                )
            )

        asyncio.run(scenario())

    def test_handler_failure_still_records_stage_and_e2e_latency(self) -> None:
        async def scenario() -> None:
            config = ServiceConfig(service_name="handler-fail", log_level="ERROR")
            bus = _FakeBus()
            runtime = ServiceRuntime(config, bus=bus)  # type: ignore[arg-type]

            async def handler(envelope: Envelope, payload: BaseModel) -> None:
                raise ValueError("bad handler")

            await runtime.subscribe("vision.person_entered", handler)
            envelope = Envelope(
                id="evt-fail",
                type="vision.person_entered",
                v="1.0.0",
                ts_ns=time.time_ns(),
                source="source-service",
                payload={"zone": "front_door", "camera": "cam", "confidence": 0.9},
            )
            payload = PersonEntered(zone="front_door", camera="cam", confidence=0.9)
            with self.assertRaisesRegex(ValueError, "bad handler"):
                await bus.handler(envelope, payload)

            registry = runtime.metrics.registry
            self.assertEqual(
                registry.get_sample_value(
                    "steve_stage_latency_seconds_count",
                    {
                        "service": "handler-fail",
                        "stage": "handler",
                        "event_type": "vision.person_entered",
                    },
                ),
                1.0,
            )
            self.assertEqual(
                registry.get_sample_value(
                    "steve_event_e2e_latency_seconds_count",
                    {"service": "handler-fail", "event_type": "vision.person_entered"},
                ),
                1.0,
            )
            self.assertEqual(
                registry.get_sample_value(
                    "steve_service_events_received_total",
                    {"service": "handler-fail", "event_type": "vision.person_entered"},
                ),
                1.0,
            )

        asyncio.run(scenario())

    def test_runtime_can_disable_standalone_metrics_and_use_path_prefix(self) -> None:
        async def scenario() -> None:
            port = _free_port()
            config = ServiceConfig(
                service_name="mounted-runtime",
                metrics_port=port,
                metrics_path_prefix="/steve",
                metrics_standalone=False,
                heartbeat_interval_s=0.05,
                shutdown_timeout_s=1.0,
                log_level="ERROR",
            )
            bus = _FakeBus()
            runtime = ServiceRuntime(config, bus=bus)  # type: ignore[arg-type]
            self.assertEqual(runtime.metrics_endpoints.prometheus_path, "/steve/metrics")
            self.assertEqual(runtime.metrics_endpoints.snapshot_path, "/steve/metrics.json")
            self.assertEqual(runtime.metrics_endpoints.stream_path, "/steve/metrics/stream")

            task = asyncio.create_task(runtime.run())
            try:
                deadline = time.monotonic() + 2.0
                while (
                    runtime.metrics.registry.get_sample_value(
                        "steve_service_up", {"service": "mounted-runtime"}
                    )
                    != 1.0
                ):
                    if time.monotonic() > deadline:
                        self.fail("runtime did not start in time")
                    await asyncio.sleep(0.01)

                with self.assertRaises(OSError):
                    await asyncio.to_thread(socket.create_connection, ("127.0.0.1", port), 0.2)
                snapshot = json.loads(runtime.metrics_endpoints.render_snapshot())
                self.assertEqual(snapshot["service"], "mounted-runtime")
                self.assertIn(b"steve_service_up", runtime.metrics_endpoints.render_prometheus())
            finally:
                runtime.request_shutdown()
                await asyncio.wait_for(task, timeout=2.0)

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

    def test_build_snapshot_serializes_sorted_gauge_and_summary_samples(self) -> None:
        registry = CollectorRegistry()
        gauge = Gauge("custom_gauge", "A custom gauge.", ["zone"], registry=registry)
        gauge.labels("back").set(2.0)
        gauge.labels("front").set(1.0)
        summary = Summary("custom_summary", "A custom summary.", ["stage"], registry=registry)
        summary.labels("parse").observe(0.2)
        summary.labels("parse").observe(0.4)

        snapshot = build_snapshot(registry, "custom-service")
        self.assertEqual(snapshot["service"], "custom-service")
        self.assertEqual(
            snapshot["metrics"]["custom_gauge"]["samples"],
            [
                {"labels": {"zone": "back"}, "value": 2.0},
                {"labels": {"zone": "front"}, "value": 1.0},
            ],
        )
        summary_sample = snapshot["metrics"]["custom_summary"]["samples"][0]
        self.assertEqual(summary_sample["labels"], {"stage": "parse"})
        self.assertEqual(summary_sample["count"], 2.0)
        self.assertAlmostEqual(summary_sample["sum"], 0.6)
        self.assertEqual(summary_sample["quantiles"], [])

    def test_normalize_metrics_path_prefix_and_endpoint_validation(self) -> None:
        for raw, expected in (
            (None, ""),
            ("", ""),
            ("/", ""),
            ("   ", ""),
            ("/steve", "/steve"),
            (" /steve/v1 ", "/steve/v1"),
            ("/a_b.c~d-1", "/a_b.c~d-1"),
        ):
            self.assertEqual(normalize_metrics_path_prefix(raw), expected, msg=repr(raw))

        for invalid in ("steve", "/steve/", "//steve", "/steve//v1", "/steve?x=1", "/steve stream"):
            with self.assertRaises(ValueError, msg=invalid):
                normalize_metrics_path_prefix(invalid)

        metrics = ServiceMetrics("endpoint-validation")
        defaults = MetricsEndpoints(metrics.registry)
        self.assertEqual(defaults.prometheus_path, "/metrics")
        self.assertEqual(defaults.snapshot_path, "/metrics.json")
        self.assertEqual(defaults.stream_path, "/metrics/stream")
        self.assertEqual(defaults.health_path, "/healthz")

        rooted = MetricsEndpoints(metrics.registry, path_prefix="/", stream_interval_s=0.25)
        self.assertEqual(rooted.snapshot_path, "/metrics.json")
        with self.assertRaises(ValueError):
            MetricsEndpoints(metrics.registry, stream_interval_s=0)
        with self.assertRaises(ValueError):
            MetricsEndpoints(metrics.registry, stream_interval_s=-1)
        with self.assertRaises(ValueError):
            MetricsEndpoints(metrics.registry, path_prefix="steve")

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

    def test_metrics_stream_emits_updated_snapshots(self) -> None:
        metrics = ServiceMetrics("stream-update")
        metrics.mark_started()
        metrics.record_stage_latency("handler", "vision.person_entered", 0.125)
        port = _free_port()
        server = MetricsServer(
            "127.0.0.1",
            port,
            metrics.registry,
            snapshot_provider=metrics.snapshot,
            stream_interval_s=0.02,
        )
        server.start()
        try:
            base_url = f"http://127.0.0.1:{port}"
            with urllib.request.urlopen(f"{base_url}/metrics/stream", timeout=2.0) as response:
                event, first = _read_sse_json(response)
                self.assertEqual(event, "metrics")
                self.assertEqual(
                    first["metrics"]["steve_stage_latency_seconds"]["samples"][0]["count"],
                    1.0,
                )
                metrics.record_stage_latency("handler", "vision.person_entered", 0.5)
                event, second = _read_sse_json(response)
                self.assertEqual(event, "metrics")
                self.assertEqual(
                    second["metrics"]["steve_stage_latency_seconds"]["samples"][0]["count"],
                    2.0,
                )
        finally:
            server.stop()

    def test_metrics_server_routes_prefixed_paths_and_404s_unprefixed(self) -> None:
        metrics = ServiceMetrics("prefixed-server")
        metrics.mark_started()
        port = _free_port()
        server = MetricsServer(
            "127.0.0.1",
            port,
            metrics.registry,
            snapshot_provider=metrics.snapshot,
            path_prefix="/steve",
        )
        server.start()
        try:
            base_url = f"http://127.0.0.1:{port}"
            with urllib.request.urlopen(
                f"{base_url}/steve/metrics.json?verbose=1", timeout=2.0
            ) as response:
                self.assertEqual(response.status, 200)
                self.assertIn("application/json", response.headers["Content-Type"])
                self.assertEqual(json.loads(response.read())["service"], "prefixed-server")
            with urllib.request.urlopen(f"{base_url}/steve/metrics", timeout=2.0) as response:
                self.assertIn(b"steve_service_up", response.read())
            with urllib.request.urlopen(f"{base_url}/steve/healthz", timeout=2.0) as response:
                self.assertEqual(response.read(), b"ok\n")
            with self.assertRaises(urllib.error.HTTPError) as captured:
                urllib.request.urlopen(f"{base_url}/metrics.json", timeout=2.0)
            self.assertEqual(captured.exception.code, 404)
            captured.exception.close()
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


class TestBusDecodeInstrumentation(unittest.TestCase):
    def test_valid_decode_records_stage_latency_and_event_context(self) -> None:
        async def scenario() -> None:
            logger = logging.getLogger("steve.test.bus.decode")
            metrics = _RecordingMetrics()
            monotonic = iter([1_000_000_000, 1_010_000_000])
            timer = StageTimer(
                "bus-test",
                metrics,
                logger,
                monotonic_ns=lambda: next(monotonic),
                wall_time_ns=lambda: 123,
            )
            bus = NatsBus(prefix="steve", stage_timer=timer, logger=logger)
            fake = _FakeNatsClient()
            bus._nc = fake  # type: ignore[assignment]

            handled: list[Envelope] = []

            async def handler(envelope: Envelope, payload: BaseModel) -> None:
                handled.append(envelope)

            await bus.subscribe("system.heartbeat", handler)
            event = encode(
                DEFAULT_REGISTRY,
                SystemHeartbeat(service="bus-test", status="ok", uptime_seconds=1.0),
                "producer",
            )
            msg = SimpleNamespace(
                data=json.dumps(event).encode("utf-8"),
                subject="steve.events.system.heartbeat",
            )
            with self.assertLogs(logger, level="INFO") as captured:
                await fake.callback(msg)

            self.assertEqual(fake.subject, "steve.events.system.heartbeat")
            self.assertEqual([envelope.id for envelope in handled], [event["id"]])
            self.assertEqual(len(metrics.stages), 1)
            stage, event_type, seconds = metrics.stages[0]
            self.assertEqual((stage, event_type), ("bus.decode", "system.heartbeat"))
            self.assertAlmostEqual(seconds, 0.01)
            payload = captured.records[0].fields
            self.assertEqual(payload["stage"], "bus.decode")
            self.assertEqual(payload["event_type"], "system.heartbeat")
            self.assertEqual(payload["event_id"], event["id"])
            self.assertEqual(payload["stage_started_at_ns"], 123)

        asyncio.run(scenario())

    def test_invalid_decode_records_error_stage_and_deadletters_message(self) -> None:
        async def scenario() -> None:
            logger = logging.getLogger("steve.test.bus.decode.invalid")
            metrics = _RecordingMetrics()
            monotonic = iter([10, 20])
            timer = StageTimer(
                "bus-test",
                metrics,
                logger,
                monotonic_ns=lambda: next(monotonic),
                wall_time_ns=lambda: 123,
            )
            dlq = InMemoryDeadLetterQueue()
            invalid_calls: list[int] = []
            bus = NatsBus(
                prefix="steve",
                stage_timer=timer,
                logger=logger,
                dlq=dlq,
                on_invalid=lambda: invalid_calls.append(1),
            )
            fake = _FakeNatsClient()
            bus._nc = fake  # type: ignore[assignment]

            handled: list[Envelope] = []

            async def handler(envelope: Envelope, payload: BaseModel) -> None:
                handled.append(envelope)

            await bus.subscribe("system.heartbeat", handler)
            msg = SimpleNamespace(data=b"not json", subject="steve.events.system.heartbeat")
            with self.assertLogs(logger, level="INFO") as captured:
                await fake.callback(msg)

            self.assertEqual(handled, [])
            self.assertEqual(invalid_calls, [1])
            self.assertEqual(len(dlq.records), 1)
            self.assertIn("not valid JSON", dlq.records[0].error)
            self.assertEqual(len(metrics.stages), 1)
            stage, event_type, seconds = metrics.stages[0]
            self.assertEqual((stage, event_type), ("bus.decode", "unknown"))
            self.assertAlmostEqual(seconds, 10 / 1_000_000_000)
            stage_record = next(
                record
                for record in captured.records
                if getattr(record, "fields", {}).get("stage") == "bus.decode"
            )
            self.assertEqual(stage_record.fields["error_type"], "EventSchemaError")
            self.assertEqual(stage_record.fields["event_type"], "unknown")

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
