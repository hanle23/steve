"""Unit tests for service config, logging, runtime, and adapter basics."""

from __future__ import annotations

import asyncio
import json
import logging
import socket
import unittest
from typing import Any

from pydantic import BaseModel

from shared.adapter import AdapterConfig, BinaryAdapterService
from shared.events import DEFAULT_REGISTRY
from shared.events.deadletter import InMemoryDeadLetterQueue
from shared.events.types.vision import PersonEntered
from shared.service import JsonFormatter, ServiceConfig, ServiceRuntime


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class FakeBus:
    def __init__(self) -> None:
        self.connected = False
        self.closed = False
        self.published: list[BaseModel] = []
        self.subscriptions: list[str] = []

    async def connect(self) -> None:
        self.connected = True

    async def close(self, timeout: float = 5.0) -> None:
        self.closed = True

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
        return {"type": event_type, "source": source}

    async def subscribe(self, pattern: str, handler: Any, *, queue: str | None = None) -> None:
        self.subscriptions.append(pattern)
        return None


class TestServiceConfig(unittest.TestCase):
    def test_from_env_defaults_and_parsing(self) -> None:
        cfg = ServiceConfig.from_env(
            {
                "SERVICE_NAME": "example-python",
                "METRICS_PORT": "9200",
                "METRICS_PATH_PREFIX": "/steve",
                "METRICS_STANDALONE": "false",
                "LIVE_METRICS_INTERVAL_S": "0.25",
                "HEARTBEAT_INTERVAL_S": "0.5",
                "LOG_LEVEL": "debug",
            }
        )
        self.assertEqual(cfg.service_name, "example-python")
        self.assertEqual(cfg.metrics_port, 9200)
        self.assertEqual(cfg.metrics_path_prefix, "/steve")
        self.assertFalse(cfg.metrics_standalone)
        self.assertEqual(cfg.live_metrics_interval_s, 0.25)
        self.assertEqual(cfg.heartbeat_interval_s, 0.5)
        self.assertEqual(cfg.log_level, "DEBUG")
        self.assertEqual(cfg.subject_prefix, "steve")

        defaults = ServiceConfig.from_env({"SERVICE_NAME": "defaults"})
        self.assertEqual(defaults.metrics_path_prefix, "")
        self.assertTrue(defaults.metrics_standalone)

    def test_missing_service_name(self) -> None:
        with self.assertRaisesRegex(ValueError, "SERVICE_NAME"):
            ServiceConfig.from_env({})

    def test_invalid_values(self) -> None:
        with self.assertRaises(ValueError):
            ServiceConfig.from_env({"SERVICE_NAME": "Bad Name"})
        with self.assertRaises(ValueError):
            ServiceConfig.from_env({"SERVICE_NAME": "ok", "LOG_LEVEL": "LOUD"})
        with self.assertRaises(ValueError):
            ServiceConfig.from_env({"SERVICE_NAME": "ok", "METRICS_PORT": "not-an-int"})
        with self.assertRaises(ValueError):
            ServiceConfig.from_env({"SERVICE_NAME": "ok", "LIVE_METRICS_INTERVAL_S": "not-a-float"})
        with self.assertRaises(ValueError):
            ServiceConfig.from_env({"SERVICE_NAME": "ok", "LIVE_METRICS_INTERVAL_S": "0"})
        with self.assertRaises(ValueError):
            ServiceConfig.from_env({"SERVICE_NAME": "ok", "LIVE_METRICS_INTERVAL_S": "-1"})
        with self.assertRaises(ValueError):
            ServiceConfig.from_env({"SERVICE_NAME": "ok", "METRICS_PATH_PREFIX": "steve"})
        with self.assertRaises(ValueError):
            ServiceConfig.from_env({"SERVICE_NAME": "ok", "METRICS_PATH_PREFIX": "/steve/"})
        with self.assertRaises(ValueError):
            ServiceConfig.from_env({"SERVICE_NAME": "ok", "METRICS_STANDALONE": "maybe"})

    def test_from_env_boolean_and_prefix_variants(self) -> None:
        for raw in ("1", "true", "yes", "on", "TRUE"):
            cfg = ServiceConfig.from_env({"SERVICE_NAME": "standalone", "METRICS_STANDALONE": raw})
            self.assertTrue(cfg.metrics_standalone, msg=raw)
        for raw in ("0", "false", "no", "off", "FALSE"):
            cfg = ServiceConfig.from_env({"SERVICE_NAME": "standalone", "METRICS_STANDALONE": raw})
            self.assertFalse(cfg.metrics_standalone, msg=raw)

        cfg = ServiceConfig.from_env(
            {"SERVICE_NAME": "prefixed", "METRICS_PATH_PREFIX": " /steve/v1 "}
        )
        self.assertEqual(cfg.metrics_path_prefix, "/steve/v1")
        for raw in ("/", "   "):
            cfg = ServiceConfig.from_env({"SERVICE_NAME": "rooted", "METRICS_PATH_PREFIX": raw})
            self.assertEqual(cfg.metrics_path_prefix, "")
        direct = ServiceConfig(service_name="direct", metrics_path_prefix="/")
        self.assertEqual(direct.metrics_path_prefix, "")


class TestJsonLogging(unittest.TestCase):
    def test_formatter_produces_json_with_fields(self) -> None:
        record = logging.LogRecord(
            "steve.test",
            logging.INFO,
            __file__,
            1,
            "hello %s",
            ("world",),
            None,
        )
        record.fields = {"event_type": "system.heartbeat"}  # type: ignore[attr-defined]
        payload = json.loads(JsonFormatter("example").format(record))
        self.assertEqual(payload["service"], "example")
        self.assertEqual(payload["level"], "info")
        self.assertEqual(payload["message"], "hello world")
        self.assertEqual(payload["event_type"], "system.heartbeat")
        self.assertIn("ts", payload)


class TestRuntime(unittest.TestCase):
    def test_heartbeat_publish_invalid_dlq_and_shutdown(self) -> None:
        async def scenario() -> None:
            config = ServiceConfig(
                service_name="unit-test",
                metrics_port=_free_port(),
                heartbeat_interval_s=0.05,
                shutdown_timeout_s=1.0,
                log_level="ERROR",
            )
            bus = FakeBus()
            dlq = InMemoryDeadLetterQueue()
            runtime = ServiceRuntime(config, bus=bus, dlq=dlq)  # type: ignore[arg-type]
            task = asyncio.create_task(runtime.run())
            for _ in range(100):
                if bus.published:
                    break
                await asyncio.sleep(0.02)
            self.assertTrue(bus.connected)
            self.assertTrue(bus.published)
            self.assertEqual(bus.published[0].service, "unit-test")  # type: ignore[attr-defined]

            runtime.record_invalid("broken", ValueError("bad payload"), event_type="vision.x")
            self.assertEqual(len(dlq.records), 1)
            self.assertEqual(dlq.records[0].error_type, "ValueError")

            runtime.request_shutdown()
            await asyncio.wait_for(task, timeout=2.0)
            self.assertTrue(bus.closed)

        asyncio.run(scenario())


class TestAdapterConfig(unittest.TestCase):
    def test_from_env_json_command(self) -> None:
        cfg = AdapterConfig.from_env(
            {
                "ADAPTER_COMMAND": '["python", "-m", "services.example_binary.emitter"]',
                "ADAPTER_EVENT_TYPE": "vision.person_entered",
                "ADAPTER_PROVENANCE": "inferred",
                "ADAPTER_RESTART_BACKOFF_S": "0.25",
            }
        )
        self.assertEqual(cfg.command, ["python", "-m", "services.example_binary.emitter"])
        self.assertEqual(cfg.event_type, "vision.person_entered")
        self.assertEqual(cfg.provenance.value, "inferred")
        self.assertEqual(cfg.restart_backoff_s, 0.25)

    def test_from_env_shell_command_and_errors(self) -> None:
        cfg = AdapterConfig.from_env(
            {
                "ADAPTER_COMMAND": "python -m services.example_binary.emitter",
                "ADAPTER_EVENT_TYPE": "vision.person_entered",
            }
        )
        self.assertEqual(cfg.command, ["python", "-m", "services.example_binary.emitter"])
        with self.assertRaisesRegex(ValueError, "ADAPTER_COMMAND"):
            AdapterConfig.from_env({"ADAPTER_EVENT_TYPE": "vision.person_entered"})
        with self.assertRaisesRegex(ValueError, "ADAPTER_EVENT_TYPE"):
            AdapterConfig.from_env({"ADAPTER_COMMAND": "true"})
        with self.assertRaises(ValueError):
            AdapterConfig.from_env({"ADAPTER_COMMAND": "true", "ADAPTER_EVENT_TYPE": "Bad Event"})

    def test_parse_line_valid_and_invalid(self) -> None:
        async def scenario() -> None:
            service_cfg = ServiceConfig(
                service_name="adapter-test",
                metrics_port=_free_port(),
                log_level="ERROR",
            )
            adapter_cfg = AdapterConfig(command=["true"], event_type="vision.person_entered")
            service = BinaryAdapterService(service_cfg, adapter_cfg)
            service._payload_model = PersonEntered
            service._payload_version = "1.0.0"
            fake_bus = FakeBus()
            service.bus = fake_bus  # type: ignore[assignment]
            dlq = InMemoryDeadLetterQueue()
            service.dlq = dlq

            await service._handle_line("not json")
            self.assertEqual(len(dlq.records), 1)
            self.assertEqual(fake_bus.published, [])

            await service._handle_line("   ")
            self.assertEqual(len(dlq.records), 1)
            await service._handle_line("[]")
            self.assertEqual(len(dlq.records), 2)
            self.assertEqual(dlq.records[1].error_type, "ValueError")
            self.assertIn("JSON object", dlq.records[1].error)
            self.assertEqual(fake_bus.published, [])

            valid = json.dumps(
                {
                    "person_id": "p1",
                    "zone": "front_door",
                    "camera": "cam",
                    "confidence": 0.8,
                }
            )
            await service._handle_line(valid)
            self.assertEqual(len(fake_bus.published), 1)
            self.assertIsInstance(fake_bus.published[0], PersonEntered)
            parse_count = service.metrics.registry.get_sample_value(
                "steve_stage_latency_seconds_count",
                {
                    "service": "adapter-test",
                    "stage": "adapter.parse",
                    "event_type": "vision.person_entered",
                },
            )
            self.assertEqual(parse_count, 3.0)

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
