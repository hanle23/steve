"""Integration tests requiring a reachable NATS server.

Set NATS_URL (default nats://127.0.0.1:4222); tests are skipped when no
NATS server is available. CI provides one as a service container.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
import unittest
from pathlib import Path
from urllib.parse import urlparse

from shared.bus import NatsBus, event_subject
from shared.events import DEFAULT_REGISTRY
from shared.events.deadletter import InMemoryDeadLetterQueue
from shared.events.types.system import SystemHeartbeat

ROOT = Path(__file__).resolve().parent.parent
NATS_URL = os.environ.get("NATS_URL", "nats://127.0.0.1:4222")


def _nats_reachable() -> bool:
    parsed = urlparse(NATS_URL)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 4222
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except OSError:
        return False


NATS_AVAILABLE = _nats_reachable()
SKIP_REASON = f"NATS is not reachable at {NATS_URL}"


@unittest.skipUnless(NATS_AVAILABLE, SKIP_REASON)
class TestNatsBusIntegration(unittest.TestCase):
    def test_publish_subscribe_and_deadletter(self) -> None:
        async def scenario() -> None:
            prefix = f"steve_bus_test_{os.getpid()}_{int(time.time() * 1000)}"
            dlq = InMemoryDeadLetterQueue()
            invalid_calls: list[int] = []
            bus = NatsBus(
                NATS_URL,
                prefix=prefix,
                registry=DEFAULT_REGISTRY,
                dlq=dlq,
                on_invalid=lambda: invalid_calls.append(1),
            )
            await bus.connect()
            received: list[tuple[str, str, object]] = []
            got_event = asyncio.Event()

            async def handler(envelope: object, payload: object) -> None:
                received.append(
                    (
                        envelope.type,
                        envelope.source,
                        payload,
                    )
                )
                got_event.set()

            try:
                await bus.subscribe("system.heartbeat", handler)
                await bus.flush()
                await bus.publish(
                    SystemHeartbeat(service="bus-test", status="ok", uptime_seconds=1.0),
                    source="bus-test",
                    provenance="observed",
                )
                await bus.flush()
                await asyncio.wait_for(got_event.wait(), timeout=5.0)
                self.assertEqual(received[0][0], "system.heartbeat")
                self.assertEqual(received[0][1], "bus-test")
                self.assertEqual(received[0][2].service, "bus-test")

                # Publish malformed data directly on the event subject.
                assert bus._nc is not None  # noqa: SLF001
                raw_subject = event_subject("system.heartbeat", prefix)
                await bus._nc.publish(raw_subject, b"not valid json")  # noqa: SLF001
                await bus.flush()
                deadline = time.monotonic() + 5.0
                while not dlq.records and time.monotonic() < deadline:
                    await asyncio.sleep(0.02)
                self.assertEqual(len(dlq.records), 1)
                self.assertIn("not valid JSON", dlq.records[0].error)
                self.assertEqual(invalid_calls, [1])
            finally:
                await bus.close()

        asyncio.run(scenario())


@unittest.skipUnless(NATS_AVAILABLE, SKIP_REASON)
class TestServiceConformance(unittest.TestCase):
    def _run_contract(self, *args: str) -> None:
        result = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts" / "check_service_contract.py"),
                "--nats-url",
                NATS_URL,
                *args,
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=30,
            env={**os.environ, "NATS_URL": NATS_URL},
        )
        self.assertEqual(
            result.returncode,
            0,
            msg=f"conformance failed\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}",
        )
        self.assertIn("passed the service contract", result.stdout)

    def test_dummy_python_service_passes_contract(self) -> None:
        self._run_contract(
            "--service-name",
            "example-python",
            "--probe-subject",
            "vision.person_entered",
            "--",
            sys.executable,
            "-m",
            "services.example_python",
        )

    def test_dummy_python_service_passes_contract_with_path_prefix(self) -> None:
        self._run_contract(
            "--service-name",
            "example-python",
            "--metrics-path-prefix",
            "/steve",
            "--probe-subject",
            "vision.person_entered",
            "--",
            sys.executable,
            "-m",
            "services.example_python",
        )

    def test_wrapped_binary_service_passes_contract(self) -> None:
        adapter_command = json.dumps([sys.executable, "-m", "services.example_binary.emitter"])
        self._run_contract(
            "--service-name",
            "example-binary",
            "--probe-subject",
            "vision.person_entered",
            "--expect-event",
            "vision.person_entered",
            "--env",
            f"ADAPTER_COMMAND={adapter_command}",
            "--env",
            "ADAPTER_EVENT_TYPE=vision.person_entered",
            "--env",
            "EMITTER_INTERVAL_S=0.1",
            "--",
            sys.executable,
            "-m",
            "services.example_binary",
        )


if __name__ == "__main__":
    unittest.main()
