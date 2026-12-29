#!/usr/bin/env python3
"""Black-box conformance runner for the service contract (Linear T-25).

Starts a service command with environment configuration, observes a live
NATS bus, and verifies the externally visible parts of the contract:

- heartbeat arrives and validates against the event schema
- every published event validates against the schema
- Prometheus and stack-neutral live metrics endpoints are exposed
- malformed input does not crash the service
- stdout logs are structured JSON lines
- SIGTERM causes a clean exit within the shutdown timeout

The service is treated as a black box, so the same runner works for Python
services, Rust services, and adapter-wrapped binaries.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_REPO_ROOT))

import nats  # noqa: E402

from shared.bus.subjects import event_filter  # noqa: E402
from shared.events import DEFAULT_REGISTRY, EventSchemaError, decode  # noqa: E402
from shared.events.types.system import SystemHeartbeat  # noqa: E402
from shared.service.metrics import normalize_metrics_path_prefix  # noqa: E402


class ContractFailure(RuntimeError):
    """Raised when a black-box contract check fails."""


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _fetch_metrics(port: int, path_prefix: str = "") -> tuple[int, str]:
    url = f"http://127.0.0.1:{port}{path_prefix}/metrics"
    try:
        with urllib.request.urlopen(url, timeout=2.0) as response:
            return response.status, response.read().decode("utf-8", errors="replace")
    except urllib.error.URLError as exc:
        raise ContractFailure(f"metrics endpoint {url} is unreachable: {exc}") from exc


def _fetch_json_snapshot(port: int, path_prefix: str = "") -> dict[str, Any]:
    url = f"http://127.0.0.1:{port}{path_prefix}/metrics.json"
    try:
        with urllib.request.urlopen(url, timeout=2.0) as response:
            if response.status != 200:
                raise ContractFailure(f"{url} returned HTTP {response.status}")
            content_type = response.headers.get("Content-Type", "")
            if "application/json" not in content_type:
                raise ContractFailure(f"{url} returned unexpected Content-Type {content_type!r}")
            body = response.read().decode("utf-8", errors="replace")
    except urllib.error.URLError as exc:
        raise ContractFailure(f"live metrics endpoint {url} is unreachable: {exc}") from exc
    try:
        snapshot = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ContractFailure(f"{url} did not return valid JSON: {exc}") from exc
    if not isinstance(snapshot, dict):
        raise ContractFailure(f"{url} did not return a JSON object")
    return snapshot


def _fetch_sse_snapshot(port: int, path_prefix: str = "") -> dict[str, Any]:
    url = f"http://127.0.0.1:{port}{path_prefix}/metrics/stream"
    try:
        with urllib.request.urlopen(url, timeout=3.0) as response:
            if response.status != 200:
                raise ContractFailure(f"{url} returned HTTP {response.status}")
            content_type = response.headers.get("Content-Type", "")
            if "text/event-stream" not in content_type:
                raise ContractFailure(f"{url} returned unexpected Content-Type {content_type!r}")
            event = ""
            data_line = ""
            for _ in range(20):
                raw = response.readline()
                if not raw:
                    break
                line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
                if line.startswith("event:"):
                    event = line.partition(":")[2].strip()
                elif line.startswith("data:"):
                    data_line = line.partition(":")[2].strip()
                    break
    except urllib.error.URLError as exc:
        raise ContractFailure(f"live metrics stream {url} is unreachable: {exc}") from exc
    if event != "metrics" or not data_line:
        raise ContractFailure(f"{url} did not emit a metrics SSE event")
    try:
        snapshot = json.loads(data_line)
    except json.JSONDecodeError as exc:
        raise ContractFailure(f"{url} emitted invalid JSON: {exc}") from exc
    if not isinstance(snapshot, dict):
        raise ContractFailure(f"{url} emitted a non-object JSON payload")
    return snapshot


def _validate_snapshot(snapshot: dict[str, Any], service_name: str, source: str) -> None:
    if snapshot.get("schema_version") != 1:
        raise ContractFailure(
            f"{source} has unexpected schema_version: {snapshot.get('schema_version')!r}"
        )
    if snapshot.get("service") != service_name:
        raise ContractFailure(f"{source} has wrong service: {snapshot.get('service')!r}")
    metrics = snapshot.get("metrics")
    if not isinstance(metrics, dict):
        raise ContractFailure(f"{source} is missing the metrics object")
    for family in ("steve_service_up", "steve_stage_latency_seconds"):
        entry = metrics.get(family)
        if not isinstance(entry, dict) or not entry.get("samples"):
            raise ContractFailure(f"{source} is missing samples for {family}")


async def _read_stream(stream: asyncio.StreamReader, lines: list[str]) -> None:
    while True:
        raw = await stream.readline()
        if not raw:
            return
        lines.append(raw.decode("utf-8", errors="replace").rstrip("\n"))


def _diagnostics(stdout: list[str], stderr: list[str]) -> str:
    out_tail = "\n".join(stdout[-20:])
    err_tail = "\n".join(stderr[-20:])
    return f"--- stdout (tail) ---\n{out_tail}\n--- stderr (tail) ---\n{err_tail}"


async def run_conformance(args: argparse.Namespace) -> None:
    command: list[str] = list(args.command)
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        raise ContractFailure("no service command given (place it after --)")

    service_name: str = args.service_name
    nats_url: str = args.nats_url or os.environ.get("NATS_URL", "nats://127.0.0.1:4222")
    prefix: str = args.subject_prefix or f"steve_test_{os.getpid()}_{int(time.time() * 1000)}"
    metrics_port = args.metrics_port or _find_free_port()
    raw_path_prefix = args.metrics_path_prefix
    if raw_path_prefix is None:
        raw_path_prefix = os.environ.get("METRICS_PATH_PREFIX", "")
    metrics_path_prefix = normalize_metrics_path_prefix(raw_path_prefix)
    shutdown_timeout_s = float(args.shutdown_timeout_s)
    startup_timeout_s = float(args.timeout)
    probe_subject = event_filter(args.probe_subject, prefix) if args.probe_subject else None
    probe_payloads = {b"not valid json", json.dumps({"id": "bad"}).encode()}

    stdout_lines: list[str] = []
    stderr_lines: list[str] = []
    invalid_messages: list[str] = []
    observed_types: set[str] = set()
    heartbeats: list[dict[str, Any]] = []
    heartbeat_event = asyncio.Event()
    expected_types = set(args.expect_event or [])

    try:
        nc = await nats.connect(nats_url)
    except Exception as exc:
        raise ContractFailure(f"could not connect to NATS at {nats_url}: {exc}") from exc

    async def _on_message(msg: Any) -> None:
        try:
            envelope, payload = decode(DEFAULT_REGISTRY, msg.data)
        except EventSchemaError as exc:
            if probe_subject and msg.subject == probe_subject and msg.data in probe_payloads:
                return
            invalid_messages.append(f"{msg.subject}: {exc}")
            return
        observed_types.add(envelope.type)
        if (
            isinstance(payload, SystemHeartbeat)
            and payload.service == service_name
            and envelope.source == service_name
        ):
            heartbeats.append(
                {
                    "service": payload.service,
                    "status": payload.status,
                    "uptime_seconds": payload.uptime_seconds,
                    "source": envelope.source,
                }
            )
            heartbeat_event.set()

    subscription = await nc.subscribe(event_filter(">", prefix), cb=_on_message)
    await nc.flush()

    env = os.environ.copy()
    env.pop("DLQ_PATH", None)
    env.update(
        {
            "SERVICE_NAME": service_name,
            "NATS_URL": nats_url,
            "BUS_SUBJECT_PREFIX": prefix,
            "LOG_LEVEL": args.log_level,
            "METRICS_HOST": "127.0.0.1",
            "METRICS_PORT": str(metrics_port),
            "METRICS_PATH_PREFIX": metrics_path_prefix,
            "HEARTBEAT_INTERVAL_S": str(args.heartbeat_interval_s),
            "SHUTDOWN_TIMEOUT_S": str(shutdown_timeout_s),
        }
    )
    for assignment in args.env:
        key, separator, value = assignment.partition("=")
        if not separator or not key:
            raise ContractFailure(f"invalid --env value {assignment!r}; expected KEY=VALUE")
        env[key] = value

    proc: asyncio.subprocess.Process | None = None
    stdout_task: asyncio.Task[None] | None = None
    stderr_task: asyncio.Task[None] | None = None
    try:
        proc = await asyncio.create_subprocess_exec(
            *command,
            cwd=args.cwd,
            env=env,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        assert proc.stdout is not None and proc.stderr is not None
        stdout_task = asyncio.create_task(_read_stream(proc.stdout, stdout_lines))
        stderr_task = asyncio.create_task(_read_stream(proc.stderr, stderr_lines))

        # 1. Heartbeat arrives, is schema-valid, and identifies the service.
        try:
            await asyncio.wait_for(heartbeat_event.wait(), timeout=startup_timeout_s)
        except TimeoutError as exc:
            if proc.returncode is not None:
                raise ContractFailure(
                    f"service exited early with code {proc.returncode} before heartbeat\n"
                    + _diagnostics(stdout_lines, stderr_lines)
                ) from exc
            raise ContractFailure(
                f"no valid heartbeat from {service_name} within {startup_timeout_s}s\n"
                + _diagnostics(stdout_lines, stderr_lines)
            ) from exc
        if invalid_messages:
            raise ContractFailure("received schema-invalid events:\n" + "\n".join(invalid_messages))
        print(f"PASS heartbeat received and validated ({heartbeats[-1]})")

        # 2. Optional event types produced by the service.
        if expected_types:
            deadline = time.monotonic() + startup_timeout_s
            while not expected_types.issubset(observed_types):
                if proc.returncode is not None:
                    raise ContractFailure(
                        f"service exited early with code {proc.returncode}\n"
                        + _diagnostics(stdout_lines, stderr_lines)
                    )
                if time.monotonic() > deadline:
                    missing = sorted(expected_types - observed_types)
                    raise ContractFailure(
                        f"timed out waiting for expected event types: {missing}\n"
                        + _diagnostics(stdout_lines, stderr_lines)
                    )
                await asyncio.sleep(0.05)
            print(f"PASS expected events observed ({sorted(expected_types)})")

        # 3. Metrics endpoint.
        status, metrics_body = await asyncio.to_thread(
            _fetch_metrics, metrics_port, metrics_path_prefix
        )
        if status != 200:
            raise ContractFailure(f"/metrics returned HTTP {status}")
        for metric_name in (
            "steve_service_up",
            f'service="{service_name}"',
            "steve_service_heartbeats_total",
            "steve_stage_latency_seconds",
        ):
            if metric_name not in metrics_body:
                raise ContractFailure(f"/metrics response is missing {metric_name!r}")
        snapshot = await asyncio.to_thread(_fetch_json_snapshot, metrics_port, metrics_path_prefix)
        _validate_snapshot(snapshot, service_name, "/metrics.json")
        stream_snapshot = await asyncio.to_thread(
            _fetch_sse_snapshot, metrics_port, metrics_path_prefix
        )
        _validate_snapshot(stream_snapshot, service_name, "/metrics/stream")
        print(f"PASS metrics and live export exposed on port {metrics_port}")

        # 4. Malformed input must not crash the service or stop heartbeats.
        if probe_subject:
            before = len(heartbeats)
            await nc.publish(probe_subject, b"not valid json")
            await nc.publish(probe_subject, json.dumps({"id": "bad"}).encode())
            await nc.flush()
            wait_for = max(2.0, float(args.heartbeat_interval_s) * 3.0)
            deadline = time.monotonic() + wait_for
            while len(heartbeats) <= before:
                if proc.returncode is not None:
                    raise ContractFailure(
                        f"service crashed on malformed input (exit {proc.returncode})\n"
                        + _diagnostics(stdout_lines, stderr_lines)
                    )
                if time.monotonic() > deadline:
                    raise ContractFailure(
                        "service stopped heartbeating after malformed input\n"
                        + _diagnostics(stdout_lines, stderr_lines)
                    )
                await asyncio.sleep(0.05)
            print("PASS malformed input did not crash the service")

        if invalid_messages:
            raise ContractFailure("received schema-invalid events:\n" + "\n".join(invalid_messages))

        # 5. SIGTERM triggers a clean, timely shutdown.
        proc.terminate()
        try:
            returncode = await asyncio.wait_for(proc.wait(), timeout=shutdown_timeout_s + 3.0)
        except TimeoutError as exc:
            proc.kill()
            await proc.wait()
            raise ContractFailure(
                f"service did not exit within {shutdown_timeout_s + 3.0}s of SIGTERM\n"
                + _diagnostics(stdout_lines, stderr_lines)
            ) from exc
        if returncode != 0:
            raise ContractFailure(
                f"service exited with code {returncode} after SIGTERM (expected 0)\n"
                + _diagnostics(stdout_lines, stderr_lines)
            )
        print("PASS clean SIGTERM shutdown")

        # 6. Structured JSON logs on stdout.
        if stdout_task is not None:
            await asyncio.wait_for(stdout_task, timeout=2.0)
        if stderr_task is not None:
            await asyncio.wait_for(stderr_task, timeout=2.0)
        json_logs: list[dict[str, Any]] = []
        for line in stdout_lines:
            if not line.strip():
                continue
            try:
                parsed = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ContractFailure(
                    f"stdout line is not valid JSON: {line!r}\n"
                    + _diagnostics(stdout_lines, stderr_lines)
                ) from exc
            if not isinstance(parsed, dict) or not {"service", "level", "message"} <= parsed.keys():
                raise ContractFailure(
                    f"stdout JSON log lacks required fields: {parsed!r}\n"
                    + _diagnostics(stdout_lines, stderr_lines)
                )
            if parsed.get("service") != service_name:
                raise ContractFailure(
                    f"stdout JSON log has wrong service field: {parsed.get('service')!r}"
                )
            json_logs.append(parsed)
        if not json_logs:
            raise ContractFailure(
                "service produced no structured JSON logs\n"
                + _diagnostics(stdout_lines, stderr_lines)
            )
        if not any("stage" in entry and "duration_ms" in entry for entry in json_logs):
            raise ContractFailure(
                "service produced no structured stage timing logs\n"
                + _diagnostics(stdout_lines, stderr_lines)
            )
        print(f"PASS structured JSON logs ({len(json_logs)} lines)")
    finally:
        if proc is not None and proc.returncode is None:
            proc.kill()
            await proc.wait()
        for task in (stdout_task, stderr_task):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *(t for t in (stdout_task, stderr_task) if t is not None),
            return_exceptions=True,
        )
        try:
            await subscription.unsubscribe()
            await nc.drain()
        except Exception:
            pass


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service-name", required=True)
    parser.add_argument("--nats-url")
    parser.add_argument("--subject-prefix")
    parser.add_argument("--metrics-port", type=int)
    parser.add_argument(
        "--metrics-path-prefix",
        help="Route prefix used for metrics endpoints (defaults to METRICS_PATH_PREFIX or root).",
    )
    parser.add_argument(
        "--probe-subject",
        help="Event-type filter relative to the prefix for malformed-input probing.",
    )
    parser.add_argument(
        "--expect-event",
        action="append",
        default=[],
        help="Event type the service must publish before shutdown (repeatable).",
    )
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--heartbeat-interval-s", type=float, default=0.5)
    parser.add_argument("--shutdown-timeout-s", type=float, default=5.0)
    parser.add_argument("--log-level", default="INFO")
    parser.add_argument(
        "--env",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Extra environment variable for the service (repeatable).",
    )
    parser.add_argument("--cwd")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        asyncio.run(run_conformance(args))
    except ContractFailure as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    print(f"Service {args.service_name} passed the service contract.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
