"""Standard metrics, Prometheus exposition, and stack-neutral live exports."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlsplit

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

_LATENCY_BUCKETS = (
    0.001,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
    30.0,
)
_SNAPSHOT_SCHEMA_VERSION = 1


def _serialize_labels(labels: Any) -> dict[str, str]:
    return {str(key): str(value) for key, value in labels.items()}


def _iso_timestamp(timestamp_ns: int) -> str:
    return (
        datetime.fromtimestamp(timestamp_ns / 1_000_000_000, tz=UTC)
        .isoformat()
        .replace("+00:00", "Z")
    )


def _serialize_metric_family(family: Any) -> dict[str, Any] | None:
    samples = list(family.samples)
    if not samples:
        return None

    entry: dict[str, Any] = {
        "type": family.type,
        "help": family.documentation,
        "samples": [],
    }
    if family.type == "histogram":
        groups: dict[tuple[tuple[str, str], ...], dict[str, Any]] = {}
        for sample in samples:
            labels = _serialize_labels(sample.labels)
            le = labels.pop("le", None)
            key = tuple(sorted(labels.items()))
            item = groups.setdefault(
                key,
                {"labels": labels, "count": 0.0, "sum": 0.0, "buckets": []},
            )
            if le is not None:
                if le in {"+Inf", "Inf", "inf"}:
                    bucket_le: float | str = "+Inf"
                else:
                    try:
                        bucket_le = float(le)
                    except ValueError:
                        bucket_le = le
                item["buckets"].append({"le": bucket_le, "count": float(sample.value)})
            elif sample.name.endswith("_count"):
                item["count"] = float(sample.value)
            elif sample.name.endswith("_sum"):
                item["sum"] = float(sample.value)
        ordered_groups = []
        for key in sorted(groups):
            item = groups[key]
            item["buckets"].sort(
                key=lambda bucket: (
                    isinstance(bucket["le"], str),
                    0.0 if isinstance(bucket["le"], str) else float(bucket["le"]),
                )
            )
            ordered_groups.append(item)
        entry["samples"] = ordered_groups
    elif family.type == "summary":
        summary_groups: dict[tuple[tuple[str, str], ...], dict[str, Any]] = {}
        for sample in samples:
            labels = _serialize_labels(sample.labels)
            quantile = labels.pop("quantile", None)
            key = tuple(sorted(labels.items()))
            item = summary_groups.setdefault(
                key,
                {"labels": labels, "count": 0.0, "sum": 0.0, "quantiles": []},
            )
            if quantile is not None:
                item["quantiles"].append(
                    {"quantile": float(quantile), "value": float(sample.value)}
                )
            elif sample.name.endswith("_count"):
                item["count"] = float(sample.value)
            elif sample.name.endswith("_sum"):
                item["sum"] = float(sample.value)
        ordered_summaries = []
        for key in sorted(summary_groups):
            item = summary_groups[key]
            item["quantiles"].sort(key=lambda quantile: quantile["quantile"])
            ordered_summaries.append(item)
        entry["samples"] = ordered_summaries
    else:
        entry["samples"] = sorted(
            (
                {
                    "labels": _serialize_labels(sample.labels),
                    "value": float(sample.value),
                }
                for sample in samples
            ),
            key=lambda sample: tuple(sorted(sample["labels"].items())),
        )
    return entry


def build_snapshot(registry: CollectorRegistry, service_name: str | None = None) -> dict[str, Any]:
    """Build a stack-neutral JSON snapshot of all metrics in a registry."""
    timestamp_ns = time.time_ns()
    metrics: dict[str, dict[str, Any]] = {}
    for family in registry.collect():
        entry = _serialize_metric_family(family)
        if entry is not None:
            metrics[family.name] = entry
    return {
        "schema_version": _SNAPSHOT_SCHEMA_VERSION,
        "service": service_name,
        "timestamp": _iso_timestamp(timestamp_ns),
        "timestamp_ns": timestamp_ns,
        "metrics": metrics,
    }


class ServiceMetrics:
    """Per-service metrics registry with Prometheus and JSON export."""

    def __init__(self, service_name: str) -> None:
        self.service_name = service_name
        self.registry = CollectorRegistry()
        self.up = Gauge(
            "steve_service_up",
            "1 while the service is running, 0 otherwise.",
            ["service"],
            registry=self.registry,
        )
        self.start_time = Gauge(
            "steve_service_start_time_seconds",
            "Unix timestamp when the service started.",
            ["service"],
            registry=self.registry,
        )
        self.heartbeats = Counter(
            "steve_service_heartbeats",
            "Heartbeat events published.",
            ["service"],
            registry=self.registry,
        )
        self.events_published = Counter(
            "steve_service_events_published",
            "Events published by event type.",
            ["service", "event_type"],
            registry=self.registry,
        )
        self.events_received = Counter(
            "steve_service_events_received",
            "Events received by event type.",
            ["service", "event_type"],
            registry=self.registry,
        )
        self.events_invalid = Counter(
            "steve_service_events_invalid",
            "Messages rejected during schema validation.",
            ["service"],
            registry=self.registry,
        )
        self.child_restarts = Counter(
            "steve_service_child_restarts",
            "Times an adapter child process was restarted.",
            ["service"],
            registry=self.registry,
        )
        self.stage_latency_seconds = Histogram(
            "steve_stage_latency_seconds",
            "Duration of service pipeline stages in seconds.",
            ["service", "stage", "event_type"],
            buckets=_LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.event_e2e_latency_seconds = Histogram(
            "steve_event_e2e_latency_seconds",
            "End-to-end latency from producer timestamp to handler entry, in seconds.",
            ["service", "event_type"],
            buckets=_LATENCY_BUCKETS,
            registry=self.registry,
        )

    def mark_started(self) -> None:
        self.up.labels(self.service_name).set(1)
        self.start_time.labels(self.service_name).set(time.time())

    def mark_stopped(self) -> None:
        self.up.labels(self.service_name).set(0)

    def record_heartbeat(self) -> None:
        self.heartbeats.labels(self.service_name).inc()

    def record_published(self, event_type: str) -> None:
        self.events_published.labels(self.service_name, event_type).inc()

    def record_received(self, event_type: str) -> None:
        self.events_received.labels(self.service_name, event_type).inc()

    def record_invalid(self) -> None:
        self.events_invalid.labels(self.service_name).inc()

    def record_child_restart(self) -> None:
        self.child_restarts.labels(self.service_name).inc()

    def record_stage_latency(self, stage: str, event_type: str | None, seconds: float) -> None:
        self.stage_latency_seconds.labels(
            self.service_name, stage, event_type or "unknown"
        ).observe(max(0.0, seconds))

    def record_e2e_latency(self, event_type: str, seconds: float) -> None:
        self.event_e2e_latency_seconds.labels(self.service_name, event_type).observe(
            max(0.0, seconds)
        )

    def snapshot(self) -> dict[str, Any]:
        """Return a JSON-serializable snapshot of current metrics."""
        return build_snapshot(self.registry, self.service_name)


class MetricsServer:
    """Tiny HTTP server exposing Prometheus, JSON, SSE, and health endpoints."""

    def __init__(
        self,
        host: str,
        port: int,
        registry: CollectorRegistry,
        *,
        snapshot_provider: Callable[[], dict[str, Any]] | None = None,
        stream_interval_s: float = 1.0,
    ) -> None:
        self.host = host
        self.port = port
        self.registry = registry
        self.snapshot_provider = snapshot_provider or (lambda: build_snapshot(registry))
        self.stream_interval_s = stream_interval_s
        self._stop_event = threading.Event()
        self._httpd: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        registry = self.registry
        snapshot_provider = self.snapshot_provider
        stream_interval_s = self.stream_interval_s
        stop_event = self._stop_event
        stop_event.clear()

        def _snapshot_json() -> bytes:
            return json.dumps(snapshot_provider(), separators=(",", ":"), allow_nan=False).encode(
                "utf-8"
            )

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                path = urlsplit(self.path).path
                if path == "/metrics":
                    body = generate_latest(registry)
                    self.send_response(200)
                    self.send_header("Content-Type", CONTENT_TYPE_LATEST)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                elif path == "/metrics.json":
                    body = _snapshot_json()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                elif path == "/metrics/stream":
                    try:
                        self.send_response(200)
                        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                        self.send_header("Cache-Control", "no-cache")
                        self.send_header("X-Accel-Buffering", "no")
                        self.end_headers()
                        while not stop_event.is_set():
                            self.wfile.write(b"event: metrics\ndata: " + _snapshot_json() + b"\n\n")
                            self.wfile.flush()
                            if stop_event.wait(stream_interval_s):
                                break
                    except (BrokenPipeError, ConnectionResetError, OSError):
                        pass
                    self.close_connection = True
                elif path == "/healthz":
                    body = b"ok\n"
                    self.send_response(200)
                    self.send_header("Content-Type", "text/plain; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self.send_error(404)

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

        self._httpd = ThreadingHTTPServer((self.host, self.port), Handler)
        self._httpd.daemon_threads = True
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            name=f"metrics-{self.port}",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        httpd, thread = self._httpd, self._thread
        self._httpd = None
        self._thread = None
        if httpd is not None:
            httpd.shutdown()
            httpd.server_close()
        if thread is not None:
            thread.join(timeout=2.0)


__all__ = ["ServiceMetrics", "MetricsServer", "build_snapshot"]
