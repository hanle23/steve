"""Standard Prometheus metrics and a small HTTP metrics endpoint."""

from __future__ import annotations

import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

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


class ServiceMetrics:
    """Per-service Prometheus metrics registry."""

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


class MetricsServer:
    """Tiny HTTP server exposing /metrics and /healthz."""

    def __init__(self, host: str, port: int, registry: CollectorRegistry) -> None:
        self.host = host
        self.port = port
        self.registry = registry
        self._httpd: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        registry = self.registry

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/metrics":
                    body = generate_latest(registry)
                    content_type = CONTENT_TYPE_LATEST
                elif self.path == "/healthz":
                    body = b"ok\n"
                    content_type = "text/plain; charset=utf-8"
                else:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

        self._httpd = ThreadingHTTPServer((self.host, self.port), Handler)
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            name=f"metrics-{self.port}",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        httpd, thread = self._httpd, self._thread
        self._httpd = None
        self._thread = None
        if httpd is not None:
            httpd.shutdown()
            httpd.server_close()
        if thread is not None:
            thread.join(timeout=2.0)


__all__ = ["ServiceMetrics", "MetricsServer"]
