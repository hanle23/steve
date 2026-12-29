"""Static checks for the local Prometheus/Grafana monitoring assets."""

from __future__ import annotations

import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MONITORING = ROOT / "deploy" / "monitoring"


class TestMonitoringAssets(unittest.TestCase):
    def test_grafana_dashboard_covers_latency_and_resources(self) -> None:
        dashboard = json.loads(
            (MONITORING / "grafana" / "dashboards" / "steve-overview.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(dashboard["uid"], "steve-overview")
        titles = {panel["title"] for panel in dashboard["panels"]}
        self.assertIn("Per-stage latency p50", titles)
        self.assertIn("Per-stage latency p95", titles)
        self.assertIn("End-to-end latency p50 / p95", titles)
        self.assertIn("CPU usage per node", titles)
        self.assertIn("Memory usage per node", titles)
        self.assertIn("GPU VRAM", titles)
        self.assertIn("GPU temperature", titles)

        expressions = " ".join(
            target["expr"] for panel in dashboard["panels"] for target in panel.get("targets", [])
        )
        for metric in (
            "steve_stage_latency_seconds_bucket",
            "steve_event_e2e_latency_seconds_bucket",
            "node_cpu_seconds_total",
            "node_memory_MemAvailable_bytes",
            "nvidia_smi_memory_used_bytes",
            "nvidia_smi_memory_total_bytes",
            "nvidia_smi_temperature_gpu",
        ):
            self.assertIn(metric, expressions)

    def test_prometheus_scrapes_services_and_exporters(self) -> None:
        config = (MONITORING / "prometheus.yml").read_text(encoding="utf-8")
        for target in (
            "example-python:9101",
            "example-binary:9102",
            "node-exporter:9100",
            "nvidia-gpu-exporter:9835",
        ):
            self.assertIn(target, config)

    def test_monitoring_compose_defines_stack_and_optional_gpu_exporter(self) -> None:
        compose = (MONITORING / "compose.yml").read_text(encoding="utf-8")
        for service in (
            "prometheus:",
            "grafana:",
            "node-exporter:",
            "nvidia-gpu-exporter:",
        ):
            self.assertIn(service, compose)
        self.assertIn('profiles: ["gpu"]', compose)

    def test_grafana_provisioning_points_to_platform_prometheus(self) -> None:
        datasource = (
            MONITORING / "grafana" / "provisioning" / "datasources" / "prometheus.yml"
        ).read_text(encoding="utf-8")
        self.assertIn("url: http://prometheus:9090", datasource)
        self.assertIn("uid: prometheus", datasource)
        dashboards = (
            MONITORING / "grafana" / "provisioning" / "dashboards" / "dashboards.yml"
        ).read_text(encoding="utf-8")
        self.assertIn("path: /var/lib/grafana/dashboards", dashboards)


if __name__ == "__main__":
    unittest.main()
