"""Static checks for the importable monitoring assets."""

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

    def test_grafana_dashboard_is_importable_with_datasource_variable(self) -> None:
        dashboard = json.loads(
            (MONITORING / "grafana" / "dashboards" / "steve-overview.json").read_text(
                encoding="utf-8"
            )
        )
        variables = {item["name"]: item for item in dashboard["templating"]["list"]}
        self.assertEqual(variables["datasource"]["type"], "datasource")
        self.assertEqual(variables["datasource"]["query"], "prometheus")
        for panel in dashboard["panels"]:
            self.assertEqual(panel["datasource"]["uid"], "${datasource}")
            for target in panel["targets"]:
                self.assertEqual(target["datasource"]["uid"], "${datasource}")

    def test_grafana_dashboard_panel_layout_and_targets_are_valid(self) -> None:
        dashboard = json.loads(
            (MONITORING / "grafana" / "dashboards" / "steve-overview.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertIsInstance(dashboard["schemaVersion"], int)
        self.assertGreater(dashboard["schemaVersion"], 0)
        self.assertTrue(dashboard["title"])
        panel_ids = [panel["id"] for panel in dashboard["panels"]]
        self.assertEqual(len(panel_ids), len(set(panel_ids)))
        for panel in dashboard["panels"]:
            position = panel["gridPos"]
            self.assertGreaterEqual(position["x"], 0, msg=panel["title"])
            self.assertGreaterEqual(position["y"], 0, msg=panel["title"])
            self.assertGreater(position["w"], 0, msg=panel["title"])
            self.assertGreater(position["h"], 0, msg=panel["title"])
            self.assertLessEqual(position["x"] + position["w"], 24, msg=panel["title"])
            self.assertTrue(panel.get("targets"), msg=panel["title"])
            for target in panel["targets"]:
                self.assertTrue(target["expr"].strip(), msg=panel["title"])

    def test_prometheus_scrape_snippet_targets_services(self) -> None:
        snippet = (MONITORING / "prometheus-scrape.yml").read_text(encoding="utf-8")
        self.assertIn("job_name: steve-services", snippet)
        self.assertIn("metrics_path: /metrics", snippet)
        self.assertIn("127.0.0.1:9101", snippet)
        self.assertIn("127.0.0.1:9102", snippet)
        self.assertIn("service: example-python", snippet)
        self.assertIn("service: example-binary", snippet)
        self.assertIn("9100", snippet)
        self.assertIn("9835", snippet)

    def test_exporters_compose_does_not_bundle_prometheus_or_grafana(self) -> None:
        compose = (MONITORING / "exporters.yml").read_text(encoding="utf-8")
        for service in ("node-exporter:", "nvidia-gpu-exporter:"):
            self.assertIn(service, compose)
        self.assertIn('profiles: ["gpu"]', compose)
        self.assertNotIn("\n  prometheus:\n", compose)
        self.assertNotIn("\n  grafana:\n", compose)

    def test_import_guide_references_all_assets(self) -> None:
        guide = (MONITORING / "README.md").read_text(encoding="utf-8")
        for name in (
            "prometheus-scrape.yml",
            "steve-overview.json",
            "exporters.yml",
            "/metrics.json",
            "/metrics/stream",
            "METRICS_STANDALONE=false",
        ):
            self.assertIn(name, guide)


if __name__ == "__main__":
    unittest.main()
