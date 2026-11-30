import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
PHASE4 = ROOT / "phase4"


class Phase4ConfigTests(unittest.TestCase):
    def test_root_compose_selects_aiops_and_phase4_include(self):
        root = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))
        self.assertEqual(root["name"], "aiops")
        self.assertTrue(
            any(entry["path"] == "phase4/compose.yaml" for entry in root["include"])
        )

    def test_phase4_services_are_profiled_and_loopback_only(self):
        compose = yaml.safe_load((PHASE4 / "compose.yaml").read_text(encoding="utf-8"))
        services = compose["services"]
        for name in (
            "opensearch",
            "opensearch-init",
            "prometheus",
            "tempo",
            "grafana",
            "otel-collector-phase4",
        ):
            self.assertIn("phase4", services[name]["profiles"], name)
        for name, service in services.items():
            for mapping in service.get("ports", []):
                self.assertTrue(mapping.startswith("127.0.0.1:"), (name, mapping))

    def test_collector_fanout_keeps_kafka_and_uses_independent_exporters(self):
        config = yaml.safe_load(
            (PHASE4 / "collector" / "otel-collector-phase4.yaml").read_text(
                encoding="utf-8"
            )
        )
        exporters = config["exporters"]
        self.assertLessEqual(
            {"kafka", "opensearch", "prometheus", "otlp/tempo"}, set(exporters)
        )
        pipelines = config["service"]["pipelines"]
        self.assertIn("kafka", pipelines["logs"]["exporters"])
        self.assertIn("opensearch", pipelines["logs"]["exporters"])
        self.assertIn("kafka", pipelines["metrics"]["exporters"])
        self.assertIn("prometheus", pipelines["metrics"]["exporters"])
        self.assertIn("kafka", pipelines["traces"]["exporters"])
        self.assertIn("otlp/tempo", pipelines["traces"]["exporters"])
        self.assertFalse(
            exporters["prometheus"]["resource_to_telemetry_conversion"]["enabled"]
        )
        self.assertTrue(exporters["prometheus"]["send_timestamps"])
        statements = config["processors"]["transform/metrics"]["metric_statements"]
        self.assertTrue(
            any(
                "service.instance.id" in statement
                for item in statements
                for statement in item.get("statements", [])
            )
        )

    def test_grafana_provisioning_and_dashboard_are_wired(self):
        datasources = yaml.safe_load(
            (
                PHASE4
                / "grafana"
                / "provisioning"
                / "datasources"
                / "datasources.yaml"
            ).read_text(encoding="utf-8")
        )
        types = {item["uid"]: item["type"] for item in datasources["datasources"]}
        self.assertEqual(
            types,
            {
                "prometheus": "prometheus",
                "tempo": "tempo",
                "opensearch-logs": "elasticsearch",
            },
        )
        dashboard = yaml.safe_load(
            (PHASE4 / "grafana" / "dashboards" / "phase4-evidence.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(dashboard["uid"], "phase4-evidence")
        trace_panels = [
            panel for panel in dashboard["panels"] if panel.get("type") == "traces"
        ]
        self.assertTrue(trace_panels)
        target = trace_panels[0]["targets"][0]
        # Grafana 11.6 routes hex Trace IDs through the traceql frontend target.
        self.assertEqual(target["queryType"], "traceql")
        self.assertEqual(target["query"], "$trace_id")


if __name__ == "__main__":
    unittest.main()
