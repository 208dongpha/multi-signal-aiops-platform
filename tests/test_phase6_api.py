import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from fastapi.testclient import TestClient

from phase6.api import create_app
from phase6.correlation import CorrelationPolicy, correlate
from phase6.evidence import EvidenceConfig
from phase6.topology import Topology

DETECTOR = {
    "name": "phase5_baseline_rule",
    "version": "5.1.0",
    "params": {
        "error_rate_threshold": 0.05,
        "latency_p95_threshold_ms": 50.0,
        "failed_span_threshold": 0,
        "retry_threshold": 0,
        "timeout_threshold": 0,
    },
}


def _id(service, start):
    return hashlib.sha256(f"{service}:{start}".encode("utf-8")).hexdigest()[:16]


def _detection(service, start, score=2.0):
    return {
        "detection_id": _id(service, start),
        "service_name": service,
        "window_start_ms": start,
        "window_end_ms": start + 10_000,
        "score": score,
        "score_kind": "max_threshold_ratio",
        "reasons": [
            {
                "metric": "error_rate",
                "observed": 1.0,
                "threshold": 0.05,
                "operator": ">",
                "ratio": 20.0,
            }
        ],
        "signals": {"has_traces": True, "has_logs": True, "has_metrics": True},
        "sparse": False,
        "source": {"record_count": 3, "min_offset": 0, "max_offset": 2, "window_seconds": 10},
    }


def _artifact(detections, start=0, end=200_000):
    return {
        "schema_version": "1.1.0",
        "feature_version": "5.0.0",
        "detector": DETECTOR,
        "observation": {"start_ms": start, "end_ms": end, "window_seconds": 10},
        "coverage": {
            "scored_windows": [
                {
                    "service_name": item["service_name"],
                    "window_start_ms": item["window_start_ms"],
                    "window_end_ms": item["window_end_ms"],
                }
                for item in detections
            ],
            "count": len(detections),
            "feature_rows": len(detections),
        },
        "detections": detections,
    }


def _snapshot():
    topology = Topology(
        {"gateway": ("orders",), "orders": ("inventory",), "inventory": ()},
        max_hops=2,
    )
    return correlate(
        _artifact([_detection("gateway", 0), _detection("orders", 10_000)]),
        topology,
        CorrelationPolicy(close_after_seconds=30),
    )


class Phase6ApiTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.snapshot = _snapshot()
        self.path = Path(self.directory.name) / "snapshot.json"
        self.path.write_text(json.dumps(self.snapshot), encoding="utf-8")
        self.incident_id = self.snapshot["incidents"][0]["incident_id"]

    def tearDown(self):
        self.directory.cleanup()

    def test_health_is_read_only_and_reports_snapshot(self):
        client = TestClient(create_app(str(self.path)))
        response = client.get("/health")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertTrue(body["read_only"])
        self.assertEqual(body["snapshot_id"], self.snapshot["snapshot_id"])
        self.assertEqual(body["incident_count"], 1)

    def test_list_filters_and_pagination_validation(self):
        client = TestClient(create_app(str(self.path)))
        response = client.get("/incidents")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body["total"], 1)
        self.assertEqual(body["count"], 1)

        self.assertEqual(
            client.get("/incidents", params={"service": "gateway"}).status_code, 200
        )
        self.assertEqual(
            client.get("/incidents", params={"status": "closed"}).status_code, 200
        )
        self.assertEqual(
            client.get("/incidents", params={"service": "unknown"}).status_code, 200
        )
        self.assertEqual(
            client.get("/incidents", params={"limit": 0}).status_code, 422
        )
        self.assertEqual(
            client.get("/incidents", params={"limit": 101}).status_code, 422
        )
        self.assertEqual(
            client.get("/incidents", params={"service": 'x" OR "y'}).status_code, 422
        )

    def test_detail_and_timeline_404(self):
        client = TestClient(create_app(str(self.path)))
        detail = client.get(f"/incidents/{self.incident_id}")
        self.assertEqual(detail.status_code, 200)
        self.assertIn("ranking", detail.json())
        self.assertIn("timeline", detail.json())
        self.assertEqual(client.get("/incidents/missing").status_code, 404)

        timeline = client.get(f"/incidents/{self.incident_id}/timeline")
        self.assertEqual(timeline.status_code, 200)
        self.assertGreater(timeline.json()["event_count"], 0)
        self.assertEqual(
            client.get("/incidents/missing/timeline").status_code, 404
        )

    def test_stored_evidence_and_validation(self):
        client = TestClient(create_app(str(self.path)))
        response = client.get(f"/incidents/{self.incident_id}/evidence")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertIsNone(body["live"])
        self.assertGreater(body["count"], 0)
        self.assertTrue(all("detection_id" in ref for ref in body["stored"]))

        filtered = client.get(
            f"/incidents/{self.incident_id}/evidence", params={"service": "gateway"}
        )
        self.assertEqual(filtered.status_code, 200)
        self.assertTrue(
            all(ref["service"] == "gateway" for ref in filtered.json()["stored"])
        )
        self.assertEqual(
            client.get(
                f"/incidents/{self.incident_id}/evidence",
                params={"service": "unknown"},
            ).status_code,
            404,
        )
        self.assertEqual(
            client.get(
                f"/incidents/{self.incident_id}/evidence", params={"limit": 21}
            ).status_code,
            422,
        )

    def test_live_evidence_without_config_is_503(self):
        client = TestClient(create_app(str(self.path)))
        response = client.get(
            f"/incidents/{self.incident_id}/evidence", params={"live": "true"}
        )
        self.assertEqual(response.status_code, 503)

    def test_live_evidence_with_config_is_bounded_and_read_only(self):
        config = EvidenceConfig()
        client = TestClient(create_app(str(self.path), evidence_config=config))
        response = client.get(
            f"/incidents/{self.incident_id}/evidence",
            params={"live": "true", "service": "gateway", "limit": 1},
        )
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body["count"], 1)
        self.assertIn("live", body)
        self.assertIn("available", body["live"])
        self.assertIn("results", body["live"])

    def test_api_exposes_only_get_routes(self):
        app = create_app(str(self.path))
        methods = set()
        for route in app.routes:
            methods.update(getattr(route, "methods", set()) or set())
        self.assertFalse(methods & {"POST", "PUT", "PATCH", "DELETE"})

    def test_invalid_snapshot_fails_at_startup(self):
        bad = dict(self.snapshot)
        bad["snapshot_id"] = "0" * 64
        bad_path = Path(self.directory.name) / "bad.json"
        bad_path.write_text(json.dumps(bad), encoding="utf-8")
        with self.assertRaises(RuntimeError):
            create_app(str(bad_path))


if __name__ == "__main__":
    unittest.main()
