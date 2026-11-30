import unittest
from unittest import mock

from phase6.evidence import (
    EvidenceConfig,
    EvidenceError,
    EvidenceNotFound,
    EvidenceUnavailable,
    collect_incident_evidence,
    collect_live_evidence,
    collect_stored_evidence,
    validate_service,
    validate_window,
)

INCIDENT = {
    "incident_id": "inc-abc",
    "services": ["gateway", "orders"],
    "evidence_refs": [
        {
            "detection_id": "a" * 16,
            "service": "gateway",
            "window_start_ms": 1000,
            "window_end_ms": 11000,
            "score": 2.0,
            "sparse": False,
            "feature_source": {"record_count": 3},
        },
        {
            "detection_id": "b" * 16,
            "service": "orders",
            "window_start_ms": 2000,
            "window_end_ms": 12000,
            "score": 1.0,
            "sparse": False,
            "feature_source": {"record_count": 2},
        },
    ],
}

TRACE = "9dbbaa6061f18e1e4705358824451181"


class Phase6EvidenceTests(unittest.TestCase):
    def test_config_rejects_credentials_and_unbounded_inputs(self):
        with self.assertRaises(EvidenceError):
            EvidenceConfig(prometheus="http://user:pass@127.0.0.1:9090")
        with self.assertRaises(EvidenceError):
            EvidenceConfig(opensearch="http://127.0.0.1:9200?x=1")
        with self.assertRaises(EvidenceError):
            EvidenceConfig(tempo="file:///tmp/tempo")
        with self.assertRaises(EvidenceError):
            EvidenceConfig(max_window_ms=10 * 60 * 1000 + 1)

    def test_service_and_window_validation_rejects_injection(self):
        with self.assertRaises(EvidenceError):
            validate_service('gateway" OR "x')
        with self.assertRaises(EvidenceError):
            validate_service("")
        self.assertEqual(validate_service("gateway-1"), "gateway-1")
        with self.assertRaises(EvidenceError):
            validate_window(10, 10, 1000)
        with self.assertRaises(EvidenceError):
            validate_window(0, 2000, 1000)

    def test_stored_evidence_filters_and_limits(self):
        result = collect_stored_evidence(INCIDENT, limit=1)
        self.assertEqual(result["count"], 1)
        self.assertEqual(result["total"], 2)
        self.assertEqual(result["stored"][0]["service"], "gateway")
        filtered = collect_stored_evidence(INCIDENT, service="orders")
        self.assertEqual([item["service"] for item in filtered["stored"]], ["orders"])
        with self.assertRaises(EvidenceNotFound):
            collect_stored_evidence(INCIDENT, service="inventory")
        with self.assertRaises(EvidenceError):
            collect_stored_evidence(INCIDENT, limit=0)

    def test_live_evidence_uses_actual_trace_ids_and_separates_aggregates(self):
        reference = INCIDENT["evidence_refs"][0]
        with mock.patch(
            "phase6.evidence.log_evidence",
            return_value={
                "total": 1,
                "samples": [{"traceId": TRACE, "timestamp": "2026-11-30T00:00:01Z"}],
            },
        ), mock.patch(
            "phase6.evidence.metric_evidence",
            return_value={
                "requests_total": 3.0,
                "errors_total": 3.0,
                "metrics_current": False,
                "selector": 'service_name="gateway"',
            },
        ), mock.patch(
            "phase6.evidence.trace_evidence",
            return_value={
                "trace_id_matches": True,
                "span_count": 6,
                "services": ["gateway", "orders", "inventory"],
                "error_spans": 2,
                "span_names": ["HTTP GET gateway"],
                "start_times_ms": [1000],
            },
        ):
            result = collect_live_evidence(reference, EvidenceConfig())
        self.assertTrue(result["available"])
        self.assertFalse(result["degraded"])
        self.assertEqual(result["request_evidence"]["trace_ids"], [TRACE])
        self.assertEqual(result["sources"]["traces"][0]["span_count"], 6)
        self.assertEqual(result["aggregate_evidence"]["metrics"]["requests_total"], 3.0)
        self.assertIn("aggregate serving counters", result["aggregate_evidence"]["metrics"]["note"])

    def test_live_evidence_reports_upstream_failures_without_hiding_them(self):
        reference = INCIDENT["evidence_refs"][0]
        with mock.patch(
            "phase6.evidence.log_evidence", side_effect=RuntimeError("logs down")
        ), mock.patch(
            "phase6.evidence.metric_evidence", side_effect=RuntimeError("metrics down")
        ):
            result = collect_live_evidence(reference, EvidenceConfig())
        self.assertFalse(result["available"])
        self.assertTrue(result["degraded"])
        self.assertEqual(len(result["errors"]), 2)

    def test_live_evidence_requires_configuration(self):
        with self.assertRaises(EvidenceUnavailable):
            collect_incident_evidence(INCIDENT, None, live=True)

    def test_incident_evidence_aggregates_live_availability(self):
        with mock.patch(
            "phase6.evidence.collect_live_evidence",
            side_effect=[
                {"available": True, "degraded": False},
                {"available": False, "degraded": True},
            ],
        ):
            result = collect_incident_evidence(
                INCIDENT, EvidenceConfig(), live=True, limit=2
            )
        self.assertTrue(result["live"]["available"])
        self.assertTrue(result["live"]["degraded"])
        self.assertEqual(len(result["live"]["results"]), 2)


if __name__ == "__main__":
    unittest.main()
