import base64
import unittest

from phase4.evidence import _selector, evaluate_checks, normalize_trace_id

TRACE = "9dbbaa6061f18e1e4705358824451181"


def _evidence(trace_id, log_ms, returned_ids, metrics_current=True):
    return {
        "logs": {
            "samples": [
                {
                    "traceId": trace_id,
                    "timestamp": _iso_from_ms(log_ms),
                }
            ]
        },
        "metrics": {
            "requests_total": 3,
            "errors_total": 3,
            "metrics_current": metrics_current,
            "buckets_cumulative": True,
            "unbounded_labels_present": False,
        },
        "trace": {
            "returned_trace_ids": returned_ids,
            "all_spans_match": set(returned_ids) == {trace_id},
            "services": ["gateway", "inventory", "orders"],
            "error_spans": 6,
        },
    }


def _iso_from_ms(value):
    from phase4.evidence import _ms_iso

    return _ms_iso(value)


class Phase4EvidenceChecksTests(unittest.TestCase):
    def setUp(self):
        self.start = 1796009330000
        self.end = 1796009331000
        self.observation_end = self.end + 60000

    def test_fresh_evidence_passes(self):
        evidence = _evidence(TRACE, self.start + 500, [TRACE])
        checks = evaluate_checks(
            evidence,
            TRACE,
            self.start,
            self.end,
            self.observation_end,
            {"gateway", "orders", "inventory"},
        )
        self.assertTrue(all(checks.values()), checks)

    def test_stale_log_with_old_timestamp_fails(self):
        evidence = _evidence(TRACE, self.start - 60000, [TRACE])
        checks = evaluate_checks(
            evidence, TRACE, self.start, self.end, self.observation_end,
            {"gateway", "orders", "inventory"},
        )
        self.assertFalse(checks["log_in_window"])

    def test_same_scenario_but_old_trace_fails(self):
        stale_trace = "1" * 32
        evidence = _evidence(stale_trace, self.start + 500, [stale_trace])
        checks = evaluate_checks(
            evidence, TRACE, self.start, self.end, self.observation_end,
            {"gateway", "orders", "inventory"},
        )
        self.assertFalse(checks["log_has_trace_id"])
        self.assertFalse(checks["tempo_same_trace"])

    def test_tempo_mismatched_returned_trace_fails(self):
        other = "2" * 32
        evidence = _evidence(TRACE, self.start + 500, [other])
        checks = evaluate_checks(
            evidence, TRACE, self.start, self.end, self.observation_end,
            {"gateway", "orders", "inventory"},
        )
        self.assertFalse(checks["tempo_same_trace"])
        self.assertFalse(checks["tempo_all_spans_match"])

    def test_stale_metrics_fail_current_check(self):
        evidence = _evidence(TRACE, self.start + 500, [TRACE], metrics_current=False)
        checks = evaluate_checks(
            evidence, TRACE, self.start, self.end, self.observation_end,
            {"gateway", "orders", "inventory"},
        )
        self.assertFalse(checks["metrics_current"])

    def test_trace_id_normalization_handles_hex_and_base64(self):
        raw = bytes.fromhex(TRACE)
        encoded = base64.b64encode(raw).decode()
        self.assertEqual(normalize_trace_id(TRACE), TRACE)
        self.assertEqual(normalize_trace_id(encoded), TRACE)

    def test_selector_quotes_user_literals(self):
        selector = _selector('gateway" OR "x', "http_5xx")
        self.assertIn('service_name="gateway\\" OR \\"x"', selector)
        self.assertIn('scenario_id="http_5xx"', selector)


if __name__ == "__main__":
    unittest.main()
