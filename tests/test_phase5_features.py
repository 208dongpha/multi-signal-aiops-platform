import unittest

from phase5.features import (
    FEATURE_COLUMNS,
    FORBIDDEN_FEATURE_KEYS,
    build_feature_rows,
    normalize_template,
    percentile,
    validate_feature_row,
)


def _trace(service, event_ns, status, duration, name="gateway server request", offset=1):
    return {
        "service_name": service,
        "signal_type": "trace",
        "event_time_ns": event_ns,
        "status": status,
        "duration_ms": duration,
        "name": name,
        "attributes_json": "{}",
        "offset": offset,
    }


def _log(service, event_ns, severity, name, attrs="{}", offset=2):
    return {
        "service_name": service,
        "signal_type": "log",
        "event_time_ns": event_ns,
        "severity": severity,
        "name": name,
        "attributes_json": attrs,
        "offset": offset,
    }


class Phase5FeatureTests(unittest.TestCase):
    def test_window_features_and_provenance(self):
        base = 1_700_000_000_000_000_000
        records = [
            _trace("gateway", base + 1, "OK", 100.0, offset=1),
            _trace("gateway", base + 2, "OK", 200.0, offset=2),
            _trace("gateway", base + 3, "ERROR", 300.0, offset=3),
            _log("gateway", base + 4, "ERROR", "synthetic HTTP 500", offset=4),
            _log("gateway", base + 5, "ERROR", "synthetic HTTP 500", offset=5),
            _log("gateway", base + 6, "INFO", "request completed", offset=6),
            {
                "service_name": "gateway",
                "signal_type": "metric",
                "event_time_ns": base + 7,
                "metric_name": "http.server.request.duration",
                "offset": 7,
            },
        ]
        rows = build_feature_rows(records, window_seconds=10)
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["request_count"], 3)
        self.assertAlmostEqual(row["error_rate"], 1 / 3)
        self.assertEqual(row["latency_p50_ms"], 200.0)
        self.assertEqual(row["latency_p95_ms"], 290.0)
        self.assertEqual(row["error_log_count"], 2)
        self.assertEqual(row["error_template_count"], 1)
        self.assertEqual(row["max_error_template_count"], 2)
        self.assertEqual(row["failed_span_count"], 1)
        self.assertEqual(row["trace_count"], 3)
        self.assertEqual(row["log_count"], 3)
        self.assertEqual(row["metric_count"], 1)
        self.assertFalse(row["sparse"])
        self.assertEqual(row["source"]["min_offset"], 1)
        self.assertEqual(row["source"]["max_offset"], 7)
        self.assertEqual(validate_feature_row(row), [])

    def test_retry_and_timeout_are_derived_from_actual_attributes(self):
        base = 1_700_000_000_000_000_000
        rows = build_feature_rows(
            [
                _log("gateway", base, "INFO", "retry attempt", '{"attempt": 2}'),
                _log("gateway", base + 1, "ERROR", "request timeout", "{}"),
                _log("gateway", base + 2, "ERROR", "upstream", '{"http.response.status_code": 504}'),
            ]
        )
        row = rows[0]
        self.assertEqual(row["retry_count"], 1)
        self.assertEqual(row["timeout_count"], 2)

    def test_missing_traces_mark_sparse_and_latency_none(self):
        rows = build_feature_rows(
            [
                _log("orders", 1_700_000_000_000_000_000, "INFO", "hello"),
            ]
        )
        row = rows[0]
        self.assertEqual(row["request_count"], 0)
        self.assertIsNone(row["latency_p95_ms"])
        self.assertTrue(row["sparse"])
        self.assertFalse(row["has_traces"])

    def test_feature_contract_excludes_labels_and_identifiers(self):
        self.assertFalse(set(FEATURE_COLUMNS) & FORBIDDEN_FEATURE_KEYS)
        row = {
            "feature_version": "5.0.0",
            "window_start_ms": 0,
            "window_end_ms": 10000,
            "service_name": "gateway",
            "has_traces": True,
            "has_logs": True,
            "has_metrics": True,
            "sparse": False,
            "source": {},
        }
        for column in FEATURE_COLUMNS:
            row[column] = 0
        row["scenario_id"] = "http_5xx"
        errors = validate_feature_row(row)
        self.assertTrue(any("forbidden" in error for error in errors))

    def test_template_normalization_and_percentile(self):
        self.assertEqual(
            normalize_template("Order 123 failed for 0a1b2c3d4e5f"),
            "order {n} failed for {id}",
        )
        self.assertEqual(percentile([1, 2, 3], 50), 2)
        self.assertEqual(percentile([], 50), None)


if __name__ == "__main__":
    unittest.main()
