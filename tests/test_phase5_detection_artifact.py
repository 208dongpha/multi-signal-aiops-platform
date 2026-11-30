import unittest

from phase5.evaluation import (
    DETECTION_SCHEMA_VERSION,
    build_detection_artifact,
    detect_feature_rows,
    fit_baseline_rule,
)
from phase5.features import FORBIDDEN_FEATURE_KEYS


def _row(service, window_start, **overrides):
    row = {
        "feature_version": "5.0.0",
        "window_start_ms": window_start,
        "window_end_ms": window_start + 10_000,
        "service_name": service,
        "has_traces": True,
        "has_logs": True,
        "has_metrics": True,
        "sparse": False,
        "source": {"record_count": 3, "min_offset": 0, "max_offset": 2, "window_seconds": 10},
        "request_count": 1,
        "request_rate_per_s": 0.1,
        "error_count": 0,
        "error_rate": 0.0,
        "latency_p50_ms": 80.0,
        "latency_p95_ms": 80.0,
        "latency_p99_ms": 80.0,
        "error_log_count": 0,
        "error_template_count": 0,
        "max_error_template_count": 0,
        "failed_span_count": 0,
        "retry_count": 0,
        "timeout_count": 0,
        "trace_count": 2,
        "log_count": 1,
        "metric_count": 1,
    }
    row.update(overrides)
    return row


def _thresholds():
    return fit_baseline_rule([_row("gateway", 0)])


def _walk_keys(value):
    if isinstance(value, dict):
        for key, child in value.items():
            yield key
            yield from _walk_keys(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk_keys(child)


class Phase5DetectionArtifactTests(unittest.TestCase):
    def test_only_breaching_rows_become_detections(self):
        rows = [
            _row("gateway", 0),
            _row("gateway", 10_000, error_rate=1.0, error_count=1),
            _row("orders", 20_000, latency_p95_ms=300.0),
            _row("inventory", 30_000, failed_span_count=2),
        ]
        artifact = build_detection_artifact(rows, _thresholds())
        self.assertEqual(artifact["schema_version"], DETECTION_SCHEMA_VERSION)
        self.assertEqual(artifact["counts"]["detections"], 3)
        self.assertEqual(
            [item["service_name"] for item in artifact["detections"]],
            ["gateway", "orders", "inventory"],
        )
        self.assertEqual(artifact["detections"][0]["reasons"][0]["metric"], "error_rate")
        self.assertEqual(artifact["detections"][1]["reasons"][0]["metric"], "latency_p95_ms")
        self.assertEqual(artifact["detections"][2]["reasons"][0]["metric"], "failed_span_count")

    def test_detection_artifact_has_no_ground_truth_or_label_keys(self):
        rows = [_row("gateway", 0, error_rate=1.0)]
        artifact = build_detection_artifact(rows, _thresholds())
        keys = set(_walk_keys(artifact))
        self.assertFalse(keys & FORBIDDEN_FEATURE_KEYS)
        self.assertNotIn("run_id", keys)
        self.assertNotIn("scenario_id", keys)
        self.assertNotIn("injected_service", keys)

    def test_detection_id_and_order_are_deterministic(self):
        rows = [
            _row("orders", 20_000, latency_p95_ms=300.0),
            _row("gateway", 10_000, error_rate=1.0),
        ]
        first = build_detection_artifact(rows, _thresholds())
        second = build_detection_artifact(list(reversed(rows)), _thresholds())
        self.assertEqual(first, second)
        ids = [item["detection_id"] for item in first["detections"]]
        self.assertTrue(all(len(value) == 16 for value in ids))
        self.assertEqual(len(ids), len(set(ids)))

    def test_score_is_max_threshold_ratio(self):
        rows = [
            _row("gateway", 0, error_rate=1.0),
            _row("orders", 10_000, latency_p95_ms=300.0),
            _row("inventory", 20_000, timeout_count=1),
        ]
        artifact = build_detection_artifact(rows, _thresholds())
        scores = {item["service_name"]: item["score"] for item in artifact["detections"]}
        self.assertEqual(scores["gateway"], 20.0)
        self.assertEqual(scores["orders"], 2.5)
        self.assertEqual(scores["inventory"], 1.0)

    def test_observation_override_is_recorded(self):
        rows = [_row("gateway", 10_000, error_rate=1.0)]
        artifact = build_detection_artifact(
            rows, _thresholds(), observation_start_ms=5_000, observation_end_ms=30_000
        )
        self.assertEqual(artifact["observation"]["start_ms"], 5_000)
        self.assertEqual(artifact["observation"]["end_ms"], 30_000)

    def test_coverage_is_explicit_and_can_exclude_unscored_windows(self):
        rows = [
            _row("gateway", 0, error_rate=1.0),
            _row("orders", 10_000, error_rate=1.0),
        ]
        artifact = build_detection_artifact(
            rows,
            _thresholds(),
            scored_windows=[
                {
                    "service_name": "gateway",
                    "window_start_ms": 0,
                    "window_end_ms": 10_000,
                }
            ],
        )
        self.assertEqual(artifact["coverage"]["count"], 1)
        self.assertEqual(
            artifact["coverage"]["scored_windows"][0]["service_name"], "gateway"
        )
        self.assertEqual(len(artifact["detections"]), 2)
        self.assertEqual(artifact["counts"]["scored_windows"], 1)

    def test_scored_window_outside_observation_is_rejected(self):
        rows = [_row("gateway", 0, error_rate=1.0)]
        with self.assertRaises(ValueError):
            build_detection_artifact(
                rows,
                _thresholds(),
                observation_start_ms=0,
                observation_end_ms=10_000,
                scored_windows=[
                    {
                        "service_name": "gateway",
                        "window_start_ms": 20_000,
                        "window_end_ms": 30_000,
                    }
                ],
            )

    def test_detection_schema_version_is_1_1_0(self):
        rows = [_row("gateway", 0, error_rate=1.0)]
        artifact = build_detection_artifact(rows, _thresholds())
        self.assertEqual(artifact["schema_version"], "1.1.0")

    def test_detect_feature_rows_is_empty_when_nothing_breaches(self):
        self.assertEqual(detect_feature_rows([_row("gateway", 0)], _thresholds()), [])


if __name__ == "__main__":
    unittest.main()
