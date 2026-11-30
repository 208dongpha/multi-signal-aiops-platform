import json
import tempfile
import unittest
from pathlib import Path

from phase5.evaluation import evaluate, fit_baseline_rule
from phase5.features import FEATURE_COLUMNS
from phase5.labels import assign_features_to_runs, load_runs, split_runs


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


def _run(run_id, scenario, start_ms, injected=None):
    return {
        "run_id": run_id,
        "scenario_id": scenario,
        "start_ms": start_ms,
        "end_ms": start_ms + 500,
        "injected_service": injected,
        "expected_outcome": "success" if scenario == "baseline" else "error",
        "manifest_path": f"{run_id}.run.json",
    }


def _fixture(omit_alert=False):
    runs = []
    rows = []
    start = 1_700_000_000_000
    counter = 0
    for index in range(4):
        run = _run(f"train-{index}", "baseline", start + counter * 20_000)
        runs.append(run)
        rows.append(_row("gateway", run["start_ms"]))
        counter += 1
    for index in range(2):
        run = _run(f"cal-{index}", "baseline", start + counter * 20_000)
        runs.append(run)
        rows.append(_row("gateway", run["start_ms"]))
        counter += 1
    for index in range(2):
        run = _run(f"test-baseline-{index}", "baseline", start + counter * 20_000)
        runs.append(run)
        rows.append(_row("gateway", run["start_ms"]))
        counter += 1
    for scenario, overrides in (
        ("http_5xx", {"error_rate": 1.0, "error_count": 1, "failed_span_count": 3,
                      "error_log_count": 2, "error_template_count": 1,
                      "max_error_template_count": 2}),
        ("latency", {"latency_p95_ms": 300.0, "latency_p99_ms": 320.0}),
        ("timeout_retry", {"timeout_count": 1, "retry_count": 1, "latency_p95_ms": 300.0}),
    ):
        for index in range(2):
            run = _run(f"{scenario}-{index}", scenario, start + counter * 20_000,
                       injected="inventory")
            runs.append(run)
            row_overrides = dict(overrides)
            if omit_alert and scenario == "http_5xx" and index == 0:
                row_overrides = {}
            rows.append(_row("gateway", run["start_ms"], **row_overrides))
            counter += 1
    return runs, rows


class Phase5EvaluationTests(unittest.TestCase):
    def test_split_is_independent_and_baseline_only_train(self):
        runs, _ = _fixture()
        split = split_runs(runs, baseline_train=4, baseline_calibration=2)
        train = {run["run_id"] for run in split["train"]}
        calibration = {run["run_id"] for run in split["calibration"]}
        test = {run["run_id"] for run in split["test"]}
        self.assertFalse(train & calibration)
        self.assertFalse(train & test)
        self.assertFalse(calibration & test)
        self.assertTrue(all(run["scenario_id"] == "baseline" for run in split["train"]))
        self.assertTrue(all(run["scenario_id"] == "baseline" for run in split["calibration"]))
        self.assertEqual(len(split["baseline_test"]), 2)

    def test_threshold_uses_calibration_not_test(self):
        calibration = [_row("gateway", 0, latency_p95_ms=80.0)]
        thresholds = fit_baseline_rule(calibration)
        self.assertEqual(thresholds["latency_p95_threshold_ms"], 120.0)
        self.assertEqual(thresholds["error_rate_threshold"], 0.05)

    def test_baseline_and_isolation_forest_share_test_runs(self):
        runs, rows = _fixture()
        split = split_runs(runs, 4, 2)
        summary = evaluate(rows, runs, split, seed=42, calibration_quantile=0.05)
        self.assertEqual(summary["split"]["test"], [run["run_id"] for run in split["test"]])
        self.assertIn("baseline_rule", summary["models"])
        self.assertIn("isolation_forest", summary["models"])
        rule = summary["models"]["baseline_rule"]["scenarios"]
        self.assertEqual(rule["http_5xx"]["tp"], 2)
        self.assertEqual(rule["http_5xx"]["fn"], 0)
        self.assertEqual(rule["http_5xx"]["f1"], 1.0)
        self.assertEqual(rule["http_5xx"]["fpr"], 0.0)
        self.assertEqual(rule["baseline"]["precision"], None)
        self.assertEqual(rule["baseline"]["fpr"], 0.0)
        self.assertEqual(rule["http_5xx"]["event_time_delay_s"]["median"], 10.0)
        self.assertIn("isolation_forest", summary["models"])

    def test_miss_is_reported(self):
        runs, rows = _fixture(omit_alert=True)
        split = split_runs(runs, 4, 2)
        summary = evaluate(rows, runs, split, seed=42, calibration_quantile=0.05)
        rule = summary["models"]["baseline_rule"]["scenarios"]["http_5xx"]
        self.assertEqual(rule["tp"], 1)
        self.assertEqual(rule["fn"], 1)
        self.assertEqual(len(rule["misses"]), 1)
        self.assertEqual(rule["misses"][0]["run_id"], "http_5xx-0")

    def test_assignment_reports_unmatched_and_ambiguous(self):
        runs = [_run("a", "baseline", 0), _run("b", "baseline", 20_000)]
        rows = [_row("gateway", 0), _row("gateway", 20_000), _row("gateway", 50_000)]
        rows_by_run, diagnostics = assign_features_to_runs(rows, runs)
        self.assertEqual(diagnostics["unmatched_feature_rows"], 1)
        self.assertTrue(rows_by_run["a"])
        self.assertTrue(rows_by_run["b"])

    def test_feature_columns_do_not_contain_labels(self):
        forbidden = {"scenario_id", "run_id", "trace_id", "injected_service", "label"}
        self.assertFalse(set(FEATURE_COLUMNS) & forbidden)

    def test_duplicate_manifest_and_invalid_interval_are_rejected(self):
        def manifest(run_id, start, end):
            return {
                "run_id": run_id,
                "scenario_id": "baseline",
                "ground_truth": {
                    "scenario_start_utc": f"2023-11-14T22:13:{start:02d}+00:00",
                    "scenario_end_utc": f"2023-11-14T22:13:{end:02d}+00:00",
                },
            }

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "a.run.json").write_text(json.dumps(manifest("same", 10, 20)))
            (root / "b.run.json").write_text(json.dumps(manifest("same", 30, 40)))
            with self.assertRaises(ValueError):
                load_runs(directory)

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "a.run.json").write_text(json.dumps(manifest("bad", 30, 20)))
            with self.assertRaises(ValueError):
                load_runs(directory)

    def test_ambiguous_window_is_excluded_not_assigned(self):
        runs = [_run("a", "baseline", 0), _run("b", "baseline", 1_000)]
        rows = [_row("gateway", 0)]
        rows_by_run, diagnostics = assign_features_to_runs(rows, runs)
        self.assertEqual(diagnostics["ambiguous_feature_rows"], 1)
        self.assertEqual(rows_by_run["a"], [])
        self.assertEqual(rows_by_run["b"], [])

    def test_baseline_without_rows_is_not_tn(self):
        runs, rows = _fixture()
        split = split_runs(runs, 4, 2)
        missing = split["baseline_test"][0]
        rows = [row for row in rows if row["window_start_ms"] != missing["start_ms"]]
        summary = evaluate(rows, runs, split, seed=42, calibration_quantile=0.05)
        baseline = summary["models"]["baseline_rule"]["scenarios"]["baseline"]
        self.assertEqual(baseline["tn"], 1)
        self.assertEqual(
            [item["run_id"] for item in baseline["excluded_baseline_runs"]],
            [missing["run_id"]],
        )
        self.assertIn(missing["run_id"], summary["coverage"]["test_runs_without_rows"])

    def test_anomaly_without_rows_is_unavailable_not_miss(self):
        runs, rows = _fixture(omit_alert=True)
        http_runs = [run for run in runs if run["scenario_id"] == "http_5xx"]
        http_starts = {run["start_ms"] for run in http_runs}
        rows = [
            _row("gateway", row["window_start_ms"])
            if row["window_start_ms"] in http_starts
            else row
            for row in rows
        ]
        split = split_runs(runs, 4, 2)
        missing = next(
            run for run in split["anomaly_test"] if run["scenario_id"] == "http_5xx"
        )
        rows = [row for row in rows if row["window_start_ms"] != missing["start_ms"]]
        summary = evaluate(rows, runs, split, seed=42, calibration_quantile=0.05)
        metrics = summary["models"]["baseline_rule"]["scenarios"]["http_5xx"]
        self.assertEqual(metrics["tp"], 0)
        self.assertEqual(metrics["fn"], 1)
        self.assertIn(
            missing["run_id"],
            [item["run_id"] for item in metrics["unavailable_anomaly_runs"]],
        )
        self.assertNotIn(
            missing["run_id"], [item["run_id"] for item in metrics["misses"]]
        )

    def test_f1_zero_when_tp_zero_and_denominator_positive(self):
        runs, rows = _fixture()
        http_runs = [
            run for run in runs if run["scenario_id"] == "http_5xx"
        ]
        http_starts = {run["start_ms"] for run in http_runs}
        rows = [
            _row("gateway", row["window_start_ms"])
            if row["window_start_ms"] in http_starts
            else row
            for row in rows
        ]
        split = split_runs(runs, 4, 2)
        summary = evaluate(rows, runs, split, seed=42, calibration_quantile=0.05)
        metrics = summary["models"]["baseline_rule"]["scenarios"]["http_5xx"]
        self.assertEqual(metrics["tp"], 0)
        self.assertEqual(metrics["f1"], 0.0)
        self.assertIsNone(metrics["precision"])
        self.assertEqual(metrics["recall"], 0.0)

    def test_evaluation_is_deterministic_with_reversed_rows(self):
        runs, rows = _fixture()
        split = split_runs(runs, 4, 2)
        first = evaluate(rows, runs, split, seed=42, calibration_quantile=0.05)
        second = evaluate(list(reversed(rows)), runs, split, seed=42, calibration_quantile=0.05)
        self.assertEqual(
            first["models"]["isolation_forest"]["params"]["threshold"],
            second["models"]["isolation_forest"]["params"]["threshold"],
        )
        self.assertEqual(
            first["models"]["isolation_forest"]["scenarios"],
            second["models"]["isolation_forest"]["scenarios"],
        )

    def test_evaluation_carries_assigned_scored_window_coverage(self):
        runs, rows = _fixture()
        split = split_runs(runs, 4, 2)
        summary = evaluate(rows, runs, split, seed=42, calibration_quantile=0.05)
        scored = summary["coverage"]["scored_windows"]
        self.assertEqual(len(scored), len(rows))
        self.assertTrue(all("service_name" in item for item in scored))
        self.assertTrue(all("window_start_ms" in item for item in scored))


if __name__ == "__main__":
    unittest.main()
