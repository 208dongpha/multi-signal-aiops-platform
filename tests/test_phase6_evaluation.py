import unittest

from phase6.evaluate import evaluate_snapshot

BASE = 1_700_000_000_000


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


def _window(run):
    return {
        "service_name": "gateway",
        "window_start_ms": run["start_ms"],
        "window_end_ms": run["start_ms"] + 10_000,
    }


def _incident(incident_id, start_ms, services, evidence=True, end_ms=None):
    ranking = []
    refs = []
    for index, service in enumerate(services):
        service_refs = []
        if evidence:
            ref = {
                "detection_id": f"{index:016x}",
                "service": service,
                "window_start_ms": start_ms,
                "window_end_ms": start_ms + 10_000,
                "score": 2.0,
                "sparse": False,
                "feature_source": {"record_count": 2},
            }
            service_refs.append(ref)
            refs.append(ref)
        ranking.append(
            {
                "service": service,
                "rank": index + 1,
                "evidence_refs": service_refs,
            }
        )
    return {
        "incident_id": incident_id,
        "first_seen_ms": start_ms,
        "last_seen_ms": end_ms if end_ms is not None else start_ms + 10_000,
        "ranking": ranking,
        "evidence_refs": refs,
    }


def _snapshot(incidents, scored_runs):
    windows = [_window(run) for run in scored_runs]
    return {
        "snapshot_id": "test",
        "scored_window_coverage": {
            "scored_windows": windows,
            "count": len(windows),
            "services": ["gateway"],
        },
        "incidents": incidents,
    }


def _runs():
    runs = []
    counter = 0
    for index in range(4):
        runs.append(_run(f"train-{index}", "baseline", BASE + counter * 20_000))
        counter += 1
    for index in range(2):
        runs.append(_run(f"cal-{index}", "baseline", BASE + counter * 20_000))
        counter += 1
    for index in range(2):
        runs.append(_run(f"test-baseline-{index}", "baseline", BASE + counter * 20_000))
        counter += 1
    for index in range(2):
        runs.append(
            _run(f"http_5xx-{index}", "http_5xx", BASE + counter * 20_000, "gateway")
        )
        counter += 1
    return runs


class Phase6EvaluationTests(unittest.TestCase):
    def setUp(self):
        self.runs = _runs()
        self.anomaly_runs = [run for run in self.runs if run["scenario_id"] == "http_5xx"]
        self.baseline_test = [
            run for run in self.runs if run["run_id"].startswith("test-baseline")
        ]

    def test_top_k_reports_hits_and_denominators(self):
        incidents = [
            _incident("inc-1", self.anomaly_runs[0]["start_ms"], ["gateway", "orders"]),
            _incident(
                "inc-2",
                self.anomaly_runs[1]["start_ms"],
                ["orders", "gateway", "inventory"],
            ),
        ]
        summary = evaluate_snapshot(
            _snapshot(incidents, self.anomaly_runs), self.runs, k_values=(1, 3)
        )
        scenario = summary["scenarios"]["http_5xx"]
        self.assertEqual(scenario["positives"], 2)
        self.assertEqual(scenario["covered"], 2)
        self.assertEqual(scenario["missing_incident"], 0)
        self.assertEqual(scenario["top_k"]["1"]["hits"], 1)
        self.assertEqual(scenario["top_k"]["1"]["denominator"], 2)
        self.assertEqual(scenario["top_k"]["3"]["hits"], 2)
        self.assertEqual(scenario["top_k"]["3"]["rate"], 1.0)

    def test_missing_incident_is_not_counted_in_denominator(self):
        incidents = [
            _incident("inc-1", self.anomaly_runs[0]["start_ms"], ["gateway"])
        ]
        summary = evaluate_snapshot(
            _snapshot(incidents, self.anomaly_runs), self.runs, k_values=(1, 3)
        )
        scenario = summary["scenarios"]["http_5xx"]
        self.assertEqual(scenario["covered"], 1)
        self.assertEqual(scenario["missing_incident"], 1)
        self.assertEqual(scenario["top_k"]["1"]["denominator"], 1)
        self.assertEqual(
            scenario["missing_incident_runs"][0]["run_id"],
            self.anomaly_runs[1]["run_id"],
        )

    def test_anomaly_without_scored_windows_is_missing_coverage_not_miss(self):
        incidents = [
            _incident("inc-1", self.anomaly_runs[0]["start_ms"], ["gateway"])
        ]
        summary = evaluate_snapshot(
            _snapshot(incidents, [self.anomaly_runs[0]]),
            self.runs,
            k_values=(1,),
        )
        scenario = summary["scenarios"]["http_5xx"]
        self.assertEqual(scenario["missing_coverage"], 1)
        self.assertEqual(scenario["missing_incident"], 0)
        self.assertEqual(scenario["covered"], 1)
        self.assertEqual(
            scenario["missing_coverage_runs"][0]["run_id"],
            self.anomaly_runs[1]["run_id"],
        )

    def test_ambiguous_run_to_incidents_is_excluded_from_ranking(self):
        start = self.anomaly_runs[0]["start_ms"]
        incidents = [
            _incident("inc-1", start, ["gateway"]),
            _incident("inc-2", start, ["orders"]),
        ]
        summary = evaluate_snapshot(
            _snapshot(incidents, self.anomaly_runs), self.runs, k_values=(1,)
        )
        scenario = summary["scenarios"]["http_5xx"]
        self.assertEqual(scenario["ambiguous_run_to_incidents"], 1)
        self.assertEqual(scenario["missing_incident"], 1)
        self.assertEqual(scenario["covered"], 0)
        self.assertIsNone(scenario["top_k"]["1"]["rate"])

    def test_shared_incident_across_held_out_runs_is_reverse_ambiguous(self):
        shared = _incident(
            "inc-shared",
            self.anomaly_runs[0]["start_ms"],
            ["gateway"],
            end_ms=self.anomaly_runs[1]["start_ms"] + 500,
        )
        summary = evaluate_snapshot(
            _snapshot([shared], self.anomaly_runs), self.runs, k_values=(1,)
        )
        scenario = summary["scenarios"]["http_5xx"]
        self.assertEqual(scenario["reverse_ambiguous"], 2)
        self.assertEqual(scenario["covered"], 0)
        self.assertIsNone(scenario["top_k"]["1"]["rate"])
        self.assertEqual(
            scenario["reverse_ambiguous_runs"][0]["incident_id"], "inc-shared"
        )

    def test_baseline_without_telemetry_is_excluded_not_true_negative(self):
        summary = evaluate_snapshot(
            _snapshot([], [self.baseline_test[0]]),
            self.runs,
            k_values=(1,),
        )
        baseline = summary["baseline"]
        self.assertEqual(baseline["negatives"], 1)
        self.assertEqual(baseline["true_negatives"], 1)
        self.assertEqual(baseline["missing_coverage"], 1)
        self.assertEqual(baseline["false_incident_rate"], 0.0)

    def test_baseline_false_incidence_includes_multiple_incidents(self):
        start = self.baseline_test[0]["start_ms"]
        incidents = [
            _incident("inc-1", start, ["gateway"]),
            _incident("inc-2", start, ["orders"]),
        ]
        summary = evaluate_snapshot(
            _snapshot(incidents, self.baseline_test), self.runs, k_values=(1,)
        )
        baseline = summary["baseline"]
        self.assertEqual(baseline["negatives"], 2)
        self.assertEqual(baseline["true_negatives"], 1)
        self.assertEqual(baseline["with_incident"], 1)
        self.assertEqual(baseline["false_incident_rate"], 0.5)
        self.assertEqual(len(baseline["multiple_incident_runs"]), 1)
        self.assertEqual(
            baseline["multiple_incident_runs"][0]["run_id"],
            self.baseline_test[0]["run_id"],
        )

    def test_baseline_shared_incident_is_reported_and_counted_false(self):
        shared = _incident(
            "inc-shared",
            self.baseline_test[0]["start_ms"],
            ["gateway"],
            end_ms=self.baseline_test[1]["start_ms"] + 500,
        )
        summary = evaluate_snapshot(
            _snapshot([shared], self.baseline_test), self.runs, k_values=(1,)
        )
        baseline = summary["baseline"]
        self.assertEqual(baseline["negatives"], 2)
        self.assertEqual(baseline["with_incident"], 2)
        self.assertEqual(baseline["false_incident_rate"], 1.0)
        self.assertEqual(len(baseline["reverse_ambiguous_runs"]), 2)

    def test_evidence_coverage_is_reported_separately(self):
        incidents = [
            _incident("inc-1", self.anomaly_runs[0]["start_ms"], ["gateway"]),
            _incident(
                "inc-2",
                self.anomaly_runs[1]["start_ms"],
                ["orders"],
                evidence=False,
            ),
        ]
        summary = evaluate_snapshot(
            _snapshot(incidents, self.anomaly_runs), self.runs, k_values=(1,)
        )
        coverage = summary["evidence_coverage"]
        self.assertEqual(coverage["incidents"], 2)
        self.assertEqual(coverage["scored_windows"], 2)
        self.assertEqual(coverage["incidents_without_evidence_refs"], ["inc-2"])
        self.assertEqual(
            coverage["ranked_services_without_evidence_refs"],
            [{"incident_id": "inc-2", "service": "orders"}],
        )


if __name__ == "__main__":
    unittest.main()
