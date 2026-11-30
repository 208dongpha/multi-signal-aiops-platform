import hashlib
import unittest

from phase6.correlation import (
    CorrelationError,
    CorrelationPolicy,
    correlate,
    validate_snapshot,
)
from phase6.topology import Topology, TopologyError, load_topology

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


def _detection(service, start, end=None, score=1.0, detection_id=None):
    end = end if end is not None else start + 10_000
    return {
        "detection_id": detection_id or _id(service, start),
        "service_name": service,
        "window_start_ms": start,
        "window_end_ms": end,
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


def _topology(max_hops=2):
    return Topology(
        {"gateway": ("orders",), "orders": ("inventory",), "inventory": ()},
        max_hops=max_hops,
    )


def _walk_keys(value):
    if isinstance(value, dict):
        for key, child in value.items():
            yield key
            yield from _walk_keys(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk_keys(child)


class Phase6CorrelationTests(unittest.TestCase):
    def test_proximity_boundary_merges_and_beyond_splits(self):
        at_edge = _artifact(
            [_detection("gateway", 0), _detection("orders", 40_000)]
        )
        snapshot = correlate(
            at_edge, _topology(), CorrelationPolicy(proximity_seconds=30)
        )
        self.assertEqual(snapshot["counts"]["incidents"], 1)

        beyond = _artifact(
            [_detection("gateway", 0), _detection("orders", 40_001)]
        )
        snapshot = correlate(
            beyond, _topology(), CorrelationPolicy(proximity_seconds=30)
        )
        self.assertEqual(snapshot["counts"]["incidents"], 2)

    def test_topology_hops_control_disconnected_services(self):
        artifact = _artifact(
            [_detection("gateway", 0), _detection("inventory", 10_000)]
        )
        one_hop = correlate(
            artifact,
            _topology(max_hops=1),
            CorrelationPolicy(max_topology_hops=1),
        )
        two_hops = correlate(
            artifact,
            _topology(max_hops=2),
            CorrelationPolicy(max_topology_hops=2),
        )
        self.assertEqual(one_hop["counts"]["incidents"], 2)
        self.assertEqual(two_hops["counts"]["incidents"], 1)

    def test_same_service_beyond_proximity_is_separate(self):
        artifact = _artifact(
            [_detection("gateway", 0), _detection("gateway", 50_000)]
        )
        snapshot = correlate(
            artifact, _topology(), CorrelationPolicy(proximity_seconds=30)
        )
        self.assertEqual(snapshot["counts"]["incidents"], 2)

    def test_max_span_limits_chaining(self):
        artifact = _artifact(
            [
                _detection("gateway", 0),
                _detection("orders", 30_000),
                _detection("inventory", 60_000),
            ]
        )
        snapshot = correlate(
            artifact,
            _topology(),
            CorrelationPolicy(
                proximity_seconds=30,
                max_incident_span_seconds=40,
            ),
        )
        self.assertEqual(snapshot["counts"]["incidents"], 2)
        self.assertEqual(
            [incident["detection_count"] for incident in snapshot["incidents"]],
            [2, 1],
        )

    def test_identical_duplicate_is_deduped_and_conflict_is_rejected(self):
        detection = _detection("gateway", 0)
        snapshot = correlate(
            _artifact([detection, dict(detection)]),
            _topology(),
            CorrelationPolicy(),
        )
        self.assertEqual(snapshot["counts"]["detections"], 1)
        self.assertEqual(snapshot["counts"]["duplicate_detections"], 1)

        conflict = dict(detection)
        conflict["score"] = 2.0
        with self.assertRaises(CorrelationError):
            correlate(
                _artifact([detection, conflict]),
                _topology(),
                CorrelationPolicy(),
            )

        other_id = _detection("gateway", 0, detection_id="f" * 16)
        with self.assertRaises(CorrelationError):
            correlate(
                _artifact([detection, other_id]),
                _topology(),
                CorrelationPolicy(),
            )

    def test_reversed_detection_input_is_deterministic(self):
        detections = [
            _detection("gateway", 0),
            _detection("orders", 10_000),
            _detection("inventory", 20_000),
        ]
        first = correlate(_artifact(detections), _topology(), CorrelationPolicy())
        second = correlate(
            _artifact(list(reversed(detections))), _topology(), CorrelationPolicy()
        )
        self.assertEqual(first, second)
        self.assertEqual(first["snapshot_id"], second["snapshot_id"])

    def test_lifecycle_uses_observation_boundary(self):
        artifact = _artifact([_detection("gateway", 0, 10_000)], end=35_000)
        open_snapshot = correlate(
            artifact,
            _topology(),
            CorrelationPolicy(close_after_seconds=30),
            observation_end_ms=35_000,
        )
        self.assertEqual(open_snapshot["incidents"][0]["status"], "open")
        self.assertIsNone(open_snapshot["incidents"][0]["closed_at_ms"])

        closed_snapshot = correlate(
            artifact,
            _topology(),
            CorrelationPolicy(close_after_seconds=30),
            observation_end_ms=40_000,
        )
        self.assertEqual(closed_snapshot["incidents"][0]["status"], "closed")
        self.assertEqual(closed_snapshot["incidents"][0]["closed_at_ms"], 40_000)
        self.assertEqual(
            closed_snapshot["incidents"][0]["timeline"][-1]["event"],
            "incident_closed",
        )

    def test_ranking_explains_components_and_tie_breaks_by_name(self):
        topology = Topology({"alpha": ("beta",), "beta": ()})
        artifact = _artifact(
            [
                _detection("alpha", 0, score=2.0),
                _detection("beta", 0, score=2.0),
            ]
        )
        snapshot = correlate(artifact, topology, CorrelationPolicy())
        ranking = snapshot["incidents"][0]["ranking"]
        self.assertEqual([item["service"] for item in ranking], ["alpha", "beta"])
        self.assertEqual(set(ranking[0]["component_scores"]), {
            "onset", "magnitude", "persistence", "propagation"
        })
        self.assertAlmostEqual(sum(ranking[0]["weights"].values()), 1.0)
        self.assertIn("declared-topology association", ranking[0]["explanation"])
        self.assertTrue(
            any("not causal proof" in text for text in ranking[0]["uncertainty"])
        )
        self.assertNotIn("root cause", ranking[0]["explanation"].lower())

    def test_earlier_onset_ranks_first_when_other_components_tie(self):
        topology = Topology({"alpha": ("beta",), "beta": ()})
        artifact = _artifact(
            [
                _detection("alpha", 0, score=2.0),
                _detection("beta", 10_000, score=2.0),
            ]
        )
        snapshot = correlate(artifact, topology, CorrelationPolicy())
        self.assertEqual(snapshot["incidents"][0]["top_service"], "alpha")

    def test_incident_id_is_stable_when_a_later_detection_joins(self):
        first = correlate(
            _artifact([_detection("gateway", 0)]),
            _topology(),
            CorrelationPolicy(),
        )
        second = correlate(
            _artifact(
                [_detection("gateway", 0), _detection("orders", 10_000)]
            ),
            _topology(),
            CorrelationPolicy(),
        )
        self.assertEqual(
            first["incidents"][0]["incident_id"],
            second["incidents"][0]["incident_id"],
        )

    def test_snapshot_has_no_ground_truth_or_label_keys(self):
        artifact = _artifact([_detection("gateway", 0)])
        snapshot = correlate(artifact, _topology(), CorrelationPolicy())
        keys = set(_walk_keys(snapshot))
        for forbidden in (
            "run_id",
            "scenario_id",
            "scenario",
            "injected_service",
            "ground_truth",
            "expected_outcome",
            "label",
            "is_anomaly",
        ):
            self.assertNotIn(forbidden, keys)

    def test_snapshot_validation_detects_tampering(self):
        artifact = _artifact([_detection("gateway", 0)])
        snapshot = correlate(artifact, _topology(), CorrelationPolicy())
        validate_snapshot(snapshot)
        tampered = dict(snapshot)
        tampered["counts"] = dict(snapshot["counts"], incidents=99)
        with self.assertRaises(CorrelationError):
            validate_snapshot(tampered)

    def test_empty_detections_yield_an_empty_snapshot(self):
        snapshot = correlate(_artifact([]), _topology(), CorrelationPolicy())
        self.assertEqual(snapshot["counts"]["incidents"], 0)
        self.assertEqual(snapshot["incidents"], [])
        validate_snapshot(snapshot)

    def test_detection_outside_observation_is_rejected(self):
        artifact = _artifact([_detection("gateway", 300_000)], end=200_000)
        with self.assertRaises(CorrelationError):
            correlate(artifact, _topology(), CorrelationPolicy())

    def test_unsupported_detection_schema_is_rejected_before_normalization(self):
        artifact = _artifact([_detection("gateway", 0)])
        artifact["schema_version"] = "1.0.0"
        with self.assertRaises(CorrelationError):
            correlate(artifact, _topology(), CorrelationPolicy())

    def test_observation_end_before_artifact_end_is_rejected(self):
        artifact = _artifact([_detection("gateway", 0)], end=200_000)
        with self.assertRaises(CorrelationError):
            correlate(
                artifact,
                _topology(),
                CorrelationPolicy(),
                observation_end_ms=199_999,
            )
        snapshot = correlate(
            artifact,
            _topology(),
            CorrelationPolicy(),
            observation_end_ms=200_000,
        )
        self.assertEqual(snapshot["observation"]["end_ms"], 200_000)

    def test_topology_rejects_cycles_and_unknown_dependencies(self):
        with self.assertRaises(TopologyError):
            Topology({"a": ("b",), "b": ("a",)})
        with self.assertRaises(TopologyError):
            Topology({"a": ("missing",)})

    def test_unknown_service_is_not_related_and_does_not_crash(self):
        topology = _topology()
        self.assertEqual(topology.relation("payments", "gateway"), "none")
        artifact = _artifact(
            [_detection("gateway", 0), _detection("payments", 10_000)]
        )
        snapshot = correlate(artifact, topology, CorrelationPolicy())
        self.assertEqual(snapshot["counts"]["incidents"], 2)

    def test_load_topology_fixture(self):
        topology = load_topology("phase6/topology.json")
        self.assertEqual(topology.relation("gateway", "orders"), "downstream_of")
        self.assertEqual(topology.relation("inventory", "gateway"), "transitive")
        self.assertEqual(topology.distance("gateway", "inventory"), 2)


if __name__ == "__main__":
    unittest.main()
