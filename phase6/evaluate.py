"""Held-out evaluation for Phase 6 incidents and service ranking.

Ground truth is read from Phase 0 run manifests only here. It is not used by
correlation or ranking; this module reports top-k with explicit denominators
and separates missing coverage, missing incidents, run->incident ambiguity and
reverse (incident->run) ambiguity.
"""

from __future__ import annotations

from typing import Any

from phase5.labels import split_runs


def _overlap(first_start: int, first_end: int, second_start: int, second_end: int) -> bool:
    return min(first_end, second_end) - max(first_start, second_start) > 0


def _matching_incidents(
    incidents: list[dict[str, Any]], run: dict[str, Any]
) -> list[dict[str, Any]]:
    return [
        incident
        for incident in incidents
        if _overlap(
            incident["first_seen_ms"],
            incident["last_seen_ms"],
            run["start_ms"],
            run["end_ms"],
        )
    ]


def _scored_windows(snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    coverage = snapshot.get("scored_window_coverage")
    if not isinstance(coverage, dict):
        raise ValueError("snapshot is missing scored_window_coverage")
    windows = coverage.get("scored_windows")
    if not isinstance(windows, list):
        raise ValueError("scored_window_coverage.scored_windows must be a list")
    return windows


def _run_is_scored(
    run: dict[str, Any], scored_windows: list[dict[str, Any]]
) -> bool:
    return any(
        _overlap(
            run["start_ms"],
            run["end_ms"],
            window["window_start_ms"],
            window["window_end_ms"],
        )
        for window in scored_windows
    )


def _incident_run_map(
    incidents: list[dict[str, Any]], runs: list[dict[str, Any]]
) -> dict[str, list[str]]:
    mapping = {incident["incident_id"]: [] for incident in incidents}
    for incident in incidents:
        for run in runs:
            if _overlap(
                incident["first_seen_ms"],
                incident["last_seen_ms"],
                run["start_ms"],
                run["end_ms"],
            ):
                mapping[incident["incident_id"]].append(run["run_id"])
    for run_ids in mapping.values():
        run_ids.sort()
    return mapping


def _shared_with(
    run: dict[str, Any],
    matches: list[dict[str, Any]],
    incident_runs: dict[str, list[str]],
) -> list[str]:
    if len(matches) != 1:
        return []
    incident_id = matches[0]["incident_id"]
    return [run_id for run_id in incident_runs[incident_id] if run_id != run["run_id"]]


def _run_ref(run: dict[str, Any]) -> dict[str, Any]:
    return {
        "run_id": run["run_id"],
        "scenario_id": run["scenario_id"],
        "start_ms": run["start_ms"],
        "end_ms": run["end_ms"],
    }


def evaluate_snapshot(
    snapshot: dict[str, Any],
    runs: list[dict[str, Any]],
    baseline_train: int = 4,
    baseline_calibration: int = 2,
    k_values: tuple[int, ...] = (1, 3),
) -> dict[str, Any]:
    if not k_values or any(k < 1 for k in k_values):
        raise ValueError("k_values must contain positive integers")
    split = split_runs(runs, baseline_train, baseline_calibration)
    incidents = snapshot["incidents"]
    scored_windows = _scored_windows(snapshot)
    test_runs = split["test"]
    incident_runs = _incident_run_map(incidents, test_runs)
    scenarios = sorted({run["scenario_id"] for run in test_runs})
    results: dict[str, Any] = {}

    for scenario in scenarios:
        if scenario == "baseline":
            continue
        scenario_runs = [run for run in test_runs if run["scenario_id"] == scenario]
        covered: list[dict[str, Any]] = []
        missing_coverage: list[dict[str, Any]] = []
        missing_incident: list[dict[str, Any]] = []
        ambiguous_run_to_incidents: list[dict[str, Any]] = []
        reverse_ambiguous: list[dict[str, Any]] = []
        no_ground_truth: list[dict[str, Any]] = []
        hits = {k: 0 for k in k_values}
        for run in scenario_runs:
            if not _run_is_scored(run, scored_windows):
                missing_coverage.append(_run_ref(run))
                continue
            matches = _matching_incidents(incidents, run)
            if not matches:
                missing_incident.append(_run_ref(run))
                continue
            if len(matches) > 1:
                ambiguous_run_to_incidents.append(
                    {
                        **_run_ref(run),
                        "incident_ids": sorted(
                            incident["incident_id"] for incident in matches
                        ),
                    }
                )
                continue
            shared = _shared_with(run, matches, incident_runs)
            if shared:
                reverse_ambiguous.append(
                    {
                        **_run_ref(run),
                        "incident_id": matches[0]["incident_id"],
                        "shared_with_runs": shared,
                    }
                )
                continue
            injected = run.get("injected_service")
            if not injected:
                no_ground_truth.append(_run_ref(run))
                continue
            covered.append(run)
            ranking = matches[0].get("ranking", [])
            for k in k_values:
                top_services = [item["service"] for item in ranking[:k]]
                if injected in top_services:
                    hits[k] += 1
        denominator = len(covered)
        results[scenario] = {
            "positives": len(scenario_runs),
            "covered": denominator,
            "missing_coverage": len(missing_coverage),
            "missing_incident": len(missing_incident),
            "ambiguous_run_to_incidents": len(ambiguous_run_to_incidents),
            "reverse_ambiguous": len(reverse_ambiguous),
            "ground_truth_unavailable": len(no_ground_truth),
            "top_k": {
                str(k): {
                    "k": k,
                    "hits": hits[k],
                    "denominator": denominator,
                    "rate": (hits[k] / denominator) if denominator else None,
                }
                for k in k_values
            },
            "missing_coverage_runs": missing_coverage,
            "missing_incident_runs": missing_incident,
            "ambiguous_run_to_incidents_runs": ambiguous_run_to_incidents,
            "reverse_ambiguous_runs": reverse_ambiguous,
            "ground_truth_unavailable_runs": no_ground_truth,
        }

    baseline_runs = [run for run in test_runs if run["scenario_id"] == "baseline"]
    true_negative_runs: list[dict[str, Any]] = []
    false_incidence_runs: list[dict[str, Any]] = []
    multiple_incident_runs: list[dict[str, Any]] = []
    baseline_reverse_ambiguous: list[dict[str, Any]] = []
    baseline_missing_coverage: list[dict[str, Any]] = []
    for run in baseline_runs:
        if not _run_is_scored(run, scored_windows):
            baseline_missing_coverage.append(_run_ref(run))
            continue
        matches = _matching_incidents(incidents, run)
        if not matches:
            true_negative_runs.append(_run_ref(run))
            continue
        false_incidence_runs.append(
            {
                **_run_ref(run),
                "incident_ids": sorted(
                    incident["incident_id"] for incident in matches
                ),
            }
        )
        if len(matches) > 1:
            multiple_incident_runs.append(
                {
                    **_run_ref(run),
                    "incident_ids": sorted(
                        incident["incident_id"] for incident in matches
                    ),
                }
            )
        shared = _shared_with(run, matches, incident_runs)
        if shared:
            baseline_reverse_ambiguous.append(
                {
                    **_run_ref(run),
                    "incident_id": matches[0]["incident_id"],
                    "shared_with_runs": shared,
                }
            )

    baseline_covered = len(true_negative_runs) + len(false_incidence_runs)
    ranked_services = [
        service_rank
        for incident in incidents
        for service_rank in incident.get("ranking", [])
    ]
    services_without_evidence = [
        {
            "incident_id": incident["incident_id"],
            "service": service_rank["service"],
        }
        for incident in incidents
        for service_rank in incident.get("ranking", [])
        if not service_rank.get("evidence_refs")
    ]
    incidents_without_evidence = [
        incident["incident_id"]
        for incident in incidents
        if not incident.get("evidence_refs")
    ]
    sparse_incidents = [
        incident["incident_id"]
        for incident in incidents
        if any(
            detection.get("sparse")
            for service_rank in incident.get("ranking", [])
            for detection in service_rank.get("evidence_refs", [])
        )
    ]

    return {
        "schema_version": "1.1.0",
        "snapshot_id": snapshot.get("snapshot_id"),
        "split": {
            "train": [run["run_id"] for run in split["train"]],
            "calibration": [run["run_id"] for run in split["calibration"]],
            "test": [run["run_id"] for run in split["test"]],
        },
        "scenarios": results,
        "baseline": {
            "negatives": baseline_covered,
            "covered": baseline_covered,
            "true_negatives": len(true_negative_runs),
            "with_incident": len(false_incidence_runs),
            "false_incident_rate": (
                len(false_incidence_runs) / baseline_covered
                if baseline_covered
                else None
            ),
            "missing_coverage": len(baseline_missing_coverage),
            "multiple_incident_runs": multiple_incident_runs,
            "reverse_ambiguous_runs": baseline_reverse_ambiguous,
            "true_negative_runs": true_negative_runs,
            "false_incidence_runs": false_incidence_runs,
            "missing_coverage_runs": baseline_missing_coverage,
        },
        "evidence_coverage": {
            "incidents": len(incidents),
            "scored_windows": len(scored_windows),
            "test_runs_without_scored_windows": [
                run["run_id"]
                for run in test_runs
                if not _run_is_scored(run, scored_windows)
            ],
            "incidents_without_evidence_refs": incidents_without_evidence,
            "ranked_services": len(ranked_services),
            "ranked_services_without_evidence_refs": services_without_evidence,
            "incidents_with_sparse_detections": sparse_incidents,
            "note": (
                "Stored references are service/time scopes; live log, metric and "
                "trace evidence is queried separately and is not counted here."
            ),
        },
    }
