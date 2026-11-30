"""Phase 5 label manifests and independent-run splitting.

Phase 0 run manifests are used only for evaluation labels. They are never read
by the feature extractor or included in model inputs.
"""

from __future__ import annotations

import glob
import json
import os
from datetime import datetime
from typing import Any


def _ms(value: str) -> int:
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)


def load_runs(labels_dir: str) -> list[dict[str, Any]]:
    runs = []
    seen: set[str] = set()
    pattern = os.path.join(labels_dir, "*.run.json")
    for path in sorted(glob.glob(pattern)):
        with open(path, "r", encoding="utf-8") as handle:
            manifest = json.load(handle)
        ground_truth = manifest.get("ground_truth") or {}
        run_id = manifest.get("run_id")
        scenario = manifest.get("scenario_id")
        start = ground_truth.get("scenario_start_utc")
        end = ground_truth.get("scenario_end_utc")
        if not run_id or not scenario or not start or not end:
            raise ValueError(f"{path}: manifest is missing run_id/scenario_id/start/end")
        if run_id in seen:
            raise ValueError(f"{path}: duplicate manifest run_id {run_id}")
        try:
            start_ms = _ms(start)
            end_ms = _ms(end)
        except ValueError as exc:
            raise ValueError(f"{path}: invalid scenario interval") from exc
        if end_ms <= start_ms:
            raise ValueError(f"{path}: scenario_end must be after scenario_start")
        seen.add(run_id)
        runs.append(
            {
                "run_id": run_id,
                "scenario_id": scenario,
                "start_ms": start_ms,
                "end_ms": end_ms,
                "injected_service": ground_truth.get("injected_service"),
                "expected_outcome": ground_truth.get("expected_outcome"),
                "manifest_path": path,
            }
        )
    if not runs:
        raise ValueError(f"no run manifests found in {labels_dir}")
    runs.sort(key=lambda item: (item["start_ms"], item["run_id"]))
    return runs


def assign_features_to_runs(
    feature_rows: list[dict[str, Any]], runs: list[dict[str, Any]]
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
    """Assign each window to exactly one overlapping run.

    A window that overlaps multiple runs is ambiguous and is excluded from
    scoring. A window that overlaps no run is unmatched and also excluded.
    """
    rows_by_run: dict[str, list[dict[str, Any]]] = {run["run_id"]: [] for run in runs}
    unmatched = 0
    ambiguous = 0
    ambiguous_windows = []
    for row in feature_rows:
        start = row["window_start_ms"]
        end = row["window_end_ms"]
        overlaps = [
            run
            for run in runs
            if min(end, run["end_ms"]) - max(start, run["start_ms"]) > 0
        ]
        if not overlaps:
            unmatched += 1
            continue
        if len(overlaps) > 1:
            ambiguous += 1
            if len(ambiguous_windows) < 20:
                ambiguous_windows.append(
                    {
                        "window_start_ms": start,
                        "window_end_ms": end,
                        "service_name": row.get("service_name"),
                        "run_ids": [run["run_id"] for run in overlaps],
                    }
                )
            continue
        rows_by_run[overlaps[0]["run_id"]].append(row)
    for rows in rows_by_run.values():
        rows.sort(key=lambda item: (item["window_start_ms"], item["service_name"]))
    diagnostics = {
        "unmatched_feature_rows": unmatched,
        "ambiguous_feature_rows": ambiguous,
        "ambiguous_windows": ambiguous_windows,
        "runs_without_features": sorted(
            run_id for run_id, rows in rows_by_run.items() if not rows
        ),
    }
    return rows_by_run, diagnostics


def split_runs(
    runs: list[dict[str, Any]],
    baseline_train: int,
    baseline_calibration: int,
) -> dict[str, list[dict[str, Any]]]:
    baseline = [run for run in runs if run["scenario_id"] == "baseline"]
    anomaly = [run for run in runs if run["scenario_id"] != "baseline"]
    if len(baseline) < baseline_train + baseline_calibration + 1:
        raise ValueError(
            "need at least baseline_train + baseline_calibration + 1 baseline runs; "
            f"have {len(baseline)}"
        )
    train = baseline[:baseline_train]
    calibration = baseline[baseline_train : baseline_train + baseline_calibration]
    baseline_test = baseline[baseline_train + baseline_calibration :]
    test = baseline_test + anomaly
    test.sort(key=lambda item: (item["start_ms"], item["run_id"]))
    return {
        "train": train,
        "calibration": calibration,
        "test": test,
        "baseline_test": baseline_test,
        "anomaly_test": anomaly,
    }
