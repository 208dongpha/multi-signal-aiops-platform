"""Baseline and Isolation Forest evaluation for Phase 5.

The same held-out runs are used for both models. Labels are used only for
evaluation, never as model inputs.
"""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any, Callable

import numpy as np
from sklearn.ensemble import IsolationForest

from phase5.features import FEATURE_COLUMNS, FEATURE_VERSION, percentile

BASELINE_SCENARIO = "baseline"


def _numeric_values(rows: list[dict[str, Any]], column: str) -> list[float]:
    values = []
    for row in rows:
        value = row.get(column)
        if isinstance(value, (int, float)) and math.isfinite(float(value)):
            values.append(float(value))
    return values


def _fill_values(train_rows: list[dict[str, Any]]) -> dict[str, float]:
    medians = {}
    for column in FEATURE_COLUMNS:
        values = _numeric_values(train_rows, column)
        medians[column] = float(np.median(values)) if values else 0.0
    return medians


def _matrix(rows: list[dict[str, Any]], medians: dict[str, float]) -> np.ndarray:
    return np.asarray(
        [
            [
                float(row[column])
                if isinstance(row.get(column), (int, float))
                and math.isfinite(float(row[column]))
                else medians[column]
                for column in FEATURE_COLUMNS
            ]
            for row in rows
        ],
        dtype=float,
    )


def fit_baseline_rule(calibration_rows: list[dict[str, Any]]) -> dict[str, Any]:
    error_values = _numeric_values(calibration_rows, "error_rate")
    latency_values = _numeric_values(calibration_rows, "latency_p95_ms")
    error_threshold = max(0.05, percentile(error_values, 99) or 0.0)
    latency_threshold = max(50.0, (percentile(latency_values, 99) or 0.0) * 1.5)
    return {
        "error_rate_threshold": error_threshold,
        "latency_p95_threshold_ms": latency_threshold,
        "failed_span_threshold": 0,
        "retry_threshold": 0,
        "timeout_threshold": 0,
        "description": (
            "error_rate > calibration p99 (floor 0.05) OR "
            "latency_p95 > 1.5x calibration p99 (floor 50ms) OR "
            "failed spans/retries/timeouts > 0"
        ),
    }


def baseline_rule_alert(row: dict[str, Any], thresholds: dict[str, Any]) -> bool:
    error_rate = row.get("error_rate")
    latency = row.get("latency_p95_ms")
    if isinstance(error_rate, (int, float)) and error_rate > thresholds["error_rate_threshold"]:
        return True
    if isinstance(latency, (int, float)) and latency > thresholds["latency_p95_threshold_ms"]:
        return True
    for key in ("failed_span_count", "retry_count", "timeout_count"):
        value = row.get(key)
        if isinstance(value, (int, float)) and value > thresholds[f"{key.replace('_count', '')}_threshold"]:
            return True
    return False


def fit_isolation_forest(
    train_rows: list[dict[str, Any]],
    calibration_rows: list[dict[str, Any]],
    seed: int,
    calibration_quantile: float,
) -> tuple[IsolationForest, dict[str, float], float, dict[str, Any]]:
    if len(train_rows) < 2:
        raise ValueError("Isolation Forest needs at least two baseline training rows")
    if not 0 < calibration_quantile < 1:
        raise ValueError("calibration_quantile must be between 0 and 1")
    medians = _fill_values(train_rows)
    model = IsolationForest(
        n_estimators=200,
        random_state=seed,
        contamination="auto",
        n_jobs=1,
    )
    model.fit(_matrix(train_rows, medians))
    calibration_scores = model.decision_function(_matrix(calibration_rows, medians))
    threshold = float(np.quantile(calibration_scores, calibration_quantile))
    params = {
        "n_estimators": 200,
        "random_state": seed,
        "contamination": "auto",
        "calibration_quantile": calibration_quantile,
        "threshold": threshold,
        "score": "decision_function; alert when score < threshold",
        "interpretation": (
            "calibration_quantile is a per-window score quantile on baseline "
            "calibration rows; it is not a guaranteed run-level FPR"
        ),
    }
    return model, medians, threshold, params


def _predict_row(
    row: dict[str, Any],
    model: IsolationForest,
    medians: dict[str, float],
    threshold: float,
) -> bool:
    score = float(model.decision_function(_matrix([row], medians))[0])
    return score < threshold


def _run_alerts(
    runs: list[dict[str, Any]],
    rows_by_run: dict[str, list[dict[str, Any]]],
    predict: Callable[[dict[str, Any]], bool],
) -> dict[str, dict[str, Any]]:
    results = {}
    for run in runs:
        rows = rows_by_run.get(run["run_id"], [])
        alerts = [row for row in rows if predict(row)]
        alert_times = [row["window_end_ms"] for row in alerts]
        results[run["run_id"]] = {
            "run_id": run["run_id"],
            "scenario_id": run["scenario_id"],
            "run_start_ms": run["start_ms"],
            "run_end_ms": run["end_ms"],
            "rows": len(rows),
            "alerted": bool(alerts),
            "alert_count": len(alerts),
            "alerted_services": sorted({row["service_name"] for row in alerts}),
            "event_time_delay_s": (
                max(0.0, (min(alert_times) - run["start_ms"]) / 1000.0)
                if alert_times
                else None
            ),
        }
    return results


def _run_summary(run: dict[str, Any]) -> dict[str, Any]:
    return {
        "run_id": run["run_id"],
        "scenario_id": run["scenario_id"],
        "start_ms": run["start_ms"],
    }


def _scenario_metrics(
    scenario: str,
    test_runs: list[dict[str, Any]],
    baseline_runs: list[dict[str, Any]],
    predictions: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    baseline_ids = {run["run_id"] for run in baseline_runs}
    scenario_runs = [
        run for run in test_runs
        if run["scenario_id"] == scenario and run["run_id"] not in baseline_ids
    ]
    if scenario == BASELINE_SCENARIO:
        positives_raw = []
    else:
        positives_raw = scenario_runs
    covered_positives = [
        run for run in positives_raw if predictions[run["run_id"]]["rows"] > 0
    ]
    unavailable = [
        _run_summary(run)
        for run in positives_raw
        if predictions[run["run_id"]]["rows"] == 0
    ]
    covered_negatives = [
        run for run in baseline_runs if predictions[run["run_id"]]["rows"] > 0
    ]
    excluded_negatives = [
        _run_summary(run)
        for run in baseline_runs
        if predictions[run["run_id"]]["rows"] == 0
    ]

    true_positive = sum(
        1 for run in covered_positives if predictions[run["run_id"]]["alerted"]
    )
    false_negative = len(covered_positives) - true_positive
    false_positive = sum(
        1 for run in covered_negatives if predictions[run["run_id"]]["alerted"]
    )
    true_negative = len(covered_negatives) - false_positive

    if scenario == BASELINE_SCENARIO or not covered_positives:
        precision = None
        recall = None
        f1 = None
    else:
        precision = (
            true_positive / (true_positive + false_positive)
            if true_positive + false_positive
            else None
        )
        recall = true_positive / len(covered_positives)
        f1_denominator = 2 * true_positive + false_positive + false_negative
        f1 = (
            2 * true_positive / f1_denominator
            if f1_denominator
            else None
        )
    fpr = (
        false_positive / len(covered_negatives)
        if covered_negatives
        else None
    )
    delays = [
        predictions[run["run_id"]]["event_time_delay_s"]
        for run in covered_positives
        if predictions[run["run_id"]]["alerted"]
        and predictions[run["run_id"]]["event_time_delay_s"] is not None
    ]
    misses = [
        _run_summary(run)
        for run in covered_positives
        if not predictions[run["run_id"]]["alerted"]
    ]
    return {
        "scenario": scenario,
        "positives": len(covered_positives),
        "negatives": len(covered_negatives),
        "tp": true_positive,
        "fp": false_positive,
        "fn": false_negative,
        "tn": true_negative,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "fpr": fpr,
        "event_time_delay_s": {
            "values": delays,
            "median": float(np.median(delays)) if delays else None,
            "definition": "first alert window_end minus scenario start; offline event-time proxy, not real alert latency",
        },
        "misses": misses,
        "unavailable_anomaly_runs": unavailable,
        "excluded_baseline_runs": excluded_negatives,
        "denominators": {
            "precision": true_positive + false_positive,
            "recall": len(covered_positives),
            "f1": 2 * true_positive + false_positive + false_negative,
            "fpr": len(covered_negatives),
        },
    }


def _fingerprint(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def evaluate(
    feature_rows: list[dict[str, Any]],
    runs: list[dict[str, Any]],
    split: dict[str, list[dict[str, Any]]],
    seed: int = 42,
    calibration_quantile: float = 0.05,
) -> dict[str, Any]:
    from phase5.labels import assign_features_to_runs

    rows_by_run, diagnostics = assign_features_to_runs(feature_rows, runs)
    # Preserve split order for deterministic, seeded model fitting.
    train_rows = [
        row for run in split["train"] for row in rows_by_run.get(run["run_id"], [])
    ]
    calibration_rows = [
        row
        for run in split["calibration"]
        for row in rows_by_run.get(run["run_id"], [])
    ]
    test_rows = [
        row for run in split["test"] for row in rows_by_run.get(run["run_id"], [])
    ]
    if not train_rows:
        raise ValueError("no feature rows assigned to baseline training runs")
    if not calibration_rows:
        raise ValueError("no feature rows assigned to baseline calibration runs")
    if not test_rows:
        raise ValueError("no feature rows assigned to held-out test runs")

    thresholds = fit_baseline_rule(calibration_rows)
    rule_predictions = _run_alerts(
        split["test"], rows_by_run, lambda row: baseline_rule_alert(row, thresholds)
    )
    model, medians, model_threshold, model_params = fit_isolation_forest(
        train_rows, calibration_rows, seed, calibration_quantile
    )
    if_predictions = _run_alerts(
        split["test"],
        rows_by_run,
        lambda row: _predict_row(row, model, medians, model_threshold),
    )

    scenarios = sorted({run["scenario_id"] for run in split["test"]})
    baseline_test = split["baseline_test"]
    models = {}
    for name, predictions, params in (
        ("baseline_rule", rule_predictions, thresholds),
        ("isolation_forest", if_predictions, model_params),
    ):
        models[name] = {
            "params": params,
            "scenarios": {
                scenario: _scenario_metrics(
                    scenario, split["test"], baseline_test, predictions
                )
                for scenario in scenarios
            },
            "run_predictions": predictions,
        }

    missing_latency = sum(1 for row in feature_rows if row.get("latency_p95_ms") is None)
    sparse = sum(1 for row in feature_rows if row.get("sparse"))
    return {
        "feature_version": FEATURE_VERSION,
        "seed": seed,
        "calibration_quantile": calibration_quantile,
        "split": {
            "train": [run["run_id"] for run in split["train"]],
            "calibration": [run["run_id"] for run in split["calibration"]],
            "test": [run["run_id"] for run in split["test"]],
        },
        "split_fingerprint": _fingerprint(
            {
                key: [run["run_id"] for run in split[key]]
                for key in ("train", "calibration", "test")
            }
        ),
        "counts": {
            "feature_rows": len(feature_rows),
            "train_rows": len(train_rows),
            "calibration_rows": len(calibration_rows),
            "test_rows": len(test_rows),
            "test_runs": len(split["test"]),
            "missing_latency_rows": missing_latency,
            "sparse_rows": sparse,
        },
        "coverage": {
            "test_runs_without_rows": [
                run["run_id"]
                for run in split["test"]
                if not rows_by_run.get(run["run_id"])
            ],
            "baseline_train_runs_without_rows": [
                run["run_id"]
                for run in split["train"]
                if not rows_by_run.get(run["run_id"])
            ],
            "baseline_calibration_runs_without_rows": [
                run["run_id"]
                for run in split["calibration"]
                if not rows_by_run.get(run["run_id"])
            ],
        },
        "diagnostics": diagnostics,
        "models": models,
    }
