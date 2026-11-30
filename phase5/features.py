"""Versioned feature contract for Phase 5.

Features are derived only from decoded OTLP records (Phase 3 Iceberg raw).
Labels, run IDs, trace IDs and scenario IDs are deliberately not feature inputs.
"""

from __future__ import annotations

import json
import math
import re
from typing import Any, Iterable

FEATURE_VERSION = "5.0.0"
DEFAULT_WINDOW_SECONDS = 10

# Numeric model inputs only. Grouping/provenance fields are not model inputs.
FEATURE_COLUMNS = [
    "request_count",
    "request_rate_per_s",
    "error_count",
    "error_rate",
    "latency_p50_ms",
    "latency_p95_ms",
    "latency_p99_ms",
    "error_log_count",
    "error_template_count",
    "max_error_template_count",
    "failed_span_count",
    "retry_count",
    "timeout_count",
    "trace_count",
    "log_count",
    "metric_count",
]

ROW_METADATA_COLUMNS = [
    "feature_version",
    "window_start_ms",
    "window_end_ms",
    "service_name",
    "has_traces",
    "has_logs",
    "has_metrics",
    "sparse",
    "source",
]

# These must never appear in FEATURE_COLUMNS or be used as model inputs.
FORBIDDEN_FEATURE_KEYS = {
    "scenario_id",
    "scenario",
    "run_id",
    "trace_id",
    "traceId",
    "span_id",
    "spanId",
    "service_instance_id",
    "ground_truth",
    "injected_service",
    "expected_outcome",
    "is_anomaly",
    "label",
}

_HEX_ID = re.compile(r"\b[0-9a-f]{8,}\b", re.IGNORECASE)
_NUMBER = re.compile(r"\b\d+(?:\.\d+)?\b")
_SPACE = re.compile(r"\s+")


def normalize_template(text: str | None) -> str:
    """Normalize an error-log body into a bounded template."""
    if not text:
        return ""
    value = str(text).strip().lower()
    value = _HEX_ID.sub("{id}", value)
    value = _NUMBER.sub("{n}", value)
    value = _SPACE.sub(" ", value)
    return value[:200]


def percentile(values: Iterable[float], quantile: float) -> float | None:
    ordered = sorted(float(value) for value in values)
    if not ordered:
        return None
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * (quantile / 100.0)
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    weight = position - lower
    return ordered[lower] * (1 - weight) + ordered[upper] * weight


def _attributes(value: str | None) -> dict[str, Any]:
    if not value:
        return {}
    try:
        parsed = json.loads(value)
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _is_retry(name: str, attributes: dict[str, Any]) -> bool:
    attempt = attributes.get("attempt")
    if isinstance(attempt, (int, float)) and attempt > 1:
        return True
    return "retry" in (name or "").lower()


def _is_timeout(name: str, attributes: dict[str, Any]) -> bool:
    if "timeout" in (name or "").lower():
        return True
    for key in ("http.response.status_code", "status_code", "http.status_code"):
        if attributes.get(key) == 504:
            return True
    return "timeout" in json.dumps(attributes, sort_keys=True).lower()


def _new_row(service: str, window_start_ms: int, window_ms: int) -> dict[str, Any]:
    return {
        "feature_version": FEATURE_VERSION,
        "window_start_ms": window_start_ms,
        "window_end_ms": window_start_ms + window_ms,
        "service_name": service,
        "request_count": 0,
        "error_count": 0,
        "error_rate": None,
        "latency_p50_ms": None,
        "latency_p95_ms": None,
        "latency_p99_ms": None,
        "error_log_count": 0,
        "error_template_count": 0,
        "max_error_template_count": 0,
        "failed_span_count": 0,
        "retry_count": 0,
        "timeout_count": 0,
        "trace_count": 0,
        "log_count": 0,
        "metric_count": 0,
        "has_traces": False,
        "has_logs": False,
        "has_metrics": False,
        "sparse": False,
        "source": {
            "record_count": 0,
            "min_offset": None,
            "max_offset": None,
            "window_seconds": window_ms // 1000,
        },
        "_durations": [],
        "_templates": {},
    }


def build_feature_rows(
    records: Iterable[dict[str, Any]], window_seconds: int = DEFAULT_WINDOW_SECONDS
) -> list[dict[str, Any]]:
    """Aggregate decoded OTLP records into per-service/event-time-window rows."""
    window_ms = window_seconds * 1000
    rows: dict[tuple[str, int], dict[str, Any]] = {}
    for record in records:
        event_time_ns = int(record.get("event_time_ns") or 0)
        service = record.get("service_name") or record.get("service")
        signal = record.get("signal_type") or record.get("signal")
        if not service or event_time_ns <= 0 or signal not in {"log", "trace", "metric"}:
            continue
        event_ms = event_time_ns // 1_000_000
        window_start = event_ms - (event_ms % window_ms)
        key = (service, window_start)
        row = rows.get(key)
        if row is None:
            row = _new_row(service, window_start, window_ms)
            rows[key] = row
        source = row["source"]
        source["record_count"] += 1
        offset = record.get("offset")
        if isinstance(offset, int):
            source["min_offset"] = (
                offset if source["min_offset"] is None else min(source["min_offset"], offset)
            )
            source["max_offset"] = (
                offset if source["max_offset"] is None else max(source["max_offset"], offset)
            )
        name = record.get("name") or ""
        attributes = _attributes(record.get("attributes_json"))
        if signal == "log":
            row["log_count"] += 1
            row["has_logs"] = True
            if (record.get("severity") or "").upper() == "ERROR":
                row["error_log_count"] += 1
                template = normalize_template(name)
                row["_templates"][template] = row["_templates"].get(template, 0) + 1
        elif signal == "trace":
            row["trace_count"] += 1
            row["has_traces"] = True
            status = (record.get("status") or "").upper()
            if status == "ERROR":
                row["failed_span_count"] += 1
            if "server request" in name.lower():
                row["request_count"] += 1
                if status == "ERROR":
                    row["error_count"] += 1
                duration = record.get("duration_ms")
                if isinstance(duration, (int, float)):
                    row["_durations"].append(float(duration))
        else:
            row["metric_count"] += 1
            row["has_metrics"] = True
        if _is_retry(name, attributes):
            row["retry_count"] += 1
        if _is_timeout(name, attributes):
            row["timeout_count"] += 1

    result: list[dict[str, Any]] = []
    for row in rows.values():
        durations = row.pop("_durations")
        templates = row.pop("_templates")
        requests = row["request_count"]
        row["request_rate_per_s"] = (
            requests / window_seconds if window_seconds > 0 else None
        )
        row["error_rate"] = (row["error_count"] / requests) if requests else None
        row["latency_p50_ms"] = percentile(durations, 50)
        row["latency_p95_ms"] = percentile(durations, 95)
        row["latency_p99_ms"] = percentile(durations, 99)
        row["error_template_count"] = len(templates)
        row["max_error_template_count"] = max(templates.values()) if templates else 0
        row["sparse"] = requests == 0 or not row["has_traces"]
        result.append(row)
    result.sort(key=lambda item: (item["window_start_ms"], item["service_name"]))
    return result


def validate_feature_row(row: dict[str, Any]) -> list[str]:
    """Return contract violations for one feature row."""
    errors: list[str] = []
    for key in ROW_METADATA_COLUMNS:
        if key not in row:
            errors.append(f"missing metadata field: {key}")
    for key in FEATURE_COLUMNS:
        if key not in row:
            errors.append(f"missing feature: {key}")
            continue
        value = row[key]
        if value is not None and not isinstance(value, (int, float)):
            errors.append(f"non-numeric feature: {key}")
        if isinstance(value, float) and not math.isfinite(value):
            errors.append(f"non-finite feature: {key}")
    for key in row:
        if key in FORBIDDEN_FEATURE_KEYS:
            errors.append(f"forbidden key in row: {key}")
    return errors


def feature_vector(row: dict[str, Any]) -> list[float | None]:
    return [row.get(column) for column in FEATURE_COLUMNS]


def load_feature_rows(path: str) -> list[dict[str, Any]]:
    rows = []
    with open(path, "r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, 1):
            if not line.strip():
                continue
            row = json.loads(line)
            errors = validate_feature_row(row)
            if errors:
                raise ValueError(f"{path}:{line_number}: {errors}")
            rows.append(row)
    return rows
