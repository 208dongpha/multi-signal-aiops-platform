"""Read-only evidence lookup for Phase 6 incidents.

Stored references are service/time scopes. Live lookup reuses the Phase 4
OpenSearch, Prometheus and Tempo query semantics; it never accepts an upstream
URL or credential from an API caller.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

from phase4.evidence import (
    DEFAULTS,
    log_evidence,
    metric_evidence,
    normalize_trace_id,
    trace_evidence,
)

SERVICE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
MAX_LIVE_WINDOW_MS = 10 * 60 * 1000
MAX_STORED_REFS = 20
MAX_TRACE_IDS = 3


class EvidenceError(ValueError):
    """Raised for invalid evidence requests."""


class EvidenceNotFound(EvidenceError):
    """Raised when an incident/service has no matching stored reference."""


class EvidenceUnavailable(EvidenceError):
    """Raised when live evidence is requested without a usable configuration."""


@dataclass(frozen=True)
class EvidenceConfig:
    prometheus: str = DEFAULTS["prometheus"]
    opensearch: str = DEFAULTS["opensearch"]
    tempo: str = DEFAULTS["tempo"]
    index: str = DEFAULTS["index"]
    max_window_ms: int = MAX_LIVE_WINDOW_MS
    max_trace_ids: int = MAX_TRACE_IDS

    def __post_init__(self) -> None:
        for name, value in (
            ("prometheus", self.prometheus),
            ("opensearch", self.opensearch),
            ("tempo", self.tempo),
        ):
            _validate_upstream_url(name, value)
        if not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,63}", self.index):
            raise EvidenceError("index must be a simple bounded index name")
        if self.max_window_ms <= 0 or self.max_window_ms > MAX_LIVE_WINDOW_MS:
            raise EvidenceError(
                f"max_window_ms must be between 1 and {MAX_LIVE_WINDOW_MS}"
            )
        if self.max_trace_ids < 0 or self.max_trace_ids > MAX_TRACE_IDS:
            raise EvidenceError(f"max_trace_ids must be between 0 and {MAX_TRACE_IDS}")


def _validate_upstream_url(name: str, value: str) -> None:
    parsed = urlparse(value)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise EvidenceError(f"{name} must be an http(s) URL with a host")
    if parsed.username or parsed.password:
        raise EvidenceError(f"{name} must not contain credentials")
    if parsed.query or parsed.fragment:
        raise EvidenceError(f"{name} must not contain a query or fragment")


def validate_service(service: Any) -> str:
    if not isinstance(service, str) or not SERVICE_PATTERN.fullmatch(service):
        raise EvidenceError("service must match ^[a-z0-9][a-z0-9._-]{0,63}$")
    return service


def validate_window(start_ms: Any, end_ms: Any, max_window_ms: int) -> tuple[int, int]:
    if (
        not isinstance(start_ms, int)
        or not isinstance(end_ms, int)
        or end_ms <= start_ms
    ):
        raise EvidenceError("window_start_ms/window_end_ms must be ordered integers")
    if end_ms - start_ms > max_window_ms:
        raise EvidenceError(
            f"evidence window must be at most {max_window_ms} ms"
        )
    return start_ms, end_ms


def _error_text(exc: Exception) -> str:
    return f"{type(exc).__name__}: {str(exc)[:200]}"


def collect_live_evidence(
    reference: dict[str, Any], config: EvidenceConfig
) -> dict[str, Any]:
    """Query actual Phase 4 backends for one stored service/time reference."""
    service = validate_service(reference.get("service"))
    start_ms, end_ms = validate_window(
        reference.get("window_start_ms"),
        reference.get("window_end_ms"),
        config.max_window_ms,
    )
    errors: list[str] = []

    logs_available = True
    try:
        logs = log_evidence(
            config.opensearch,
            config.index,
            service,
            "",
            None,
            start_ms,
            end_ms,
        )
    except Exception as exc:  # noqa: BLE001 - availability is reported, not hidden
        logs_available = False
        logs = {"total": 0, "samples": []}
        errors.append(f"logs: {_error_text(exc)}")

    metrics_available = True
    try:
        metrics = metric_evidence(
            config.prometheus, service, "", start_ms, end_ms
        )
    except Exception as exc:  # noqa: BLE001 - availability is reported, not hidden
        metrics_available = False
        metrics = {}
        errors.append(f"metrics: {_error_text(exc)}")

    trace_ids = sorted(
        {
            normalize_trace_id(sample.get("traceId"))
            for sample in logs.get("samples", [])
            if sample.get("traceId")
        }
    )
    trace_ids = [value for value in trace_ids if value][: config.max_trace_ids]
    traces: list[dict[str, Any]] = []
    for trace_id in trace_ids:
        try:
            trace = trace_evidence(config.tempo, trace_id)
            traces.append(
                {
                    "trace_id": trace_id,
                    "available": True,
                    "trace_id_matches": trace.get("trace_id_matches", False),
                    "span_count": trace.get("span_count", 0),
                    "services": trace.get("services", []),
                    "error_spans": trace.get("error_spans", 0),
                    "span_names": trace.get("span_names", []),
                    "start_times_ms": trace.get("start_times_ms", []),
                }
            )
        except Exception as exc:  # noqa: BLE001 - availability is reported, not hidden
            traces.append(
                {
                    "trace_id": trace_id,
                    "available": False,
                    "error": _error_text(exc),
                }
            )
            errors.append(f"traces[{trace_id}]: {_error_text(exc)}")

    traces_available = any(item.get("available") for item in traces)
    available = logs_available or metrics_available or traces_available
    degraded = not (logs_available and metrics_available)
    return {
        "service": service,
        "window": {
            "start_ms": start_ms,
            "end_ms": end_ms,
        },
        "available": available,
        "degraded": degraded,
        "sources": {
            "logs": {
                "available": logs_available,
                "total": logs.get("total", 0),
                "samples": logs.get("samples", []),
            },
            "metrics": {
                "available": metrics_available,
                "aggregate": True,
                "requests_total": metrics.get("requests_total"),
                "errors_total": metrics.get("errors_total"),
                "metrics_current": metrics.get("metrics_current"),
                "selector": metrics.get("selector"),
            },
            "traces": traces,
        },
        "request_evidence": {
            "trace_ids": trace_ids,
            "log_sample_count": len(logs.get("samples", [])),
            "note": (
                "Trace IDs come from actual OpenSearch log hits for this "
                "service/time scope; trace detail comes from Tempo."
            ),
        },
        "aggregate_evidence": {
            "metrics": {
                "requests_total": metrics.get("requests_total"),
                "errors_total": metrics.get("errors_total"),
                "note": (
                    "Prometheus values are aggregate serving counters, not "
                    "per-request attribution or a window-exact count."
                ),
            }
        },
        "errors": errors,
    }


def collect_stored_evidence(
    incident: dict[str, Any], service: str | None = None, limit: int = MAX_STORED_REFS
) -> dict[str, Any]:
    if not isinstance(limit, int) or limit < 1 or limit > MAX_STORED_REFS:
        raise EvidenceError(f"limit must be between 1 and {MAX_STORED_REFS}")
    if service is not None:
        validate_service(service)
        if service not in incident.get("services", []):
            raise EvidenceNotFound(f"service {service} is not part of this incident")
    refs = [
        ref
        for ref in incident.get("evidence_refs", [])
        if service is None or ref.get("service") == service
    ]
    refs.sort(
        key=lambda item: (
            item["window_start_ms"],
            item["service"],
            item["detection_id"],
        )
    )
    selected = refs[:limit]
    return {
        "incident_id": incident["incident_id"],
        "service": service,
        "stored": selected,
        "count": len(selected),
        "total": len(refs),
        "note": (
            "Stored references are service/time scopes with detector provenance; "
            "they contain no upstream URL or credential."
        ),
    }


def collect_incident_evidence(
    incident: dict[str, Any],
    config: EvidenceConfig | None,
    service: str | None = None,
    limit: int = MAX_STORED_REFS,
    live: bool = False,
) -> dict[str, Any]:
    stored = collect_stored_evidence(incident, service=service, limit=limit)
    if not live:
        return {**stored, "live": None}
    if config is None:
        raise EvidenceUnavailable("live evidence is not configured")
    results = [
        collect_live_evidence(reference, config) for reference in stored["stored"]
    ]
    available = any(result["available"] for result in results)
    degraded = any(result["degraded"] or not result["available"] for result in results)
    return {
        **stored,
        "live": {
            "available": available,
            "degraded": degraded,
            "results": results,
            "note": (
                "Live evidence is read-only and scoped to the stored service/time "
                "references; upstream failures are reported per source."
            ),
        },
    }
