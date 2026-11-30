"""Deterministic Phase 6 incident correlation and explainable service ranking.

Input is a Phase 5 per-window detection artifact. Ground-truth labels, run IDs,
scenario IDs, injected services and trace IDs are never used for grouping or
ranking. Declared topology is the only service-relationship input.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from phase6.topology import Topology

INCIDENT_SCHEMA_VERSION = "6.0.0"
DETECTION_ARTIFACT_SCHEMA_VERSION = "1.1.0"
DEFAULT_PROXIMITY_SECONDS = 30
DEFAULT_CLOSE_AFTER_SECONDS = 30
DEFAULT_MAX_INCIDENT_SPAN_SECONDS = 120
DEFAULT_MAX_TOPOLOGY_HOPS = 2

# These keys would leak evaluation ground truth or grouping shortcuts.
FORBIDDEN_KEYS = {
    "run_id",
    "scenario_id",
    "scenario",
    "injected_service",
    "ground_truth",
    "expected_outcome",
    "label",
    "is_anomaly",
    "fault_type",
}

RANKING_WEIGHTS = {
    "onset": 0.30,
    "magnitude": 0.35,
    "persistence": 0.15,
    "propagation": 0.20,
}


class CorrelationError(ValueError):
    """Raised for invalid detection artifacts or correlation policy."""


@dataclass(frozen=True)
class CorrelationPolicy:
    proximity_seconds: int = DEFAULT_PROXIMITY_SECONDS
    close_after_seconds: int = DEFAULT_CLOSE_AFTER_SECONDS
    max_incident_span_seconds: int = DEFAULT_MAX_INCIDENT_SPAN_SECONDS
    max_topology_hops: int = DEFAULT_MAX_TOPOLOGY_HOPS

    def __post_init__(self) -> None:
        if self.proximity_seconds < 0:
            raise CorrelationError("proximity_seconds must be non-negative")
        if self.close_after_seconds < 0:
            raise CorrelationError("close_after_seconds must be non-negative")
        if self.max_incident_span_seconds <= 0:
            raise CorrelationError("max_incident_span_seconds must be positive")
        if self.max_topology_hops < 1:
            raise CorrelationError("max_topology_hops must be at least 1")

    def as_dict(self) -> dict[str, int]:
        return {
            "proximity_seconds": self.proximity_seconds,
            "close_after_seconds": self.close_after_seconds,
            "max_incident_span_seconds": self.max_incident_span_seconds,
            "max_topology_hops": self.max_topology_hops,
        }


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _sha256(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _ms_iso(value: int) -> str:
    return (
        datetime.fromtimestamp(value / 1000, tz=timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def _service_name_ok(value: Any) -> bool:
    if not isinstance(value, str) or not value or len(value) > 64:
        return False
    allowed = set("abcdefghijklmnopqrstuvwxyz0123456789._-")
    return value[0].isalnum() and all(char in allowed for char in value)


def _assert_no_forbidden(value: Any, path: str = "$") -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            if key in FORBIDDEN_KEYS:
                raise CorrelationError(f"forbidden ground-truth key at {path}.{key}")
            _assert_no_forbidden(child, f"{path}.{key}")
    elif isinstance(value, list):
        for index, child in enumerate(value):
            _assert_no_forbidden(child, f"{path}[{index}]")


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))


def _validate_scored_windows(
    items: Any,
    start_ms: int,
    end_ms: int,
    prefix: str = "coverage.scored_windows",
) -> list[dict[str, Any]]:
    if not isinstance(items, list):
        raise CorrelationError(f"{prefix} must be a list")
    normalized: list[dict[str, Any]] = []
    seen: set[tuple[str, int, int]] = set()
    for index, item in enumerate(items):
        item_prefix = f"{prefix}[{index}]"
        if not isinstance(item, dict):
            raise CorrelationError(f"{item_prefix} must be an object")
        service = item.get("service_name")
        if not _service_name_ok(service):
            raise CorrelationError(f"{item_prefix}.service_name is invalid")
        window_start = item.get("window_start_ms")
        window_end = item.get("window_end_ms")
        if (
            not isinstance(window_start, int)
            or not isinstance(window_end, int)
            or window_end <= window_start
        ):
            raise CorrelationError(f"{item_prefix} has an invalid window")
        if window_start < start_ms or window_end > end_ms:
            raise CorrelationError(f"{item_prefix} lies outside the observation boundary")
        key = (service, window_start, window_end)
        if key in seen:
            continue
        seen.add(key)
        normalized.append(
            {
                "service_name": service,
                "window_start_ms": window_start,
                "window_end_ms": window_end,
            }
        )
    normalized.sort(
        key=lambda item: (
            item["window_start_ms"],
            item["service_name"],
            item["window_end_ms"],
        )
    )
    return normalized


def validate_detection_artifact(payload: dict[str, Any]) -> dict[str, Any]:
    """Validate and normalize a Phase 5 detection artifact."""
    if not isinstance(payload, dict):
        raise CorrelationError("detection artifact must be a JSON object")
    if payload.get("schema_version") != DETECTION_ARTIFACT_SCHEMA_VERSION:
        raise CorrelationError(
            "unsupported detection artifact schema_version "
            f"{payload.get('schema_version')!r}; expected "
            f"{DETECTION_ARTIFACT_SCHEMA_VERSION!r}"
        )
    _assert_no_forbidden(payload)
    for key in (
        "schema_version",
        "feature_version",
        "detector",
        "observation",
        "coverage",
        "detections",
    ):
        if key not in payload:
            raise CorrelationError(f"detection artifact is missing {key}")
    observation = payload["observation"]
    if not isinstance(observation, dict):
        raise CorrelationError("observation must be an object")
    start_ms = observation.get("start_ms")
    end_ms = observation.get("end_ms")
    if not isinstance(start_ms, int) or not isinstance(end_ms, int) or end_ms <= start_ms:
        raise CorrelationError("observation must contain ordered integer start_ms/end_ms")
    coverage = payload["coverage"]
    if not isinstance(coverage, dict):
        raise CorrelationError("coverage must be an object")
    scored_windows = _validate_scored_windows(
        coverage.get("scored_windows"), start_ms, end_ms
    )
    detector = payload["detector"]
    if not isinstance(detector, dict) or not isinstance(detector.get("params"), dict):
        raise CorrelationError("detector.params must be an object")
    detections = payload["detections"]
    if not isinstance(detections, list):
        raise CorrelationError("detections must be a list")

    normalized: list[dict[str, Any]] = []
    by_id: dict[str, str] = {}
    by_window: dict[tuple[str, int, int], str] = {}
    duplicate_count = 0
    for index, detection in enumerate(detections):
        prefix = f"detections[{index}]"
        if not isinstance(detection, dict):
            raise CorrelationError(f"{prefix} must be an object")
        _assert_no_forbidden(detection, prefix)
        detection_id = detection.get("detection_id")
        if (
            not isinstance(detection_id, str)
            or len(detection_id) != 16
            or any(char not in "0123456789abcdef" for char in detection_id)
        ):
            raise CorrelationError(f"{prefix}.detection_id must be 16 lowercase hex chars")
        service = detection.get("service_name")
        if not _service_name_ok(service):
            raise CorrelationError(f"{prefix}.service_name is invalid")
        window_start = detection.get("window_start_ms")
        window_end = detection.get("window_end_ms")
        if (
            not isinstance(window_start, int)
            or not isinstance(window_end, int)
            or window_end <= window_start
        ):
            raise CorrelationError(f"{prefix} has an invalid window")
        if window_start < start_ms or window_end > end_ms:
            raise CorrelationError(f"{prefix} lies outside the observation boundary")
        score = detection.get("score")
        if not _is_number(score) or float(score) < 0:
            raise CorrelationError(f"{prefix}.score must be a finite non-negative number")
        reasons = detection.get("reasons")
        if not isinstance(reasons, list) or not reasons:
            raise CorrelationError(f"{prefix}.reasons must be a non-empty list")
        clean_reasons = []
        for reason_index, reason in enumerate(reasons):
            reason_prefix = f"{prefix}.reasons[{reason_index}]"
            if not isinstance(reason, dict):
                raise CorrelationError(f"{reason_prefix} must be an object")
            for key in ("metric", "observed", "threshold", "operator"):
                if key not in reason:
                    raise CorrelationError(f"{reason_prefix} is missing {key}")
            if not isinstance(reason["metric"], str) or not reason["metric"]:
                raise CorrelationError(f"{reason_prefix}.metric must be a string")
            if not _is_number(reason["observed"]) or not _is_number(reason["threshold"]):
                raise CorrelationError(f"{reason_prefix} values must be finite numbers")
            if not isinstance(reason["operator"], str) or not reason["operator"]:
                raise CorrelationError(f"{reason_prefix}.operator must be a string")
            ratio = reason.get("ratio")
            if ratio is not None and not _is_number(ratio):
                raise CorrelationError(f"{reason_prefix}.ratio must be a number or null")
            clean_reasons.append(
                {
                    "metric": reason["metric"],
                    "observed": float(reason["observed"]),
                    "threshold": float(reason["threshold"]),
                    "operator": reason["operator"],
                    "ratio": None if ratio is None else float(ratio),
                }
            )
        source = detection.get("source", {})
        if not isinstance(source, dict):
            raise CorrelationError(f"{prefix}.source must be an object")
        signals = detection.get("signals", {})
        if not isinstance(signals, dict):
            raise CorrelationError(f"{prefix}.signals must be an object")

        canonical = _canonical(detection)
        if detection_id in by_id:
            if by_id[detection_id] != canonical:
                raise CorrelationError(f"conflicting duplicate detection_id {detection_id}")
            duplicate_count += 1
            continue
        window_key = (service, window_start, window_end)
        if window_key in by_window:
            raise CorrelationError(
                f"conflicting duplicate window for {service} {window_start}-{window_end}"
            )
        by_id[detection_id] = canonical
        by_window[window_key] = detection_id
        normalized.append(
            {
                "detection_id": detection_id,
                "service_name": service,
                "window_start_ms": window_start,
                "window_end_ms": window_end,
                "score": float(score),
                "score_kind": str(detection.get("score_kind", "max_threshold_ratio")),
                "reasons": clean_reasons,
                "signals": {
                    "has_traces": bool(signals.get("has_traces")),
                    "has_logs": bool(signals.get("has_logs")),
                    "has_metrics": bool(signals.get("has_metrics")),
                },
                "sparse": bool(detection.get("sparse")),
                "source": source,
            }
        )

    normalized.sort(
        key=lambda item: (
            item["window_start_ms"],
            item["service_name"],
            item["window_end_ms"],
            item["detection_id"],
        )
    )
    result = {
        "schema_version": str(payload["schema_version"]),
        "feature_version": str(payload["feature_version"]),
        "detector": detector,
        "observation": {
            "start_ms": start_ms,
            "end_ms": end_ms,
            "window_seconds": int(observation.get("window_seconds", 10)),
        },
        "coverage": {
            "scored_windows": scored_windows,
            "count": len(scored_windows),
            "services": sorted(
                {item["service_name"] for item in scored_windows}
            ),
            "feature_rows": (
                coverage.get("feature_rows")
                if isinstance(coverage.get("feature_rows"), int)
                else None
            ),
        },
        "detections": normalized,
        "duplicate_detections": duplicate_count,
    }
    for key in ("feature_file_sha256", "counts"):
        if key in payload:
            result[key] = payload[key]
    return result


def load_detection_artifact(path: str) -> dict[str, Any]:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except OSError as exc:
        raise CorrelationError(f"cannot read detection artifact {path}: {exc}") from exc
    except ValueError as exc:
        raise CorrelationError(f"invalid detection artifact JSON {path}: {exc}") from exc
    return validate_detection_artifact(payload)


def _gap_ms(first: dict[str, Any], second: dict[str, Any]) -> int:
    return max(
        0,
        max(first["window_start_ms"], second["window_start_ms"])
        - min(first["window_end_ms"], second["window_end_ms"]),
    )


def _pair_related(
    first: dict[str, Any],
    second: dict[str, Any],
    topology: Topology,
    policy: CorrelationPolicy,
) -> bool:
    if not topology.related(first["service_name"], second["service_name"]):
        return False
    return _gap_ms(first, second) <= policy.proximity_seconds * 1000


def _components(
    detections: list[dict[str, Any]],
    topology: Topology,
    policy: CorrelationPolicy,
) -> list[list[dict[str, Any]]]:
    components: list[list[dict[str, Any]]] = [[detection] for detection in detections]
    while True:
        components.sort(
            key=lambda component: (
                min(item["window_start_ms"] for item in component),
                min(item["detection_id"] for item in component),
            )
        )
        merged = False
        for first_index in range(len(components)):
            for second_index in range(first_index + 1, len(components)):
                first = components[first_index]
                second = components[second_index]
                combined = first + second
                span = max(item["window_end_ms"] for item in combined) - min(
                    item["window_start_ms"] for item in combined
                )
                if span > policy.max_incident_span_seconds * 1000:
                    continue
                if any(
                    _pair_related(left, right, topology, policy)
                    for left in first
                    for right in second
                ):
                    components[first_index] = sorted(
                        combined,
                        key=lambda item: (
                            item["window_start_ms"],
                            item["service_name"],
                            item["window_end_ms"],
                            item["detection_id"],
                        ),
                    )
                    del components[second_index]
                    merged = True
                    break
            if merged:
                break
        if not merged:
            return components


def _incident_id(first_detection: dict[str, Any]) -> str:
    seed = {
        "schema_version": INCIDENT_SCHEMA_VERSION,
        "first_detection_id": first_detection["detection_id"],
        "first_window_start_ms": first_detection["window_start_ms"],
    }
    return "inc-" + _sha256(seed)[:16]


def _rank_services(
    detections: list[dict[str, Any]],
    topology: Topology,
    policy: CorrelationPolicy,
) -> list[dict[str, Any]]:
    first_seen = min(item["window_start_ms"] for item in detections)
    last_seen = max(item["window_end_ms"] for item in detections)
    span = max(1, last_seen - first_seen)
    by_service: dict[str, list[dict[str, Any]]] = {}
    for detection in detections:
        by_service.setdefault(detection["service_name"], []).append(detection)
    max_score = max(max(item["score"] for item in items) for items in by_service.values())
    max_windows = max(len(items) for items in by_service.values())
    services = sorted(by_service)
    ranking: list[dict[str, Any]] = []
    for service in services:
        items = sorted(
            by_service[service],
            key=lambda item: (item["window_start_ms"], item["detection_id"]),
        )
        service_first = min(item["window_start_ms"] for item in items)
        onset = max(0.0, min(1.0, 1.0 - (service_first - first_seen) / span))
        magnitude = (
            max(item["score"] for item in items) / max_score if max_score > 0 else 0.0
        )
        persistence = len(items) / max_windows if max_windows else 0.0
        relations = []
        weights = []
        for other in services:
            if other == service:
                continue
            relation = topology.relation(service, other)
            distance = topology.distance(service, other)
            if relation != "none" and distance is not None and distance <= policy.max_topology_hops:
                relations.append(
                    {
                        "service": other,
                        "relation": relation,
                        "distance": distance,
                        "path": topology.path(service, other),
                    }
                )
                weights.append(1.0 / (1.0 + distance))
        other_count = max(1, len(services) - 1)
        propagation = sum(weights) / other_count if services else 0.0
        total = (
            RANKING_WEIGHTS["onset"] * onset
            + RANKING_WEIGHTS["magnitude"] * magnitude
            + RANKING_WEIGHTS["persistence"] * persistence
            + RANKING_WEIGHTS["propagation"] * propagation
        )
        relation_text = (
            ", ".join(
                f"{item['service']} ({item['relation']}, distance {item['distance']})"
                for item in relations
            )
            if relations
            else "none"
        )
        explanation = (
            f"first anomalous window at {_ms_iso(service_first)} "
            f"(onset {onset:.3f}); peak detector score {max(item['score'] for item in items):.3f}; "
            f"{len(items)} detection window(s); declared-topology association: {relation_text}"
        )
        evidence_refs = [
            {
                "detection_id": item["detection_id"],
                "service": service,
                "window_start_ms": item["window_start_ms"],
                "window_end_ms": item["window_end_ms"],
                "score": item["score"],
                "sparse": item["sparse"],
                "feature_source": item["source"],
            }
            for item in items
        ]
        ranking.append(
            {
                "service": service,
                "total_score": round(total, 6),
                "component_scores": {
                    "onset": round(onset, 6),
                    "magnitude": round(magnitude, 6),
                    "persistence": round(persistence, 6),
                    "propagation": round(propagation, 6),
                },
                "weights": dict(RANKING_WEIGHTS),
                "detection_count": len(items),
                "first_seen_ms": service_first,
                "last_seen_ms": max(item["window_end_ms"] for item in items),
                "peak_score": round(max(item["score"] for item in items), 6),
                "topology_relations": relations,
                "explanation": explanation,
                "uncertainty": [
                    "Ranking is an investigation aid from detector scores and declared topology; it is not causal proof.",
                    "Only services with detections are ranked; a missing service is not evidence of health.",
                    "Component scores are normalized within this incident and are not comparable across incidents.",
                ],
                "evidence_refs": evidence_refs,
            }
        )
    ranking.sort(
        key=lambda item: (
            -item["total_score"],
            item["first_seen_ms"],
            item["service"],
        )
    )
    for index, item in enumerate(ranking, 1):
        item["rank"] = index
    return ranking


def _timeline(
    detections: list[dict[str, Any]],
    first_seen: int,
    closed_at_ms: int | None,
    policy: CorrelationPolicy,
) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = [
        {
            "event": "incident_opened",
            "at_ms": first_seen,
            "at": _ms_iso(first_seen),
            "detection_id": detections[0]["detection_id"],
        }
    ]
    seen_services: set[str] = set()
    for index, detection in enumerate(detections):
        events.append(
            {
                "event": "detection",
                "at_ms": detection["window_end_ms"],
                "at": _ms_iso(detection["window_end_ms"]),
                "detection_id": detection["detection_id"],
                "service": detection["service_name"],
                "window_start_ms": detection["window_start_ms"],
                "window_end_ms": detection["window_end_ms"],
                "score": detection["score"],
                "reasons": detection["reasons"],
            }
        )
        if index > 0:
            added = detection["service_name"] not in seen_services
            events.append(
                {
                    "event": "incident_updated",
                    "at_ms": detection["window_end_ms"],
                    "at": _ms_iso(detection["window_end_ms"]),
                    "detection_id": detection["detection_id"],
                    "service": detection["service_name"],
                    "services_added": [detection["service_name"]] if added else [],
                }
            )
        seen_services.add(detection["service_name"])
    if closed_at_ms is not None:
        events.append(
            {
                "event": "incident_closed",
                "at_ms": closed_at_ms,
                "at": _ms_iso(closed_at_ms),
                "policy": {
                    "close_after_seconds": policy.close_after_seconds,
                    "observation_boundary": True,
                },
            }
        )
    order = {
        "incident_opened": 0,
        "detection": 1,
        "incident_updated": 2,
        "incident_closed": 3,
    }
    events.sort(key=lambda item: (item["at_ms"], order[item["event"]], item.get("detection_id", "")))
    return events


def correlate(
    artifact: dict[str, Any],
    topology: Topology,
    policy: CorrelationPolicy | None = None,
    observation_end_ms: int | None = None,
) -> dict[str, Any]:
    """Group detections into deterministic incidents and rank their services."""
    policy = policy or CorrelationPolicy(max_topology_hops=topology.max_hops)
    effective_topology = (
        topology
        if policy.max_topology_hops == topology.max_hops
        else Topology(topology.services, max_hops=policy.max_topology_hops)
    )
    normalized = validate_detection_artifact(artifact)
    detections = normalized["detections"]
    scored_windows = normalized["coverage"]["scored_windows"]
    artifact_end = int(normalized["observation"]["end_ms"])
    if observation_end_ms is not None and int(observation_end_ms) < artifact_end:
        raise CorrelationError(
            "observation_end_ms cannot be earlier than the detection artifact end"
        )
    observation_end = (
        int(observation_end_ms) if observation_end_ms is not None else artifact_end
    )
    if observation_end < int(normalized["observation"]["start_ms"]):
        raise CorrelationError("observation_end_ms is before the detection boundary")

    incidents: list[dict[str, Any]] = []
    if detections:
        for component in _components(detections, effective_topology, policy):
            component.sort(
                key=lambda item: (
                    item["window_start_ms"],
                    item["service_name"],
                    item["window_end_ms"],
                    item["detection_id"],
                )
            )
            first_seen = min(item["window_start_ms"] for item in component)
            last_seen = max(item["window_end_ms"] for item in component)
            closed_at_ms = last_seen + policy.close_after_seconds * 1000
            if closed_at_ms > observation_end:
                closed_at_ms = None
            ranking = _rank_services(component, effective_topology, policy)
            services = sorted({item["service_name"] for item in component})
            evidence_refs = [
                ref for service_rank in ranking for ref in service_rank["evidence_refs"]
            ]
            feature_records = sum(
                int(item.get("source", {}).get("record_count", 0))
                for item in component
            )
            incidents.append(
                {
                    "incident_id": _incident_id(component[0]),
                    "status": "closed" if closed_at_ms is not None else "open",
                    "first_seen_ms": first_seen,
                    "first_seen": _ms_iso(first_seen),
                    "last_seen_ms": last_seen,
                    "last_seen": _ms_iso(last_seen),
                    "closed_at_ms": closed_at_ms,
                    "closed_at": _ms_iso(closed_at_ms) if closed_at_ms is not None else None,
                    "services": services,
                    "detection_count": len(component),
                    "update_count": max(0, len(component) - 1),
                    "top_service": ranking[0]["service"] if ranking else None,
                    "top_score": ranking[0]["total_score"] if ranking else None,
                    "ranking": ranking,
                    "timeline": _timeline(component, first_seen, closed_at_ms, policy),
                    "evidence_refs": evidence_refs,
                    "coverage": {
                        "services_with_detections": len(services),
                        "services_without_detections": sorted(
                            set(effective_topology.services) - set(services)
                        ),
                        "detection_windows": len(component),
                        "feature_records": feature_records,
                    },
                    "uncertainty": [
                        "Incident grouping uses detector windows, an explicit proximity policy, and declared topology only.",
                        "Service ranking is an investigation lead, not a causal root-cause claim.",
                        "Evidence references are scoped service/time references; live logs, metrics and traces must be queried separately.",
                    ],
                }
            )
    incidents.sort(key=lambda item: (item["first_seen_ms"], item["incident_id"]))

    snapshot: dict[str, Any] = {
        "schema_version": INCIDENT_SCHEMA_VERSION,
        "generated_by": "phase6.correlate",
        "detection_artifact_schema_version": normalized["schema_version"],
        "feature_version": normalized["feature_version"],
        "detector": normalized["detector"],
        "topology": effective_topology.as_dict(),
        "policy": policy.as_dict(),
        "observation": {
            "start_ms": normalized["observation"]["start_ms"],
            "end_ms": observation_end,
            "window_seconds": normalized["observation"]["window_seconds"],
        },
        "scored_window_coverage": {
            "scored_windows": scored_windows,
            "count": len(scored_windows),
            "services": sorted(
                {item["service_name"] for item in scored_windows}
            ),
        },
        "counts": {
            "detections": len(detections),
            "duplicate_detections": normalized.get("duplicate_detections", 0),
            "incidents": len(incidents),
            "open_incidents": sum(1 for item in incidents if item["status"] == "open"),
            "closed_incidents": sum(1 for item in incidents if item["status"] == "closed"),
            "services": len({item["service_name"] for item in detections}),
            "scored_windows": len(scored_windows),
        },
        "incidents": incidents,
    }
    _assert_no_forbidden(snapshot)
    snapshot["snapshot_id"] = _sha256(snapshot)
    return snapshot


def validate_snapshot(payload: dict[str, Any], verify_id: bool = True) -> dict[str, Any]:
    """Validate a versioned incident snapshot; optionally verify its content hash."""
    if not isinstance(payload, dict):
        raise CorrelationError("incident snapshot must be a JSON object")
    _assert_no_forbidden(payload)
    for key in (
        "schema_version",
        "snapshot_id",
        "topology",
        "policy",
        "observation",
        "scored_window_coverage",
        "incidents",
    ):
        if key not in payload:
            raise CorrelationError(f"incident snapshot is missing {key}")
    if payload["schema_version"] != INCIDENT_SCHEMA_VERSION:
        raise CorrelationError(
            f"unsupported incident snapshot schema_version: {payload['schema_version']!r}"
        )
    observation = payload["observation"]
    if not isinstance(observation, dict):
        raise CorrelationError("incident snapshot observation must be an object")
    start_ms = observation.get("start_ms")
    end_ms = observation.get("end_ms")
    if not isinstance(start_ms, int) or not isinstance(end_ms, int) or end_ms <= start_ms:
        raise CorrelationError("incident snapshot observation bounds are invalid")
    coverage = payload["scored_window_coverage"]
    if not isinstance(coverage, dict):
        raise CorrelationError("scored_window_coverage must be an object")
    _validate_scored_windows(
        coverage.get("scored_windows"),
        start_ms,
        end_ms,
        prefix="scored_window_coverage.scored_windows",
    )
    if not isinstance(payload["incidents"], list):
        raise CorrelationError("incident snapshot incidents must be a list")
    if verify_id:
        copy = dict(payload)
        expected = copy.pop("snapshot_id")
        if _sha256(copy) != expected:
            raise CorrelationError("incident snapshot_id does not match its content")
    return payload
