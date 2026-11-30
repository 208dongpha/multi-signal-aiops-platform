"""Read-only FastAPI incident API for Phase 6.

Routes are GET-only. The API loads an immutable, versioned incident snapshot and
never writes to storage or calls a mutation endpoint.
"""

from __future__ import annotations

import json
from typing import Literal

from fastapi import FastAPI, HTTPException, Query

from phase6.correlation import CorrelationError, validate_snapshot
from phase6.evidence import (
    EvidenceConfig,
    EvidenceError,
    EvidenceNotFound,
    EvidenceUnavailable,
    collect_incident_evidence,
)

SERVICE_PATTERN = r"^[a-z0-9][a-z0-9._-]{0,63}$"


def _load_snapshot(path: str) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except OSError as exc:
        raise RuntimeError(f"cannot read incident snapshot {path}: {exc}") from exc
    except ValueError as exc:
        raise RuntimeError(f"invalid incident snapshot JSON {path}: {exc}") from exc
    try:
        return validate_snapshot(payload)
    except CorrelationError as exc:
        raise RuntimeError(f"invalid incident snapshot {path}: {exc}") from exc


def _summary(incident: dict) -> dict:
    return {
        "incident_id": incident["incident_id"],
        "status": incident["status"],
        "first_seen_ms": incident["first_seen_ms"],
        "last_seen_ms": incident["last_seen_ms"],
        "closed_at_ms": incident["closed_at_ms"],
        "services": incident["services"],
        "top_service": incident["top_service"],
        "top_score": incident["top_score"],
        "detection_count": incident["detection_count"],
        "evidence_ref_count": len(incident.get("evidence_refs", [])),
    }


def create_app(
    snapshot_path: str, evidence_config: EvidenceConfig | None = None
) -> FastAPI:
    snapshot = _load_snapshot(snapshot_path)
    incidents = list(snapshot["incidents"])
    by_id = {incident["incident_id"]: incident for incident in incidents}
    app = FastAPI(
        title="Phase 6 read-only incident API",
        version=snapshot["schema_version"],
        description=(
            "Deterministic incident snapshots, timelines, service-ranking "
            "explanations, and scoped evidence references. Read-only."
        ),
    )
    app.state.snapshot = snapshot
    app.state.incidents = incidents
    app.state.incidents_by_id = by_id
    app.state.evidence_config = evidence_config

    @app.get("/health")
    def health() -> dict:
        return {
            "status": "ok",
            "read_only": True,
            "schema_version": snapshot["schema_version"],
            "snapshot_id": snapshot["snapshot_id"],
            "incident_count": len(incidents),
            "observation": snapshot["observation"],
            "detector": snapshot["detector"],
        }

    @app.get("/incidents")
    def list_incidents(
        status: Literal["open", "closed"] | None = Query(default=None),
        service: str | None = Query(default=None, pattern=SERVICE_PATTERN),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0, le=10000),
    ) -> dict:
        selected = incidents
        if status is not None:
            selected = [item for item in selected if item["status"] == status]
        if service is not None:
            selected = [item for item in selected if service in item["services"]]
        total = len(selected)
        page = selected[offset : offset + limit]
        return {
            "snapshot_id": snapshot["snapshot_id"],
            "total": total,
            "limit": limit,
            "offset": offset,
            "count": len(page),
            "incidents": [_summary(item) for item in page],
        }

    @app.get("/incidents/{incident_id}")
    def get_incident(incident_id: str) -> dict:
        incident = by_id.get(incident_id)
        if incident is None:
            raise HTTPException(status_code=404, detail="incident not found")
        return incident

    @app.get("/incidents/{incident_id}/timeline")
    def get_timeline(incident_id: str) -> dict:
        incident = by_id.get(incident_id)
        if incident is None:
            raise HTTPException(status_code=404, detail="incident not found")
        return {
            "incident_id": incident_id,
            "event_count": len(incident["timeline"]),
            "events": incident["timeline"],
        }

    @app.get("/incidents/{incident_id}/evidence")
    def get_evidence(
        incident_id: str,
        service: str | None = Query(default=None, pattern=SERVICE_PATTERN),
        limit: int = Query(default=20, ge=1, le=20),
        live: bool = Query(default=False),
    ) -> dict:
        incident = by_id.get(incident_id)
        if incident is None:
            raise HTTPException(status_code=404, detail="incident not found")
        try:
            return collect_incident_evidence(
                incident,
                app.state.evidence_config,
                service=service,
                limit=limit,
                live=live,
            )
        except EvidenceNotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except EvidenceUnavailable as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except EvidenceError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    return app
