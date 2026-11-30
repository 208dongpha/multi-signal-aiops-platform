"""One local Phase 6 entrypoint: correlate, validate, evaluate, serve, evidence."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from phase6.correlation import (
    DEFAULT_CLOSE_AFTER_SECONDS,
    DEFAULT_MAX_INCIDENT_SPAN_SECONDS,
    DEFAULT_MAX_TOPOLOGY_HOPS,
    DEFAULT_PROXIMITY_SECONDS,
    CorrelationError,
    CorrelationPolicy,
    correlate,
    load_detection_artifact,
    validate_snapshot,
)
from phase6.evidence import (
    EvidenceConfig,
    EvidenceError,
    collect_incident_evidence,
)
from phase6.evaluate import evaluate_snapshot
from phase6.topology import TopologyError, load_topology


def _print(value: object) -> None:
    print(json.dumps(value, indent=2, sort_keys=True, default=str), flush=True)


def _write(path: str, value: object) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(value, indent=2, sort_keys=True, default=str) + "\n",
        encoding="utf-8",
    )


def _policy(args: argparse.Namespace) -> CorrelationPolicy:
    return CorrelationPolicy(
        proximity_seconds=args.proximity_seconds,
        close_after_seconds=args.close_after_seconds,
        max_incident_span_seconds=args.max_incident_span_seconds,
        max_topology_hops=args.max_topology_hops,
    )


def correlate_command(args: argparse.Namespace) -> int:
    topology = load_topology(args.topology, max_hops=args.max_topology_hops)
    artifact = load_detection_artifact(args.detections)
    snapshot = correlate(
        artifact,
        topology,
        policy=_policy(args),
        observation_end_ms=args.observation_end_ms,
    )
    _write(args.out, snapshot)
    _print(
        {
            "snapshot_id": snapshot["snapshot_id"],
            "out": str(Path(args.out).resolve()),
            "counts": snapshot["counts"],
            "incidents": [
                {
                    "incident_id": incident["incident_id"],
                    "status": incident["status"],
                    "first_seen": incident["first_seen"],
                    "last_seen": incident["last_seen"],
                    "services": incident["services"],
                    "top_service": incident["top_service"],
                    "top_score": incident["top_score"],
                }
                for incident in snapshot["incidents"]
            ],
        }
    )
    return 0


def validate_command(args: argparse.Namespace) -> int:
    with open(args.snapshot, "r", encoding="utf-8") as handle:
        snapshot = json.load(handle)
    validate_snapshot(snapshot)
    _print(
        {
            "valid": True,
            "snapshot_id": snapshot["snapshot_id"],
            "schema_version": snapshot["schema_version"],
            "counts": snapshot["counts"],
        }
    )
    return 0


def evaluate_command(args: argparse.Namespace) -> int:
    from phase5.labels import load_runs

    with open(args.snapshot, "r", encoding="utf-8") as handle:
        snapshot = json.load(handle)
    validate_snapshot(snapshot)
    runs = load_runs(args.labels)
    k_values = tuple(sorted({int(value) for value in args.k.split(",") if value.strip()}))
    summary = evaluate_snapshot(
        snapshot,
        runs,
        baseline_train=args.baseline_train,
        baseline_calibration=args.baseline_calibration,
        k_values=k_values,
    )
    if args.out:
        _write(args.out, summary)
    _print(summary)
    return 0


def serve_command(args: argparse.Namespace) -> int:
    import uvicorn

    if args.host not in {"127.0.0.1", "localhost", "::1"}:
        raise ValueError("the incident API must bind to a loopback host")
    from phase6.api import create_app

    config = None
    if not args.no_live_evidence:
        config = EvidenceConfig(
            prometheus=args.prometheus,
            opensearch=args.opensearch,
            tempo=args.tempo,
            index=args.index,
        )
    app = create_app(args.snapshot, evidence_config=config)
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
    return 0


def evidence_command(args: argparse.Namespace) -> int:
    with open(args.snapshot, "r", encoding="utf-8") as handle:
        snapshot = json.load(handle)
    validate_snapshot(snapshot)
    incident = next(
        (
            item
            for item in snapshot["incidents"]
            if item["incident_id"] == args.incident_id
        ),
        None,
    )
    if incident is None:
        raise EvidenceError("incident not found")
    config = None
    if args.live:
        config = EvidenceConfig(
            prometheus=args.prometheus,
            opensearch=args.opensearch,
            tempo=args.tempo,
            index=args.index,
        )
    _print(
        collect_incident_evidence(
            incident,
            config,
            service=args.service,
            limit=args.limit,
            live=args.live,
        )
    )
    return 0


def _add_policy_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--proximity-seconds", type=int, default=DEFAULT_PROXIMITY_SECONDS
    )
    parser.add_argument(
        "--close-after-seconds", type=int, default=DEFAULT_CLOSE_AFTER_SECONDS
    )
    parser.add_argument(
        "--max-incident-span-seconds",
        type=int,
        default=DEFAULT_MAX_INCIDENT_SPAN_SECONDS,
    )
    parser.add_argument(
        "--max-topology-hops", type=int, default=DEFAULT_MAX_TOPOLOGY_HOPS
    )


def _add_phase4_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--prometheus", default="http://127.0.0.1:9090")
    parser.add_argument("--opensearch", default="http://127.0.0.1:9200")
    parser.add_argument("--tempo", default="http://127.0.0.1:3200")
    parser.add_argument("--index", default="aiops-logs")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    correlate_parser = sub.add_parser("correlate")
    correlate_parser.add_argument("--detections", required=True)
    correlate_parser.add_argument("--topology", required=True)
    correlate_parser.add_argument("--out", required=True)
    correlate_parser.add_argument("--observation-end-ms", type=int, default=None)
    _add_policy_arguments(correlate_parser)
    correlate_parser.set_defaults(func=correlate_command)

    validate_parser = sub.add_parser("validate")
    validate_parser.add_argument("--snapshot", required=True)
    validate_parser.set_defaults(func=validate_command)

    evaluate_parser = sub.add_parser("evaluate")
    evaluate_parser.add_argument("--snapshot", required=True)
    evaluate_parser.add_argument("--labels", required=True)
    evaluate_parser.add_argument("--baseline-train", type=int, default=4)
    evaluate_parser.add_argument("--baseline-calibration", type=int, default=2)
    evaluate_parser.add_argument("--k", default="1,3")
    evaluate_parser.add_argument("--out", default="")
    evaluate_parser.set_defaults(func=evaluate_command)

    serve_parser = sub.add_parser("serve")
    serve_parser.add_argument("--snapshot", required=True)
    serve_parser.add_argument("--host", default="127.0.0.1")
    serve_parser.add_argument("--port", type=int, default=8080)
    serve_parser.add_argument("--no-live-evidence", action="store_true")
    _add_phase4_arguments(serve_parser)
    serve_parser.set_defaults(func=serve_command)

    evidence_parser = sub.add_parser("evidence")
    evidence_parser.add_argument("--snapshot", required=True)
    evidence_parser.add_argument("--incident-id", required=True)
    evidence_parser.add_argument("--service", default=None)
    evidence_parser.add_argument("--limit", type=int, default=20)
    evidence_parser.add_argument("--live", action="store_true")
    _add_phase4_arguments(evidence_parser)
    evidence_parser.set_defaults(func=evidence_command)

    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (
        CorrelationError,
        EvidenceError,
        TopologyError,
        ValueError,
        RuntimeError,
        OSError,
    ) as exc:
        print(f"phase6 failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
