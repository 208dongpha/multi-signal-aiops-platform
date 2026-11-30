"""Phase 4 evidence helper: metrics, logs and traces for one service/time range.

Only the Python standard library is used so the helper runs from the repository
virtualenv without extra installs.

Examples:
  python -m phase4.evidence query --service gateway --scenario http_5xx
  python -m phase4.evidence smoke --scenario http_5xx
"""

from __future__ import annotations

import argparse
import base64
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any

DEFAULTS = {
    "prometheus": "http://127.0.0.1:9090",
    "opensearch": "http://127.0.0.1:9200",
    "tempo": "http://127.0.0.1:3200",
    "index": "aiops-logs",
}


def _request(url: str, data: dict | None = None, timeout: float = 10.0) -> Any:
    body = None
    headers = {"Accept": "application/json"}
    if data is not None:
        body = json.dumps(data).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def prom_query(base: str, expr: str) -> list[dict]:
    payload = _request(
        f"{base}/api/v1/query?{urllib.parse.urlencode({'query': expr})}"
    )
    if payload.get("status") != "success":
        raise RuntimeError(f"Prometheus query failed: {payload}")
    return payload["data"]["result"]


def prom_value(base: str, expr: str) -> float:
    result = prom_query(base, expr)
    if not result:
        return 0.0
    return float(result[0]["value"][1])


def metric_names(base: str) -> list[str]:
    payload = _request(f"{base}/api/v1/label/__name__/values")
    return list(payload["data"])


def pick_metric(names: list[str], suffixes: tuple[str, ...]) -> str | None:
    for name in names:
        if name.startswith("http_server_request") and name.endswith(suffixes):
            return name
    return None


def promql_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def _selector(service: str, scenario: str) -> str:
    parts = []
    if service:
        parts.append(f'service_name="{promql_escape(service)}"')
    else:
        parts.append('service_name=~".*"')
    if scenario:
        parts.append(f'scenario_id="{promql_escape(scenario)}"')
    else:
        parts.append('scenario_id=~".*"')
    return "{" + ",".join(parts) + "}"


def _iso_ms(value: str) -> int:
    return int(
        datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000
    )


def _ms_iso(value: int) -> str:
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc).isoformat().replace(
        "+00:00", "Z"
    )


def normalize_trace_id(value: Any) -> str | None:
    """Normalize hex and Tempo/protobuf-JSON base64 trace IDs to lowercase hex."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if len(text) == 32 and all(char in "0123456789abcdefABCDEF" for char in text):
        return text.lower()
    try:
        raw = base64.b64decode(text, validate=True)
        if len(raw) == 16:
            return raw.hex()
    except Exception:
        pass
    return text


def opensearch_search(base: str, index: str, body: dict) -> dict:
    return _request(f"{base}/{index}/_search", data=body)


def log_evidence(
    base: str,
    index: str,
    service: str,
    scenario: str,
    trace_id: str | None,
    start_ms: int | None = None,
    end_ms: int | None = None,
) -> dict:
    if start_ms is not None and end_ms is not None:
        time_range = {"gte": _ms_iso(start_ms), "lte": _ms_iso(end_ms)}
    else:
        time_range = {"gte": "now-30m"}
    filters: list[dict] = [{"range": {"@timestamp": time_range}}]
    if service:
        filters.append({"term": {"resource.service.name": service}})
    if scenario:
        filters.append({"term": {"attributes.scenario.id": scenario}})
    if trace_id and trace_id != "*":
        filters.append({"term": {"traceId": normalize_trace_id(trace_id)}})
    body = {
        "size": 10,
        "sort": [{"@timestamp": {"order": "desc"}}],
        "query": {"bool": {"filter": filters}},
    }
    response = opensearch_search(base, index, body)
    hits = response.get("hits", {}).get("hits", [])
    samples = []
    for hit in hits[:5]:
        source = hit.get("_source", {})
        samples.append(
            {
                "timestamp": source.get("@timestamp"),
                "traceId": normalize_trace_id(source.get("traceId")),
                "spanId": source.get("spanId"),
                "service": (source.get("resource") or {}).get("service.name"),
                "scenario": (source.get("attributes") or {}).get("scenario.id"),
                "severity": (source.get("severity") or {}).get("text"),
                "body": source.get("body"),
            }
        )
    return {
        "total": response.get("hits", {}).get("total", {}).get("value", 0),
        "window": {"start": _ms_iso(start_ms) if start_ms else None,
                   "end": _ms_iso(end_ms) if end_ms else None},
        "samples": samples,
    }


def _tempo_spans(payload: dict) -> list[dict]:
    spans: list[dict] = []
    for batch in payload.get("batches", []) or []:
        resource = batch.get("resource", {}) or {}
        for scope in batch.get("scopeSpans", []) or batch.get(
            "instrumentationLibrarySpans", []
        ) or []:
            for span in scope.get("spans", []) or []:
                span = dict(span)
                span["_resource"] = resource
                spans.append(span)
        # Some Tempo responses put spans directly on the batch.
        for span in batch.get("spans", []) or []:
            span = dict(span)
            span["_resource"] = resource
            spans.append(span)
    for resource_span in payload.get("resourceSpans", []) or []:
        resource = resource_span.get("resource", {}) or {}
        for scope in resource_span.get("scopeSpans", []) or []:
            for span in scope.get("spans", []) or []:
                span = dict(span)
                span["_resource"] = resource
                spans.append(span)
    return spans


def trace_evidence(base: str, trace_id: str) -> dict:
    requested = normalize_trace_id(trace_id)
    payload = _request(f"{base}/api/traces/{urllib.parse.quote(requested)}")
    spans = _tempo_spans(payload)
    services = set()
    names = []
    error_spans = 0
    returned_ids = set()
    start_times = []
    for span in spans:
        returned_ids.add(
            normalize_trace_id(
                span.get("traceId") or span.get("traceID") or span.get("trace_id")
            )
        )
        start_ns = span.get("startTimeUnixNano")
        if start_ns:
            try:
                start_times.append(int(start_ns) // 1_000_000)
            except (TypeError, ValueError):
                pass
        resource = span.get("_resource") or span.get("resource") or {}
        attrs = resource.get("attributes") if isinstance(resource, dict) else None
        service = None
        if isinstance(attrs, dict):
            service = attrs.get("service.name")
        if isinstance(attrs, list):
            for item in attrs:
                if item.get("key") == "service.name":
                    value = item.get("value", {})
                    service = value.get("stringValue") or value.get("string_value")
        if not service:
            service = (span.get("resource") or {}).get("service.name")
        if service:
            services.add(service)
        name = span.get("name")
        if name:
            names.append(name)
        status = span.get("status") or {}
        code = status.get("code") if isinstance(status, dict) else None
        if code in ("ERROR", "STATUS_CODE_ERROR", 2):
            error_spans += 1
    returned_ids.discard(None)
    return {
        "trace_id": requested,
        "returned_trace_ids": sorted(returned_ids),
        "trace_id_matches": requested in returned_ids,
        "all_spans_match": returned_ids == {requested},
        "span_count": len(spans),
        "services": sorted(services),
        "span_names": names[:20],
        "error_spans": error_spans,
        "start_times_ms": sorted(start_times),
        "raw_batches": len(payload.get("batches", []) or payload.get("resourceSpans", []) or []),
    }


def metric_evidence(
    prom: str,
    service: str,
    scenario: str,
    start_ms: int | None = None,
    observation_end_ms: int | None = None,
) -> dict:
    names = metric_names(prom)
    count_metric = pick_metric(names, ("count_total", "count"))
    error_metric = pick_metric(names, ("errors_total", "errors"))
    bucket_metric = pick_metric(names, ("duration_seconds_bucket", "duration_bucket"))
    if not count_metric:
        raise RuntimeError(f"no http_server_request count metric in {names}")
    selector = _selector(service, scenario)
    metrics = {
        "count_metric": count_metric,
        "error_metric": error_metric,
        "histogram_bucket": bucket_metric,
        "selector": selector,
        "requests_total": prom_value(prom, f"sum({count_metric}{selector})"),
    }
    if error_metric:
        metrics["errors_total"] = prom_value(
            prom, f"sum({error_metric}{selector})"
        )
    if bucket_metric:
        buckets = prom_query(prom, f"sum by (le) ({bucket_metric}{selector})")
        parsed = sorted(
            (float(item["metric"]["le"]), float(item["value"][1])) for item in buckets
        )
        metrics["buckets"] = parsed
        metrics["buckets_cumulative"] = all(
            parsed[i][1] <= parsed[i + 1][1] for i in range(len(parsed) - 1)
        )
        count = prom_value(prom, f"sum({count_metric}{selector})")
        if parsed:
            metrics["count_equals_inf_bucket"] = abs(parsed[-1][1] - count) < 1e-9
    # send_timestamps=true preserves the OTLP sample timestamp. A stale counter
    # from an earlier run therefore keeps an old timestamp instead of looking
    # fresh just because a scrape happened after the current run.
    timestamps = [
        float(item["value"][1]) * 1000
        for item in prom_query(prom, f"timestamp({count_metric}{selector})")
    ]
    metrics["sample_timestamps_ms"] = sorted(timestamps)
    if start_ms is not None:
        upper = observation_end_ms if observation_end_ms is not None else start_ms + 60_000
        metrics["metrics_current"] = bool(timestamps) and all(
            start_ms - 5_000 <= timestamp <= upper + 5_000
            for timestamp in timestamps
        )
    else:
        metrics["metrics_current"] = None
    active_series = prom_query(prom, f"{count_metric}{selector}")
    label_names = sorted({key for series in active_series for key in series["metric"]})
    metrics["labels"] = label_names
    metrics["active_series"] = len(active_series)
    metrics["unbounded_labels_present"] = any(
        key in label_names
        for key in (
            "trace_id",
            "run_id",
            "traceId",
            "runId",
            "service_instance_id",
            "exported_instance",
        )
    )
    return metrics


def build_evidence(
    prom: str,
    opensearch: str,
    tempo: str,
    index: str,
    service: str,
    scenario: str,
    trace_id: str | None,
    start_ms: int | None = None,
    end_ms: int | None = None,
    observation_end_ms: int | None = None,
) -> dict:
    metrics = metric_evidence(prom, service, scenario, start_ms, observation_end_ms)
    logs = log_evidence(
        opensearch, index, service, scenario, trace_id, start_ms, end_ms
    )
    trace = None
    if trace_id and trace_id != "*":
        trace = trace_evidence(tempo, trace_id)
    return {
        "service": service,
        "scenario": scenario,
        "window": {
            "start": _ms_iso(start_ms) if start_ms else None,
            "end": _ms_iso(end_ms) if end_ms else None,
        },
        "metrics": metrics,
        "logs": logs,
        "trace": trace,
    }


def _log_sample_ms(sample: dict) -> int | None:
    timestamp = sample.get("timestamp")
    if not timestamp:
        return None
    try:
        return _iso_ms(timestamp)
    except ValueError:
        return None


def evaluate_checks(
    evidence: dict,
    expected_trace_id: str,
    start_ms: int,
    end_ms: int,
    observation_end_ms: int,
    expected_services: set[str],
) -> dict:
    expected = normalize_trace_id(expected_trace_id)
    samples = evidence["logs"]["samples"]
    matching_logs = [
        sample
        for sample in samples
        if normalize_trace_id(sample.get("traceId")) == expected
    ]
    log_times = [_log_sample_ms(sample) for sample in matching_logs]
    log_times = [value for value in log_times if value is not None]
    trace = evidence.get("trace") or {}
    metrics = evidence["metrics"]
    return {
        "metrics_present": metrics.get("requests_total", 0) > 0
        and metrics.get("errors_total", 0) > 0,
        "metrics_current": metrics.get("metrics_current") is True,
        "log_has_trace_id": bool(matching_logs),
        "log_in_window": bool(log_times)
        and all(start_ms - 5_000 <= value <= observation_end_ms for value in log_times),
        "tempo_same_trace": expected in set(trace.get("returned_trace_ids", [])),
        "tempo_all_spans_match": trace.get("all_spans_match") is True,
        "tempo_all_services": expected_services.issubset(set(trace.get("services", []))),
        "tempo_has_error_spans": trace.get("error_spans", 0) > 0,
        "histogram_cumulative": metrics.get("buckets_cumulative") is True,
        "bounded_labels": metrics.get("unbounded_labels_present") is False,
    }


def _poll(fn, timeout: float, interval: float = 2.0):
    deadline = time.time() + timeout
    last_error = None
    while time.time() < deadline:
        try:
            value = fn()
            if value:
                return value
        except (urllib.error.URLError, TimeoutError, RuntimeError) as exc:
            last_error = exc
        time.sleep(interval)
    raise TimeoutError(f"timed out after {timeout}s: {last_error}")


def smoke(args: argparse.Namespace) -> int:
    # Use the existing workload return object: it carries the actual OTel trace
    # ID and the scenario start/end timestamps.
    from demo.telemetry import create_otlp_telemetry
    from demo.workload import run_scenario

    result = run_scenario(args.scenario, telemetry_factory=create_otlp_telemetry)
    trace_ids = {
        normalize_trace_id(event.get("trace_id"))
        for event in result["events"]
        if event.get("trace_id")
    }
    trace_ids.discard(None)
    if len(trace_ids) != 1:
        raise RuntimeError(f"expected one workload trace ID, got {sorted(trace_ids)}")
    trace_id = trace_ids.pop()
    ground_truth = result["ground_truth"]
    start_ms = _iso_ms(ground_truth["scenario_start_utc"])
    end_ms = _iso_ms(ground_truth["scenario_end_utc"])
    observation_end_ms = end_ms + int(args.timeout * 1000)

    def find_log() -> dict | None:
        logs = log_evidence(
            args.opensearch,
            args.index,
            args.service,
            args.scenario,
            trace_id,
            start_ms - 5_000,
            observation_end_ms,
        )
        return logs if logs["samples"] else None

    _poll(find_log, timeout=args.timeout)

    def find_metrics() -> dict | None:
        metrics = metric_evidence(
            args.prometheus, args.service, args.scenario, start_ms, observation_end_ms
        )
        if (
            metrics["requests_total"] > 0
            and metrics.get("errors_total", 0) > 0
            and metrics.get("metrics_current") is True
        ):
            return metrics
        return None

    _poll(find_metrics, timeout=args.timeout)

    expected_services = {"gateway", "orders", "inventory"}

    def find_trace() -> dict | None:
        trace = trace_evidence(args.tempo, trace_id)
        if (
            trace["trace_id_matches"]
            and set(trace["services"]) >= expected_services
            and trace["error_spans"] > 0
        ):
            return trace
        return None

    _poll(find_trace, timeout=args.timeout)

    evidence = build_evidence(
        args.prometheus,
        args.opensearch,
        args.tempo,
        args.index,
        args.service or "",
        args.scenario,
        trace_id,
        start_ms,
        end_ms,
        observation_end_ms,
    )
    checks = evaluate_checks(
        evidence, trace_id, start_ms, end_ms, observation_end_ms, expected_services
    )
    evidence["smoke"] = {
        "scenario": args.scenario,
        "run_id": result["run_id"],
        "trace_id": trace_id,
        "scenario_start_utc": ground_truth["scenario_start_utc"],
        "scenario_end_utc": ground_truth["scenario_end_utc"],
        "log_trace_ids": sorted(
            {
                normalize_trace_id(sample.get("traceId"))
                for sample in evidence["logs"]["samples"]
                if sample.get("traceId")
            }
        ),
        "metrics": {
            "count_metric": evidence["metrics"]["count_metric"],
            "error_metric": evidence["metrics"]["error_metric"],
            "requests_total": evidence["metrics"]["requests_total"],
            "errors_total": evidence["metrics"].get("errors_total"),
            "metrics_current": evidence["metrics"]["metrics_current"],
            "sample_timestamps_ms": evidence["metrics"]["sample_timestamps_ms"],
        },
        "trace_returned_ids": (evidence["trace"] or {}).get("returned_trace_ids", []),
        "trace_services": (evidence["trace"] or {}).get("services", []),
        "trace_span_count": (evidence["trace"] or {}).get("span_count", 0),
        "checks": checks,
    }
    print(json.dumps(evidence, indent=2, default=str))
    return 0 if all(checks.values()) else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prometheus", default=DEFAULTS["prometheus"])
    parser.add_argument("--opensearch", default=DEFAULTS["opensearch"])
    parser.add_argument("--tempo", default=DEFAULTS["tempo"])
    parser.add_argument("--index", default=DEFAULTS["index"])
    sub = parser.add_subparsers(dest="command", required=True)
    query = sub.add_parser("query")
    query.add_argument("--service", default="")
    query.add_argument("--scenario", default="")
    query.add_argument("--trace-id", default="")
    query.set_defaults(
        func=lambda args: print(
            json.dumps(
                build_evidence(
                    args.prometheus,
                    args.opensearch,
                    args.tempo,
                    args.index,
                    args.service,
                    args.scenario,
                    args.trace_id,
                ),
                indent=2,
                default=str,
            )
        )
        or 0
    )
    smoke_parser = sub.add_parser("smoke")
    smoke_parser.add_argument("--scenario", default="http_5xx")
    smoke_parser.add_argument("--service", default="")
    smoke_parser.add_argument("--timeout", type=float, default=45.0)
    smoke_parser.set_defaults(func=smoke)
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (urllib.error.URLError, TimeoutError, RuntimeError) as exc:
        print(f"phase4 evidence failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
