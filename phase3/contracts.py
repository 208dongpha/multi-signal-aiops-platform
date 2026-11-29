"""Pure Phase 3 contracts: OTLP decoding, normalization, dedup keys and windowing.

This module intentionally has no Flink dependency so unit tests can run without a
cluster. The PyFlink job consumes these dataclasses and helpers.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Iterable

from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

SCHEMA_VERSION = "3.0"

TOPIC_SIGNALS = {
    "aiops.otlp.logs.v1": "log",
    "aiops.otlp.metrics.v1": "metric",
    "aiops.otlp.traces.v1": "trace",
}

SEVERITY_ERROR_MIN = 17


class DecodeError(ValueError):
    """Raised when a payload cannot be decoded as the declared signal."""


@dataclass(frozen=True)
class RawEnvelope:
    topic: str
    partition: int
    offset: int
    kafka_timestamp_ms: int
    payload: bytes
    arrived_at_ms: int = 0

    @property
    def signal_type(self) -> str:
        try:
            return TOPIC_SIGNALS[self.topic]
        except KeyError as exc:
            raise DecodeError(f"unsupported topic: {self.topic}") from exc

    @property
    def payload_sha256(self) -> str:
        return hashlib.sha256(self.payload).hexdigest()

    @property
    def source_id(self) -> str:
        return f"{self.topic}:{self.partition}:{self.offset}"


@dataclass(frozen=True)
class DecodedRecord:
    signal_type: str
    schema_version: str
    service_name: str
    event_time_ns: int
    trace_id: str | None
    span_id: str | None
    parent_span_id: str | None
    severity: str | None
    status: str | None
    name: str | None
    metric_name: str | None
    metric_kind: str | None
    metric_value: float | None
    duration_ms: float | None
    signal_id: str
    attributes_json: str


@dataclass(frozen=True)
class QuarantineRecord:
    reason: str
    signal_type: str
    topic: str
    partition: int
    offset: int
    kafka_timestamp_ms: int
    event_time_ns: int | None
    payload_sha256: str
    payload_bytes: int
    detail: str


@dataclass
class DecodeOutcome:
    records: list[DecodedRecord] = field(default_factory=list)
    quarantine: list[QuarantineRecord] = field(default_factory=list)


@dataclass(frozen=True)
class AggregateRecord:
    window_start_ms: int
    window_end_ms: int
    service_name: str
    signal_type: str
    record_count: int
    error_count: int
    trace_count: int
    log_count: int
    metric_count: int


def _hex_or_none(value: bytes) -> str | None:
    return value.hex() if value else None


def _any_value(value) -> object:
    kind = value.WhichOneof("value")
    if kind is None:
        return None
    if kind == "array_value":
        return [_any_value(item) for item in value.array_value.values]
    if kind == "kvlist_value":
        return {item.key: _any_value(item.value) for item in value.kvlist_value.values}
    return getattr(value, kind)


def _attributes(items) -> dict[str, object]:
    return {item.key: _any_value(item.value) for item in items}


def _attributes_json(items) -> str:
    return json.dumps(_attributes(items), sort_keys=True, separators=(",", ":"))


def _service_name(resource) -> str | None:
    for item in resource.attributes:
        if item.key == "service.name":
            value = _any_value(item.value)
            return value if isinstance(value, str) and value else None
    return None


def _validate_common(
    signal_type: str,
    service: str | None,
    event_time_ns: int,
    envelope: RawEnvelope,
    index: int,
) -> str | None:
    if not service:
        return "missing_service_name"
    if event_time_ns <= 0:
        return "missing_event_time"
    return None


def _quarantine(
    reason: str,
    signal_type: str,
    envelope: RawEnvelope,
    *,
    event_time_ns: int | None = None,
    detail: str = "",
) -> QuarantineRecord:
    return QuarantineRecord(
        reason=reason,
        signal_type=signal_type,
        topic=envelope.topic,
        partition=envelope.partition,
        offset=envelope.offset,
        kafka_timestamp_ms=envelope.kafka_timestamp_ms,
        event_time_ns=event_time_ns,
        payload_sha256=envelope.payload_sha256,
        payload_bytes=len(envelope.payload),
        detail=detail,
    )


def _decode_logs(envelope: RawEnvelope) -> DecodeOutcome:
    outcome = DecodeOutcome()
    try:
        request = ExportLogsServiceRequest.FromString(envelope.payload)
    except Exception as exc:  # protobuf raises DecodeError; keep reason stable
        outcome.quarantine.append(
            _quarantine("protobuf_decode_error", "log", envelope, detail=type(exc).__name__)
        )
        return outcome

    for resource_logs in request.resource_logs:
        service = _service_name(resource_logs.resource)
        for scope_logs in resource_logs.scope_logs:
            for index, record in enumerate(scope_logs.log_records):
                event_time_ns = record.time_unix_nano or record.observed_time_unix_nano
                problem = _validate_common("log", service, event_time_ns, envelope, index)
                if problem:
                    outcome.quarantine.append(
                        _quarantine(problem, "log", envelope, event_time_ns=event_time_ns)
                    )
                    continue
                severity = "ERROR" if record.severity_number >= SEVERITY_ERROR_MIN else (
                    record.severity_text or "INFO"
                )
                attributes_json = _attributes_json(record.attributes)
                body = _any_value(record.body)
                body_text = body if isinstance(body, str) else json.dumps(body, sort_keys=True)
                signal_id = _signal_id(
                    "log",
                    service,
                    event_time_ns,
                    _hex_or_none(record.trace_id),
                    _hex_or_none(record.span_id),
                    f"{severity}|{body_text}|{attributes_json}",
                )
                outcome.records.append(
                    DecodedRecord(
                        signal_type="log",
                        schema_version=SCHEMA_VERSION,
                        service_name=service,
                        event_time_ns=event_time_ns,
                        trace_id=_hex_or_none(record.trace_id),
                        span_id=_hex_or_none(record.span_id),
                        parent_span_id=None,
                        severity=severity,
                        status=None,
                        name=body_text[:512],
                        metric_name=None,
                        metric_kind=None,
                        metric_value=None,
                        duration_ms=None,
                        signal_id=signal_id,
                        attributes_json=attributes_json,
                    )
                )
    return outcome


def _metric_points(metric):
    for kind in ("sum", "gauge", "histogram", "exponential_histogram", "summary"):
        data = getattr(metric, kind)
        if metric.HasField(kind) if hasattr(metric, "HasField") else data is not None:
            if data is None:
                continue
            yield kind, data


def _point_value(kind: str, point) -> float | None:
    if kind in {"sum", "gauge"}:
        if point.HasField("as_double"):
            return float(point.as_double)
        if point.HasField("as_int"):
            return float(point.as_int)
        return None
    if kind in {"histogram", "exponential_histogram", "summary"}:
        return float(point.count)
    return None


def _decode_metrics(envelope: RawEnvelope) -> DecodeOutcome:
    outcome = DecodeOutcome()
    try:
        request = ExportMetricsServiceRequest.FromString(envelope.payload)
    except Exception as exc:
        outcome.quarantine.append(
            _quarantine("protobuf_decode_error", "metric", envelope, detail=type(exc).__name__)
        )
        return outcome

    for resource_metrics in request.resource_metrics:
        service = _service_name(resource_metrics.resource)
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                for kind, data in _metric_points(metric):
                    for point in data.data_points:
                        event_time_ns = point.time_unix_nano
                        problem = _validate_common("metric", service, event_time_ns, envelope, 0)
                        if problem:
                            outcome.quarantine.append(
                                _quarantine(
                                    problem, "metric", envelope, event_time_ns=event_time_ns
                                )
                            )
                            continue
                        attributes_json = _attributes_json(point.attributes)
                        signal_id = _signal_id(
                            "metric",
                            service,
                            event_time_ns,
                            None,
                            None,
                            f"{metric.name}|{kind}|{attributes_json}",
                        )
                        outcome.records.append(
                            DecodedRecord(
                                signal_type="metric",
                                schema_version=SCHEMA_VERSION,
                                service_name=service,
                                event_time_ns=event_time_ns,
                                trace_id=None,
                                span_id=None,
                                parent_span_id=None,
                                severity=None,
                                status=None,
                                name=metric.name,
                                metric_name=metric.name,
                                metric_kind=kind,
                                metric_value=_point_value(kind, point),
                                duration_ms=None,
                                signal_id=signal_id,
                                attributes_json=attributes_json,
                            )
                        )
    return outcome


def _decode_traces(envelope: RawEnvelope) -> DecodeOutcome:
    outcome = DecodeOutcome()
    try:
        request = ExportTraceServiceRequest.FromString(envelope.payload)
    except Exception as exc:
        outcome.quarantine.append(
            _quarantine("protobuf_decode_error", "trace", envelope, detail=type(exc).__name__)
        )
        return outcome

    for resource_spans in request.resource_spans:
        service = _service_name(resource_spans.resource)
        for scope_spans in resource_spans.scope_spans:
            for span in scope_spans.spans:
                event_time_ns = span.start_time_unix_nano
                problem = _validate_common("trace", service, event_time_ns, envelope, 0)
                if problem:
                    outcome.quarantine.append(
                        _quarantine(problem, "trace", envelope, event_time_ns=event_time_ns)
                    )
                    continue
                status = "UNSET"
                if span.status.code == 1:
                    status = "OK"
                elif span.status.code == 2:
                    status = "ERROR"
                end_ns = span.end_time_unix_nano or event_time_ns
                duration_ms = max(0.0, (end_ns - event_time_ns) / 1_000_000)
                attributes_json = _attributes_json(span.attributes)
                signal_id = _signal_id(
                    "trace",
                    service,
                    event_time_ns,
                    _hex_or_none(span.trace_id),
                    _hex_or_none(span.span_id),
                    span.name,
                )
                outcome.records.append(
                    DecodedRecord(
                        signal_type="trace",
                        schema_version=SCHEMA_VERSION,
                        service_name=service,
                        event_time_ns=event_time_ns,
                        trace_id=_hex_or_none(span.trace_id),
                        span_id=_hex_or_none(span.span_id),
                        parent_span_id=_hex_or_none(span.parent_span_id),
                        severity=None,
                        status=status,
                        name=span.name,
                        metric_name=None,
                        metric_kind=None,
                        metric_value=None,
                        duration_ms=duration_ms,
                        signal_id=signal_id,
                        attributes_json=attributes_json,
                    )
                )
    return outcome


def decode_message(envelope: RawEnvelope) -> DecodeOutcome:
    signal = envelope.signal_type
    if signal == "log":
        return _decode_logs(envelope)
    if signal == "metric":
        return _decode_metrics(envelope)
    if signal == "trace":
        return _decode_traces(envelope)
    raise DecodeError(f"unsupported signal: {signal}")


def _signal_id(
    signal_type: str,
    service: str,
    event_time_ns: int,
    trace_id: str | None,
    span_id: str | None,
    discriminator: str,
) -> str:
    material = "|".join(
        [
            SCHEMA_VERSION,
            signal_type,
            service,
            str(event_time_ns),
            trace_id or "",
            span_id or "",
            discriminator,
        ]
    )
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def window_start_ms(event_time_ns: int, window_size_ms: int) -> int:
    event_ms = event_time_ns // 1_000_000
    return event_ms - (event_ms % window_size_ms)


def is_too_late(window_end_ms: int, watermark_ms: int, allowed_lateness_ms: int) -> bool:
    return window_end_ms + allowed_lateness_ms <= watermark_ms


def reference_aggregate(
    records: Iterable[DecodedRecord],
    *,
    window_size_ms: int,
    allowed_lateness_ms: int,
    watermark_ms: int,
) -> tuple[list[AggregateRecord], list[DecodedRecord]]:
    """Deterministic reference model for the Flink window contract."""
    buckets: dict[tuple[int, str, str], list[int]] = {}
    late: list[DecodedRecord] = []
    for record in records:
        start = window_start_ms(record.event_time_ns, window_size_ms)
        end = start + window_size_ms
        if is_too_late(end, watermark_ms, allowed_lateness_ms):
            late.append(record)
            continue
        key = (start, record.service_name, record.signal_type)
        counts = buckets.setdefault(key, [0, 0, 0, 0, 0])
        counts[0] += 1
        if record.severity == "ERROR" or record.status == "ERROR":
            counts[1] += 1
        if record.signal_type == "trace":
            counts[2] += 1
        elif record.signal_type == "log":
            counts[3] += 1
        else:
            counts[4] += 1
    aggregates = [
        AggregateRecord(
            window_start_ms=start,
            window_end_ms=start + window_size_ms,
            service_name=service,
            signal_type=signal,
            record_count=counts[0],
            error_count=counts[1],
            trace_count=counts[2],
            log_count=counts[3],
            metric_count=counts[4],
        )
        for (start, service, signal), counts in sorted(buckets.items())
    ]
    return aggregates, late
