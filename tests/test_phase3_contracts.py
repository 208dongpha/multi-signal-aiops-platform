import unittest
from pathlib import Path

from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, KeyValue
from opentelemetry.proto.logs.v1.logs_pb2 import LogRecord, ResourceLogs, ScopeLogs
from opentelemetry.proto.metrics.v1.metrics_pb2 import (
    Metric,
    NumberDataPoint,
    ResourceMetrics,
    ScopeMetrics,
    Sum,
)
from opentelemetry.proto.resource.v1.resource_pb2 import Resource
from opentelemetry.proto.trace.v1.trace_pb2 import ResourceSpans, ScopeSpans, Span, Status

from phase3.contracts import (
    RawEnvelope,
    decode_message,
    reference_aggregate,
    window_start_ms,
)

BASE_NS = 1_700_000_000_000_000_000
TRACE_ID = bytes.fromhex("11" * 16)
SPAN_ID = bytes.fromhex("22" * 8)


def _resource(service: str | None = "gateway") -> Resource:
    if service is None:
        return Resource()
    return Resource(attributes=[KeyValue(key="service.name", value=AnyValue(string_value=service))])


def _log_payload(service: str | None = "gateway", event_time_ns: int = BASE_NS) -> bytes:
    request = ExportLogsServiceRequest(
        resource_logs=[
            ResourceLogs(
                resource=_resource(service),
                scope_logs=[
                    ScopeLogs(
                        log_records=[
                            LogRecord(
                                time_unix_nano=event_time_ns,
                                severity_number=9,
                                severity_text="INFO",
                                body=AnyValue(string_value="request completed"),
                                trace_id=TRACE_ID,
                                span_id=SPAN_ID,
                            )
                        ]
                    )
                ],
            )
        ]
    )
    return request.SerializeToString()


def _metric_payload(service: str | None = "gateway", event_time_ns: int = BASE_NS) -> bytes:
    request = ExportMetricsServiceRequest(
        resource_metrics=[
            ResourceMetrics(
                resource=_resource(service),
                scope_metrics=[
                    ScopeMetrics(
                        metrics=[
                            Metric(
                                name="http.server.request.count",
                                sum=Sum(
                                    data_points=[
                                        NumberDataPoint(
                                            time_unix_nano=event_time_ns,
                                            as_int=7,
                                        )
                                    ]
                                ),
                            )
                        ]
                    )
                ],
            )
        ]
    )
    return request.SerializeToString()


def _trace_payload(service: str | None = "gateway", event_time_ns: int = BASE_NS) -> bytes:
    request = ExportTraceServiceRequest(
        resource_spans=[
            ResourceSpans(
                resource=_resource(service),
                scope_spans=[
                    ScopeSpans(
                        spans=[
                            Span(
                                trace_id=TRACE_ID,
                                span_id=SPAN_ID,
                                name="gateway server request",
                                start_time_unix_nano=event_time_ns,
                                end_time_unix_nano=event_time_ns + 25_000_000,
                                status=Status(code=2),
                            )
                        ]
                    )
                ],
            )
        ]
    )
    return request.SerializeToString()


def _envelope(topic: str, payload: bytes, offset: int = 0) -> RawEnvelope:
    return RawEnvelope(
        topic=topic,
        partition=0,
        offset=offset,
        kafka_timestamp_ms=BASE_NS // 1_000_000,
        payload=payload,
        arrived_at_ms=BASE_NS // 1_000_000,
    )


class Phase3ContractTests(unittest.TestCase):
    def test_valid_log_is_normalized_with_trace_and_service(self):
        outcome = decode_message(_envelope("aiops.otlp.logs.v1", _log_payload()))
        self.assertEqual(outcome.quarantine, [])
        self.assertEqual(len(outcome.records), 1)
        record = outcome.records[0]
        self.assertEqual(record.signal_type, "log")
        self.assertEqual(record.service_name, "gateway")
        self.assertEqual(record.event_time_ns, BASE_NS)
        self.assertEqual(record.trace_id, TRACE_ID.hex())
        self.assertEqual(record.span_id, SPAN_ID.hex())
        self.assertEqual(record.severity, "INFO")
        self.assertEqual(len(record.signal_id), 64)

    def test_malformed_protobuf_is_quarantined_not_crashing(self):
        outcome = decode_message(_envelope("aiops.otlp.logs.v1", b"\xff\x00\xff"))
        self.assertEqual(outcome.records, [])
        self.assertEqual(len(outcome.quarantine), 1)
        self.assertEqual(outcome.quarantine[0].reason, "protobuf_decode_error")
        self.assertEqual(outcome.quarantine[0].offset, 0)

    def test_missing_service_and_event_time_are_quarantined(self):
        missing_service = decode_message(
            _envelope("aiops.otlp.logs.v1", _log_payload(service=None))
        )
        self.assertEqual(missing_service.quarantine[0].reason, "missing_service_name")

        missing_time = decode_message(
            _envelope("aiops.otlp.traces.v1", _trace_payload(event_time_ns=0))
        )
        self.assertEqual(missing_time.quarantine[0].reason, "missing_event_time")

    def test_metric_points_are_counted_as_records_not_delta_sum(self):
        outcome = decode_message(_envelope("aiops.otlp.metrics.v1", _metric_payload()))
        self.assertEqual(outcome.quarantine, [])
        self.assertEqual(len(outcome.records), 1)
        record = outcome.records[0]
        self.assertEqual(record.signal_type, "metric")
        self.assertEqual(record.metric_name, "http.server.request.count")
        self.assertEqual(record.metric_kind, "sum")
        self.assertEqual(record.metric_value, 7.0)

    def test_trace_status_duration_and_parent_are_preserved(self):
        outcome = decode_message(_envelope("aiops.otlp.traces.v1", _trace_payload()))
        record = outcome.records[0]
        self.assertEqual(record.signal_type, "trace")
        self.assertEqual(record.status, "ERROR")
        self.assertEqual(record.duration_ms, 25.0)
        self.assertIsNone(record.parent_span_id)

    def test_producer_retry_duplicate_has_same_signal_id(self):
        first = decode_message(_envelope("aiops.otlp.logs.v1", _log_payload(), offset=1))
        second = decode_message(_envelope("aiops.otlp.logs.v1", _log_payload(), offset=9))
        self.assertNotEqual(
            _envelope("aiops.otlp.logs.v1", _log_payload(), offset=1).source_id,
            _envelope("aiops.otlp.logs.v1", _log_payload(), offset=9).source_id,
        )
        self.assertEqual(first.records[0].signal_id, second.records[0].signal_id)

    def test_window_and_late_reference_model(self):
        window_size_ms = 10_000
        records = decode_message(
            _envelope("aiops.otlp.logs.v1", _log_payload(), offset=1)
        ).records + decode_message(
            _envelope("aiops.otlp.traces.v1", _trace_payload(), offset=2)
        ).records
        aggregates, late = reference_aggregate(
            records,
            window_size_ms=window_size_ms,
            allowed_lateness_ms=5_000,
            watermark_ms=BASE_NS // 1_000_000,
        )
        self.assertEqual(len(aggregates), 2)
        self.assertEqual(sum(item.record_count for item in aggregates), 2)
        self.assertEqual(late, [])

        old_record = decode_message(
            _envelope(
                "aiops.otlp.logs.v1",
                _log_payload(event_time_ns=BASE_NS - 60_000_000_000),
                offset=3,
            )
        ).records[0]
        _, late = reference_aggregate(
            [old_record],
            window_size_ms=window_size_ms,
            allowed_lateness_ms=5_000,
            watermark_ms=BASE_NS // 1_000_000,
        )
        self.assertEqual(len(late), 1)
        self.assertEqual(window_start_ms(BASE_NS, window_size_ms) % window_size_ms, 0)


class Phase3SourceContractTests(unittest.TestCase):
    def test_raw_projection_is_sql_only_and_pipelines_union_after_windows(self):
        source = (Path(__file__).resolve().parents[1] / "phase3" / "job.py").read_text(
            encoding="utf-8"
        )
        self.assertIn("kafka_raw_{signal_type}", source)
        self.assertIn("kafka_dec_{signal_type}", source)
        self.assertIn("TO_BASE64(payload)", source)
        self.assertNotIn("_raw_row", source)
        # Each signal keeps its own decode/valid/dedup/late/window pipeline so a
        # silent topic cannot stall another signal's event-time windows.
        self.assertNotIn("decoded_ds = decoded_streams[0].union", source)
        self.assertIn("for signal_type, decoded in zip(TOPICS, decoded_streams)", source)
        self.assertIn("agg_streams.append(aggregates)", source)
        self.assertIn(
            "quarantine_streams.extend([decode_quarantine, late_rows])", source
        )
        # The output union must come after the window aggregate.
        self.assertLess(
            source.index("TumblingAggregate("),
            source.index("aggregates = agg_streams[0].union"),
        )
        # Explicit operator ids keep the new topology stable for future restores.
        self.assertIn('uid(f"phase3-dedup-{signal_type}")', source)
        self.assertIn('uid(f"phase3-window-{signal_type}")', source)
        self.assertIn('uid(f"phase3-late-{signal_type}")', source)

    def test_python_boundary_uses_long_and_sql_watermarks(self):
        source = (Path(__file__).resolve().parents[1] / "phase3" / "job.py").read_text(
            encoding="utf-8"
        )
        # Types.BIG_INT() is java.math.BigInteger, not long; mixing it with
        # Python ints corrupts the worker protocol (EOFException/BigInteger cast).
        self.assertNotIn("Types.BIG_INT()", source)
        # The Python timestamp assigner emitted no watermarks on the unbounded
        # Table->DataStream path, so the source DDL owns the watermark.
        self.assertIn("WATERMARK FOR event_ts AS event_ts - INTERVAL", source)
        # Timestamps cross the Python boundary as epoch millis.
        self.assertIn("TO_TIMESTAMP_LTZ(", source)
        # Isolated replay namespaces and checkpoint restore are explicit.
        self.assertIn('os.getenv("ICEBERG_DB", "phase3")', source)
        self.assertIn('os.getenv("RESTORE_FROM", "")', source)
        self.assertIn("execution.savepoint.path", source)
        # Idleness is not supported on this path; no dead control remains.
        self.assertNotIn("IDLENESS_SECONDS", source)
        self.assertNotIn("with_idleness", source)


if __name__ == "__main__":
    unittest.main()
