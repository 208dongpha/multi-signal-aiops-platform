"""Phase 3 PyFlink job: Kafka OTLP -> raw Iceberg, decode/quarantine, event-time curated tables.

Run inside the Phase 3 Flink image. The job uses Flink's Iceberg connector with a
Polaris REST catalog and an S3-compatible local object store. The raw SQL path
preserves Kafka payload bytes and provenance independently of decoding; malformed
or unsupported records go to quarantine with source metadata only (never the payload).
"""

from __future__ import annotations

import os
import sys
import uuid
from datetime import datetime, timezone

from pyflink.common import Row, Types
from pyflink.common.time import Time
from pyflink.datastream import (
    CheckpointingMode,
    KeyedProcessFunction,
    StreamExecutionEnvironment,
)
from pyflink.datastream.state import MapStateDescriptor, StateTtlConfig, ValueStateDescriptor
from pyflink.table import DataTypes, EnvironmentSettings, Schema, StreamTableEnvironment

from phase3.contracts import (
    SCHEMA_VERSION,
    DecodedRecord,
    RawEnvelope,
    decode_message,
)

TOPICS = {
    "log": "aiops.otlp.logs.v1",
    "metric": "aiops.otlp.metrics.v1",
    "trace": "aiops.otlp.traces.v1",
}

ROW_FIELDS = [
    "kind",
    "signal_type",
    "service_name",
    "event_time_ns",
    "trace_id",
    "span_id",
    "parent_span_id",
    "severity",
    "status",
    "name",
    "metric_name",
    "metric_kind",
    "metric_value",
    "duration_ms",
    "signal_id",
    "attributes_json",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp_ms",
    "payload_sha256",
    "payload_bytes",
    "reason",
    "detail",
]

ROW_TYPE = Types.ROW_NAMED(
    ROW_FIELDS,
    [
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.LONG(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.DOUBLE(),
        Types.DOUBLE(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.INT(),
        Types.LONG(),
        Types.LONG(),
        Types.STRING(),
        Types.LONG(),
        Types.STRING(),
        Types.STRING(),
    ],
)

AGG_FIELDS = [
    "window_start",
    "window_end",
    "service_name",
    "signal_type",
    "record_count",
    "error_count",
    "trace_count",
    "log_count",
    "metric_count",
    "schema_version",
]

AGG_TYPE = Types.ROW_NAMED(
    AGG_FIELDS,
    [
        Types.LONG(),
        Types.LONG(),
        Types.STRING(),
        Types.STRING(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
        Types.STRING(),
    ],
)

QUARANTINE_TYPE = Types.ROW_NAMED(
    [
        "reason",
        "signal_type",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "event_time",
        "payload_sha256",
        "payload_bytes",
        "detail",
        "quarantined_at",
        "schema_version",
    ],
    [
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.INT(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
        Types.STRING(),
        Types.LONG(),
        Types.STRING(),
        Types.LONG(),
        Types.STRING(),
    ],
)


def env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def epoch_millis(value) -> int:
    if hasattr(value, "to_epoch_milli"):
        return value.to_epoch_milli()
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return int(value.timestamp() * 1000)


class DecodeFlatMap:
    def __init__(self, signal_type: str):
        self.signal_type = signal_type

    def __call__(self, value: Row):
        payload = value[0]
        partition = value[1]
        offset = value[2]
        kafka_ts = value[3]
        kafka_ms = epoch_millis(kafka_ts)
        envelope = RawEnvelope(
            topic=TOPICS[self.signal_type],
            partition=partition,
            offset=offset,
            kafka_timestamp_ms=kafka_ms,
            payload=bytes(payload),
        )
        try:
            outcome = decode_message(envelope)
        except Exception as exc:  # never kill the worker on one bad message
            yield _quarantine_row(
                reason="decode_exception",
                signal_type=self.signal_type,
                topic=envelope.topic,
                partition=envelope.partition,
                offset=envelope.offset,
                kafka_timestamp_ms=envelope.kafka_timestamp_ms,
                event_time_ns=None,
                payload_sha256=envelope.payload_sha256,
                payload_bytes=len(envelope.payload),
                detail=type(exc).__name__,
            )
            return
        for record in outcome.records:
            yield _valid_row(record, envelope)
        for item in outcome.quarantine:
            yield _quarantine_row(
                reason=item.reason,
                signal_type=item.signal_type,
                topic=item.topic,
                partition=item.partition,
                offset=item.offset,
                kafka_timestamp_ms=item.kafka_timestamp_ms,
                event_time_ns=item.event_time_ns,
                payload_sha256=item.payload_sha256,
                payload_bytes=item.payload_bytes,
                detail=item.detail,
            )


def _valid_row(record: DecodedRecord, envelope: RawEnvelope) -> Row:
    return Row(
        "valid",
        record.signal_type,
        record.service_name,
        record.event_time_ns,
        record.trace_id,
        record.span_id,
        record.parent_span_id,
        record.severity,
        record.status,
        record.name,
        record.metric_name,
        record.metric_kind,
        record.metric_value,
        record.duration_ms,
        record.signal_id,
        record.attributes_json,
        envelope.topic,
        envelope.partition,
        envelope.offset,
        envelope.kafka_timestamp_ms,
        envelope.payload_sha256,
        len(envelope.payload),
        None,
        None,
    )


def _quarantine_row(
    *,
    reason: str,
    signal_type: str,
    topic: str,
    partition: int,
    offset: int,
    kafka_timestamp_ms: int,
    event_time_ns: int | None,
    payload_sha256: str,
    payload_bytes: int,
    detail: str,
) -> Row:
    return Row(
        "quarantine",
        signal_type,
        None,
        event_time_ns,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        topic,
        partition,
        offset,
        kafka_timestamp_ms,
        payload_sha256,
        payload_bytes,
        reason,
        detail,
    )


class DedupFunction(KeyedProcessFunction):
    def __init__(self, ttl_minutes: int):
        self.ttl_minutes = ttl_minutes
        self.seen = None

    def __getstate__(self):
        return {"ttl_minutes": self.ttl_minutes}

    def __setstate__(self, state):
        self.ttl_minutes = state["ttl_minutes"]
        self.seen = None

    def open(self, runtime_context):
        ttl = (
            StateTtlConfig.new_builder(Time.minutes(self.ttl_minutes))
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .build()
        )
        descriptor = ValueStateDescriptor("seen-signal", Types.BOOLEAN())
        descriptor.enable_time_to_live(ttl)
        self.seen = runtime_context.get_state(descriptor)

    def process_element(self, value, ctx):
        if self.seen.value() is None:
            self.seen.update(True)
            yield value


class LateDetector(KeyedProcessFunction):
    def __init__(self, window_ms: int, lateness_ms: int):
        self.window_ms = window_ms
        self.lateness_ms = lateness_ms

    def process_element(self, row, ctx):
        event_ms = row[3] // 1_000_000
        end = event_ms - (event_ms % self.window_ms) + self.window_ms
        watermark = ctx.timer_service().current_watermark()
        if watermark is not None and end + self.lateness_ms <= watermark:
            yield row


class TumblingAggregate(KeyedProcessFunction):
    def __init__(self, window_ms: int, lateness_ms: int):
        self.window_ms = window_ms
        self.lateness_ms = lateness_ms
        self.windows = None

    def __getstate__(self):
        return {"window_ms": self.window_ms, "lateness_ms": self.lateness_ms}

    def __setstate__(self, state):
        self.window_ms = state["window_ms"]
        self.lateness_ms = state["lateness_ms"]
        self.windows = None

    def open(self, runtime_context):
        self.windows = runtime_context.get_map_state(
            MapStateDescriptor(
                "window-counts",
                Types.LONG(),
                Types.TUPLE(
                    [
                        Types.LONG(),
                        Types.LONG(),
                        Types.LONG(),
                        Types.LONG(),
                        Types.LONG(),
                    ]
                ),
            )
        )

    def process_element(self, row, ctx):
        event_ms = row[3] // 1_000_000
        start = event_ms - (event_ms % self.window_ms)
        end = start + self.window_ms
        watermark = ctx.timer_service().current_watermark()
        if watermark is not None and end + self.lateness_ms <= watermark:
            return
        counts = self.windows.get(start) or (0, 0, 0, 0, 0)
        total, errors, traces, logs, metrics = counts
        total += 1
        if row[7] == "ERROR" or row[8] == "ERROR":
            errors += 1
        if row[1] == "trace":
            traces += 1
        elif row[1] == "log":
            logs += 1
        else:
            metrics += 1
        self.windows.put(start, (total, errors, traces, logs, metrics))
        ctx.timer_service().register_event_time_timer(end + self.lateness_ms)

    def on_timer(self, timestamp, ctx):
        start = timestamp - self.lateness_ms - self.window_ms
        counts = self.windows.get(start)
        if counts is None:
            return
        service, signal = ctx.get_current_key().split("|", 1)
        self.windows.remove(start)
        yield Row(
            start,
            start + self.window_ms,
            service,
            signal,
            counts[0],
            counts[1],
            counts[2],
            counts[3],
            counts[4],
            SCHEMA_VERSION,
        )


def _kafka_table(
    t_env: StreamTableEnvironment,
    table_name: str,
    signal_type: str,
    group_id: str,
    bounded: bool,
    watermark_seconds: int | None = None,
) -> None:
    bounded_option = (
        ",\n  'scan.bounded.mode' = 'latest-offset'\n" if bounded else "\n"
    )
    # Kafka record timestamp is the watermark source: the Python timestamp
    # assigner never emitted watermarks on this path, so the watermark is
    # declared in DDL and generated by the Java source operator.
    watermark_ddl = (
        f",\n  WATERMARK FOR event_ts AS event_ts - INTERVAL '{watermark_seconds}' SECOND\n"
        if watermark_seconds is not None
        else "\n"
    )
    t_env.execute_sql(
        f"""
CREATE TEMPORARY TABLE {table_name} (
  payload BYTES,
  `partition` INT METADATA FROM 'partition' VIRTUAL,
  `offset` BIGINT METADATA FROM 'offset' VIRTUAL,
  event_ts TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL{watermark_ddl}) WITH (
  'connector' = 'kafka',
  'topic' = '{TOPICS[signal_type]}',
  'properties.bootstrap.servers' = '{os.environ['KAFKA_BOOTSTRAP']}',
  'properties.group.id' = '{group_id}-{table_name}',
  'scan.startup.mode' = '{os.getenv('KAFKA_STARTUP_MODE', 'earliest-offset')}',
  'format' = 'raw'{bounded_option})
"""
    )


def _configure_checkpoints(env: StreamExecutionEnvironment) -> None:
    env.enable_checkpointing(env_int("CHECKPOINT_INTERVAL_MS", 5000), CheckpointingMode.EXACTLY_ONCE)
    env.get_checkpoint_config().set_min_pause_between_checkpoints(1000)
    env.get_checkpoint_config().set_checkpoint_timeout(60000)
    from pyflink.java_gateway import get_gateway

    jvm = get_gateway().jvm
    conf = jvm.org.apache.flink.configuration.Configuration()
    conf.setString("state.checkpoints.dir", os.environ["CHECKPOINT_DIR"])
    conf.setString("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION")
    env._j_stream_execution_environment.configure(conf)


def main() -> None:
    run_id = os.getenv("PIPELINE_RUN_ID") or uuid.uuid4().hex
    bounded = os.getenv("BOUNDED", "0") == "1"
    db = os.getenv("ICEBERG_DB", "phase3")
    restore_from = os.getenv("RESTORE_FROM", "").strip()
    window_seconds = env_int("WINDOW_SECONDS", 10)
    lateness_ms = env_int("ALLOWED_LATENESS_SECONDS", 5) * 1000
    out_of_orderness_seconds = env_int("OUT_OF_ORDERNESS_SECONDS", 5)

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(env_int("PARALLELISM", 1))
    env.set_python_executable(sys.executable)
    _configure_checkpoints(env)
    if restore_from:
        # Flink 2.2 has no public SavepointRestoreSettings setter on the
        # environment; the configuration key is the supported restore path.
        from pyflink.java_gateway import get_gateway

        restore_conf = get_gateway().jvm.org.apache.flink.configuration.Configuration()
        restore_conf.setString("execution.savepoint.path", restore_from)
        restore_conf.setString(
            "execution.savepoint.ignore-unclaimed-state",
            os.getenv("RESTORE_IGNORE_UNCLAIMED_STATE", "false"),
        )
        env._j_stream_execution_environment.configure(restore_conf)
        print(f"phase3 restoring from {restore_from} into {db}", flush=True)

    t_env = StreamTableEnvironment.create(env, EnvironmentSettings.in_streaming_mode())
    t_env.get_config().set("parallelism.default", str(env_int("PARALLELISM", 1)))

    t_env.execute_sql(
        f"""
CREATE CATALOG polaris WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = '{os.environ['POLARIS_URI']}',
  'warehouse' = '{os.environ['POLARIS_WAREHOUSE']}',
  'credential' = '{os.environ['POLARIS_CLIENT_ID']}:{os.environ['POLARIS_CLIENT_SECRET']}',
  'scope' = 'PRINCIPAL_ROLE:ALL',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = '{os.environ['S3_ENDPOINT']}',
  's3.path-style-access' = 'true',
  's3.access-key-id' = '{os.environ['S3_ACCESS_KEY']}',
  's3.secret-access-key' = '{os.environ['S3_SECRET_KEY']}'
)
"""
    )
    t_env.execute_sql(f"CREATE DATABASE IF NOT EXISTS polaris.{db}")

    t_env.execute_sql(
        f"""
CREATE TABLE IF NOT EXISTS polaris.{db}.`raw` (
  schema_version STRING,
  signal_type STRING,
  kafka_topic STRING,
  kafka_partition INT,
  kafka_offset BIGINT,
  kafka_timestamp TIMESTAMP_LTZ(3),
  arrived_at TIMESTAMP_LTZ(3),
  payload_b64 STRING,
  payload_sha256 STRING,
  payload_bytes BIGINT
) PARTITIONED BY (signal_type)
"""
    )
    t_env.execute_sql(
        f"""
CREATE TABLE IF NOT EXISTS polaris.{db}.quarantine (
  reason STRING,
  signal_type STRING,
  kafka_topic STRING,
  kafka_partition INT,
  kafka_offset BIGINT,
  kafka_timestamp TIMESTAMP_LTZ(3),
  event_time TIMESTAMP_LTZ(3),
  payload_sha256 STRING,
  payload_bytes BIGINT,
  detail STRING,
  quarantined_at TIMESTAMP_LTZ(3),
  schema_version STRING
) PARTITIONED BY (signal_type)
"""
    )
    t_env.execute_sql(
        f"""
CREATE TABLE IF NOT EXISTS polaris.{db}.curated (
  window_start TIMESTAMP_LTZ(3),
  window_end TIMESTAMP_LTZ(3),
  service_name STRING,
  signal_type STRING,
  record_count BIGINT,
  error_count BIGINT,
  trace_count BIGINT,
  log_count BIGINT,
  metric_count BIGINT,
  schema_version STRING
) PARTITIONED BY (signal_type)
"""
    )

    run_now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    decoded_streams = []

    for signal_type in TOPICS:
        _kafka_table(
            t_env, f"kafka_raw_{signal_type}", signal_type,
            os.getenv("KAFKA_GROUP_ID", "aiops-phase3"), bounded,
        )
        _kafka_table(
            t_env, f"kafka_dec_{signal_type}", signal_type,
            os.getenv("KAFKA_GROUP_ID", "aiops-phase3"), bounded,
            watermark_seconds=out_of_orderness_seconds,
        )
        table = t_env.from_path(f"kafka_dec_{signal_type}")
        stream = t_env.to_data_stream(table)
        decoded_streams.append(stream.flat_map(DecodeFlatMap(signal_type), ROW_TYPE))

    raw_table = t_env.sql_query(
        """
SELECT '3.0' AS schema_version, 'log' AS signal_type, 'aiops.otlp.logs.v1' AS kafka_topic,
       `partition`, `offset`, event_ts AS kafka_timestamp, CURRENT_TIMESTAMP AS arrived_at,
       payload_b64 AS payload_b64,
       SHA256(payload_b64) AS payload_sha256,
       CAST((CHAR_LENGTH(payload_b64) / 4) * 3 -
            CASE WHEN RIGHT(payload_b64, 2) = '==' THEN 2
                 WHEN RIGHT(payload_b64, 1) = '=' THEN 1 ELSE 0 END AS BIGINT) AS payload_bytes
FROM (SELECT `partition`, `offset`, event_ts, TO_BASE64(payload) AS payload_b64 FROM kafka_raw_log)
UNION ALL
SELECT '3.0', 'metric', 'aiops.otlp.metrics.v1',
       `partition`, `offset`, event_ts, CURRENT_TIMESTAMP,
       payload_b64, SHA256(payload_b64),
       CAST((CHAR_LENGTH(payload_b64) / 4) * 3 -
            CASE WHEN RIGHT(payload_b64, 2) = '==' THEN 2
                 WHEN RIGHT(payload_b64, 1) = '=' THEN 1 ELSE 0 END AS BIGINT)
FROM (SELECT `partition`, `offset`, event_ts, TO_BASE64(payload) AS payload_b64 FROM kafka_raw_metric)
UNION ALL
SELECT '3.0', 'trace', 'aiops.otlp.traces.v1',
       `partition`, `offset`, event_ts, CURRENT_TIMESTAMP,
       payload_b64, SHA256(payload_b64),
       CAST((CHAR_LENGTH(payload_b64) / 4) * 3 -
            CASE WHEN RIGHT(payload_b64, 2) = '==' THEN 2
                 WHEN RIGHT(payload_b64, 1) = '=' THEN 1 ELSE 0 END AS BIGINT)
FROM (SELECT `partition`, `offset`, event_ts, TO_BASE64(payload) AS payload_b64 FROM kafka_raw_trace)
"""
    )

    decoded_ds = decoded_streams[0].union(*decoded_streams[1:])
    valid_ds = decoded_ds.filter(lambda row: row[0] == "valid")
    quarantine_base = decoded_ds.filter(lambda row: row[0] == "quarantine")

    # Quarantine is derived from the full decoded stream; malformed/unsupported
    # messages remain in raw and never lose their Kafka provenance. Timestamps
    # cross the Python boundary as epoch millis and are converted in SQL: the
    # DataStream->Table converter cannot accept SQL_TIMESTAMP datetimes for a
    # TIMESTAMP/TIMESTAMP_LTZ column.
    quarantine_ds = quarantine_base.map(
        lambda row: Row(
            row[22],
            row[1],
            row[16],
            row[17],
            row[18],
            row[19],
            row[3] // 1_000_000 if row[3] else None,
            row[20],
            row[21],
            row[23],
            run_now_ms,
            SCHEMA_VERSION,
        ),
        QUARANTINE_TYPE,
    )
    quarantine_raw = t_env.from_data_stream(
        quarantine_ds,
        Schema.new_builder()
        .column("reason", DataTypes.STRING())
        .column("signal_type", DataTypes.STRING())
        .column("kafka_topic", DataTypes.STRING())
        .column("kafka_partition", DataTypes.INT())
        .column("kafka_offset", DataTypes.BIGINT())
        .column("kafka_timestamp", DataTypes.BIGINT())
        .column("event_time", DataTypes.BIGINT())
        .column("payload_sha256", DataTypes.STRING())
        .column("payload_bytes", DataTypes.BIGINT())
        .column("detail", DataTypes.STRING())
        .column("quarantined_at", DataTypes.BIGINT())
        .column("schema_version", DataTypes.STRING())
        .build(),
    )
    t_env.create_temporary_view("quarantine_raw", quarantine_raw)
    quarantine_table = t_env.sql_query(
        """
SELECT reason, signal_type, kafka_topic, kafka_partition, kafka_offset,
       TO_TIMESTAMP_LTZ(kafka_timestamp, 3) AS kafka_timestamp,
       TO_TIMESTAMP_LTZ(event_time, 3) AS event_time,
       payload_sha256, payload_bytes, detail,
       TO_TIMESTAMP_LTZ(quarantined_at, 3) AS quarantined_at,
       schema_version
FROM quarantine_raw
"""
    )

    deduped = (
        valid_ds.key_by(lambda row: row[14])
        .process(DedupFunction(env_int("DEDUP_TTL_MINUTES", 10)), ROW_TYPE)
    )
    aggregates = deduped.key_by(lambda row: f"{row[2]}|{row[1]}").process(
        TumblingAggregate(window_seconds * 1000, lateness_ms), AGG_TYPE
    )
    late_rows = deduped.key_by(lambda row: f"{row[2]}|{row[1]}").process(
        LateDetector(window_seconds * 1000, lateness_ms), ROW_TYPE
    ).map(
        lambda row: Row(
            "too_late",
            row[1],
            row[16],
            row[17],
            row[18],
            row[19],
            row[3] // 1_000_000 if row[3] else None,
            row[20],
            row[21],
            "event arrived after allowed lateness; raw remains replayable",
            run_now_ms,
            SCHEMA_VERSION,
        ),
        QUARANTINE_TYPE,
    )
    late_raw = t_env.from_data_stream(
        late_rows,
        Schema.new_builder()
        .column("reason", DataTypes.STRING())
        .column("signal_type", DataTypes.STRING())
        .column("kafka_topic", DataTypes.STRING())
        .column("kafka_partition", DataTypes.INT())
        .column("kafka_offset", DataTypes.BIGINT())
        .column("kafka_timestamp", DataTypes.BIGINT())
        .column("event_time", DataTypes.BIGINT())
        .column("payload_sha256", DataTypes.STRING())
        .column("payload_bytes", DataTypes.BIGINT())
        .column("detail", DataTypes.STRING())
        .column("quarantined_at", DataTypes.BIGINT())
        .column("schema_version", DataTypes.STRING())
        .build(),
    )
    t_env.create_temporary_view("late_raw", late_raw)
    late_table = t_env.sql_query(
        """
SELECT reason, signal_type, kafka_topic, kafka_partition, kafka_offset,
       TO_TIMESTAMP_LTZ(kafka_timestamp, 3) AS kafka_timestamp,
       TO_TIMESTAMP_LTZ(event_time, 3) AS event_time,
       payload_sha256, payload_bytes, detail,
       TO_TIMESTAMP_LTZ(quarantined_at, 3) AS quarantined_at,
       schema_version
FROM late_raw
"""
    )

    agg_raw = t_env.from_data_stream(
        aggregates,
        Schema.new_builder()
        .column("window_start", DataTypes.BIGINT())
        .column("window_end", DataTypes.BIGINT())
        .column("service_name", DataTypes.STRING())
        .column("signal_type", DataTypes.STRING())
        .column("record_count", DataTypes.BIGINT())
        .column("error_count", DataTypes.BIGINT())
        .column("trace_count", DataTypes.BIGINT())
        .column("log_count", DataTypes.BIGINT())
        .column("metric_count", DataTypes.BIGINT())
        .column("schema_version", DataTypes.STRING())
        .build(),
    )
    t_env.create_temporary_view("agg_raw", agg_raw)
    agg_table = t_env.sql_query(
        """
SELECT TO_TIMESTAMP_LTZ(window_start, 3) AS window_start,
       TO_TIMESTAMP_LTZ(window_end, 3) AS window_end,
       service_name, signal_type, record_count, error_count,
       trace_count, log_count, metric_count, schema_version
FROM agg_raw
"""
    )

    statement_set = t_env.create_statement_set()
    statement_set.add_insert(f"polaris.{db}.`raw`", raw_table)
    statement_set.add_insert(f"polaris.{db}.quarantine", quarantine_table)
    statement_set.add_insert(f"polaris.{db}.quarantine", late_table)
    statement_set.add_insert(f"polaris.{db}.curated", agg_table)
    result = statement_set.execute()
    client = result.get_job_client()
    if client is not None:
        print(f"phase3 job id={client.get_job_id()} run_id={run_id}", flush=True)
    print(f"phase3 job submitted run_id={run_id} bounded={bounded} db={db}", flush=True)
    result.wait()
    print("phase3 job finished", flush=True)


if __name__ == "__main__":
    main()
