"""Extract Phase 5 features from Phase 3 Iceberg raw OTLP history.

Run inside the Phase 3 Flink image, e.g.:

  python -m phase5.extract_features --db phase5 --out /out/features.jsonl

The extractor reads polaris.<db>.raw, decodes each OTLP payload with the
Phase 3 contracts, and writes versioned per-service/event-time-window rows.
It never reads Phase 0 labels or identifiers into the feature inputs.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyflink.table import EnvironmentSettings, TableEnvironment  # noqa: E402

from phase3.contracts import TOPIC_SIGNALS, RawEnvelope, decode_message  # noqa: E402
from phase5.features import (  # noqa: E402
    DEFAULT_WINDOW_SECONDS,
    FEATURE_VERSION,
    build_feature_rows,
)

TOPIC_BY_SIGNAL = {signal: topic for topic, signal in TOPIC_SIGNALS.items()}


def _catalog(db: str) -> str:
    return f"""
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


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default=os.getenv("ICEBERG_DB", "phase5"))
    parser.add_argument("--out", required=True)
    parser.add_argument("--window-seconds", type=int, default=DEFAULT_WINDOW_SECONDS)
    parser.add_argument(
        "--since-ms",
        type=int,
        default=None,
        help="Only keep decoded records at or after this event-time boundary.",
    )
    parser.add_argument(
        "--until-ms",
        type=int,
        default=None,
        help="Only keep decoded records before this event-time boundary.",
    )
    args = parser.parse_args()
    if (
        args.since_ms is not None
        and args.until_ms is not None
        and args.until_ms <= args.since_ms
    ):
        parser.error("--until-ms must be after --since-ms")

    t_env = TableEnvironment.create(EnvironmentSettings.in_batch_mode())
    t_env.get_config().set("classloader.check-leaked-classloader", "false")
    t_env.execute_sql(_catalog(args.db))
    raw_rows = list(
        t_env.execute_sql(
            f"SELECT signal_type, kafka_offset, payload_b64 FROM polaris.{args.db}.`raw`"
        ).collect()
    )

    records = []
    quarantined = 0
    for row in raw_rows:
        signal = row[0]
        topic = TOPIC_BY_SIGNAL.get(signal)
        if not topic or not row[2]:
            continue
        envelope = RawEnvelope(
            topic=topic,
            partition=0,
            offset=int(row[1]),
            kafka_timestamp_ms=0,
            payload=base64.b64decode(row[2]),
        )
        outcome = decode_message(envelope)
        quarantined += len(outcome.quarantine)
        for record in outcome.records:
            event_ms = int(record.event_time_ns) // 1_000_000
            if args.since_ms is not None and event_ms < args.since_ms:
                continue
            if args.until_ms is not None and event_ms >= args.until_ms:
                continue
            records.append(
                {
                    "service_name": record.service_name,
                    "signal_type": record.signal_type,
                    "event_time_ns": record.event_time_ns,
                    "status": record.status,
                    "duration_ms": record.duration_ms,
                    "name": record.name,
                    "severity": record.severity,
                    "attributes_json": record.attributes_json,
                    "offset": envelope.offset,
                }
            )

    features = build_feature_rows(records, window_seconds=args.window_seconds)
    out_dir = os.path.dirname(os.path.abspath(args.out))
    os.makedirs(out_dir, exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as handle:
        for row in features:
            handle.write(json.dumps(row, sort_keys=True) + "\n")

    summary = {
        "feature_version": FEATURE_VERSION,
        "db": args.db,
        "raw_rows": len(raw_rows),
        "decoded_records": len(records),
        "quarantined_records": quarantined,
        "feature_rows": len(features),
        "services": sorted({row["service_name"] for row in features}),
        "windows": len({row["window_start_ms"] for row in features}),
        "sparse_rows": sum(1 for row in features if row["sparse"]),
        "since_ms": args.since_ms,
        "until_ms": args.until_ms,
        "missing_latency_rows": sum(
            1 for row in features if row["latency_p95_ms"] is None
        ),
    }
    print(json.dumps(summary, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
