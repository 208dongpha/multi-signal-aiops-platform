"""Reproduce the Iceberg curated aggregate from historical raw bytes.

Run inside the Phase 3 Flink image after a bounded job has written an isolated
Iceberg database. It decodes every raw payload, recomputes the 10-second
service/signal window counts, and compares them with the curated table.

  python /job/phase4/history_check.py --db phase4hist --service gateway
"""

from __future__ import annotations

import argparse
import base64
import json
import os
from collections import defaultdict
from datetime import datetime, timezone

from pyflink.table import EnvironmentSettings, TableEnvironment

from phase3.contracts import TOPIC_SIGNALS, RawEnvelope, decode_message

WINDOW_MS = 10_000
TOPIC_BY_SIGNAL = {signal: topic for topic, signal in TOPIC_SIGNALS.items()}


def catalog_config(db: str) -> str:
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
    parser.add_argument("--db", default=os.getenv("ICEBERG_DB", "phase3"))
    parser.add_argument("--service", default="")
    args = parser.parse_args()

    t_env = TableEnvironment.create(EnvironmentSettings.in_batch_mode())
    t_env.get_config().set("classloader.check-leaked-classloader", "false")
    t_env.execute_sql(catalog_config(args.db))

    where = ""
    if args.service:
        escaped = args.service.replace("'", "''")
        where = f" WHERE service_name = '{escaped}'"

    raw_rows = list(
        t_env.execute_sql(
            f"SELECT signal_type, kafka_offset, payload_b64 FROM polaris.{args.db}.`raw`"
        ).collect()
    )
    recomputed: dict[tuple[str, str, int], dict[str, int]] = defaultdict(
        lambda: {"record_count": 0, "error_count": 0, "trace_count": 0, "log_count": 0, "metric_count": 0}
    )
    decoded_records = 0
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
        for record in outcome.records:
            decoded_records += 1
            if args.service and record.service_name != args.service:
                continue
            event_ms = record.event_time_ns // 1_000_000
            window_start = event_ms - (event_ms % WINDOW_MS)
            key = (record.signal_type, record.service_name, window_start)
            counts = recomputed[key]
            counts["record_count"] += 1
            if record.severity == "ERROR" or record.status == "ERROR":
                counts["error_count"] += 1
            if record.signal_type == "trace":
                counts["trace_count"] += 1
            elif record.signal_type == "log":
                counts["log_count"] += 1
            else:
                counts["metric_count"] += 1

    curated_rows = list(
        t_env.execute_sql(
            f"""
SELECT service_name, signal_type, CAST(window_start AS STRING) AS window_start_text,
       record_count, error_count, trace_count, log_count, metric_count
FROM polaris.{args.db}.curated{where}
"""
        ).collect()
    )
    curated = {}
    for row in curated_rows:
        value = row[2]
        if isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            window_start_ms = int(value.timestamp() * 1000)
        else:
            parsed = datetime.fromisoformat(str(value).replace(" ", "T").replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            window_start_ms = int(parsed.timestamp() * 1000)
        key = (row[1], row[0], window_start_ms)
        curated[key] = {
            "record_count": row[3],
            "error_count": row[4],
            "trace_count": row[5],
            "log_count": row[6],
            "metric_count": row[7],
        }

    mismatches = []
    for key in sorted(set(recomputed) | set(curated)):
        if recomputed.get(key) != curated.get(key):
            mismatches.append(
                {"key": list(key), "raw": recomputed.get(key), "curated": curated.get(key)}
            )

    summary = {
        "db": args.db,
        "service": args.service or "*",
        "raw_rows": len(raw_rows),
        "decoded_records": decoded_records,
        "windows": len(curated),
        "status": "PASS" if not mismatches and curated else "FAIL",
        "mismatches": mismatches[:10],
        "raw_windows": len(recomputed),
    }
    print(json.dumps(summary, indent=2, default=str), flush=True)
    return 0 if summary["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
