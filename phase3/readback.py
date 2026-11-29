"""Read back Phase 3 Iceberg tables and print a JSON summary."""

from __future__ import annotations

import json
import os

from pyflink.table import EnvironmentSettings, TableEnvironment


def main() -> None:
    db = os.getenv("ICEBERG_DB", "phase3")
    t_env = TableEnvironment.create(EnvironmentSettings.in_batch_mode())
    # Iceberg's parquet zstd codec reads Hadoop config after the first mini-cluster
    # job has finished, which trips Flink's classloader leak guard in readback only.
    t_env.get_config().set("classloader.check-leaked-classloader", "false")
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

    queries = {
        "raw_by_signal": (
            f"SELECT signal_type, COUNT(*) AS records FROM polaris.{db}.`raw` GROUP BY signal_type ORDER BY signal_type",
            ["signal_type", "records"],
        ),
        "raw_offsets": (
            f"SELECT signal_type, MIN(kafka_offset) AS min_offset, MAX(kafka_offset) AS max_offset, COUNT(*) AS records FROM polaris.{db}.`raw` GROUP BY signal_type ORDER BY signal_type",
            ["signal_type", "min_offset", "max_offset", "records"],
        ),
        "raw_payload_present": (
            f"SELECT COUNT(*) AS records FROM polaris.{db}.`raw` WHERE payload_b64 IS NOT NULL",
            ["records"],
        ),
        "quarantine_by_reason": (
            f"SELECT reason, COUNT(*) AS records FROM polaris.{db}.quarantine GROUP BY reason ORDER BY reason",
            ["reason", "records"],
        ),
        "curated_by_service": (
            f"SELECT service_name, signal_type, SUM(record_count) AS records, SUM(error_count) AS errors FROM polaris.{db}.curated GROUP BY service_name, signal_type ORDER BY service_name, signal_type",
            ["service_name", "signal_type", "records", "errors"],
        ),
    }
    summary = {}
    for name, (query, fields) in queries.items():
        rows = []
        for row in t_env.execute_sql(query).collect():
            rows.append(dict(zip(fields, row)))
        summary[name] = rows
    print(json.dumps(summary, indent=2, default=str), flush=True)


if __name__ == "__main__":
    main()
