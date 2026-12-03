"""DuckDB analytical warehouse/lakehouse writer with dynamic schema evolution."""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

from iot_pipeline.models import AlertEvent, QuarantinedRecord, SchemaDiff, TransformedRecord
from iot_pipeline.warehouse.base import (
    CORE_TABLE_COLUMNS,
    WarehouseWriter,
    build_event_row,
    infer_extra_column_types,
    json_type_to_sql,
    sanitize_identifier,
)


class DuckDBWarehouseWriter(WarehouseWriter):
    """Writes micro-batches of transformed IoT telemetry into DuckDB (and optional Parquet)."""

    def __init__(
        self,
        db_path: str | Path,
        table_name: str = "iot_sensor_events",
        parquet_export_dir: str | Path | None = None,
        enable_parquet_snapshot: bool = False,
        max_retries: int = 3,
        retry_backoff_seconds: float = 0.5,
    ) -> None:
        self.db_path = Path(db_path)
        self.table_name = sanitize_identifier(table_name)
        self.parquet_export_dir = Path(parquet_export_dir) if parquet_export_dir else None
        self.enable_parquet_snapshot = enable_parquet_snapshot
        self.max_retries = max_retries
        self.retry_backoff_seconds = retry_backoff_seconds
        self._lock = threading.Lock()
        self._conn: duckdb.DuckDBPyConnection | None = None
        self._known_columns: set[str] = set(CORE_TABLE_COLUMNS)

    def _connect(self) -> duckdb.DuckDBPyConnection:
        if self._conn is None:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            self._conn = duckdb.connect(str(self.db_path))
        return self._conn

    def initialize(self) -> None:
        with self._lock:
            conn = self._connect()
            conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {self.table_name} (
                    event_id VARCHAR PRIMARY KEY,
                    device_id VARCHAR NOT NULL,
                    event_timestamp TIMESTAMPTZ NOT NULL,
                    ingested_at TIMESTAMPTZ NOT NULL,
                    schema_version VARCHAR NOT NULL,
                    temperature_c DOUBLE NOT NULL,
                    temperature_f DOUBLE NOT NULL,
                    humidity_pct DOUBLE NOT NULL,
                    unit VARCHAR NOT NULL,
                    location VARCHAR NOT NULL,
                    alert_level VARCHAR NOT NULL,
                    battery_pct DOUBLE,
                    firmware_version VARCHAR,
                    pressure_hpa DOUBLE,
                    signal_strength_dbm INTEGER,
                    air_quality_index INTEGER,
                    status VARCHAR,
                    latitude DOUBLE,
                    longitude DOUBLE,
                    drift_detected BOOLEAN NOT NULL,
                    type_coerced BOOLEAN NOT NULL,
                    extra_attributes VARCHAR NOT NULL,
                    kafka_topic VARCHAR NOT NULL,
                    kafka_partition INTEGER NOT NULL,
                    kafka_offset BIGINT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_versions (
                    version VARCHAR PRIMARY KEY,
                    schema_json VARCHAR NOT NULL,
                    from_version VARCHAR,
                    added_fields VARCHAR,
                    removed_fields VARCHAR,
                    modified_fields VARCHAR,
                    compatible BOOLEAN NOT NULL,
                    registered_at TIMESTAMPTZ NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS quarantined_events (
                    quarantine_id VARCHAR PRIMARY KEY,
                    failure_category VARCHAR NOT NULL,
                    error_message VARCHAR NOT NULL,
                    raw_payload VARCHAR NOT NULL,
                    schema_version VARCHAR,
                    device_id VARCHAR,
                    kafka_topic VARCHAR NOT NULL,
                    kafka_partition INTEGER NOT NULL,
                    kafka_offset BIGINT NOT NULL,
                    failed_at TIMESTAMPTZ NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pipeline_alerts (
                    alert_id VARCHAR PRIMARY KEY,
                    alert_type VARCHAR NOT NULL,
                    severity VARCHAR NOT NULL,
                    message VARCHAR NOT NULL,
                    details VARCHAR NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL
                );
                """
            )
            existing = conn.execute(
                f"SELECT column_name FROM information_schema.columns WHERE table_name = '{self.table_name}'"
            ).fetchall()
            self._known_columns = {row[0] for row in existing}

    def ensure_evolved_columns(self, new_fields: dict[str, str]) -> list[str]:
        if not new_fields:
            return []
        added: list[str] = []
        with self._lock:
            conn = self._connect()
            for field_name, json_type in new_fields.items():
                col = sanitize_identifier(field_name)
                if col in self._known_columns:
                    continue
                sql_type = json_type_to_sql(json_type)
                conn.execute(
                    f"ALTER TABLE {self.table_name} ADD COLUMN IF NOT EXISTS {col} {sql_type};"
                )
                self._known_columns.add(col)
                added.append(col)
        return added

    def _run_with_retry(self, fn: Any) -> Any:
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                return fn()
            except Exception as exc:
                last_exc = exc
                if attempt < self.max_retries:
                    time.sleep(self.retry_backoff_seconds * (2 ** (attempt - 1)))
        raise RuntimeError(f"DuckDB operation failed after {self.max_retries} attempts: {last_exc}") from last_exc

    def write_batch(self, records: list[TransformedRecord]) -> int:
        if not records:
            return 0

        # Auto-promote any dynamic extra_attributes keys as evolved columns
        extra_col_types = infer_extra_column_types(records, self._known_columns)
        if extra_col_types:
            self.ensure_evolved_columns(extra_col_types)

        evolved_cols = sorted(self._known_columns - set(CORE_TABLE_COLUMNS))
        all_cols = list(CORE_TABLE_COLUMNS) + evolved_cols
        placeholders = ", ".join(["?"] * len(all_cols))
        col_list = ", ".join(all_cols)
        sql = (
            f"INSERT INTO {self.table_name} ({col_list}) VALUES ({placeholders}) "
            f"ON CONFLICT (event_id) DO NOTHING;"
        )

        rows = [build_event_row(rec, evolved_cols) for rec in records]

        def _execute() -> int:
            with self._lock:
                conn = self._connect()
                conn.begin()
                try:
                    conn.executemany(sql, rows)
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise

                if self.enable_parquet_snapshot and self.parquet_export_dir is not None:
                    self.parquet_export_dir.mkdir(parents=True, exist_ok=True)
                    snapshot_path = self.parquet_export_dir / "iot_sensor_events.parquet"
                    conn.execute(
                        f"COPY {self.table_name} TO '{snapshot_path}' (FORMAT PARQUET);"
                    )
            return len(rows)

        return self._run_with_retry(_execute)

    def write_quarantine(self, records: list[QuarantinedRecord]) -> int:
        if not records:
            return 0
        sql = (
            "INSERT INTO quarantined_events "
            "(quarantine_id, failure_category, error_message, raw_payload, schema_version, "
            "device_id, kafka_topic, kafka_partition, kafka_offset, failed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (quarantine_id) DO NOTHING;"
        )
        rows = [
            (
                r.quarantine_id,
                r.failure_category.value,
                r.error_message,
                r.raw_payload,
                r.schema_version,
                r.device_id,
                r.kafka_topic,
                r.kafka_partition,
                r.kafka_offset,
                r.failed_at,
            )
            for r in records
        ]

        def _execute() -> int:
            with self._lock:
                conn = self._connect()
                conn.begin()
                try:
                    conn.executemany(sql, rows)
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
            return len(rows)

        return self._run_with_retry(_execute)

    def record_schema_version(
        self,
        version: str,
        schema_json: dict[str, Any],
        diff: SchemaDiff | None = None,
    ) -> None:
        sql = (
            "INSERT INTO schema_versions "
            "(version, schema_json, from_version, added_fields, removed_fields, modified_fields, compatible, registered_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (version) DO UPDATE SET "
            "schema_json = excluded.schema_json, "
            "from_version = COALESCE(excluded.from_version, schema_versions.from_version), "
            "added_fields = CASE WHEN excluded.from_version IS NOT NULL THEN excluded.added_fields ELSE schema_versions.added_fields END, "
            "removed_fields = CASE WHEN excluded.from_version IS NOT NULL THEN excluded.removed_fields ELSE schema_versions.removed_fields END, "
            "modified_fields = CASE WHEN excluded.from_version IS NOT NULL THEN excluded.modified_fields ELSE schema_versions.modified_fields END, "
            "compatible = CASE WHEN excluded.from_version IS NOT NULL THEN excluded.compatible ELSE schema_versions.compatible END;"
        )
        params = (
            version,
            json.dumps(schema_json),
            diff.from_version if diff else None,
            json.dumps(diff.added_fields) if diff else "{}",
            json.dumps(diff.removed_fields) if diff else "{}",
            json.dumps(diff.modified_fields) if diff else "{}",
            diff.compatible if diff else True,
            datetime.now(timezone.utc),
        )

        def _execute() -> None:
            with self._lock:
                conn = self._connect()
                conn.execute(sql, params)

        self._run_with_retry(_execute)

    def record_alert(self, alert: AlertEvent) -> None:
        sql = (
            "INSERT INTO pipeline_alerts "
            "(alert_id, alert_type, severity, message, details, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (alert_id) DO NOTHING;"
        )
        params = (
            alert.alert_id,
            alert.alert_type,
            alert.severity.value,
            alert.message,
            json.dumps(alert.details, default=str),
            alert.created_at,
        )

        def _execute() -> None:
            with self._lock:
                conn = self._connect()
                conn.execute(sql, params)

        self._run_with_retry(_execute)

    def query_summary(self) -> dict[str, Any]:
        with self._lock:
            conn = self._connect()
            events_count = conn.execute(f"SELECT COUNT(*) FROM {self.table_name}").fetchone()[0]
            quarantine_count = conn.execute("SELECT COUNT(*) FROM quarantined_events").fetchone()[0]
            schema_count = conn.execute("SELECT COUNT(*) FROM schema_versions").fetchone()[0]
            alert_count = conn.execute("SELECT COUNT(*) FROM pipeline_alerts").fetchone()[0]
            versions = [
                r[0]
                for r in conn.execute(
                    f"SELECT DISTINCT schema_version FROM {self.table_name} ORDER BY schema_version"
                ).fetchall()
            ]
            columns = [
                r[0]
                for r in conn.execute(
                    f"SELECT column_name FROM information_schema.columns WHERE table_name = '{self.table_name}' ORDER BY ordinal_position"
                ).fetchall()
            ]
            return {
                "backend": "duckdb",
                "db_path": str(self.db_path),
                "events_count": events_count,
                "quarantined_count": quarantine_count,
                "schema_versions_count": schema_count,
                "alerts_count": alert_count,
                "active_event_versions": versions,
                "table_columns": columns,
            }

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
