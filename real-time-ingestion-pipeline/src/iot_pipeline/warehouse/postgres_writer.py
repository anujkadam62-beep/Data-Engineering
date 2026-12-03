"""PostgreSQL warehouse writer with micro-batch transactions and dynamic schema evolution."""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from typing import Any

import psycopg

from iot_pipeline.models import AlertEvent, QuarantinedRecord, SchemaDiff, TransformedRecord
from iot_pipeline.warehouse.base import (
    CORE_TABLE_COLUMNS,
    WarehouseWriter,
    build_event_row,
    infer_extra_column_types,
    json_type_to_sql,
    sanitize_identifier,
)


class PostgresWarehouseWriter(WarehouseWriter):
    """Writes micro-batches of transformed IoT telemetry into PostgreSQL."""

    def __init__(
        self,
        dsn: str,
        table_name: str = "iot_sensor_events",
        max_retries: int = 3,
        retry_backoff_seconds: float = 0.5,
    ) -> None:
        self.dsn = dsn
        self.table_name = sanitize_identifier(table_name)
        self.max_retries = max_retries
        self.retry_backoff_seconds = retry_backoff_seconds
        self._lock = threading.Lock()
        self._conn: psycopg.Connection | None = None
        self._known_columns: set[str] = set(CORE_TABLE_COLUMNS)

    def _connect(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self.dsn, autocommit=False)
        return self._conn

    def initialize(self) -> None:
        with self._lock:
            conn = self._connect()
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {self.table_name} (
                        event_id TEXT PRIMARY KEY,
                        device_id TEXT NOT NULL,
                        event_timestamp TIMESTAMPTZ NOT NULL,
                        ingested_at TIMESTAMPTZ NOT NULL,
                        schema_version TEXT NOT NULL,
                        temperature_c DOUBLE PRECISION NOT NULL,
                        temperature_f DOUBLE PRECISION NOT NULL,
                        humidity_pct DOUBLE PRECISION NOT NULL,
                        unit TEXT NOT NULL,
                        location TEXT NOT NULL,
                        alert_level TEXT NOT NULL,
                        battery_pct DOUBLE PRECISION,
                        firmware_version TEXT,
                        pressure_hpa DOUBLE PRECISION,
                        signal_strength_dbm INTEGER,
                        air_quality_index INTEGER,
                        status TEXT,
                        latitude DOUBLE PRECISION,
                        longitude DOUBLE PRECISION,
                        drift_detected BOOLEAN NOT NULL,
                        type_coerced BOOLEAN NOT NULL,
                        extra_attributes TEXT NOT NULL,
                        kafka_topic TEXT NOT NULL,
                        kafka_partition INTEGER NOT NULL,
                        kafka_offset BIGINT NOT NULL
                    );
                    """
                )
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS schema_versions (
                        version TEXT PRIMARY KEY,
                        schema_json TEXT NOT NULL,
                        from_version TEXT,
                        added_fields TEXT,
                        removed_fields TEXT,
                        modified_fields TEXT,
                        compatible BOOLEAN NOT NULL,
                        registered_at TIMESTAMPTZ NOT NULL
                    );
                    """
                )
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS quarantined_events (
                        quarantine_id TEXT PRIMARY KEY,
                        failure_category TEXT NOT NULL,
                        error_message TEXT NOT NULL,
                        raw_payload TEXT NOT NULL,
                        schema_version TEXT,
                        device_id TEXT,
                        kafka_topic TEXT NOT NULL,
                        kafka_partition INTEGER NOT NULL,
                        kafka_offset BIGINT NOT NULL,
                        failed_at TIMESTAMPTZ NOT NULL
                    );
                    """
                )
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS pipeline_alerts (
                        alert_id TEXT PRIMARY KEY,
                        alert_type TEXT NOT NULL,
                        severity TEXT NOT NULL,
                        message TEXT NOT NULL,
                        details TEXT NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL
                    );
                    """
                )
                cur.execute(
                    "SELECT column_name FROM information_schema.columns WHERE table_name = %s",
                    (self.table_name,),
                )
                self._known_columns = {row[0] for row in cur.fetchall()}
            conn.commit()

    def ensure_evolved_columns(self, new_fields: dict[str, str]) -> list[str]:
        if not new_fields:
            return []
        added: list[str] = []
        with self._lock:
            conn = self._connect()
            with conn.cursor() as cur:
                for field_name, json_type in new_fields.items():
                    col = sanitize_identifier(field_name)
                    if col in self._known_columns:
                        continue
                    sql_type = json_type_to_sql(json_type)
                    cur.execute(
                        f"ALTER TABLE {self.table_name} ADD COLUMN IF NOT EXISTS {col} {sql_type};"
                    )
                    self._known_columns.add(col)
                    added.append(col)
            conn.commit()
        return added

    def _run_with_retry(self, fn: Any) -> Any:
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                return fn()
            except Exception as exc:
                last_exc = exc
                if self._conn is not None and not self._conn.closed:
                    try:
                        self._conn.rollback()
                    except Exception:
                        pass
                if attempt < self.max_retries:
                    time.sleep(self.retry_backoff_seconds * (2 ** (attempt - 1)))
        raise RuntimeError(f"PostgreSQL operation failed after {self.max_retries} attempts: {last_exc}") from last_exc

    def write_batch(self, records: list[TransformedRecord]) -> int:
        if not records:
            return 0

        extra_col_types = infer_extra_column_types(records, self._known_columns)
        if extra_col_types:
            self.ensure_evolved_columns(extra_col_types)

        evolved_cols = sorted(self._known_columns - set(CORE_TABLE_COLUMNS))
        all_cols = list(CORE_TABLE_COLUMNS) + evolved_cols
        placeholders = ", ".join(["%s"] * len(all_cols))
        col_list = ", ".join(all_cols)
        sql = (
            f"INSERT INTO {self.table_name} ({col_list}) VALUES ({placeholders}) "
            f"ON CONFLICT (event_id) DO NOTHING;"
        )

        rows = [build_event_row(rec, evolved_cols) for rec in records]

        def _execute() -> int:
            with self._lock:
                conn = self._connect()
                with conn.cursor() as cur:
                    cur.executemany(sql, rows)
                conn.commit()
            return len(rows)

        return self._run_with_retry(_execute)

    def write_quarantine(self, records: list[QuarantinedRecord]) -> int:
        if not records:
            return 0
        sql = (
            "INSERT INTO quarantined_events "
            "(quarantine_id, failure_category, error_message, raw_payload, schema_version, "
            "device_id, kafka_topic, kafka_partition, kafka_offset, failed_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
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
                with conn.cursor() as cur:
                    cur.executemany(sql, rows)
                conn.commit()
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
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (version) DO UPDATE SET "
            "schema_json = EXCLUDED.schema_json, "
            "from_version = COALESCE(EXCLUDED.from_version, schema_versions.from_version), "
            "added_fields = CASE WHEN EXCLUDED.from_version IS NOT NULL THEN EXCLUDED.added_fields ELSE schema_versions.added_fields END, "
            "removed_fields = CASE WHEN EXCLUDED.from_version IS NOT NULL THEN EXCLUDED.removed_fields ELSE schema_versions.removed_fields END, "
            "modified_fields = CASE WHEN EXCLUDED.from_version IS NOT NULL THEN EXCLUDED.modified_fields ELSE schema_versions.modified_fields END, "
            "compatible = CASE WHEN EXCLUDED.from_version IS NOT NULL THEN EXCLUDED.compatible ELSE schema_versions.compatible END;"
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
                with conn.cursor() as cur:
                    cur.execute(sql, params)
                conn.commit()

        self._run_with_retry(_execute)

    def record_alert(self, alert: AlertEvent) -> None:
        sql = (
            "INSERT INTO pipeline_alerts "
            "(alert_id, alert_type, severity, message, details, created_at) "
            "VALUES (%s, %s, %s, %s, %s, %s) "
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
                with conn.cursor() as cur:
                    cur.execute(sql, params)
                conn.commit()

        self._run_with_retry(_execute)

    def query_summary(self) -> dict[str, Any]:
        with self._lock:
            conn = self._connect()
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM {self.table_name}")
                events_count = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM quarantined_events")
                quarantine_count = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM schema_versions")
                schema_count = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM pipeline_alerts")
                alert_count = cur.fetchone()[0]
                cur.execute(
                    f"SELECT DISTINCT schema_version FROM {self.table_name} ORDER BY schema_version"
                )
                versions = [r[0] for r in cur.fetchall()]
                cur.execute(
                    "SELECT column_name FROM information_schema.columns WHERE table_name = %s ORDER BY ordinal_position",
                    (self.table_name,),
                )
                columns = [r[0] for r in cur.fetchall()]
                return {
                    "backend": "postgres",
                    "events_count": events_count,
                    "quarantined_count": quarantine_count,
                    "schema_versions_count": schema_count,
                    "alerts_count": alert_count,
                    "active_event_versions": versions,
                    "table_columns": columns,
                }

    def close(self) -> None:
        with self._lock:
            if self._conn is not None and not self._conn.closed:
                self._conn.close()
                self._conn = None
