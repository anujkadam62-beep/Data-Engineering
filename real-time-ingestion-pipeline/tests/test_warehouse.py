"""Integration tests for DuckDB warehouse writer and dynamic column evolution."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from iot_pipeline.models import (
    AlertEvent,
    AlertSeverity,
    FailureCategory,
    QuarantinedRecord,
    SchemaDiff,
    TransformedRecord,
)
from iot_pipeline.warehouse.duckdb_writer import DuckDBWarehouseWriter


def test_duckdb_batch_write_idempotency_and_column_evolution(tmp_path: Path) -> None:
    db_file = tmp_path / "test_warehouse.duckdb"
    writer = DuckDBWarehouseWriter(db_path=db_file)
    writer.initialize()

    now = datetime.now(timezone.utc)
    rec1 = TransformedRecord(
        event_id="evt-1",
        device_id="dev-1",
        event_timestamp=now,
        ingested_at=now,
        schema_version="1.0.0",
        temperature_c=24.0,
        temperature_f=75.2,
        humidity_pct=50.0,
        unit="C",
        location="zone-a",
        alert_level="normal",
        kafka_topic="iot",
        kafka_partition=0,
        kafka_offset=1,
    )
    rec2 = TransformedRecord(
        event_id="evt-2",
        device_id="dev-2",
        event_timestamp=now,
        ingested_at=now,
        schema_version="1.0.1",
        temperature_c=45.0,
        temperature_f=113.0,
        humidity_pct=35.0,
        unit="C",
        location="zone-b",
        alert_level="warning",
        drift_detected=True,
        extra_attributes={"vibration_hz": 12.5, "co2_ppm": 430},
        kafka_topic="iot",
        kafka_partition=0,
        kafka_offset=2,
    )

    written = writer.write_batch([rec1, rec2])
    assert written == 2

    # Idempotent replay of rec1 should not raise or duplicate
    writer.write_batch([rec1])

    writer.write_quarantine(
        [
            QuarantinedRecord(
                quarantine_id="q-1",
                failure_category=FailureCategory.DATA_QUALITY_ERROR,
                error_message="temperature out of bounds",
                raw_payload='{"temperature": 999}',
                device_id="dev-bad",
                kafka_topic="iot",
                kafka_partition=0,
                kafka_offset=3,
            )
        ]
    )
    writer.record_alert(
        AlertEvent(
            alert_id="a-1",
            alert_type="SCHEMA_EVOLUTION_DETECTED",
            severity=AlertSeverity.WARNING,
            message="Added vibration_hz",
        )
    )

    summary = writer.query_summary()
    assert summary["events_count"] == 2
    assert summary["quarantined_count"] == 1
    assert summary["alerts_count"] == 1
    assert "vibration_hz" in summary["table_columns"]
    assert "co2_ppm" in summary["table_columns"]
    writer.close()


def test_duckdb_schema_version_upsert_updates_and_preserves_from_version(tmp_path: Path) -> None:
    db_file = tmp_path / "test_schema_upsert.duckdb"
    writer = DuckDBWarehouseWriter(db_path=db_file)
    writer.initialize()

    schema_110 = {"version": "1.1.0", "properties": {"battery_pct": {"type": "number"}}}
    writer.record_schema_version("1.1.0", schema_110, None)

    diff = SchemaDiff(
        from_version="1.0.0",
        to_version="1.1.0",
        added_fields={"battery_pct": "number"},
        compatible=True,
    )
    writer.record_schema_version("1.1.0", schema_110, diff)

    # Subsequent call without diff (e.g., on restart) must preserve from_version and added_fields
    writer.record_schema_version("1.1.0", schema_110, None)

    row = writer._connect().execute(
        "SELECT version, from_version, added_fields, compatible FROM schema_versions WHERE version = '1.1.0'"
    ).fetchone()
    assert row == ("1.1.0", "1.0.0", '{"battery_pct": "number"}', True)
    writer.close()
