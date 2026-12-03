"""Inspect DuckDB warehouse tables and analytical queries."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

import duckdb

from iot_pipeline.config import load_config


def main() -> int:
    cfg = load_config(sys.argv[1] if len(sys.argv) > 1 else "config/pipeline_config.yaml")
    conn = duckdb.connect(cfg.warehouse.duckdb_path, read_only=True)
    try:
        print("=== Warehouse Table Counts ===")
        for tbl in ("iot_sensor_events", "schema_versions", "quarantined_events", "pipeline_alerts"):
            cnt = conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
            print(f"  {tbl}: {cnt}")

        print("\n=== Processed Sensor Events ===")
        cols = [d[0] for d in conn.execute("SELECT * FROM iot_sensor_events LIMIT 0").description]
        rows = conn.execute(
            "SELECT device_id, schema_version, temperature_c, temperature_f, humidity_pct, alert_level, drift_detected, type_coerced, extra_attributes FROM iot_sensor_events ORDER BY ingested_at"
        ).fetchall()
        for r in rows:
            print(" ", r)
        print(f"\nColumns ({len(cols)}): {cols}")

        print("\n=== Schema Version History ===")
        for r in conn.execute(
            "SELECT version, from_version, added_fields, compatible FROM schema_versions ORDER BY registered_at"
        ).fetchall():
            print(" ", r)

        print("\n=== Quarantined Events ===")
        for r in conn.execute(
            "SELECT failure_category, device_id, error_message FROM quarantined_events ORDER BY failed_at"
        ).fetchall():
            print(" ", r)

        print("\n=== Pipeline Alerts ===")
        for r in conn.execute(
            "SELECT severity, alert_type, message FROM pipeline_alerts ORDER BY created_at"
        ).fetchall():
            print(" ", r)
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
