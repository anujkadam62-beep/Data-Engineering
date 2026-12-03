"""Warehouse writer abstraction and factory."""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
import json
from typing import Any

from iot_pipeline.config import WarehouseConfig
from iot_pipeline.models import AlertEvent, QuarantinedRecord, SchemaDiff, TransformedRecord

_SAFE_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")

CORE_TABLE_COLUMNS = [
    "event_id",
    "device_id",
    "event_timestamp",
    "ingested_at",
    "schema_version",
    "temperature_c",
    "temperature_f",
    "humidity_pct",
    "unit",
    "location",
    "alert_level",
    "battery_pct",
    "firmware_version",
    "pressure_hpa",
    "signal_strength_dbm",
    "air_quality_index",
    "status",
    "latitude",
    "longitude",
    "drift_detected",
    "type_coerced",
    "extra_attributes",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
]


def sanitize_identifier(name: str) -> str:
    """Validate and return a safe SQL identifier for dynamic schema evolution."""
    cleaned = re.sub(r"[^a-zA-Z0-9_]", "_", name.strip()).lower()
    if not cleaned or not cleaned[0].isalpha():
        cleaned = f"col_{cleaned}"
    cleaned = cleaned[:63]
    if not _SAFE_IDENT_RE.match(cleaned):
        raise ValueError(f"Unsafe SQL identifier: {name!r}")
    return cleaned


def json_type_to_sql(json_type: str) -> str:
    """Map JSON Schema type names to ANSI SQL column types."""
    mapping = {
        "integer": "BIGINT",
        "number": "DOUBLE PRECISION",
        "boolean": "BOOLEAN",
        "string": "VARCHAR",
        "object": "VARCHAR",
        "array": "VARCHAR",
    }
    return mapping.get(json_type, "VARCHAR")


def infer_extra_column_types(
    records: list[TransformedRecord],
    known_columns: set[str],
) -> dict[str, str]:
    """Identify newly seen extra attribute keys and infer their JSON Schema types."""
    extra_col_types: dict[str, str] = {}
    for rec in records:
        for k, v in rec.extra_attributes.items():
            col = sanitize_identifier(k)
            if col not in known_columns and col not in extra_col_types:
                if isinstance(v, bool):
                    extra_col_types[col] = "boolean"
                elif isinstance(v, int):
                    extra_col_types[col] = "integer"
                elif isinstance(v, float):
                    extra_col_types[col] = "number"
                else:
                    extra_col_types[col] = "string"
    return extra_col_types


def build_event_row(rec: TransformedRecord, evolved_cols: list[str]) -> tuple[Any, ...]:
    """Build an ordered parameter tuple matching CORE_TABLE_COLUMNS + evolved_cols."""
    base_vals: list[Any] = [
        rec.event_id,
        rec.device_id,
        rec.event_timestamp,
        rec.ingested_at,
        rec.schema_version,
        rec.temperature_c,
        rec.temperature_f,
        rec.humidity_pct,
        rec.unit,
        rec.location,
        rec.alert_level,
        rec.battery_pct,
        rec.firmware_version,
        rec.pressure_hpa,
        rec.signal_strength_dbm,
        rec.air_quality_index,
        rec.status,
        rec.latitude,
        rec.longitude,
        rec.drift_detected,
        rec.type_coerced,
        json.dumps(rec.extra_attributes, default=str),
        rec.kafka_topic,
        rec.kafka_partition,
        rec.kafka_offset,
    ]
    sanitized_extras = {sanitize_identifier(k): v for k, v in rec.extra_attributes.items()}
    for ecol in evolved_cols:
        val = sanitized_extras.get(ecol)
        if isinstance(val, (dict, list)):
            val = json.dumps(val, default=str)
        base_vals.append(val)
    return tuple(base_vals)


class WarehouseWriter(ABC):
    """Abstract interface for warehouse/lakehouse sinks."""

    @abstractmethod
    def initialize(self) -> None:
        """Create required analytical, schema history, quarantine, and alert tables."""

    @abstractmethod
    def ensure_evolved_columns(self, new_fields: dict[str, str]) -> list[str]:
        """Add newly evolved schema fields as nullable columns to the target table."""

    @abstractmethod
    def write_batch(self, records: list[TransformedRecord]) -> int:
        """Persist a micro-batch of transformed records in a single transaction."""

    @abstractmethod
    def write_quarantine(self, records: list[QuarantinedRecord]) -> int:
        """Persist failed/incompatible records into the quarantine table."""

    @abstractmethod
    def record_schema_version(
        self,
        version: str,
        schema_json: dict[str, Any],
        diff: SchemaDiff | None = None,
    ) -> None:
        """Persist schema registration and drift metadata."""

    @abstractmethod
    def record_alert(self, alert: AlertEvent) -> None:
        """Persist a monitoring alert for SQL auditability."""

    @abstractmethod
    def query_summary(self) -> dict[str, Any]:
        """Return row counts and recent stats across warehouse tables."""

    @abstractmethod
    def close(self) -> None:
        """Release database resources."""
