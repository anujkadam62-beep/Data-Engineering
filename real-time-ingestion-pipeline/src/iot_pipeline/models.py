"""Core data models shared across streaming, schema, transform, warehouse, and monitoring layers."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class FailureCategory(str, Enum):
    JSON_DECODE_ERROR = "json_decode_error"
    SCHEMA_VALIDATION_ERROR = "schema_validation_error"
    SCHEMA_INCOMPATIBLE_ERROR = "schema_incompatible_error"
    DATA_QUALITY_ERROR = "data_quality_error"
    PROCESSING_ERROR = "processing_error"


class AlertSeverity(str, Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


@dataclass
class RawMessage:
    """Raw message consumed from Kafka."""

    topic: str
    partition: int
    offset: int
    raw_bytes: bytes
    key: str | None = None
    received_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class SchemaDiff:
    """Structured difference between two schemas or between payload and schema."""

    from_version: str
    to_version: str
    added_fields: dict[str, str] = field(default_factory=dict)
    removed_fields: dict[str, dict[str, Any]] = field(default_factory=dict)
    modified_fields: dict[str, dict[str, Any]] = field(default_factory=dict)
    compatible: bool = True
    compatibility_reasons: list[str] = field(default_factory=list)

    @property
    def has_changes(self) -> bool:
        return bool(self.added_fields or self.removed_fields or self.modified_fields)

    def to_dict(self) -> dict[str, Any]:
        return {
            "from_version": self.from_version,
            "to_version": self.to_version,
            "added_fields": self.added_fields,
            "removed_fields": self.removed_fields,
            "modified_fields": self.modified_fields,
            "compatible": self.compatible,
            "compatibility_reasons": self.compatibility_reasons,
        }


@dataclass
class TypeDriftEvent:
    """Represents a compatible or incompatible type mismatch detected in a payload."""

    field_name: str
    expected_type: str
    actual_type: str
    coerced: bool
    original_value: Any
    coerced_value: Any = None


@dataclass
class ValidationResult:
    """Outcome of schema resolution, drift detection, and validation."""

    is_valid: bool
    schema_version: str
    normalized_payload: dict[str, Any]
    drift_detected: bool = False
    schema_diff: SchemaDiff | None = None
    type_drifts: list[TypeDriftEvent] = field(default_factory=list)
    evolved_fields: dict[str, str] = field(default_factory=dict)
    failure_category: FailureCategory | None = None
    errors: list[str] = field(default_factory=list)


@dataclass
class TransformedRecord:
    """Analytics-ready normalized and enriched IoT telemetry record."""

    event_id: str
    device_id: str
    event_timestamp: datetime
    ingested_at: datetime
    schema_version: str
    temperature_c: float
    temperature_f: float
    humidity_pct: float
    unit: str
    location: str
    alert_level: str
    battery_pct: float | None = None
    firmware_version: str | None = None
    pressure_hpa: float | None = None
    signal_strength_dbm: int | None = None
    air_quality_index: int | None = None
    status: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    drift_detected: bool = False
    type_coerced: bool = False
    extra_attributes: dict[str, Any] = field(default_factory=dict)
    kafka_topic: str = ""
    kafka_partition: int = -1
    kafka_offset: int = -1


@dataclass
class QuarantinedRecord:
    """Failed or incompatible event routed to DLQ and quarantine table."""

    quarantine_id: str
    failure_category: FailureCategory
    error_message: str
    raw_payload: str
    schema_version: str | None = None
    device_id: str | None = None
    kafka_topic: str = ""
    kafka_partition: int = -1
    kafka_offset: int = -1
    failed_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class AlertEvent:
    """Structured monitoring alert."""

    alert_id: str
    alert_type: str
    severity: AlertSeverity
    message: str
    details: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
