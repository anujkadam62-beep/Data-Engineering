"""Transforms validated IoT payloads into normalized, enriched analytics records."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from dateutil import parser as date_parser

from iot_pipeline.models import RawMessage, TransformedRecord, ValidationResult

CORE_FIELDS = {
    "schema_version",
    "device_id",
    "timestamp",
    "temperature",
    "humidity",
    "unit",
    "location",
    "battery_pct",
    "firmware_version",
    "pressure_hpa",
    "signal_strength_dbm",
    "air_quality_index",
    "status",
    "latitude",
    "longitude",
}


def _to_utc_datetime(raw_ts: Any) -> datetime:
    if isinstance(raw_ts, datetime):
        dt = raw_ts
    else:
        dt = date_parser.isoparse(str(raw_ts))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _opt_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    return float(val)


def _opt_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    return int(round(float(val)))


def _opt_str(val: Any) -> str | None:
    if val is None:
        return None
    s = str(val).strip()
    return s if s else None


def _compute_alert_level(
    temperature_c: float,
    battery_pct: float | None,
    air_quality_index: int | None,
) -> str:
    if (
        temperature_c >= 60.0
        or temperature_c <= -20.0
        or (battery_pct is not None and battery_pct <= 10.0)
        or (air_quality_index is not None and air_quality_index >= 200)
    ):
        return "critical"
    if (
        temperature_c >= 40.0
        or (battery_pct is not None and battery_pct <= 20.0)
        or (air_quality_index is not None and air_quality_index >= 100)
    ):
        return "warning"
    return "normal"


class DataTransformer:
    """Converts validated JSON telemetry into structured, analytics-ready records."""

    def transform(
        self,
        validation: ValidationResult,
        raw_message: RawMessage | None = None,
    ) -> TransformedRecord:
        """Cast types, normalize units/defaults, enrich metrics, and attach lineage metadata."""
        if not validation.is_valid:
            raise ValueError(f"Cannot transform invalid payload: {validation.errors}")

        payload = validation.normalized_payload
        device_id = str(payload["device_id"]).strip()
        event_ts = _to_utc_datetime(payload["timestamp"])
        ingested_at = datetime.now(timezone.utc)

        unit = str(payload.get("unit") or "C").strip().upper()
        if unit not in {"C", "F"}:
            unit = "C"

        raw_temp = float(payload["temperature"])
        if unit == "F":
            temperature_f = round(raw_temp, 3)
            temperature_c = round((raw_temp - 32.0) * 5.0 / 9.0, 3)
        else:
            temperature_c = round(raw_temp, 3)
            temperature_f = round(raw_temp * 9.0 / 5.0 + 32.0, 3)

        humidity_pct = round(float(payload["humidity"]), 3)
        location = _opt_str(payload.get("location")) or "unknown"

        battery_pct = _opt_float(payload.get("battery_pct"))
        firmware_version = _opt_str(payload.get("firmware_version"))
        pressure_hpa = _opt_float(payload.get("pressure_hpa"))
        signal_strength_dbm = _opt_int(payload.get("signal_strength_dbm"))
        air_quality_index = _opt_int(payload.get("air_quality_index"))
        status = _opt_str(payload.get("status"))
        latitude = _opt_float(payload.get("latitude"))
        longitude = _opt_float(payload.get("longitude"))

        extra_attributes = {
            k: v for k, v in payload.items() if k not in CORE_FIELDS
        }

        topic = raw_message.topic if raw_message else ""
        partition = raw_message.partition if raw_message else -1
        offset = raw_message.offset if raw_message else -1

        if raw_message and offset >= 0:
            event_id = str(
                uuid.uuid5(
                    uuid.NAMESPACE_URL,
                    f"{topic}:{partition}:{offset}:{device_id}:{event_ts.isoformat()}",
                )
            )
        else:
            event_id = str(uuid.uuid4())

        alert_level = _compute_alert_level(temperature_c, battery_pct, air_quality_index)

        return TransformedRecord(
            event_id=event_id,
            device_id=device_id,
            event_timestamp=event_ts,
            ingested_at=ingested_at,
            schema_version=validation.schema_version,
            temperature_c=temperature_c,
            temperature_f=temperature_f,
            humidity_pct=humidity_pct,
            unit=unit,
            location=location,
            alert_level=alert_level,
            battery_pct=battery_pct,
            firmware_version=firmware_version,
            pressure_hpa=pressure_hpa,
            signal_strength_dbm=signal_strength_dbm,
            air_quality_index=air_quality_index,
            status=status,
            latitude=latitude,
            longitude=longitude,
            drift_detected=validation.drift_detected,
            type_coerced=bool(validation.type_drifts),
            extra_attributes=extra_attributes,
            kafka_topic=topic,
            kafka_partition=partition,
            kafka_offset=offset,
        )
