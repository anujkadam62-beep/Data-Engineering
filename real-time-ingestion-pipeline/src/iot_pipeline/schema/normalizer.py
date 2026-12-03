"""Field name normalization helpers shared across schema drift and transformation."""

from __future__ import annotations

import re
from typing import Any

_CAMEL_1 = re.compile(r"(.)([A-Z][a-z]+)")
_CAMEL_2 = re.compile(r"([a-z0-9])([A-Z])")
_NON_ALNUM = re.compile(r"[^a-zA-Z0-9]+")

FIELD_ALIASES: dict[str, str] = {
    "deviceid": "device_id",
    "dev_id": "device_id",
    "sensor_id": "device_id",
    "temp": "temperature",
    "temp_c": "temperature",
    "temperature_c": "temperature",
    "hum": "humidity",
    "humidity_pct": "humidity",
    "ts": "timestamp",
    "event_time": "timestamp",
    "event_timestamp": "timestamp",
    "battery": "battery_pct",
    "battery_level": "battery_pct",
    "fw_version": "firmware_version",
    "firmware": "firmware_version",
    "pressure": "pressure_hpa",
    "rssi": "signal_strength_dbm",
    "aqi": "air_quality_index",
    "lat": "latitude",
    "lon": "longitude",
    "lng": "longitude",
    "schema_ver": "schema_version",
}


def to_snake_case(name: str) -> str:
    """Convert camelCase, PascalCase, kebab-case, or spaced names to snake_case."""
    cleaned = _NON_ALNUM.sub("_", name.strip())
    s1 = _CAMEL_1.sub(r"\1_\2", cleaned)
    s2 = _CAMEL_2.sub(r"\1_\2", s1)
    return re.sub(r"_+", "_", s2).strip("_").lower()


def normalize_field_name(name: str) -> str:
    """Normalize a field name to snake_case and resolve known canonical aliases."""
    snake = to_snake_case(name)
    return FIELD_ALIASES.get(snake, snake)


def normalize_payload_keys(payload: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of payload with normalized canonical field names."""
    normalized: dict[str, Any] = {}
    for raw_key, value in payload.items():
        canon_key = normalize_field_name(str(raw_key))
        if canon_key not in normalized:
            normalized[canon_key] = value
    return normalized
