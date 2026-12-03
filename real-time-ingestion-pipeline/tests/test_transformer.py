"""Unit tests for data normalization, casting, and enrichment."""

from __future__ import annotations

from pathlib import Path
import shutil

from iot_pipeline.models import RawMessage
from iot_pipeline.schema.drift_detector import SchemaDriftDetector
from iot_pipeline.schema.registry import SchemaRegistry
from iot_pipeline.schema.validator import SchemaValidator
from iot_pipeline.transform.transformer import DataTransformer


def test_transform_normalizes_units_aliases_and_enriches(tmp_path: Path) -> None:
    shutil.copytree("schemas/iot_sensor", tmp_path / "schemas")
    reg = SchemaRegistry(tmp_path / "schemas")
    detector = SchemaDriftDetector(reg)
    validator = SchemaValidator(reg, detector)
    transformer = DataTransformer()

    raw_payload = {
        "schemaVersion": "1.0.0",
        "deviceId": "sensor-f-01",
        "ts": "2026-12-02T08:10:00Z",
        "temp": "149.0",  # 65 C -> critical
        "hum": 40,
        "unit": "F",
        "vibration_hz": 22.5,
    }
    validation = validator.validate(raw_payload)
    assert validation.is_valid

    raw_msg = RawMessage(
        topic="iot-sensor-events",
        partition=0,
        offset=42,
        raw_bytes=b"{}",
    )
    rec = transformer.transform(validation, raw_msg)

    assert rec.device_id == "sensor-f-01"
    assert rec.temperature_f == 149.0
    assert rec.temperature_c == 65.0
    assert rec.humidity_pct == 40.0
    assert rec.location == "unknown"
    assert rec.alert_level == "critical"
    assert rec.type_coerced is True
    assert rec.drift_detected is True
    assert rec.extra_attributes == {"vibration_hz": 22.5}
    assert rec.kafka_offset == 42
