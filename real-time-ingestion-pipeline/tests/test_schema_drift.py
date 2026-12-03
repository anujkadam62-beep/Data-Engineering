"""Unit tests for schema registry, drift detection, compatibility, and validation."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

from iot_pipeline.models import FailureCategory
from iot_pipeline.schema.drift_detector import SchemaDriftDetector
from iot_pipeline.schema.registry import SchemaRegistry
from iot_pipeline.schema.validator import SchemaValidator


def _make_validator(
    registry_dir: Path,
    compatibility_mode: str = "BACKWARD",
    auto_evolve: bool = True,
) -> tuple[SchemaRegistry, SchemaValidator]:
    reg = SchemaRegistry(
        registry_dir=registry_dir,
        default_version="1.0.0",
        compatibility_mode=compatibility_mode,
        allow_type_coercion=True,
        reload_interval_seconds=0.0,
    )
    detector = SchemaDriftDetector(
        registry=reg,
        auto_evolve_compatible=auto_evolve,
        allow_type_coercion=True,
    )
    return reg, SchemaValidator(reg, detector)


def test_normal_v1_validation(tmp_path: Path) -> None:
    shutil.copytree("schemas/iot_sensor", tmp_path / "schemas")
    _, validator = _make_validator(tmp_path / "schemas")

    res = validator.validate(
        {
            "schema_version": "1.0.0",
            "device_id": "dev-001",
            "timestamp": "2026-12-02T08:00:00Z",
            "temperature": 23.5,
            "humidity": 51.0,
            "location": "lab-1",
        }
    )
    assert res.is_valid
    assert res.schema_version == "1.0.0"
    assert not res.drift_detected


def test_schema_evolution_v1_to_v1_1_and_dynamic_fields(tmp_path: Path) -> None:
    shutil.copytree("schemas/iot_sensor", tmp_path / "schemas")
    reg, validator = _make_validator(tmp_path / "schemas")

    # Evolve from 1.0.0 -> 1.1.0
    res_110 = validator.validate(
        {
            "schema_version": "1.1.0",
            "device_id": "dev-002",
            "timestamp": "2026-12-02T08:01:00Z",
            "temperature": 25.0,
            "humidity": 40.0,
            "battery_pct": 88.5,
            "firmware_version": "2.1.0",
        }
    )
    assert res_110.is_valid
    assert res_110.drift_detected
    assert res_110.schema_diff is not None
    assert "battery_pct" in res_110.schema_diff.added_fields
    assert reg.active_version == "1.1.0"

    # Legacy 1.0.0 message still works without triggering spurious drift
    res_100 = validator.validate(
        {
            "schema_version": "1.0.0",
            "device_id": "dev-legacy",
            "timestamp": "2026-12-02T08:01:30Z",
            "temperature": 21.0,
            "humidity": 48.0,
        }
    )
    assert res_100.is_valid
    assert not res_100.drift_detected

    # Dynamic unregistered field evolution
    res_dyn = validator.validate(
        {
            "schema_version": "1.1.0",
            "device_id": "dev-003",
            "timestamp": "2026-12-02T08:02:00Z",
            "temperature": 26.2,
            "humidity": 42.0,
            "vibration_hz": 14.3,
            "co2_ppm": 410,
        }
    )
    assert res_dyn.is_valid
    assert res_dyn.drift_detected
    assert res_dyn.evolved_fields == {"vibration_hz": "number", "co2_ppm": "integer"}
    assert res_dyn.schema_version == "1.1.1"


def test_compatible_type_drift_coercion(tmp_path: Path) -> None:
    shutil.copytree("schemas/iot_sensor", tmp_path / "schemas")
    _, validator = _make_validator(tmp_path / "schemas")

    res = validator.validate(
        {
            "schema_version": "1.0.0",
            "device_id": "dev-004",
            "timestamp": "2026-12-02T08:03:00Z",
            "temperature": "27.4",
            "humidity": "62",
        }
    )
    assert res.is_valid
    assert res.drift_detected
    assert len(res.type_drifts) == 2
    assert res.normalized_payload["temperature"] == 27.4
    assert res.normalized_payload["humidity"] == 62.0


def test_validation_and_data_quality_failures(tmp_path: Path) -> None:
    shutil.copytree("schemas/iot_sensor", tmp_path / "schemas")
    reg, validator = _make_validator(tmp_path / "schemas")

    # Missing required device_id
    res_missing = validator.validate(
        {
            "schema_version": "1.0.0",
            "timestamp": "2026-12-02T08:04:00Z",
            "temperature": 22.0,
            "humidity": 45.0,
            "unexpected_field": 123,
        }
    )
    assert not res_missing.is_valid
    assert res_missing.failure_category == FailureCategory.SCHEMA_VALIDATION_ERROR
    # Invalid messages must NOT trigger auto schema evolution
    assert "1.0.1" not in reg.list_versions()

    # Out-of-range temperature (data quality failure)
    res_oob = validator.validate(
        {
            "schema_version": "1.0.0",
            "device_id": "dev-005",
            "timestamp": "2026-12-02T08:04:00Z",
            "temperature": 999.0,
            "humidity": 45.0,
        }
    )
    assert not res_oob.is_valid
    assert res_oob.failure_category == FailureCategory.DATA_QUALITY_ERROR


def test_incompatible_schema_detection_and_hot_reload(tmp_path: Path) -> None:
    schema_dir = tmp_path / "schemas"
    shutil.copytree("schemas/iot_sensor", schema_dir)
    reg, validator = _make_validator(schema_dir)

    # Drop an incompatible v3.0.0 schema removing required 'device_id'
    bad_schema = json.loads((schema_dir / "v1.0.0.json").read_text(encoding="utf-8"))
    bad_schema["version"] = "3.0.0"
    bad_schema["required"] = ["timestamp", "temperature", "humidity"]
    bad_schema["properties"].pop("device_id")
    (schema_dir / "v3.0.0.json").write_text(json.dumps(bad_schema), encoding="utf-8")

    updates = reg.reload_if_needed()
    assert any(ver == "3.0.0" and diff is not None and not diff.compatible for ver, diff in updates)
    assert "3.0.0" not in reg.list_versions()

    res = validator.validate(
        {
            "schema_version": "3.0.0",
            "timestamp": "2026-12-02T08:05:00Z",
            "temperature": 22.0,
            "humidity": 50.0,
        }
    )
    assert not res.is_valid
    assert res.failure_category == FailureCategory.SCHEMA_INCOMPATIBLE_ERROR


def test_semver_sorting_in_load_from_disk(tmp_path: Path) -> None:
    schema_dir = tmp_path / "schemas"
    shutil.copytree("schemas/iot_sensor", schema_dir)

    base = json.loads((schema_dir / "v1.0.0.json").read_text(encoding="utf-8"))
    for ver in ("1.10.0", "1.2.0", "1.0.0-alpha"):
        s = json.loads(json.dumps(base))
        s["version"] = ver
        (schema_dir / f"v{ver}.json").write_text(json.dumps(s), encoding="utf-8")

    reg = SchemaRegistry(registry_dir=schema_dir, default_version="1.0.0")
    versions = reg.list_versions()
    assert versions.index("1.0.0-alpha") < versions.index("1.0.0")
    assert versions.index("1.2.0") < versions.index("1.10.0")
    assert reg.latest_version() == "2.0.0"


def test_invalid_payload_with_extra_fields_does_not_auto_evolve(tmp_path: Path) -> None:
    schema_dir = tmp_path / "schemas"
    shutil.copytree("schemas/iot_sensor", schema_dir)
    reg, validator = _make_validator(schema_dir)

    res = validator.validate(
        {
            "schema_version": "1.0.0",
            "device_id": "dev-009",
            "timestamp": "2026-12-02T08:04:00Z",
            "temperature": 999.0,
            "humidity": 45.0,
            "unexpected_field": 123,
        }
    )
    assert not res.is_valid
    assert res.failure_category == FailureCategory.DATA_QUALITY_ERROR
    assert "1.0.1" not in reg.list_versions()
