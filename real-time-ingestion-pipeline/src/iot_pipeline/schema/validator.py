"""JSON Schema & semantic data quality validation with drift integration."""

from __future__ import annotations

from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

from iot_pipeline.models import FailureCategory, ValidationResult
from iot_pipeline.schema.drift_detector import SchemaDriftDetector, build_format_checker
from iot_pipeline.schema.registry import SchemaRegistry

_FORMAT_CHECKER = build_format_checker()


class SchemaValidator:
    """Combines SchemaRegistry, SchemaDriftDetector, JSON Schema validation, and quality checks."""

    def __init__(
        self,
        registry: SchemaRegistry,
        drift_detector: SchemaDriftDetector,
    ) -> None:
        self.registry = registry
        self.drift_detector = drift_detector
        self._validators: dict[str, Draft202012Validator] = {}

    def _get_validator(self, version: str, schema: dict[str, Any]) -> Draft202012Validator:
        # Rebuild if schema object changed in memory (e.g. hot reload)
        cached = self._validators.get(version)
        if cached is None or cached.schema != schema:
            cached = Draft202012Validator(schema, format_checker=_FORMAT_CHECKER)
            self._validators[version] = cached
        return cached

    def validate(self, raw_payload: dict[str, Any]) -> ValidationResult:
        """Detect drift, validate against resolved JSON Schema, and classify any failures."""
        if not isinstance(raw_payload, dict):
            return ValidationResult(
                is_valid=False,
                schema_version=self.registry.active_version,
                normalized_payload={},
                failure_category=FailureCategory.SCHEMA_VALIDATION_ERROR,
                errors=["Payload must be a JSON object"],
            )

        prepared, version, schema_diff, type_drifts, evolved_fields = (
            self.drift_detector.inspect_and_prepare(raw_payload)
        )

        # Reject incompatible schema versions immediately
        if schema_diff is not None and not schema_diff.compatible and self.registry.compatibility_mode != "NONE":
            return ValidationResult(
                is_valid=False,
                schema_version=version,
                normalized_payload=prepared,
                drift_detected=True,
                schema_diff=schema_diff,
                type_drifts=type_drifts,
                failure_category=FailureCategory.SCHEMA_INCOMPATIBLE_ERROR,
                errors=schema_diff.compatibility_reasons or [f"Incompatible schema version '{version}'"],
            )

        schema = self.registry.get_schema(version)
        if schema is None:
            return ValidationResult(
                is_valid=False,
                schema_version=version,
                normalized_payload=prepared,
                failure_category=FailureCategory.SCHEMA_VALIDATION_ERROR,
                errors=[f"Unknown schema version '{version}'"],
            )

        validator = self._get_validator(version, schema)
        raw_errors = sorted(validator.iter_errors(prepared), key=lambda e: list(e.path))

        if raw_errors:
            messages: list[str] = []
            is_data_quality = True
            for err in raw_errors:
                path_str = ".".join(str(p) for p in err.path) or "<root>"
                messages.append(f"{path_str}: {err.message}")
                if err.validator in {"required", "type", "additionalProperties"}:
                    is_data_quality = False

            return ValidationResult(
                is_valid=False,
                schema_version=version,
                normalized_payload=prepared,
                drift_detected=bool(schema_diff or type_drifts),
                schema_diff=schema_diff,
                type_drifts=type_drifts,
                evolved_fields=evolved_fields,
                failure_category=(
                    FailureCategory.DATA_QUALITY_ERROR
                    if is_data_quality
                    else FailureCategory.SCHEMA_VALIDATION_ERROR
                ),
                errors=messages,
            )

        drift_detected = bool((schema_diff and schema_diff.has_changes) or type_drifts or evolved_fields)
        return ValidationResult(
            is_valid=True,
            schema_version=version,
            normalized_payload=prepared,
            drift_detected=drift_detected,
            schema_diff=schema_diff,
            type_drifts=type_drifts,
            evolved_fields=evolved_fields,
        )
