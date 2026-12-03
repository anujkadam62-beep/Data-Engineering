"""Runtime schema drift detection for incoming IoT JSON events."""

from __future__ import annotations

import copy
import math
from typing import Any

from dateutil import parser as date_parser
from jsonschema import Draft202012Validator, FormatChecker

from iot_pipeline.models import SchemaDiff, TypeDriftEvent
from iot_pipeline.schema.normalizer import normalize_payload_keys
from iot_pipeline.schema.registry import SchemaRegistry


def build_format_checker() -> FormatChecker:
    """Create a JSON Schema FormatChecker validating ISO-8601 date-time strings."""
    checker = FormatChecker()

    @checker.checks("date-time", ValueError)
    def check_datetime(value: object) -> bool:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("timestamp must be a non-empty ISO-8601 string")
        date_parser.isoparse(value)
        return True

    return checker


_FORMAT_CHECKER = build_format_checker()


def infer_json_type(value: Any) -> str:
    """Infer a JSON Schema primitive type name from a Python value."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return "string"


def try_coerce_value(value: Any, expected_type: str) -> tuple[bool, Any]:
    """Attempt safe coercion of compatible scalar types (e.g. '23.5' -> 23.5)."""
    if value is None:
        return False, value

    if expected_type == "number":
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return (True, float(value)) if math.isfinite(value) else (False, value)
        if isinstance(value, str):
            try:
                parsed = float(value.strip())
                if math.isfinite(parsed):
                    return True, parsed
                return False, value
            except ValueError:
                return False, value
        return False, value

    if expected_type == "integer":
        if isinstance(value, int) and not isinstance(value, bool):
            return True, value
        if isinstance(value, float) and math.isfinite(value) and value.is_integer():
            return True, int(value)
        if isinstance(value, str):
            stripped = value.strip()
            try:
                return True, int(stripped)
            except ValueError:
                try:
                    as_float = float(stripped)
                    if math.isfinite(as_float) and as_float.is_integer():
                        return True, int(as_float)
                except ValueError:
                    pass
                return False, value
        return False, value

    if expected_type == "boolean":
        if isinstance(value, bool):
            return True, value
        if isinstance(value, str):
            low = value.strip().lower()
            if low in {"true", "1", "yes"}:
                return True, True
            if low in {"false", "0", "no"}:
                return True, False
        if isinstance(value, int) and value in (0, 1):
            return True, bool(value)
        return False, value

    if expected_type == "string":
        if isinstance(value, str):
            return True, value
        if isinstance(value, (int, float, bool)):
            return True, str(value)
        return False, value

    return False, value


class SchemaDriftDetector:
    """Detects schema version transitions, added/removed fields, and type drift at runtime."""

    def __init__(
        self,
        registry: SchemaRegistry,
        auto_evolve_compatible: bool = True,
        allow_type_coercion: bool = True,
    ) -> None:
        self.registry = registry
        self.auto_evolve_compatible = auto_evolve_compatible
        self.allow_type_coercion = allow_type_coercion

    def inspect_and_prepare(
        self,
        raw_payload: dict[str, Any],
    ) -> tuple[dict[str, Any], str, SchemaDiff | None, list[TypeDriftEvent], dict[str, str]]:
        """Normalize payload, detect schema/field/type drift, and auto-evolve compatible schemas.

        Returns:
            (prepared_payload, resolved_version, schema_diff, type_drifts, evolved_fields)
        """
        normalized = normalize_payload_keys(raw_payload)
        requested_version = normalized.get("schema_version")
        if requested_version is not None:
            requested_version = str(requested_version).lstrip("v")

        active_ver = self.registry.active_version
        schema_diff: SchemaDiff | None = None
        evolved_fields: dict[str, str] = {}

        # Case 1: Declared version is marked incompatible
        if requested_version and self.registry.is_incompatible_version(requested_version):
            incompat_diff = self.registry.is_incompatible_version(requested_version)
            return normalized, requested_version, incompat_diff, [], {}

        # Case 2: Declared version exists in registry and has not yet been announced in stream
        if requested_version and self.registry.get_schema(requested_version) is not None:
            target_version = requested_version
            if (
                not self.registry.is_version_announced(target_version)
                and target_version != active_ver
                and self.registry.get_schema(active_ver) is not None
            ):
                schema_diff = self.registry.compare_schemas(
                    self.registry.get_schema(active_ver),  # type: ignore[arg-type]
                    self.registry.get_schema(target_version),  # type: ignore[arg-type]
                    active_ver,
                    target_version,
                )
                if schema_diff.compatible or self.registry.compatibility_mode == "NONE":
                    self.registry.set_active_version(target_version)
                    evolved_fields.update(schema_diff.added_fields)
                else:
                    return normalized, target_version, schema_diff, [], {}
        else:
            target_version = active_ver

        base_schema = self.registry.get_schema(target_version)
        if base_schema is None:
            return normalized, target_version, schema_diff, [], evolved_fields

        props: dict[str, dict[str, Any]] = base_schema.get("properties", {})
        required_fields = set(base_schema.get("required", []))
        has_all_required = required_fields.issubset(normalized.keys())

        # Detect any extra/unexpected fields in payload not present in the target schema
        unknown_fields = {
            k: infer_json_type(v)
            for k, v in normalized.items()
            if k not in props and v is not None
        }

        pending_schema: dict[str, Any] | None = None
        pending_version: str | None = None
        if unknown_fields and has_all_required and self.auto_evolve_compatible:
            evolved_schema = copy.deepcopy(base_schema)
            for field_name, inferred_type in unknown_fields.items():
                evolved_schema.setdefault("properties", {})[field_name] = {
                    "type": inferred_type,
                    "description": f"Auto-evolved field '{field_name}'",
                }
            pending_version = (
                requested_version
                if requested_version and self.registry.get_schema(requested_version) is None
                else self.registry.next_auto_version(target_version)
            )
            pending_schema = evolved_schema
            eval_props = evolved_schema.get("properties", {})
        elif requested_version and self.registry.get_schema(requested_version) is None and self.auto_evolve_compatible:
            # Explicit new version tag with same fields
            pending_version = requested_version
            pending_schema = copy.deepcopy(base_schema)
            eval_props = props
        else:
            eval_props = props

        # Detect type drifts (and perform compatible scalar coercion on prepared copy)
        prepared = copy.deepcopy(normalized)
        prepared["schema_version"] = target_version
        type_drifts: list[TypeDriftEvent] = []

        for field_name, prop_def in eval_props.items():
            if field_name not in prepared or prepared[field_name] is None:
                continue
            expected_type = prop_def.get("type")
            if isinstance(expected_type, list):
                expected_type = next((t for t in expected_type if t != "null"), "string")
            if not isinstance(expected_type, str):
                continue

            val = prepared[field_name]
            actual_type = infer_json_type(val)
            # integer is valid JSON Schema 'number'
            if actual_type == expected_type or (expected_type == "number" and actual_type == "integer"):
                continue

            if self.allow_type_coercion:
                coerced_ok, coerced_val = try_coerce_value(val, expected_type)
                type_drifts.append(
                    TypeDriftEvent(
                        field_name=field_name,
                        expected_type=expected_type,
                        actual_type=actual_type,
                        coerced=coerced_ok,
                        original_value=val,
                        coerced_value=coerced_val if coerced_ok else None,
                    )
                )
                if coerced_ok:
                    prepared[field_name] = coerced_val
            else:
                type_drifts.append(
                    TypeDriftEvent(
                        field_name=field_name,
                        expected_type=expected_type,
                        actual_type=actual_type,
                        coerced=False,
                        original_value=val,
                    )
                )

        # Only register an auto-evolved schema if the prepared payload validates cleanly.
        if pending_schema is not None and pending_version is not None:
            candidate_payload = copy.deepcopy(prepared)
            candidate_payload["schema_version"] = pending_version
            candidate_validator = Draft202012Validator(pending_schema, format_checker=_FORMAT_CHECKER)
            if not any(True for _ in candidate_validator.iter_errors(candidate_payload)):
                evolve_diff = self.registry.register_schema(
                    pending_version, pending_schema, base_version=target_version
                )
                schema_diff = evolve_diff
                evolved_fields.update(evolve_diff.added_fields)
                target_version = pending_version
                prepared["schema_version"] = target_version

        return prepared, target_version, schema_diff, type_drifts, evolved_fields
