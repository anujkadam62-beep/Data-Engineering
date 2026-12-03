"""Versioned JSON Schema registry with hot-reload and compatibility checking."""

from __future__ import annotations

import copy
import json
import re
import time
from pathlib import Path
from typing import Any

from iot_pipeline.models import SchemaDiff

_SEMVER_RE = re.compile(r"^v?(\d+)\.(\d+)\.(\d+)(?:[-.](.+))?$")


def parse_semver(version: str) -> tuple[int, int, int, int, str]:
    """Parse a semantic version string into a sortable tuple."""
    match = _SEMVER_RE.match(version.strip())
    if not match:
        return (0, 0, 0, 0, version)
    pre = match.group(4) or ""
    # Pre-release versions have lower precedence than the associated normal version.
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)), 0 if pre else 1, pre)


def _normalize_schema_type(prop_def: dict[str, Any]) -> str:
    raw = prop_def.get("type", "any")
    if isinstance(raw, list):
        non_null = [t for t in raw if t != "null"]
        return "|".join(sorted(non_null)) if non_null else "null"
    return str(raw)


def _is_type_compatible(
    old_type: str,
    new_type: str,
    allow_type_coercion: bool,
) -> tuple[bool, str | None]:
    if old_type == new_type or old_type == "any" or new_type == "any":
        return True, None
    # Integer widening to number is always backward/forward safe
    if {old_type, new_type} == {"integer", "number"}:
        if old_type == "integer" and new_type == "number":
            return True, "widened integer->number"
        return True, "narrowed number->integer (coercible)"
    if allow_type_coercion:
        coercible_scalars = {"string", "number", "integer", "boolean"}
        if old_type in coercible_scalars and new_type in coercible_scalars:
            return True, f"coercible scalar change {old_type}->{new_type}"
    return False, f"incompatible type change {old_type}->{new_type}"


class SchemaRegistry:
    """Manages versioned JSON Schemas, hot-reloading, diffing, and compatibility checks."""

    def __init__(
        self,
        registry_dir: str | Path,
        default_version: str = "1.0.0",
        compatibility_mode: str = "BACKWARD",
        allow_type_coercion: bool = True,
        reload_interval_seconds: float = 2.0,
    ) -> None:
        self.registry_dir = Path(registry_dir)
        self.default_version = default_version
        self.compatibility_mode = compatibility_mode.upper()
        self.allow_type_coercion = allow_type_coercion
        self.reload_interval_seconds = reload_interval_seconds

        self._schemas: dict[str, dict[str, Any]] = {}
        self._file_mtimes: dict[Path, float] = {}
        self._last_reload_check: float = 0.0
        self._active_version: str = default_version
        self._announced_versions: set[str] = {default_version}
        self._incompatible_versions: dict[str, SchemaDiff] = {}

        self.load_from_disk()

    def load_from_disk(self) -> list[tuple[str, SchemaDiff | None]]:
        """Load or reload schema JSON files from registry_dir."""
        newly_loaded: list[tuple[str, SchemaDiff | None]] = []
        if not self.registry_dir.exists():
            return newly_loaded

        candidates: list[tuple[str, Path, float, dict[str, Any]]] = []
        for path in self.registry_dir.glob("*.json"):
            mtime = path.stat().st_mtime
            if path in self._file_mtimes and self._file_mtimes[path] == mtime:
                continue
            with path.open("r", encoding="utf-8") as fh:
                schema = json.load(fh)
            version = str(schema.get("version") or path.stem.removeprefix("v"))
            candidates.append((version, path, mtime, schema))

        candidates.sort(key=lambda item: parse_semver(item[0]))

        for version, path, mtime, schema in candidates:
            self._file_mtimes[path] = mtime

            if version in self._schemas:
                diff = self.compare_schemas(self._schemas[version], schema, version, version)
                self._schemas[version] = schema
                newly_loaded.append((version, diff))
                continue

            previous_version = self.latest_version()
            if previous_version and previous_version in self._schemas:
                diff = self.compare_schemas(
                    self._schemas[previous_version], schema, previous_version, version
                )
                if not diff.compatible and self.compatibility_mode != "NONE":
                    self._incompatible_versions[version] = diff
                    newly_loaded.append((version, diff))
                    continue
            else:
                diff = None

            self._schemas[version] = schema
            newly_loaded.append((version, diff))

        if self._schemas and self._active_version not in self._schemas:
            self._active_version = self.default_version if self.default_version in self._schemas else self.latest_version() or self.default_version
        self._last_reload_check = time.monotonic()
        return newly_loaded

    def reload_if_needed(self) -> list[tuple[str, SchemaDiff | None]]:
        """Check disk for newly added or updated schema files if reload interval elapsed."""
        now = time.monotonic()
        if now - self._last_reload_check < self.reload_interval_seconds:
            return []
        return self.load_from_disk()

    @property
    def active_version(self) -> str:
        return self._active_version

    def set_active_version(self, version: str) -> None:
        if version in self._schemas:
            self._active_version = version
            self._announced_versions.add(version)

    def is_version_announced(self, version: str) -> bool:
        return version in self._announced_versions

    def mark_version_announced(self, version: str) -> None:
        self._announced_versions.add(version)

    def list_versions(self) -> list[str]:
        return sorted(self._schemas.keys(), key=parse_semver)

    def latest_version(self) -> str | None:
        versions = self.list_versions()
        return versions[-1] if versions else None

    def get_schema(self, version: str | None = None) -> dict[str, Any] | None:
        ver = version or self._active_version
        return self._schemas.get(ver)

    def is_incompatible_version(self, version: str) -> SchemaDiff | None:
        return self._incompatible_versions.get(version)

    def register_schema(
        self,
        version: str,
        schema: dict[str, Any],
        base_version: str | None = None,
    ) -> SchemaDiff:
        """Validate compatibility and register a new schema version in memory."""
        baseline_ver = base_version or self._active_version or self.latest_version()
        if baseline_ver and baseline_ver in self._schemas:
            diff = self.compare_schemas(self._schemas[baseline_ver], schema, baseline_ver, version)
        else:
            diff = SchemaDiff(from_version="none", to_version=version, compatible=True)

        if diff.compatible or self.compatibility_mode == "NONE":
            stored = copy.deepcopy(schema)
            stored["version"] = version
            self._schemas[version] = stored
            self._active_version = version
            self._announced_versions.add(version)
        else:
            self._incompatible_versions[version] = diff
        return diff

    def next_auto_version(self, base_version: str) -> str:
        """Generate the next patch version string that does not collide with registered versions."""
        major, minor, patch, *_ = parse_semver(base_version)
        candidate = f"{major}.{minor}.{patch + 1}"
        while candidate in self._schemas or candidate in self._incompatible_versions:
            patch += 1
            candidate = f"{major}.{minor}.{patch + 1}"
        return candidate

    def compare_schemas(
        self,
        old_schema: dict[str, Any],
        new_schema: dict[str, Any],
        from_version: str,
        to_version: str,
    ) -> SchemaDiff:
        """Compare two JSON Schemas, reporting added/removed/modified fields and compatibility."""
        old_props: dict[str, dict[str, Any]] = old_schema.get("properties", {})
        new_props: dict[str, dict[str, Any]] = new_schema.get("properties", {})
        old_req = set(old_schema.get("required", []))
        new_req = set(new_schema.get("required", []))

        added: dict[str, str] = {}
        removed: dict[str, dict[str, Any]] = {}
        modified: dict[str, dict[str, Any]] = {}
        reasons: list[str] = []
        compatible = True

        for field_name, prop_def in new_props.items():
            if field_name not in old_props:
                field_type = _normalize_schema_type(prop_def)
                added[field_name] = field_type
                if field_name in new_req and self.compatibility_mode in {"BACKWARD", "FULL"}:
                    compatible = False
                    reasons.append(f"added required field '{field_name}' breaks {self.compatibility_mode} compatibility")

        for field_name, prop_def in old_props.items():
            if field_name not in new_props:
                was_req = field_name in old_req
                removed[field_name] = {
                    "type": _normalize_schema_type(prop_def),
                    "was_required": was_req,
                }
                if was_req:
                    compatible = False
                    reasons.append(f"removed required field '{field_name}' breaks compatibility")
                elif self.compatibility_mode in {"FORWARD", "FULL"}:
                    compatible = False
                    reasons.append(f"removed optional field '{field_name}' breaks {self.compatibility_mode} compatibility")

        for field_name in old_props.keys() & new_props.keys():
            old_type = _normalize_schema_type(old_props[field_name])
            new_type = _normalize_schema_type(new_props[field_name])
            was_req = field_name in old_req
            is_req = field_name in new_req

            type_ok, type_note = _is_type_compatible(old_type, new_type, self.allow_type_coercion)
            req_changed = was_req != is_req
            if old_type != new_type or req_changed:
                modified[field_name] = {
                    "old_type": old_type,
                    "new_type": new_type,
                    "old_required": was_req,
                    "new_required": is_req,
                    "note": type_note or ("requirement changed" if req_changed else ""),
                }
            if not type_ok:
                compatible = False
                reasons.append(f"field '{field_name}': {type_note}")
            if not was_req and is_req and self.compatibility_mode in {"BACKWARD", "FULL"}:
                compatible = False
                reasons.append(f"field '{field_name}' changed from optional to required")

        return SchemaDiff(
            from_version=from_version,
            to_version=to_version,
            added_fields=added,
            removed_fields=removed,
            modified_fields=modified,
            compatible=compatible,
            compatibility_reasons=reasons,
        )
