"""Mandatory secure data service enforcing PDP authorization and tenant isolation."""

from __future__ import annotations

import re
from typing import Any

from abac.database import TABLE_SCHEMAS, DatabaseManager
from abac.models import AccessDecision, AccessRequest, Action

_IDENTIFIER_PATTERN = re.compile(r"^[a-z_][a-z0-9_]*$")


class AccessDeniedError(PermissionError):
    """Raised if an operation is attempted without an explicit ALLOW decision."""


class SecurityValidationError(ValueError):
    """Raised when table, column, or tenant validation fails at the data layer."""


class DataService:
    """Executes SQLite operations strictly after explicit PDP ALLOW and input validation."""

    def __init__(self, db_manager: DatabaseManager) -> None:
        self._db = db_manager

    def execute_authorized_operation(
        self,
        request: AccessRequest,
        decision: AccessDecision,
        *,
        filters: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        record_id: int | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        """Execute an authorized database operation with query-level tenant isolation."""
        if not isinstance(decision, AccessDecision) or not decision.is_allowed:
            raise AccessDeniedError(
                "DataService refused to execute query without an explicit ALLOW decision."
            )

        if request.subject is None or request.resource is None:
            raise SecurityValidationError("Subject and resource attributes are required.")

        subject_tenant = request.subject.tenant_id
        resource_tenant = request.resource.tenant_id
        if subject_tenant != resource_tenant:
            raise AccessDeniedError(
                "Defense-in-depth tenant isolation blocked cross-tenant query execution."
            )

        if request.requested_tenant_id is not None and request.requested_tenant_id != subject_tenant:
            raise SecurityValidationError(
                "Tenant identifier tampering detected in data service request."
            )

        table_name = self._validate_table(request.resource.resource_name)

        if request.action == Action.READ.value:
            rows = self._read_records(table_name, subject_tenant, filters)
            return rows, len(rows)

        if request.action == Action.WRITE.value:
            affected = self._write_record(table_name, subject_tenant, data)
            return [], affected

        if request.action == Action.UPDATE.value:
            affected = self._update_records(table_name, subject_tenant, data, filters, record_id)
            return [], affected

        if request.action == Action.DELETE.value:
            affected = self._delete_records(table_name, subject_tenant, filters, record_id)
            return [], affected

        raise SecurityValidationError(f"Unsupported database action: {request.action!r}")

    def _validate_table(self, table_name: str) -> str:
        if (
            not isinstance(table_name, str)
            or not _IDENTIFIER_PATTERN.match(table_name)
            or table_name not in TABLE_SCHEMAS
        ):
            raise SecurityValidationError(
                f"Rejected non-allowlisted or invalid table name: {table_name!r}"
            )
        return table_name

    def _validate_columns(self, table_name: str, columns: list[str]) -> list[str]:
        allowed = TABLE_SCHEMAS[table_name]
        validated: list[str] = []
        for col in columns:
            if not isinstance(col, str) or not _IDENTIFIER_PATTERN.match(col) or col not in allowed:
                raise SecurityValidationError(
                    f"Rejected non-allowlisted or invalid column {col!r} for table {table_name!r}"
                )
            validated.append(col)
        return validated

    def _validate_filter_dict(
        self, table_name: str, tenant_id: str, filters: dict[str, Any] | None
    ) -> tuple[str, list[Any]]:
        where_clauses = ["tenant_id = ?"]
        params: list[Any] = [tenant_id]

        if not filters:
            return " AND ".join(where_clauses), params

        if not isinstance(filters, dict):
            raise SecurityValidationError("Query filters must be a dictionary.")

        if "tenant_id" in filters and filters["tenant_id"] != tenant_id:
            raise SecurityValidationError(
                "Cross-tenant filter manipulation rejected at data layer."
            )

        cols = self._validate_columns(table_name, list(filters.keys()))
        for col in cols:
            if col == "tenant_id":
                continue
            where_clauses.append(f"{col} = ?")
            params.append(filters[col])

        return " AND ".join(where_clauses), params

    def _read_records(
        self,
        table_name: str,
        tenant_id: str,
        filters: dict[str, Any] | None,
    ) -> list[dict[str, Any]]:
        where_sql, params = self._validate_filter_dict(table_name, tenant_id, filters)
        columns = sorted(TABLE_SCHEMAS[table_name])
        column_list = ", ".join(columns)

        with self._db.connect() as conn:
            rows = conn.execute(
                f"SELECT {column_list} FROM {table_name} WHERE {where_sql} ORDER BY id",
                tuple(params),
            ).fetchall()

        return [dict(row) for row in rows]

    def _write_record(
        self,
        table_name: str,
        tenant_id: str,
        data: dict[str, Any] | None,
    ) -> int:
        if not isinstance(data, dict) or not data:
            raise SecurityValidationError("WRITE operation requires a non-empty data dictionary.")

        if "tenant_id" in data and data["tenant_id"] != tenant_id:
            raise SecurityValidationError(
                "Cannot write record for a different tenant_id than the authorized subject."
            )
        if "id" in data:
            raise SecurityValidationError("Cannot manually specify auto-generated 'id' column.")

        payload = dict(data)
        payload["tenant_id"] = tenant_id
        cols = self._validate_columns(table_name, list(payload.keys()))
        placeholders = ", ".join("?" for _ in cols)
        column_sql = ", ".join(cols)
        values = [payload[col] for col in cols]

        with self._db.connect() as conn:
            cursor = conn.execute(
                f"INSERT INTO {table_name} ({column_sql}) VALUES ({placeholders})",
                tuple(values),
            )
            return cursor.rowcount

    def _update_records(
        self,
        table_name: str,
        tenant_id: str,
        data: dict[str, Any] | None,
        filters: dict[str, Any] | None,
        record_id: int | None,
    ) -> int:
        if not isinstance(data, dict) or not data:
            raise SecurityValidationError("UPDATE operation requires a non-empty data dictionary.")
        if "tenant_id" in data and data["tenant_id"] != tenant_id:
            raise SecurityValidationError("Cannot reassign tenant_id during UPDATE.")
        if "id" in data:
            raise SecurityValidationError("Cannot modify primary key 'id' column.")

        mutable_data = {k: v for k, v in data.items() if k != "tenant_id"}
        if not mutable_data:
            raise SecurityValidationError("UPDATE requires at least one mutable column.")

        update_cols = self._validate_columns(table_name, list(mutable_data.keys()))
        set_sql = ", ".join(f"{col} = ?" for col in update_cols)
        set_params = [mutable_data[col] for col in update_cols]

        merged_filters = dict(filters or {})
        if record_id is not None:
            merged_filters["id"] = record_id

        where_sql, where_params = self._validate_filter_dict(table_name, tenant_id, merged_filters)

        with self._db.connect() as conn:
            cursor = conn.execute(
                f"UPDATE {table_name} SET {set_sql} WHERE {where_sql}",
                tuple(set_params + where_params),
            )
            return cursor.rowcount

    def _delete_records(
        self,
        table_name: str,
        tenant_id: str,
        filters: dict[str, Any] | None,
        record_id: int | None,
    ) -> int:
        merged_filters = dict(filters or {})
        if record_id is not None:
            merged_filters["id"] = record_id

        if not merged_filters:
            raise SecurityValidationError(
                "DELETE operation requires a record_id or explicit filter condition."
            )

        where_sql, where_params = self._validate_filter_dict(table_name, tenant_id, merged_filters)

        with self._db.connect() as conn:
            cursor = conn.execute(
                f"DELETE FROM {table_name} WHERE {where_sql}",
                tuple(where_params),
            )
            return cursor.rowcount
