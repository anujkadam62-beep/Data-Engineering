"""SQLite audit logging for all ABAC access decisions."""

from __future__ import annotations

from datetime import datetime, timezone
import uuid

from abac.database import DatabaseManager
from abac.models import AccessDecision, AccessRequest, AuditRecord


class AuditLogger:
    """Records every ALLOW and DENY access decision in SQLite."""

    def __init__(self, db_manager: DatabaseManager) -> None:
        self._db = db_manager

    def log_decision(
        self,
        request: AccessRequest,
        decision: AccessDecision,
        resource_name_fallback: str = "UNKNOWN",
        user_id_fallback: str = "UNKNOWN",
    ) -> str:
        """Persist an audit record without storing sensitive data or credentials."""
        audit_id = str(uuid.uuid4())
        timestamp = datetime.now(timezone.utc).isoformat()

        user_id = (
            request.subject.user_id
            if request.subject is not None and request.subject.user_id
            else user_id_fallback
        )
        tenant_id = (
            request.subject.tenant_id
            if request.subject is not None and request.subject.tenant_id
            else "UNKNOWN"
        )
        resource_name = (
            request.resource.resource_name
            if request.resource is not None and request.resource.resource_name
            else resource_name_fallback
        )
        source_ip = (
            request.environment.source_ip
            if request.environment is not None and request.environment.source_ip
            else "UNKNOWN"
        )
        secure_connection = (
            bool(request.environment.secure_connection)
            if request.environment is not None
            and isinstance(request.environment.secure_connection, bool)
            else False
        )

        matched_policy = decision.matched_policy or "UNKNOWN"
        denial_reason = None if decision.is_allowed else decision.reason

        with self._db.connect() as conn:
            conn.execute(
                """
                INSERT INTO audit_logs (
                    audit_id, timestamp, user_id, tenant_id, resource_name,
                    requested_action, decision, matched_policy, denial_reason,
                    source_ip, secure_connection
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    audit_id,
                    timestamp,
                    user_id,
                    tenant_id,
                    resource_name,
                    str(request.action),
                    decision.decision.value,
                    matched_policy,
                    denial_reason,
                    source_ip,
                    1 if secure_connection else 0,
                ),
            )

        return audit_id

    def get_audit_logs(
        self,
        limit: int = 50,
        user_id: str | None = None,
        decision: str | None = None,
    ) -> list[AuditRecord]:
        """Query audit history ordered from newest to oldest."""
        clauses: list[str] = []
        params: list[object] = []

        if user_id is not None:
            clauses.append("user_id = ?")
            params.append(user_id)
        if decision is not None:
            clauses.append("decision = ?")
            params.append(decision)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, int(limit)))

        with self._db.connect() as conn:
            rows = conn.execute(
                f"""
                SELECT
                    audit_id, timestamp, user_id, tenant_id, resource_name,
                    requested_action, decision, matched_policy, denial_reason,
                    source_ip, secure_connection
                FROM audit_logs
                {where_sql}
                ORDER BY timestamp DESC, rowid DESC
                LIMIT ?
                """,
                tuple(params),
            ).fetchall()

        return [
            AuditRecord(
                audit_id=row["audit_id"],
                timestamp=row["timestamp"],
                user_id=row["user_id"],
                tenant_id=row["tenant_id"],
                resource_name=row["resource_name"],
                requested_action=row["requested_action"],
                decision=row["decision"],
                matched_policy=row["matched_policy"],
                denial_reason=row["denial_reason"],
                source_ip=row["source_ip"],
                secure_connection=bool(row["secure_connection"]),
            )
            for row in rows
        ]
