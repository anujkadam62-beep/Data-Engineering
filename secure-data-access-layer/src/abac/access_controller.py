"""AccessController (PEP) orchestrating PDP evaluation, data enforcement, and audit logging."""

from __future__ import annotations

from typing import Any

from abac.audit_logger import AuditLogger
from abac.data_service import AccessDeniedError, DataService, SecurityValidationError
from abac.database import DatabaseManager
from abac.models import (
    AccessDecision,
    AccessRequest,
    AccessResult,
    DecisionEffect,
    EnvironmentAttributes,
    ResourceAttributes,
    SubjectAttributes,
)
from abac.policy_engine import PolicyDecisionPoint


class AccessController:
    """Policy Enforcement Point (PEP) mediating all access to protected data resources."""

    def __init__(
        self,
        db_manager: DatabaseManager,
        pdp: PolicyDecisionPoint,
        data_service: DataService,
        audit_logger: AuditLogger,
    ) -> None:
        self._db = db_manager
        self._pdp = pdp
        self._data_service = data_service
        self._audit = audit_logger

    def process_access(
        self,
        *,
        user_id: str | None = None,
        subject: SubjectAttributes | None = None,
        resource_name: str | None = None,
        resource: ResourceAttributes | None = None,
        action: str,
        environment: EnvironmentAttributes | None,
        requested_tenant_id: str | None = None,
        filters: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        record_id: int | None = None,
    ) -> AccessResult:
        """Execute the mandatory ABAC access flow and return decision, records, and audit ID."""
        resolved_subject = subject
        if resolved_subject is None and user_id is not None:
            resolved_subject = self._db.get_user(user_id)

        resolved_resource = resource
        if resolved_resource is None and resource_name is not None:
            resolved_resource = self._db.get_resource(resource_name)

        request = AccessRequest(
            subject=resolved_subject,
            resource=resolved_resource,
            action=action,
            environment=environment,
            requested_tenant_id=requested_tenant_id,
        )

        # Fail closed cleanly if lookup failed for a requested user or resource identifier.
        if resolved_subject is None and user_id is not None:
            decision = AccessDecision(
                decision=DecisionEffect.DENY,
                reason=f"Subject {user_id!r} was not found; failing closed.",
                matched_policy="UNKNOWN_SUBJECT",
            )
            audit_id = self._audit.log_decision(
                request,
                decision,
                resource_name_fallback=resource_name or "UNKNOWN",
                user_id_fallback=user_id,
            )
            return AccessResult(
                decision=decision,
                audit_id=audit_id,
                message=decision.reason,
            )

        if resolved_resource is None and resource_name is not None:
            decision = AccessDecision(
                decision=DecisionEffect.DENY,
                reason=f"Resource {resource_name!r} is not registered or allowlisted; failing closed.",
                matched_policy="UNKNOWN_RESOURCE",
            )
            audit_id = self._audit.log_decision(
                request,
                decision,
                resource_name_fallback=resource_name,
                user_id_fallback=user_id or "UNKNOWN",
            )
            return AccessResult(
                decision=decision,
                audit_id=audit_id,
                message=decision.reason,
            )

        decision = self._pdp.evaluate(request)

        if not decision.is_allowed:
            audit_id = self._audit.log_decision(
                request,
                decision,
                resource_name_fallback=resource_name or "UNKNOWN",
                user_id_fallback=user_id or "UNKNOWN",
            )
            return AccessResult(
                decision=decision,
                audit_id=audit_id,
                records=[],
                affected_rows=0,
                message=decision.reason,
            )

        try:
            records, affected_rows = self._data_service.execute_authorized_operation(
                request,
                decision,
                filters=filters,
                data=data,
                record_id=record_id,
            )
        except (AccessDeniedError, SecurityValidationError) as exc:
            blocked_decision = AccessDecision(
                decision=DecisionEffect.DENY,
                reason=f"Data layer security enforcement rejected request: {exc}",
                matched_policy="DATA_LAYER_ENFORCEMENT",
                matched_allow_policies=decision.matched_allow_policies,
                evaluated_attributes=decision.evaluated_attributes,
            )
            audit_id = self._audit.log_decision(
                request,
                blocked_decision,
                resource_name_fallback=resource_name or "UNKNOWN",
                user_id_fallback=user_id or "UNKNOWN",
            )
            return AccessResult(
                decision=blocked_decision,
                audit_id=audit_id,
                records=[],
                affected_rows=0,
                message=blocked_decision.reason,
            )

        audit_id = self._audit.log_decision(
            request,
            decision,
            resource_name_fallback=resource_name or "UNKNOWN",
            user_id_fallback=user_id or "UNKNOWN",
        )
        return AccessResult(
            decision=decision,
            audit_id=audit_id,
            records=records,
            affected_rows=affected_rows,
            message=decision.reason,
        )
