"""Policy Decision Point (PDP) for Attribute-Based Access Control."""

from __future__ import annotations

from datetime import datetime, time
import ipaddress
from typing import Any

from abac.models import (
    CLASSIFICATION_RANK,
    AccessDecision,
    AccessRequest,
    Action,
    DecisionEffect,
    EnvironmentAttributes,
    ResourceAttributes,
    SubjectAttributes,
    UserStatus,
)
from abac.policy import Policy, PolicyCondition, PolicyRepository

VALID_ACTION_NAMES: frozenset[str] = frozenset(a.value for a in Action)
VALID_USER_STATUSES: frozenset[str] = frozenset(s.value for s in UserStatus)


def _is_non_empty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _parse_time_of_day(raw_time: str) -> time:
    """Parse HH:MM, HH:MM:SS, or ISO-8601 timestamp into a time object."""
    text = raw_time.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"

    for fmt in ("%H:%M", "%H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).time()
        except ValueError:
            continue

    try:
        parsed_dt = datetime.fromisoformat(text)
        return parsed_dt.time().replace(tzinfo=None)
    except ValueError as exc:
        raise ValueError(f"Invalid request_time format: {raw_time!r}") from exc


class PolicyDecisionPoint:
    """Evaluates ABAC access requests against configured policies using default-deny."""

    def __init__(self, policy_repository: PolicyRepository) -> None:
        self._policy_repository = policy_repository

    def evaluate(self, request: AccessRequest) -> AccessDecision:
        """Evaluate an AccessRequest and return an explicit ALLOW or DENY decision."""
        validation_error = self._validate_request(request)
        if validation_error is not None:
            return AccessDecision(
                decision=DecisionEffect.DENY,
                reason=validation_error,
                matched_policy="VALIDATION_FAILURE",
                evaluated_attributes=self._safe_attribute_snapshot(request),
            )

        assert request.subject is not None
        assert request.resource is not None
        assert request.environment is not None

        context = self._build_context(request)
        applicable_policies = self._policy_repository.get_applicable_policies(request.action)

        matched_denies: list[Policy] = []
        matched_allows: list[Policy] = []

        for policy in applicable_policies:
            if self._policy_matches(policy, context):
                if policy.effect == DecisionEffect.DENY:
                    matched_denies.append(policy)
                else:
                    matched_allows.append(policy)

        snapshot = self._safe_attribute_snapshot(request)

        # Explicit DENY always overrides ALLOW regardless of priority.
        if matched_denies:
            primary = matched_denies[0]
            deny_ids = tuple(p.policy_id for p in matched_denies)
            allow_ids = tuple(p.policy_id for p in matched_allows)
            return AccessDecision(
                decision=DecisionEffect.DENY,
                reason=f"Explicit deny policy {primary.policy_id}: {primary.description}",
                matched_policy=primary.policy_id,
                matched_deny_policies=deny_ids,
                matched_allow_policies=allow_ids,
                evaluated_attributes=snapshot,
            )

        if matched_allows:
            primary = matched_allows[0]
            allow_ids = tuple(p.policy_id for p in matched_allows)
            return AccessDecision(
                decision=DecisionEffect.ALLOW,
                reason=f"Allowed by policy {primary.policy_id}: {primary.description}",
                matched_policy=primary.policy_id,
                matched_allow_policies=allow_ids,
                evaluated_attributes=snapshot,
            )

        return AccessDecision(
            decision=DecisionEffect.DENY,
            reason=(
                "No applicable ALLOW policy matched subject, resource, action, and "
                "environment attributes; denied by default-deny policy."
            ),
            matched_policy="DEFAULT_DENY",
            evaluated_attributes=snapshot,
        )

    def _validate_request(self, request: AccessRequest) -> str | None:
        """Validate all required ABAC attributes and fail closed on missing/invalid data."""
        if not isinstance(request, AccessRequest):
            return "Invalid access request object; failing closed."

        if not _is_non_empty_str(request.action) or request.action not in VALID_ACTION_NAMES:
            return f"Invalid or unsupported action {request.action!r}; failing closed."

        subject_err = self._validate_subject(request.subject)
        if subject_err:
            return subject_err

        resource_err = self._validate_resource(request.resource)
        if resource_err:
            return resource_err

        env_err = self._validate_environment(request.environment)
        if env_err:
            return env_err

        assert request.subject is not None
        assert request.resource is not None

        if request.requested_tenant_id is not None:
            if not _is_non_empty_str(request.requested_tenant_id):
                return "Invalid requested_tenant_id; failing closed."
            if request.requested_tenant_id != request.subject.tenant_id:
                return (
                    f"Tenant identifier mismatch: requested tenant {request.requested_tenant_id!r} "
                    f"does not match authenticated subject tenant {request.subject.tenant_id!r}."
                )

        return None

    def _validate_subject(self, subject: SubjectAttributes | None) -> str | None:
        if not isinstance(subject, SubjectAttributes):
            return "Missing subject attributes; failing closed."
        if not _is_non_empty_str(subject.user_id):
            return "Missing required subject attribute 'user_id'; failing closed."
        if not _is_non_empty_str(subject.department):
            return "Missing required subject attribute 'department'; failing closed."
        if not _is_non_empty_str(subject.tenant_id):
            return "Missing required subject attribute 'tenant_id'; failing closed."
        if subject.clearance_level not in CLASSIFICATION_RANK:
            return (
                f"Invalid subject clearance_level {subject.clearance_level!r}; failing closed."
            )
        if not subject.allowed_regions or not all(
            _is_non_empty_str(region) for region in subject.allowed_regions
        ):
            return "Missing or invalid subject 'allowed_regions'; failing closed."
        if subject.user_status not in VALID_USER_STATUSES:
            return f"Invalid subject user_status {subject.user_status!r}; failing closed."
        return None

    def _validate_resource(self, resource: ResourceAttributes | None) -> str | None:
        if not isinstance(resource, ResourceAttributes):
            return "Missing resource attributes; failing closed."
        if not _is_non_empty_str(resource.resource_id):
            return "Missing required resource attribute 'resource_id'; failing closed."
        if not _is_non_empty_str(resource.resource_name):
            return "Missing required resource attribute 'resource_name'; failing closed."
        if not _is_non_empty_str(resource.tenant_id):
            return "Missing required resource attribute 'tenant_id'; failing closed."
        if resource.data_classification not in CLASSIFICATION_RANK:
            return (
                f"Invalid resource data_classification {resource.data_classification!r}; "
                "failing closed."
            )
        if not _is_non_empty_str(resource.region):
            return "Missing required resource attribute 'region'; failing closed."
        if not resource.allowed_actions or not all(
            a in VALID_ACTION_NAMES for a in resource.allowed_actions
        ):
            return "Missing or invalid resource 'allowed_actions'; failing closed."
        return None

    def _validate_environment(self, environment: EnvironmentAttributes | None) -> str | None:
        if not isinstance(environment, EnvironmentAttributes):
            return "Missing environment attributes; failing closed."
        if not _is_non_empty_str(environment.request_time):
            return "Missing required environment attribute 'request_time'; failing closed."
        try:
            _parse_time_of_day(environment.request_time)
        except ValueError as exc:
            return f"{exc}; failing closed."

        if not _is_non_empty_str(environment.source_ip):
            return "Missing required environment attribute 'source_ip'; failing closed."
        try:
            ipaddress.ip_address(environment.source_ip.strip())
        except ValueError:
            return f"Invalid environment source_ip {environment.source_ip!r}; failing closed."

        if not isinstance(environment.secure_connection, bool):
            return "Environment 'secure_connection' must be a boolean; failing closed."
        if not _is_non_empty_str(environment.request_region):
            return "Missing required environment attribute 'request_region'; failing closed."
        return None

    def _build_context(self, request: AccessRequest) -> dict[str, Any]:
        assert request.subject is not None
        assert request.resource is not None
        assert request.environment is not None
        return {
            "subject": request.subject.to_dict(),
            "resource": request.resource.to_dict(),
            "environment": request.environment.to_dict(),
            "action": request.action,
        }

    def _safe_attribute_snapshot(self, request: AccessRequest) -> dict[str, Any]:
        return {
            "subject": request.subject.to_dict() if isinstance(request.subject, SubjectAttributes) else None,
            "resource": (
                request.resource.to_dict() if isinstance(request.resource, ResourceAttributes) else None
            ),
            "action": request.action,
            "environment": (
                request.environment.to_dict()
                if isinstance(request.environment, EnvironmentAttributes)
                else None
            ),
        }

    def _policy_matches(self, policy: Policy, context: dict[str, Any]) -> bool:
        return all(self._evaluate_condition(cond, context) for cond in policy.conditions)

    def _resolve_path(self, path: str, context: dict[str, Any]) -> Any:
        current: Any = context
        for part in path.split("."):
            if isinstance(current, dict) and part in current:
                current = current[part]
            else:
                raise KeyError(f"Attribute path not found: {path!r}")
        return current

    def _resolve_expected_value(self, raw_value: Any, context: dict[str, Any]) -> Any:
        if isinstance(raw_value, dict) and set(raw_value.keys()) == {"attr"}:
            return self._resolve_path(str(raw_value["attr"]), context)
        return raw_value

    def _evaluate_condition(self, condition: PolicyCondition, context: dict[str, Any]) -> bool:
        try:
            actual = self._resolve_path(condition.attribute, context)
            expected = self._resolve_expected_value(condition.value, context)
        except KeyError:
            return False

        op = condition.operator

        if op == "equals":
            return actual == expected
        if op == "not_equals":
            return actual != expected
        if op == "in":
            return isinstance(expected, (list, tuple, set)) and actual in expected
        if op == "not_in":
            return isinstance(expected, (list, tuple, set)) and actual not in expected
        if op == "contains":
            return isinstance(actual, (list, tuple, set)) and expected in actual
        if op == "not_contains":
            return isinstance(actual, (list, tuple, set)) and expected not in actual
        if op == "clearance_gte":
            return (
                isinstance(actual, str)
                and isinstance(expected, str)
                and actual in CLASSIFICATION_RANK
                and expected in CLASSIFICATION_RANK
                and CLASSIFICATION_RANK[actual] >= CLASSIFICATION_RANK[expected]
            )
        if op == "clearance_lt":
            return (
                isinstance(actual, str)
                and isinstance(expected, str)
                and actual in CLASSIFICATION_RANK
                and expected in CLASSIFICATION_RANK
                and CLASSIFICATION_RANK[actual] < CLASSIFICATION_RANK[expected]
            )
        if op in {"time_between", "not_time_between"}:
            if not isinstance(actual, str) or not isinstance(expected, (list, tuple)) or len(expected) != 2:
                return False
            try:
                actual_t = _parse_time_of_day(actual)
                start_t = _parse_time_of_day(str(expected[0]))
                end_t = _parse_time_of_day(str(expected[1]))
            except ValueError:
                return False
            in_range = start_t <= actual_t <= end_t if start_t <= end_t else (actual_t >= start_t or actual_t <= end_t)
            return in_range if op == "time_between" else not in_range
        if op in {"ip_in_cidr", "ip_not_in_cidr"}:
            if not isinstance(actual, str) or not isinstance(expected, (list, tuple)):
                return False
            try:
                ip_obj = ipaddress.ip_address(actual.strip())
                matched = any(
                    ip_obj in ipaddress.ip_network(str(cidr), strict=False) for cidr in expected
                )
            except ValueError:
                return False
            return matched if op == "ip_in_cidr" else not matched

        return False
