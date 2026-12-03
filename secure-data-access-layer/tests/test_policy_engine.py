"""Tests for the ABAC Policy Decision Point (PDP)."""

from __future__ import annotations

from pathlib import Path

from abac.models import (
    AccessRequest,
    DecisionEffect,
    EnvironmentAttributes,
    ResourceAttributes,
    SubjectAttributes,
)
from abac.policy import Policy, PolicyCondition, PolicyRepository
from abac.policy_engine import PolicyDecisionPoint

POLICY_PATH = Path(__file__).resolve().parents[1] / "policies" / "policies.json"


def _make_pdp() -> PolicyDecisionPoint:
    return PolicyDecisionPoint(PolicyRepository.from_file(POLICY_PATH))


def _valid_env(**overrides: object) -> EnvironmentAttributes:
    defaults: dict[str, object] = {
        "request_time": "10:30",
        "source_ip": "10.10.1.25",
        "secure_connection": True,
        "request_region": "IN",
    }
    defaults.update(overrides)
    return EnvironmentAttributes(**defaults)  # type: ignore[arg-type]


def _analyst(**overrides: object) -> SubjectAttributes:
    defaults: dict[str, object] = {
        "user_id": "analyst_01",
        "department": "Analytics",
        "tenant_id": "tenant_A",
        "clearance_level": "INTERNAL",
        "allowed_regions": ("IN",),
        "user_status": "ACTIVE",
    }
    defaults.update(overrides)
    return SubjectAttributes(**defaults)  # type: ignore[arg-type]


def _sales_resource(**overrides: object) -> ResourceAttributes:
    defaults: dict[str, object] = {
        "resource_id": "res_sales_01",
        "resource_name": "sales_data",
        "tenant_id": "tenant_A",
        "data_classification": "INTERNAL",
        "region": "IN",
        "allowed_actions": ("READ", "WRITE", "UPDATE"),
    }
    defaults.update(overrides)
    return ResourceAttributes(**defaults)  # type: ignore[arg-type]


def test_valid_allow_decision_for_analytics_internal_read() -> None:
    pdp = _make_pdp()
    decision = pdp.evaluate(
        AccessRequest(
            subject=_analyst(),
            resource=_sales_resource(),
            action="READ",
            environment=_valid_env(),
        )
    )
    assert decision.decision == DecisionEffect.ALLOW
    assert decision.is_allowed is True
    assert decision.matched_policy == "ALLOW_ANALYTICS_INTERNAL_READ"


def test_invalid_attribute_combination_insufficient_clearance() -> None:
    pdp = _make_pdp()
    decision = pdp.evaluate(
        AccessRequest(
            subject=_analyst(clearance_level="INTERNAL"),
            resource=_sales_resource(
                resource_name="customer_data", data_classification="CONFIDENTIAL"
            ),
            action="READ",
            environment=_valid_env(),
        )
    )
    assert decision.decision == DecisionEffect.DENY
    assert decision.matched_policy == "DENY_INSUFFICIENT_CLEARANCE"


def test_explicit_deny_precedence_over_allow() -> None:
    repo = PolicyRepository(
        [
            Policy(
                policy_id="ALLOW_ALL_READS",
                description="Broad allow rule for testing precedence.",
                effect=DecisionEffect.ALLOW,
                actions=("READ",),
                conditions=(
                    PolicyCondition("subject.tenant_id", "equals", {"attr": "resource.tenant_id"}),
                ),
                priority=1,
            ),
            Policy(
                policy_id="DENY_HIGH_PRIORITY_SECURITY_BLOCK",
                description="Explicit deny rule even at lower numeric priority.",
                effect=DecisionEffect.DENY,
                actions=("READ",),
                conditions=(
                    PolicyCondition("environment.secure_connection", "equals", False),
                ),
                priority=999,
            ),
        ]
    )
    pdp = PolicyDecisionPoint(repo)
    decision = pdp.evaluate(
        AccessRequest(
            subject=_analyst(),
            resource=_sales_resource(),
            action="READ",
            environment=_valid_env(secure_connection=False),
        )
    )
    assert decision.decision == DecisionEffect.DENY
    assert decision.matched_policy == "DENY_HIGH_PRIORITY_SECURITY_BLOCK"
    assert "ALLOW_ALL_READS" in decision.matched_allow_policies
    assert "DENY_HIGH_PRIORITY_SECURITY_BLOCK" in decision.matched_deny_policies


def test_default_deny_when_no_policy_matches() -> None:
    pdp = _make_pdp()
    decision = pdp.evaluate(
        AccessRequest(
            subject=_analyst(department="Marketing"),
            resource=_sales_resource(),
            action="READ",
            environment=_valid_env(),
        )
    )
    assert decision.decision == DecisionEffect.DENY
    assert decision.matched_policy == "DEFAULT_DENY"
    assert "default-deny" in decision.reason.lower()


def test_missing_or_invalid_required_attributes_fail_closed() -> None:
    pdp = _make_pdp()

    # Missing subject
    d1 = pdp.evaluate(
        AccessRequest(
            subject=None,
            resource=_sales_resource(),
            action="READ",
            environment=_valid_env(),
        )
    )
    assert d1.decision == DecisionEffect.DENY
    assert d1.matched_policy == "VALIDATION_FAILURE"

    # Empty user_id
    d2 = pdp.evaluate(
        AccessRequest(
            subject=_analyst(user_id=""),
            resource=_sales_resource(),
            action="READ",
            environment=_valid_env(),
        )
    )
    assert d2.decision == DecisionEffect.DENY
    assert d2.matched_policy == "VALIDATION_FAILURE"

    # Invalid IP address
    d3 = pdp.evaluate(
        AccessRequest(
            subject=_analyst(),
            resource=_sales_resource(),
            action="READ",
            environment=_valid_env(source_ip="not-an-ip"),
        )
    )
    assert d3.decision == DecisionEffect.DENY
    assert d3.matched_policy == "VALIDATION_FAILURE"

    # Invalid action
    d4 = pdp.evaluate(
        AccessRequest(
            subject=_analyst(),
            resource=_sales_resource(),
            action="DROP_TABLE",
            environment=_valid_env(),
        )
    )
    assert d4.decision == DecisionEffect.DENY
    assert d4.matched_policy == "VALIDATION_FAILURE"

    # Missing environment
    d5 = pdp.evaluate(
        AccessRequest(
            subject=_analyst(),
            resource=_sales_resource(),
            action="READ",
            environment=None,
        )
    )
    assert d5.decision == DecisionEffect.DENY
    assert d5.matched_policy == "VALIDATION_FAILURE"


def test_environment_conditions_and_inactive_user_denial() -> None:
    pdp = _make_pdp()

    # Insecure connection
    insecure = pdp.evaluate(
        AccessRequest(
            subject=_analyst(),
            resource=_sales_resource(),
            action="READ",
            environment=_valid_env(secure_connection=False),
        )
    )
    assert insecure.decision == DecisionEffect.DENY
    assert insecure.matched_policy == "DENY_INSECURE_CONNECTION"

    # Disallowed region
    bad_region = pdp.evaluate(
        AccessRequest(
            subject=_analyst(),
            resource=_sales_resource(),
            action="READ",
            environment=_valid_env(request_region="EU"),
        )
    )
    assert bad_region.decision == DecisionEffect.DENY
    assert bad_region.matched_policy == "DENY_SUBJECT_REGION_UNAUTHORIZED"

    # Inactive user
    inactive = pdp.evaluate(
        AccessRequest(
            subject=_analyst(user_status="INACTIVE"),
            resource=_sales_resource(),
            action="READ",
            environment=_valid_env(),
        )
    )
    assert inactive.decision == DecisionEffect.DENY
    assert inactive.matched_policy == "DENY_INACTIVE_USER"

    # Outside operating hours
    after_hours = pdp.evaluate(
        AccessRequest(
            subject=_analyst(),
            resource=_sales_resource(),
            action="READ",
            environment=_valid_env(request_time="23:45"),
        )
    )
    assert after_hours.decision == DecisionEffect.DENY
    assert after_hours.matched_policy == "DENY_OUTSIDE_OPERATING_HOURS"
