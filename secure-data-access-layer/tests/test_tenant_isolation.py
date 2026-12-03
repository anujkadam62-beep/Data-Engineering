"""Tests for multi-tenant isolation at both PDP and SQL query layers."""

from __future__ import annotations

from pathlib import Path

from abac.access_controller import AccessController
from abac.audit_logger import AuditLogger
from abac.data_service import DataService
from abac.database import DatabaseManager
from abac.models import DecisionEffect, EnvironmentAttributes
from abac.policy import PolicyRepository
from abac.policy_engine import PolicyDecisionPoint

POLICY_PATH = Path(__file__).resolve().parents[1] / "policies" / "policies.json"


def _build_stack(tmp_path: Path) -> tuple[DatabaseManager, AccessController]:
    db = DatabaseManager(tmp_path / "tenant_test.db")
    db.seed_sample_data(reset=True)
    repo = PolicyRepository.from_file(POLICY_PATH)
    pdp = PolicyDecisionPoint(repo)
    data_service = DataService(db)
    audit = AuditLogger(db)
    controller = AccessController(db, pdp, data_service, audit)
    return db, controller


def _env(ip: str = "10.10.1.50") -> EnvironmentAttributes:
    return EnvironmentAttributes(
        request_time="12:00",
        source_ip=ip,
        secure_connection=True,
        request_region="IN",
    )


def test_tenant_a_accesses_tenant_a_data_only(tmp_path: Path) -> None:
    _, controller = _build_stack(tmp_path)
    result = controller.process_access(
        user_id="analyst_01",
        resource_name="sales_data",
        action="READ",
        environment=_env(),
    )
    assert result.decision.is_allowed
    # sales_data contains 3 tenant_A rows and 1 tenant_B row; query layer must isolate tenant_A.
    assert len(result.records) == 3
    assert all(row["tenant_id"] == "tenant_A" for row in result.records)


def test_tenant_a_cannot_access_tenant_b_data(tmp_path: Path) -> None:
    _, controller = _build_stack(tmp_path)

    analyst_cross = controller.process_access(
        user_id="analyst_01",
        resource_name="public_reports",
        action="READ",
        environment=_env(),
    )
    assert analyst_cross.decision.decision == DecisionEffect.DENY
    assert analyst_cross.decision.matched_policy == "DENY_CROSS_TENANT_ACCESS"
    assert analyst_cross.records == []

    # Even Data Administrator cannot bypass tenant isolation
    admin_cross = controller.process_access(
        user_id="admin_01",
        resource_name="public_reports",
        action="READ",
        environment=_env(),
    )
    assert admin_cross.decision.decision == DecisionEffect.DENY
    assert admin_cross.decision.matched_policy == "DENY_CROSS_TENANT_ACCESS"
    assert admin_cross.records == []


def test_tenant_b_cannot_access_tenant_a_data(tmp_path: Path) -> None:
    _, controller = _build_stack(tmp_path)

    for resource in ("sales_data", "customer_data", "operations_data"):
        res = controller.process_access(
            user_id="partner_01",
            resource_name=resource,
            action="READ",
            environment=_env(ip="203.0.113.42"),
        )
        assert res.decision.decision == DecisionEffect.DENY
        assert res.decision.matched_policy == "DENY_CROSS_TENANT_ACCESS"
        assert res.records == []


def test_attempts_to_manipulate_tenant_identifiers_are_blocked(tmp_path: Path) -> None:
    _, controller = _build_stack(tmp_path)

    # Attempt 1: Spoofing requested_tenant_id parameter
    spoofed_request = controller.process_access(
        user_id="analyst_01",
        resource_name="public_reports",
        action="READ",
        environment=_env(),
        requested_tenant_id="tenant_B",
    )
    assert spoofed_request.decision.decision == DecisionEffect.DENY
    assert spoofed_request.decision.matched_policy == "VALIDATION_FAILURE"
    assert spoofed_request.records == []

    # Attempt 2: Injecting tenant_id="tenant_B" into query filter on shared table
    filter_tamper = controller.process_access(
        user_id="analyst_01",
        resource_name="sales_data",
        action="READ",
        environment=_env(),
        filters={"tenant_id": "tenant_B"},
    )
    assert filter_tamper.decision.decision == DecisionEffect.DENY
    assert filter_tamper.decision.matched_policy == "DATA_LAYER_ENFORCEMENT"
    assert filter_tamper.records == []

    # Attempt 3: Admin attempting to WRITE a record stamped with tenant_B
    write_tamper = controller.process_access(
        user_id="admin_01",
        resource_name="operations_data",
        action="WRITE",
        environment=_env(),
        data={
            "tenant_id": "tenant_B",
            "facility": "ROGUE-DC",
            "region": "IN",
            "uptime_pct": 99.0,
            "incident_count": 0,
            "report_month": "2026-12",
        },
    )
    assert write_tamper.decision.decision == DecisionEffect.DENY
    assert write_tamper.decision.matched_policy == "DATA_LAYER_ENFORCEMENT"
    assert write_tamper.affected_rows == 0
