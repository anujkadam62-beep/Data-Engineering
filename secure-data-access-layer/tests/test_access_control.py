"""Tests for persona access rules, enforcement gateway, and SQL injection resistance."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest

from abac.access_controller import AccessController
from abac.audit_logger import AuditLogger
from abac.data_service import AccessDeniedError, DataService
from abac.database import DatabaseManager
from abac.models import (
    AccessDecision,
    AccessRequest,
    DecisionEffect,
    EnvironmentAttributes,
)
from abac.policy import PolicyRepository
from abac.policy_engine import PolicyDecisionPoint

POLICY_PATH = Path(__file__).resolve().parents[1] / "policies" / "policies.json"


def _build_stack(tmp_path: Path) -> tuple[DatabaseManager, AccessController, DataService, AuditLogger]:
    db_path = tmp_path / "test_abac.db"
    db = DatabaseManager(db_path)
    db.seed_sample_data(reset=True)
    repo = PolicyRepository.from_file(POLICY_PATH)
    pdp = PolicyDecisionPoint(repo)
    data_service = DataService(db)
    audit = AuditLogger(db)
    controller = AccessController(db, pdp, data_service, audit)
    return db, controller, data_service, audit


def _env(ip: str = "10.10.1.50") -> EnvironmentAttributes:
    return EnvironmentAttributes(
        request_time="11:00",
        source_ip=ip,
        secure_connection=True,
        request_region="IN",
    )


def test_analyst_accesses_permitted_internal_data(tmp_path: Path) -> None:
    _, controller, _, _ = _build_stack(tmp_path)
    result = controller.process_access(
        user_id="analyst_01",
        resource_name="sales_data",
        action="READ",
        environment=_env(),
    )
    assert result.decision.decision == DecisionEffect.ALLOW
    assert len(result.records) == 3
    assert all(row["tenant_id"] == "tenant_A" for row in result.records)


def test_analyst_denied_confidential_data_and_query_not_executed(tmp_path: Path) -> None:
    _, controller, data_service, _ = _build_stack(tmp_path)
    with patch.object(
        data_service, "execute_authorized_operation", wraps=data_service.execute_authorized_operation
    ) as spy_exec:
        result = controller.process_access(
            user_id="analyst_01",
            resource_name="customer_data",
            action="READ",
            environment=_env(),
        )
        spy_exec.assert_not_called()

    assert result.decision.decision == DecisionEffect.DENY
    assert result.decision.matched_policy == "DENY_INSUFFICIENT_CLEARANCE"
    assert result.records == []


def test_administrator_performs_permitted_operations(tmp_path: Path) -> None:
    _, controller, _, _ = _build_stack(tmp_path)

    read_res = controller.process_access(
        user_id="admin_01",
        resource_name="customer_data",
        action="READ",
        environment=_env(),
    )
    assert read_res.decision.is_allowed
    assert len(read_res.records) == 3

    write_res = controller.process_access(
        user_id="admin_01",
        resource_name="customer_data",
        action="WRITE",
        environment=_env(),
        data={
            "customer_code": "CUST-A999",
            "segment": "Healthcare",
            "region": "IN",
            "lifetime_value": 550000.0,
            "account_tier": "Gold",
        },
    )
    assert write_res.decision.is_allowed
    assert write_res.affected_rows == 1

    update_res = controller.process_access(
        user_id="admin_01",
        resource_name="customer_data",
        action="UPDATE",
        environment=_env(),
        filters={"customer_code": "CUST-A999"},
        data={"account_tier": "Platinum"},
    )
    assert update_res.decision.is_allowed
    assert update_res.affected_rows == 1


def test_external_partner_reads_public_data_and_cannot_mutate(tmp_path: Path) -> None:
    _, controller, _, _ = _build_stack(tmp_path)

    read_res = controller.process_access(
        user_id="partner_01",
        resource_name="public_reports",
        action="READ",
        environment=_env(ip="203.0.113.10"),
    )
    assert read_res.decision.is_allowed
    assert len(read_res.records) == 2
    assert all(row["tenant_id"] == "tenant_B" for row in read_res.records)

    for forbidden_action in ("WRITE", "UPDATE", "DELETE"):
        deny_res = controller.process_access(
            user_id="partner_01",
            resource_name="public_reports",
            action=forbidden_action,
            environment=_env(ip="203.0.113.10"),
            data={"title": "Tampered"} if forbidden_action in {"WRITE", "UPDATE"} else None,
            record_id=1 if forbidden_action in {"UPDATE", "DELETE"} else None,
        )
        assert deny_res.decision.decision == DecisionEffect.DENY
        assert deny_res.affected_rows == 0


def test_unauthorized_write_by_analyst_cannot_modify_data(tmp_path: Path) -> None:
    db, controller, _, _ = _build_stack(tmp_path)
    with db.connect() as conn:
        before_count = conn.execute("SELECT COUNT(*) FROM sales_data").fetchone()[0]

    deny_res = controller.process_access(
        user_id="analyst_01",
        resource_name="sales_data",
        action="WRITE",
        environment=_env(),
        data={
            "region": "IN",
            "quarter": "2026-Q4",
            "product_line": "Unauthorized Insert",
            "revenue": 999999.0,
            "units_sold": 1,
        },
    )
    assert deny_res.decision.decision == DecisionEffect.DENY
    assert deny_res.affected_rows == 0

    with db.connect() as conn:
        after_count = conn.execute("SELECT COUNT(*) FROM sales_data").fetchone()[0]
    assert after_count == before_count


def test_data_service_refuses_direct_execution_on_deny(tmp_path: Path) -> None:
    db, _, data_service, _ = _build_stack(tmp_path)
    user = db.get_user("analyst_01")
    resource = db.get_resource("sales_data")
    request = AccessRequest(
        subject=user,
        resource=resource,
        action="READ",
        environment=_env(),
    )
    deny_decision = AccessDecision(
        decision=DecisionEffect.DENY,
        reason="Denied for test",
        matched_policy="TEST_DENY",
    )
    with pytest.raises(AccessDeniedError):
        data_service.execute_authorized_operation(request, deny_decision)


def test_sql_injection_attempts_are_rejected(tmp_path: Path) -> None:
    db, controller, _, _ = _build_stack(tmp_path)

    # Injection attempt via resource/table name
    bad_table = controller.process_access(
        user_id="admin_01",
        resource_name="sales_data; DROP TABLE users; --",
        action="READ",
        environment=_env(),
    )
    assert bad_table.decision.decision == DecisionEffect.DENY

    # Injection attempt via filter column name
    bad_column = controller.process_access(
        user_id="analyst_01",
        resource_name="sales_data",
        action="READ",
        environment=_env(),
        filters={"region = 'IN' OR 1=1 --": "IN"},
    )
    assert bad_column.decision.decision == DecisionEffect.DENY
    assert bad_column.decision.matched_policy == "DATA_LAYER_ENFORCEMENT"
    assert bad_column.records == []

    # Injection attempt via parameterized filter value (returns 0 rows, does not break SQL)
    bad_value = controller.process_access(
        user_id="analyst_01",
        resource_name="sales_data",
        action="READ",
        environment=_env(),
        filters={"quarter": "2026-Q1' OR '1'='1"},
    )
    assert bad_value.decision.is_allowed
    assert bad_value.records == []

    # Verify users table is intact
    assert len(db.list_users()) == 3
