"""Tests for SQLite audit logging of ALLOW and DENY access decisions."""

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


def _build_stack(tmp_path: Path) -> tuple[AccessController, AuditLogger]:
    db = DatabaseManager(tmp_path / "audit_test.db")
    db.seed_sample_data(reset=True)
    repo = PolicyRepository.from_file(POLICY_PATH)
    pdp = PolicyDecisionPoint(repo)
    data_service = DataService(db)
    audit = AuditLogger(db)
    controller = AccessController(db, pdp, data_service, audit)
    return controller, audit


def test_successful_access_is_recorded_in_audit_log(tmp_path: Path) -> None:
    controller, audit = _build_stack(tmp_path)
    env = EnvironmentAttributes(
        request_time="10:00",
        source_ip="10.20.30.40",
        secure_connection=True,
        request_region="IN",
    )
    result = controller.process_access(
        user_id="analyst_01",
        resource_name="sales_data",
        action="READ",
        environment=env,
    )
    assert result.decision.decision == DecisionEffect.ALLOW

    logs = audit.get_audit_logs(limit=10)
    assert len(logs) == 1
    entry = logs[0]
    assert entry.audit_id == result.audit_id
    assert entry.user_id == "analyst_01"
    assert entry.tenant_id == "tenant_A"
    assert entry.resource_name == "sales_data"
    assert entry.requested_action == "READ"
    assert entry.decision == "ALLOW"
    assert entry.matched_policy == "ALLOW_ANALYTICS_INTERNAL_READ"
    assert entry.denial_reason is None
    assert entry.source_ip == "10.20.30.40"
    assert entry.secure_connection is True


def test_denied_access_records_policy_and_reason(tmp_path: Path) -> None:
    controller, audit = _build_stack(tmp_path)
    env = EnvironmentAttributes(
        request_time="10:00",
        source_ip="10.20.30.40",
        secure_connection=False,
        request_region="IN",
    )
    result = controller.process_access(
        user_id="admin_01",
        resource_name="customer_data",
        action="READ",
        environment=env,
    )
    assert result.decision.decision == DecisionEffect.DENY

    logs = audit.get_audit_logs(user_id="admin_01", decision="DENY")
    assert len(logs) == 1
    entry = logs[0]
    assert entry.audit_id == result.audit_id
    assert entry.user_id == "admin_01"
    assert entry.tenant_id == "tenant_A"
    assert entry.resource_name == "customer_data"
    assert entry.requested_action == "READ"
    assert entry.decision == "DENY"
    assert entry.matched_policy == "DENY_INSECURE_CONNECTION"
    assert entry.denial_reason is not None and "unencrypted" in entry.denial_reason.lower()
    assert entry.source_ip == "10.20.30.40"
    assert entry.secure_connection is False
