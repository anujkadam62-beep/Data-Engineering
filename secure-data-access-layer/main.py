"""CLI entrypoint for the ABAC Secure Data Access Layer."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from abac.access_controller import AccessController
from abac.audit_logger import AuditLogger
from abac.data_service import DataService
from abac.database import DEFAULT_DB_PATH, DatabaseManager
from abac.models import AccessResult, EnvironmentAttributes
from abac.policy import PolicyRepository
from abac.policy_engine import PolicyDecisionPoint

DEFAULT_POLICY_PATH = PROJECT_ROOT / "policies" / "policies.json"


def build_platform(
    db_path: Path = DEFAULT_DB_PATH,
    policy_path: Path = DEFAULT_POLICY_PATH,
) -> tuple[DatabaseManager, AccessController, AuditLogger]:
    """Wire together database, PDP, data service, audit logger, and access controller."""
    db_manager = DatabaseManager(db_path)
    db_manager.seed_sample_data(reset=False)
    policy_repo = PolicyRepository.from_file(policy_path)
    pdp = PolicyDecisionPoint(policy_repo)
    data_service = DataService(db_manager)
    audit_logger = AuditLogger(db_manager)
    controller = AccessController(db_manager, pdp, data_service, audit_logger)
    return db_manager, controller, audit_logger


def print_users(db_manager: DatabaseManager) -> None:
    """Display all configured user personas and their ABAC attributes."""
    users = db_manager.list_users()
    print("\n=== Registered User Personas ===")
    for idx, user in enumerate(users, start=1):
        print(
            f"{idx}. {user.user_id} ({user.display_name})\n"
            f"   Department: {user.department} | Tenant: {user.tenant_id} | "
            f"Clearance: {user.clearance_level} | Regions: {list(user.allowed_regions)} | "
            f"Status: {user.user_status}"
        )


def print_resources(db_manager: DatabaseManager) -> None:
    """Display all protected data resources and their ABAC metadata."""
    resources = db_manager.list_resources()
    print("\n=== Protected Data Resources ===")
    for idx, res in enumerate(resources, start=1):
        print(
            f"{idx}. {res.resource_name} (id={res.resource_id})\n"
            f"   Tenant: {res.tenant_id} | Classification: {res.data_classification} | "
            f"Region: {res.region} | Allowed Actions: {list(res.allowed_actions)}"
        )


def print_access_result(
    user_id: str,
    resource_name: str,
    action: str,
    env: EnvironmentAttributes,
    result: AccessResult,
) -> None:
    """Print structured authorization decision, policy explanation, and data output."""
    dec = result.decision
    print("\n--- Access Evaluation Result ---")
    print(f"User:           {user_id}")
    print(f"Resource:       {resource_name}")
    print(f"Action:         {action}")
    print(
        f"Environment:    time={env.request_time}, ip={env.source_ip}, "
        f"secure={env.secure_connection}, region={env.request_region}"
    )
    print(f"Decision:       {dec.decision.value}")
    print(f"Matched Policy: {dec.matched_policy}")
    print(f"Explanation:    {dec.reason}")
    print(f"Audit ID:       {result.audit_id}")

    if dec.is_allowed:
        if result.records:
            print(f"Returned Rows:  {len(result.records)}")
            for row in result.records:
                print(f"  - {json.dumps(row)}")
        else:
            print(f"Affected Rows:  {result.affected_rows}")
    else:
        print("Returned Rows:  0 (Access denied; protected query was not executed)")


def print_audit_logs(
    audit_logger: AuditLogger,
    *,
    limit: int = 25,
    user_id: str | None = None,
    decision: str | None = None,
) -> None:
    """Display recorded audit entries from SQLite."""
    records = audit_logger.get_audit_logs(limit=limit, user_id=user_id, decision=decision)
    print(f"\n=== Audit Log History (showing {len(records)} entries) ===")
    if not records:
        print("No audit records found.")
        return
    for rec in records:
        reason_part = f" | Reason: {rec.denial_reason}" if rec.denial_reason else ""
        print(
            f"[{rec.timestamp}] {rec.decision:<5} | user={rec.user_id} ({rec.tenant_id}) | "
            f"resource={rec.resource_name} | action={rec.requested_action} | "
            f"policy={rec.matched_policy} | ip={rec.source_ip} | "
            f"tls={rec.secure_connection}{reason_part}"
        )


def run_demo_scenarios(db_manager: DatabaseManager, controller: AccessController) -> None:
    """Execute predefined ALLOW and DENY scenarios across all personas and controls."""
    print("\n=== Running Predefined ABAC Demonstration Scenarios ===")
    standard_env = EnvironmentAttributes(
        request_time="10:30",
        source_ip="10.20.1.15",
        secure_connection=True,
        request_region="IN",
    )
    partner_env = EnvironmentAttributes(
        request_time="11:00",
        source_ip="203.0.113.42",
        secure_connection=True,
        request_region="IN",
    )
    insecure_env = EnvironmentAttributes(
        request_time="11:00",
        source_ip="10.20.1.15",
        secure_connection=False,
        request_region="IN",
    )
    foreign_region_env = EnvironmentAttributes(
        request_time="11:00",
        source_ip="10.20.1.15",
        secure_connection=True,
        request_region="US",
    )

    scenarios: list[tuple[str, str, str, str, EnvironmentAttributes, dict[str, Any] | None]] = [
        (
            "1. Analyst reads same-tenant INTERNAL sales_data",
            "analyst_01",
            "sales_data",
            "READ",
            standard_env,
            None,
        ),
        (
            "2. Analyst attempts to read CONFIDENTIAL customer_data (insufficient clearance)",
            "analyst_01",
            "customer_data",
            "READ",
            standard_env,
            None,
        ),
        (
            "3. Analyst attempts to read tenant_B public_reports (cross-tenant isolation)",
            "analyst_01",
            "public_reports",
            "READ",
            standard_env,
            None,
        ),
        (
            "4. Data Admin reads same-tenant CONFIDENTIAL customer_data",
            "admin_01",
            "customer_data",
            "READ",
            standard_env,
            None,
        ),
        (
            "5. Data Admin reads same-tenant INTERNAL operations_data",
            "admin_01",
            "operations_data",
            "READ",
            standard_env,
            None,
        ),
        (
            "6. Data Admin attempts to read tenant_B public_reports (cannot bypass tenant isolation)",
            "admin_01",
            "public_reports",
            "READ",
            standard_env,
            None,
        ),
        (
            "7. External Partner reads same-tenant PUBLIC public_reports",
            "partner_01",
            "public_reports",
            "READ",
            partner_env,
            None,
        ),
        (
            "8. External Partner attempts to read tenant_A sales_data (cross-tenant)",
            "partner_01",
            "sales_data",
            "READ",
            partner_env,
            None,
        ),
        (
            "9. External Partner attempts unauthorized WRITE on public_reports",
            "partner_01",
            "public_reports",
            "WRITE",
            partner_env,
            {"report_code": "PUB-X", "title": "Unauthorized", "region": "IN", "published_quarter": "2026-Q4", "summary": "Blocked"},
        ),
        (
            "10. Analyst attempts READ over insecure connection (TLS=False)",
            "analyst_01",
            "sales_data",
            "READ",
            insecure_env,
            None,
        ),
        (
            "11. Data Admin attempts READ from unauthorized region US",
            "admin_01",
            "customer_data",
            "READ",
            foreign_region_env,
            None,
        ),
    ]

    for title, user_id, resource_name, action, env, payload in scenarios:
        print(f"\n[{title}]")
        result = controller.process_access(
            user_id=user_id,
            resource_name=resource_name,
            action=action,
            environment=env,
            data=payload,
        )
        print_access_result(user_id, resource_name, action, env, result)


def run_interactive_cli(
    db_manager: DatabaseManager,
    controller: AccessController,
    audit_logger: AuditLogger,
) -> None:
    """Interactive menu for exploring users, resources, ABAC evaluations, and audit logs."""
    selected_user: str | None = None
    selected_resource: str | None = None
    selected_action: str = "READ"
    env = EnvironmentAttributes(
        request_time="10:30",
        source_ip="10.20.1.15",
        secure_connection=True,
        request_region="IN",
    )

    while True:
        print("\n==============================================")
        print(" ABAC Secure Data Access Layer - Interactive CLI")
        print("==============================================")
        print(
            f"Current Selection -> User: {selected_user or '<none>'} | "
            f"Resource: {selected_resource or '<none>'} | Action: {selected_action}"
        )
        print(
            f"Environment       -> time={env.request_time}, ip={env.source_ip}, "
            f"secure={env.secure_connection}, region={env.request_region}"
        )
        print("1. List available user personas")
        print("2. Select user")
        print("3. List available resources")
        print("4. Select resource")
        print("5. Select action (READ / WRITE / UPDATE / DELETE)")
        print("6. Configure environment attributes")
        print("7. Submit access request")
        print("8. Inspect access audit logs")
        print("9. Run predefined demonstration scenarios")
        print("0. Exit")

        choice = input("\nChoose an option [0-9]: ").strip()

        if choice == "1":
            print_users(db_manager)
        elif choice == "2":
            users = db_manager.list_users()
            print_users(db_manager)
            user_input = input("Enter user_id (or number): ").strip()
            if user_input.isdigit() and 1 <= int(user_input) <= len(users):
                selected_user = users[int(user_input) - 1].user_id
            else:
                selected_user = user_input
            print(f"Selected user: {selected_user}")
        elif choice == "3":
            print_resources(db_manager)
        elif choice == "4":
            resources = db_manager.list_resources()
            print_resources(db_manager)
            res_input = input("Enter resource_name (or number): ").strip()
            if res_input.isdigit() and 1 <= int(res_input) <= len(resources):
                selected_resource = resources[int(res_input) - 1].resource_name
            else:
                selected_resource = res_input
            print(f"Selected resource: {selected_resource}")
        elif choice == "5":
            action_input = input("Enter action [READ, WRITE, UPDATE, DELETE]: ").strip().upper()
            if action_input:
                selected_action = action_input
            print(f"Selected action: {selected_action}")
        elif choice == "6":
            req_time = input(f"Request time HH:MM [{env.request_time}]: ").strip() or env.request_time
            src_ip = input(f"Source IP [{env.source_ip}]: ").strip() or env.source_ip
            sec_raw = input(
                f"Secure connection true/false [{str(env.secure_connection).lower()}]: "
            ).strip().lower()
            if sec_raw in {"true", "t", "yes", "y", "1"}:
                secure = True
            elif sec_raw in {"false", "f", "no", "n", "0"}:
                secure = False
            else:
                secure = env.secure_connection
            req_region = input(f"Request region [{env.request_region}]: ").strip() or env.request_region
            env = EnvironmentAttributes(
                request_time=req_time,
                source_ip=src_ip,
                secure_connection=secure,
                request_region=req_region,
            )
            print("Environment attributes updated.")
        elif choice == "7":
            if not selected_user or not selected_resource:
                print("Please select both a user and a resource before submitting.")
                continue
            payload: dict[str, Any] | None = None
            record_id: int | None = None
            if selected_action in {"WRITE", "UPDATE"}:
                raw_json = input("Enter JSON payload for WRITE/UPDATE (or blank): ").strip()
                if raw_json:
                    try:
                        payload = json.loads(raw_json)
                    except json.JSONDecodeError as exc:
                        print(f"Invalid JSON payload: {exc}")
                        continue
            if selected_action in {"UPDATE", "DELETE"}:
                raw_id = input("Enter target record id (or blank): ").strip()
                if raw_id.isdigit():
                    record_id = int(raw_id)

            result = controller.process_access(
                user_id=selected_user,
                resource_name=selected_resource,
                action=selected_action,
                environment=env,
                data=payload,
                record_id=record_id,
            )
            print_access_result(selected_user, selected_resource, selected_action, env, result)
        elif choice == "8":
            print_audit_logs(audit_logger, limit=25)
        elif choice == "9":
            run_demo_scenarios(db_manager, controller)
        elif choice == "0":
            print("Exiting ABAC CLI.")
            break
        else:
            print("Invalid option. Please choose 0-9.")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="ABAC Secure Data Access Layer CLI"
    )
    parser.add_argument(
        "--db-path",
        default=str(DEFAULT_DB_PATH),
        help="Path to SQLite database file.",
    )
    parser.add_argument(
        "--policy-path",
        default=str(DEFAULT_POLICY_PATH),
        help="Path to ABAC policies JSON file.",
    )

    subparsers = parser.add_subparsers(dest="command")

    subparsers.add_parser("users", help="List available user personas.")
    subparsers.add_parser("resources", help="List available data resources.")
    subparsers.add_parser("demo", help="Run predefined ALLOW/DENY scenarios.")
    subparsers.add_parser("interactive", help="Launch interactive CLI menu.")

    access_parser = subparsers.add_parser("access", help="Evaluate a single access request.")
    access_parser.add_argument("--user", required=True, help="Subject user_id.")
    access_parser.add_argument("--resource", required=True, help="Target resource_name.")
    access_parser.add_argument(
        "--action",
        required=True,
        choices=["READ", "WRITE", "UPDATE", "DELETE"],
        help="Operation to perform.",
    )
    access_parser.add_argument("--time", default="10:30", help="Request time (HH:MM or ISO-8601).")
    access_parser.add_argument("--ip", default="10.20.1.15", help="Client source IP address.")
    access_parser.add_argument("--region", default="IN", help="Request origin region.")
    access_parser.add_argument(
        "--insecure",
        action="store_true",
        help="Simulate an unencrypted/insecure connection (secure_connection=False).",
    )
    access_parser.add_argument(
        "--tenant",
        default=None,
        help="Optional claimed tenant_id in request payload to test isolation checks.",
    )
    access_parser.add_argument(
        "--data",
        default=None,
        help="JSON object payload for WRITE or UPDATE operations.",
    )
    access_parser.add_argument(
        "--filter",
        default=None,
        help="JSON object equality filter for READ, UPDATE, or DELETE operations.",
    )
    access_parser.add_argument(
        "--record-id",
        type=int,
        default=None,
        help="Target row id for UPDATE or DELETE operations.",
    )

    audit_parser = subparsers.add_parser("audit", help="Inspect recorded audit logs.")
    audit_parser.add_argument("--limit", type=int, default=25, help="Max entries to display.")
    audit_parser.add_argument("--user", default=None, help="Filter by user_id.")
    audit_parser.add_argument(
        "--decision",
        choices=["ALLOW", "DENY"],
        default=None,
        help="Filter by decision outcome.",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    db_manager, controller, audit_logger = build_platform(
        db_path=Path(args.db_path),
        policy_path=Path(args.policy_path),
    )

    command = args.command or "interactive"

    if command == "users":
        print_users(db_manager)
    elif command == "resources":
        print_resources(db_manager)
    elif command == "demo":
        run_demo_scenarios(db_manager, controller)
    elif command == "audit":
        print_audit_logs(
            audit_logger,
            limit=args.limit,
            user_id=args.user,
            decision=args.decision,
        )
    elif command == "access":
        data_payload = json.loads(args.data) if args.data else None
        filter_payload = json.loads(args.filter) if args.filter else None
        env = EnvironmentAttributes(
            request_time=args.time,
            source_ip=args.ip,
            secure_connection=not args.insecure,
            request_region=args.region,
        )
        result = controller.process_access(
            user_id=args.user,
            resource_name=args.resource,
            action=args.action,
            environment=env,
            requested_tenant_id=args.tenant,
            filters=filter_payload,
            data=data_payload,
            record_id=args.record_id,
        )
        print_access_result(args.user, args.resource, args.action, env, result)
    elif command == "interactive":
        run_interactive_cli(db_manager, controller, audit_logger)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
