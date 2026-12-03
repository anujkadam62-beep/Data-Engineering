"""SQLite database management, schema setup, and strict table/column allowlists."""

from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
from typing import Iterator

from abac.models import ResourceAttributes, SubjectAttributes

# Strict allowlist of queryable analytics tables and their permissible columns.
TABLE_SCHEMAS: dict[str, frozenset[str]] = {
    "sales_data": frozenset(
        {"id", "tenant_id", "region", "quarter", "product_line", "revenue", "units_sold"}
    ),
    "customer_data": frozenset(
        {"id", "tenant_id", "customer_code", "segment", "region", "lifetime_value", "account_tier"}
    ),
    "operations_data": frozenset(
        {"id", "tenant_id", "facility", "region", "uptime_pct", "incident_count", "report_month"}
    ),
    "public_reports": frozenset(
        {"id", "tenant_id", "report_code", "title", "region", "published_quarter", "summary"}
    ),
}

DEFAULT_DB_PATH = Path(__file__).resolve().parents[2] / "data" / "sample_data.db"


class DatabaseManager:
    """Handles SQLite schema creation, metadata lookups, and seeded analytics data."""

    def __init__(self, db_path: str | Path = DEFAULT_DB_PATH) -> None:
        self.db_path = Path(db_path)

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        """Yield a configured SQLite connection with row factory enabled."""
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def initialize_schema(self) -> None:
        """Create all required metadata, analytics, and audit tables."""
        with self.connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT PRIMARY KEY,
                    department TEXT NOT NULL,
                    tenant_id TEXT NOT NULL,
                    clearance_level TEXT NOT NULL,
                    allowed_regions TEXT NOT NULL,
                    user_status TEXT NOT NULL,
                    display_name TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS resource_metadata (
                    resource_id TEXT PRIMARY KEY,
                    resource_name TEXT UNIQUE NOT NULL,
                    tenant_id TEXT NOT NULL,
                    data_classification TEXT NOT NULL,
                    region TEXT NOT NULL,
                    allowed_actions TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS sales_data (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tenant_id TEXT NOT NULL,
                    region TEXT NOT NULL,
                    quarter TEXT NOT NULL,
                    product_line TEXT NOT NULL,
                    revenue REAL NOT NULL,
                    units_sold INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS customer_data (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tenant_id TEXT NOT NULL,
                    customer_code TEXT NOT NULL,
                    segment TEXT NOT NULL,
                    region TEXT NOT NULL,
                    lifetime_value REAL NOT NULL,
                    account_tier TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS operations_data (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tenant_id TEXT NOT NULL,
                    facility TEXT NOT NULL,
                    region TEXT NOT NULL,
                    uptime_pct REAL NOT NULL,
                    incident_count INTEGER NOT NULL,
                    report_month TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS public_reports (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tenant_id TEXT NOT NULL,
                    report_code TEXT NOT NULL,
                    title TEXT NOT NULL,
                    region TEXT NOT NULL,
                    published_quarter TEXT NOT NULL,
                    summary TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS audit_logs (
                    audit_id TEXT PRIMARY KEY,
                    timestamp TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    tenant_id TEXT NOT NULL,
                    resource_name TEXT NOT NULL,
                    requested_action TEXT NOT NULL,
                    decision TEXT NOT NULL,
                    matched_policy TEXT NOT NULL,
                    denial_reason TEXT,
                    source_ip TEXT NOT NULL,
                    secure_connection INTEGER NOT NULL
                );
                """
            )

    def seed_sample_data(self, reset: bool = False) -> None:
        """Populate realistic fictional personas, resource metadata, and analytics records."""
        self.initialize_schema()
        with self.connect() as conn:
            if reset:
                for table in (
                    "users",
                    "resource_metadata",
                    "sales_data",
                    "customer_data",
                    "operations_data",
                    "public_reports",
                ):
                    conn.execute(f"DELETE FROM {table}")  # table name is a static literal

            existing_users = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            if existing_users > 0 and not reset:
                return

            users = [
                (
                    "analyst_01",
                    "Analytics",
                    "tenant_A",
                    "INTERNAL",
                    json.dumps(["IN"]),
                    "ACTIVE",
                    "Data Analyst (Tenant A)",
                ),
                (
                    "admin_01",
                    "IT",
                    "tenant_A",
                    "CONFIDENTIAL",
                    json.dumps(["IN"]),
                    "ACTIVE",
                    "Data Administrator (Tenant A)",
                ),
                (
                    "partner_01",
                    "External",
                    "tenant_B",
                    "PUBLIC",
                    json.dumps(["IN"]),
                    "ACTIVE",
                    "External Partner (Tenant B)",
                ),
            ]
            conn.executemany(
                """
                INSERT OR REPLACE INTO users (
                    user_id, department, tenant_id, clearance_level,
                    allowed_regions, user_status, display_name
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                users,
            )

            resources = [
                (
                    "res_sales_01",
                    "sales_data",
                    "tenant_A",
                    "INTERNAL",
                    "IN",
                    json.dumps(["READ", "WRITE", "UPDATE"]),
                ),
                (
                    "res_cust_01",
                    "customer_data",
                    "tenant_A",
                    "CONFIDENTIAL",
                    "IN",
                    json.dumps(["READ", "WRITE", "UPDATE", "DELETE"]),
                ),
                (
                    "res_ops_01",
                    "operations_data",
                    "tenant_A",
                    "INTERNAL",
                    "IN",
                    json.dumps(["READ", "WRITE", "UPDATE", "DELETE"]),
                ),
                (
                    "res_pub_01",
                    "public_reports",
                    "tenant_B",
                    "PUBLIC",
                    "IN",
                    json.dumps(["READ"]),
                ),
            ]
            conn.executemany(
                """
                INSERT OR REPLACE INTO resource_metadata (
                    resource_id, resource_name, tenant_id,
                    data_classification, region, allowed_actions
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                resources,
            )

            sales_rows = [
                ("tenant_A", "IN", "2026-Q1", "Cloud Analytics", 245000.00, 142),
                ("tenant_A", "IN", "2026-Q2", "Data Governance Suite", 312500.50, 189),
                ("tenant_A", "IN", "2026-Q3", "Telemetry Insights", 198400.00, 115),
                ("tenant_B", "IN", "2026-Q2", "Partner Connector", 87500.00, 44),
            ]
            conn.executemany(
                """
                INSERT INTO sales_data (
                    tenant_id, region, quarter, product_line, revenue, units_sold
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                sales_rows,
            )

            customer_rows = [
                ("tenant_A", "CUST-A101", "Enterprise", "IN", 1250000.00, "Platinum"),
                ("tenant_A", "CUST-A102", "Mid-Market", "IN", 420000.00, "Gold"),
                ("tenant_A", "CUST-A103", "Financial", "IN", 980000.00, "Platinum"),
                ("tenant_B", "CUST-B201", "Partner", "IN", 150000.00, "Standard"),
            ]
            conn.executemany(
                """
                INSERT INTO customer_data (
                    tenant_id, customer_code, segment, region, lifetime_value, account_tier
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                customer_rows,
            )

            operations_rows = [
                ("tenant_A", "BLR-DC-01", "IN", 99.97, 1, "2026-10"),
                ("tenant_A", "MUM-DC-02", "IN", 99.99, 0, "2026-11"),
                ("tenant_A", "HYD-DC-03", "IN", 99.94, 2, "2026-11"),
                ("tenant_B", "DEL-HUB-01", "IN", 99.85, 1, "2026-11"),
            ]
            conn.executemany(
                """
                INSERT INTO operations_data (
                    tenant_id, facility, region, uptime_pct, incident_count, report_month
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                operations_rows,
            )

            public_rows = [
                (
                    "tenant_B",
                    "PUB-2026-01",
                    "Q1 Regional Adoption Benchmark",
                    "IN",
                    "2026-Q1",
                    "Aggregated public adoption metrics for partner ecosystem.",
                ),
                (
                    "tenant_B",
                    "PUB-2026-02",
                    "Q2 Open Analytics Index",
                    "IN",
                    "2026-Q2",
                    "Publicly shareable industry growth summary for India region.",
                ),
                (
                    "tenant_A",
                    "PUB-A-900",
                    "Tenant A Public Release Draft",
                    "IN",
                    "2026-Q3",
                    "Tenant A owned benchmark summary.",
                ),
            ]
            conn.executemany(
                """
                INSERT INTO public_reports (
                    tenant_id, report_code, title, region, published_quarter, summary
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                public_rows,
            )

    def get_user(self, user_id: str) -> SubjectAttributes | None:
        """Fetch a user's ABAC subject attributes by user_id."""
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()
        if row is None:
            return None
        return SubjectAttributes(
            user_id=row["user_id"],
            department=row["department"],
            tenant_id=row["tenant_id"],
            clearance_level=row["clearance_level"],
            allowed_regions=tuple(json.loads(row["allowed_regions"])),
            user_status=row["user_status"],
            display_name=row["display_name"],
        )

    def list_users(self) -> list[SubjectAttributes]:
        """List all registered users ordered by user_id."""
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM users ORDER BY user_id").fetchall()
        return [
            SubjectAttributes(
                user_id=row["user_id"],
                department=row["department"],
                tenant_id=row["tenant_id"],
                clearance_level=row["clearance_level"],
                allowed_regions=tuple(json.loads(row["allowed_regions"])),
                user_status=row["user_status"],
                display_name=row["display_name"],
            )
            for row in rows
        ]

    def get_resource(self, resource_name: str) -> ResourceAttributes | None:
        """Fetch resource metadata by resource_name."""
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM resource_metadata WHERE resource_name = ?",
                (resource_name,),
            ).fetchone()
        if row is None:
            return None
        return ResourceAttributes(
            resource_id=row["resource_id"],
            resource_name=row["resource_name"],
            tenant_id=row["tenant_id"],
            data_classification=row["data_classification"],
            region=row["region"],
            allowed_actions=tuple(json.loads(row["allowed_actions"])),
        )

    def list_resources(self) -> list[ResourceAttributes]:
        """List all registered data resources ordered by resource_name."""
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM resource_metadata ORDER BY resource_name"
            ).fetchall()
        return [
            ResourceAttributes(
                resource_id=row["resource_id"],
                resource_name=row["resource_name"],
                tenant_id=row["tenant_id"],
                data_classification=row["data_classification"],
                region=row["region"],
                allowed_actions=tuple(json.loads(row["allowed_actions"])),
            )
            for row in rows
        ]
