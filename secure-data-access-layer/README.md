# Secure Data Access Layer with Attribute-Based Access Control (ABAC)

## 1. Project Overview

This project implements a modular **Attribute-Based Access Control (ABAC)** Secure Data Access Layer for a multi-tenant analytics platform using Python 3.11+ and SQLite.

Rather than relying on static role-only checks (RBAC) or embedding authorization logic inside CLI handlers, every data request passes through a mandatory enforcement pipeline that evaluates subject, resource, action, and environmental context against declarative policies in [`policies/policies.json`](policies/policies.json).

---

## 2. What Is ABAC?

**Attribute-Based Access Control (ABAC)** is an authorization paradigm where access decisions (`ALLOW` or `DENY`) are computed dynamically by evaluating policies against attributes of the requesting user, the target data asset, the requested operation, and the runtime environment.

Key properties implemented in this project:
- **Default-Deny**: Requests with no matching `ALLOW` policy are automatically denied.
- **Explicit Deny Precedence**: Any matching `DENY` policy overrides all matching `ALLOW` policies.
- **Fail-Closed Validation**: Missing, malformed, or tampered attributes immediately result in `DENY`.
- **Defense-in-Depth**: Tenant isolation and SQL allowlisting are enforced both in the Policy Decision Point (PDP) and in the SQLite query layer.

---

## 3. The Four Attribute Categories

1. **Subject Attributes** (`SubjectAttributes` in [`src/abac/models.py`](src/abac/models.py))
   - `user_id`
   - `department`
   - `tenant_id`
   - `clearance_level` (`PUBLIC` < `INTERNAL` < `CONFIDENTIAL` < `RESTRICTED`)
   - `allowed_regions`
   - `user_status` (`ACTIVE`, `INACTIVE`, `SUSPENDED`)
2. **Resource Attributes** (`ResourceAttributes` in [`src/abac/models.py`](src/abac/models.py))
   - `resource_id`
   - `resource_name`
   - `tenant_id`
   - `data_classification`
   - `region`
   - `allowed_actions`
3. **Action Attributes** (`Action`)
   - `READ`, `WRITE`, `UPDATE`, `DELETE`
4. **Environment Attributes** (`EnvironmentAttributes`)
   - `request_time` (HH:MM or ISO-8601)
   - `source_ip` (validated IPv4/IPv6 checked against approved CIDRs)
   - `secure_connection` (boolean TLS/secure transport indicator)
   - `request_region` (geographic origin of request)

---

## 4. Architecture and Request Flow

Users never query SQLite tables directly. Every operation is mediated by `AccessController` (PEP), evaluated by `PolicyDecisionPoint` (PDP), enforced by `DataService`, and recorded by `AuditLogger`.

```mermaid
flowchart TD
    U[CLI / Caller Request] --> AC[AccessController - PEP]
    AC --> DBM[DatabaseManager Lookup: Subject & Resource Metadata]
    DBM --> REQ[Construct AccessRequest]
    REQ --> PDP[PolicyDecisionPoint - PDP]
    PDP --> POL[(policies/policies.json)]
    PDP -->|DENY| AUDIT_D[AuditLogger: Record DENY]
    AUDIT_D --> SAFE_ERR[Return Safe Explanation & 0 Rows]
    PDP -->|ALLOW| DS[DataService: Allowlist + Parameterized SQL + Tenant Filter]
    DS --> SQL[(SQLite: data/sample_data.db)]
    SQL --> AUDIT_A[AuditLogger: Record ALLOW]
    AUDIT_A --> RES[Return Authorized Records]
```

### Module Layout

- [`src/abac/models.py`](src/abac/models.py): Dataclasses and enums for attributes, requests, decisions, results, and audit records.
- [`src/abac/policy.py`](src/abac/policy.py): Policy schema validation and `PolicyRepository` loader for JSON policies.
- [`src/abac/policy_engine.py`](src/abac/policy_engine.py): `PolicyDecisionPoint` with fail-closed validation, attribute resolution, condition evaluation, deny-overrides, and default-deny.
- [`src/abac/access_controller.py`](src/abac/access_controller.py): Policy Enforcement Point orchestrating lookup, PDP evaluation, query execution, and auditing.
- [`src/abac/data_service.py`](src/abac/data_service.py): Mandatory SQLite gateway enforcing `ALLOW`-only execution, `TABLE_SCHEMAS` allowlisting, parameterized SQL, and `WHERE tenant_id = ?` isolation.
- [`src/abac/audit_logger.py`](src/abac/audit_logger.py): SQLite audit persistence and query API.
- [`src/abac/database.py`](src/abac/database.py): Schema initialization, sample data seeding, and metadata lookups.
- [`main.py`](main.py): Interactive and subcommand-based CLI demonstration tool.

---

## 5. Policy Model and Policy Examples

Policies live in [`policies/policies.json`](policies/policies.json). Each policy defines:
- `policy_id`, `description`, `effect` (`ALLOW` or `DENY`), `priority`, `actions`, and `conditions`.
- Conditions support attribute-to-literal and attribute-to-attribute comparisons (via `{"attr": "<path>"}`) using operators: `equals`, `not_equals`, `in`, `not_in`, `contains`, `not_contains`, `clearance_gte`, `clearance_lt`, `time_between`, `not_time_between`, `ip_in_cidr`, and `ip_not_in_cidr`.

### Example Explicit DENY Rule (Tenant Isolation)

```json
{
  "policy_id": "DENY_CROSS_TENANT_ACCESS",
  "description": "Enforce strict multi-tenant isolation; deny cross-tenant access.",
  "effect": "DENY",
  "priority": 30,
  "actions": ["*"],
  "conditions": [
    {
      "attribute": "subject.tenant_id",
      "operator": "not_equals",
      "value": {"attr": "resource.tenant_id"}
    }
  ]
}
```

### Example ALLOW Rule (Analytics Internal Read)

```json
{
  "policy_id": "ALLOW_ANALYTICS_INTERNAL_READ",
  "description": "Allow active Analytics subjects to READ PUBLIC or INTERNAL resources within their own tenant and region.",
  "effect": "ALLOW",
  "priority": 100,
  "actions": ["READ"],
  "conditions": [
    {"attribute": "subject.user_status", "operator": "equals", "value": "ACTIVE"},
    {"attribute": "subject.department", "operator": "equals", "value": "Analytics"},
    {"attribute": "subject.tenant_id", "operator": "equals", "value": {"attr": "resource.tenant_id"}},
    {"attribute": "subject.clearance_level", "operator": "clearance_gte", "value": {"attr": "resource.data_classification"}},
    {"attribute": "resource.data_classification", "operator": "in", "value": ["PUBLIC", "INTERNAL"]},
    {"attribute": "subject.allowed_regions", "operator": "contains", "value": {"attr": "environment.request_region"}},
    {"attribute": "environment.request_region", "operator": "equals", "value": {"attr": "resource.region"}},
    {"attribute": "environment.secure_connection", "operator": "equals", "value": true},
    {"attribute": "environment.request_time", "operator": "time_between", "value": ["06:00", "22:00"]},
    {"attribute": "environment.source_ip", "operator": "ip_in_cidr", "value": ["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "127.0.0.0/8"]},
    {"attribute": "resource.allowed_actions", "operator": "contains", "value": {"attr": "action"}}
  ]
}
```

---

## 6. User Personas

| User ID | Persona | Department | Tenant | Clearance | Allowed Regions | Status |
| --- | --- | --- | --- | --- | --- | --- |
| `analyst_01` | Data Analyst | `Analytics` | `tenant_A` | `INTERNAL` | `["IN"]` | `ACTIVE` |
| `admin_01` | Data Administrator | `IT` | `tenant_A` | `CONFIDENTIAL` | `["IN"]` | `ACTIVE` |
| `partner_01` | External Partner | `External` | `tenant_B` | `PUBLIC` | `["IN"]` | `ACTIVE` |

Authorization never checks persona names; decisions depend solely on the attributes above.

---

## 7. Database Schema

Initialized in `data/sample_data.db` via [`scripts/initialize_db.py`](scripts/initialize_db.py):

- **`users`**: Subject attributes (`user_id`, `department`, `tenant_id`, `clearance_level`, `allowed_regions`, `user_status`, `display_name`).
- **`resource_metadata`**: Resource attributes (`resource_id`, `resource_name`, `tenant_id`, `data_classification`, `region`, `allowed_actions`).
- **`sales_data`**: Fictional sales metrics (`tenant_id = tenant_A`, `INTERNAL`, `IN`, allowed: `READ, WRITE, UPDATE`).
- **`customer_data`**: Fictional customer tiers (`tenant_id = tenant_A`, `CONFIDENTIAL`, `IN`, allowed: `READ, WRITE, UPDATE, DELETE`).
- **`operations_data`**: Fictional infrastructure uptime metrics (`tenant_id = tenant_A`, `INTERNAL`, `IN`, allowed: `READ, WRITE, UPDATE, DELETE`).
- **`public_reports`**: Fictional partner-facing benchmarks (`tenant_id = tenant_B`, `PUBLIC`, `IN`, allowed: `READ`).
- **`audit_logs`**: Persistent decision log (`audit_id`, `timestamp`, `user_id`, `tenant_id`, `resource_name`, `requested_action`, `decision`, `matched_policy`, `denial_reason`, `source_ip`, `secure_connection`).

---

## 8. Installation Instructions

```bash
python3 -m pip install -r requirements.txt
python3 scripts/initialize_db.py --reset
```

---

## 9. CLI Usage

### Non-Interactive Commands

```bash
# List user personas and attributes
python3 main.py users

# List protected resources and metadata
python3 main.py resources

# Run all predefined ALLOW/DENY demonstration scenarios
python3 main.py demo

# Evaluate a specific access request
python3 main.py access --user analyst_01 --resource sales_data --action READ
python3 main.py access --user analyst_01 --resource customer_data --action READ
python3 main.py access --user admin_01 --resource customer_data --action READ
python3 main.py access --user partner_01 --resource public_reports --action READ --ip 203.0.113.42
python3 main.py access --user analyst_01 --resource sales_data --action READ --insecure

# Inspect SQLite audit history
python3 main.py audit --limit 20
python3 main.py audit --user analyst_01 --decision DENY
```

### Interactive Mode

```bash
python3 main.py
# or
python3 main.py interactive
```

---

## 10. Test Execution

```bash
pytest -v
```

Test suites:
- [`tests/test_policy_engine.py`](tests/test_policy_engine.py): Allow/deny logic, deny precedence, default-deny, fail-closed validation, environment checks.
- [`tests/test_access_control.py`](tests/test_access_control.py): Persona access rules, query non-execution on `DENY`, SQL injection rejection, unauthorized mutation prevention.
- [`tests/test_tenant_isolation.py`](tests/test_tenant_isolation.py): Same-tenant reads, cross-tenant denials (`tenant_A` vs `tenant_B`), admin isolation, tenant identifier tampering prevention.
- [`tests/test_audit_logging.py`](tests/test_audit_logging.py): Verification of `ALLOW` and `DENY` audit records, matched policy IDs, and denial reasons.

---

## 11. Example ALLOW and DENY Scenarios

| Persona | Resource | Action | Environment | Expected Decision | Policy / Reason |
| --- | --- | --- | --- | --- | --- |
| `analyst_01` | `sales_data` | `READ` | `IN`, `10:30`, TLS=True, `10.20.1.15` | `ALLOW` | `ALLOW_ANALYTICS_INTERNAL_READ` |
| `analyst_01` | `customer_data` | `READ` | `IN`, `10:30`, TLS=True, `10.20.1.15` | `DENY` | `DENY_INSUFFICIENT_CLEARANCE` (`INTERNAL` < `CONFIDENTIAL`) |
| `analyst_01` | `public_reports` | `READ` | `IN`, `10:30`, TLS=True, `10.20.1.15` | `DENY` | `DENY_CROSS_TENANT_ACCESS` (`tenant_A` != `tenant_B`) |
| `admin_01` | `customer_data` | `READ` | `IN`, `10:30`, TLS=True, `10.20.1.15` | `ALLOW` | `ALLOW_IT_ADMIN_OPERATIONS` |
| `admin_01` | `public_reports` | `READ` | `IN`, `10:30`, TLS=True, `10.20.1.15` | `DENY` | `DENY_CROSS_TENANT_ACCESS` |
| `partner_01` | `public_reports` | `READ` | `IN`, `11:00`, TLS=True, `203.0.113.42` | `ALLOW` | `ALLOW_EXTERNAL_PUBLIC_READ` |
| `partner_01` | `public_reports` | `WRITE` | `IN`, `11:00`, TLS=True, `203.0.113.42` | `DENY` | `DENY_UNSUPPORTED_RESOURCE_ACTION` |
| `analyst_01` | `sales_data` | `READ` | `IN`, `11:00`, TLS=False, `10.20.1.15` | `DENY` | `DENY_INSECURE_CONNECTION` |

---

## 12. Audit Logging

Every evaluation (both `ALLOW` and `DENY`) writes an entry to the `audit_logs` table containing `audit_id`, UTC `timestamp`, `user_id`, `tenant_id`, `resource_name`, `requested_action`, `decision`, `matched_policy`, `denial_reason`, `source_ip`, and `secure_connection`. Passwords, tokens, and returned row payloads are never written to audit logs.
