"""Core domain models for the ABAC Secure Data Access Layer."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any
import uuid


class Action(str, Enum):
    """Supported data access operations."""

    READ = "READ"
    WRITE = "WRITE"
    UPDATE = "UPDATE"
    DELETE = "DELETE"


class ClassificationLevel(str, Enum):
    """Ordered data sensitivity / clearance levels."""

    PUBLIC = "PUBLIC"
    INTERNAL = "INTERNAL"
    CONFIDENTIAL = "CONFIDENTIAL"
    RESTRICTED = "RESTRICTED"


CLASSIFICATION_RANK: dict[str, int] = {
    ClassificationLevel.PUBLIC.value: 1,
    ClassificationLevel.INTERNAL.value: 2,
    ClassificationLevel.CONFIDENTIAL.value: 3,
    ClassificationLevel.RESTRICTED.value: 4,
}


class UserStatus(str, Enum):
    """Account lifecycle states for subjects."""

    ACTIVE = "ACTIVE"
    INACTIVE = "INACTIVE"
    SUSPENDED = "SUSPENDED"


class DecisionEffect(str, Enum):
    """Explicit authorization outcomes."""

    ALLOW = "ALLOW"
    DENY = "DENY"


@dataclass(frozen=True, slots=True)
class SubjectAttributes:
    """Attributes describing who is requesting access."""

    user_id: str
    department: str
    tenant_id: str
    clearance_level: str
    allowed_regions: tuple[str, ...] | list[str]
    user_status: str
    display_name: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Return a serializable dictionary of subject attributes."""
        return {
            "user_id": self.user_id,
            "department": self.department,
            "tenant_id": self.tenant_id,
            "clearance_level": self.clearance_level,
            "allowed_regions": list(self.allowed_regions),
            "user_status": self.user_status,
        }


@dataclass(frozen=True, slots=True)
class ResourceAttributes:
    """Attributes describing what data resource is being requested."""

    resource_id: str
    resource_name: str
    tenant_id: str
    data_classification: str
    region: str
    allowed_actions: tuple[str, ...] | list[str]

    def to_dict(self) -> dict[str, Any]:
        """Return a serializable dictionary of resource attributes."""
        return {
            "resource_id": self.resource_id,
            "resource_name": self.resource_name,
            "tenant_id": self.tenant_id,
            "data_classification": self.data_classification,
            "region": self.region,
            "allowed_actions": list(self.allowed_actions),
        }


@dataclass(frozen=True, slots=True)
class EnvironmentAttributes:
    """Attributes describing the contextual conditions of the request."""

    request_time: str
    source_ip: str
    secure_connection: bool
    request_region: str

    def to_dict(self) -> dict[str, Any]:
        """Return a serializable dictionary of environment attributes."""
        return {
            "request_time": self.request_time,
            "source_ip": self.source_ip,
            "secure_connection": self.secure_connection,
            "request_region": self.request_region,
        }


@dataclass(frozen=True, slots=True)
class AccessRequest:
    """Complete ABAC authorization request submitted to the PDP."""

    subject: SubjectAttributes | None
    resource: ResourceAttributes | None
    action: str
    environment: EnvironmentAttributes | None
    requested_tenant_id: str | None = None
    request_id: str = field(default_factory=lambda: str(uuid.uuid4()))


@dataclass(frozen=True, slots=True)
class AccessDecision:
    """Result returned by the Policy Decision Point."""

    decision: DecisionEffect
    reason: str
    matched_policy: str | None = None
    matched_deny_policies: tuple[str, ...] = ()
    matched_allow_policies: tuple[str, ...] = ()
    evaluated_attributes: dict[str, Any] = field(default_factory=dict)

    @property
    def is_allowed(self) -> bool:
        """Return True strictly when the decision is ALLOW."""
        return self.decision == DecisionEffect.ALLOW


@dataclass(frozen=True, slots=True)
class AccessResult:
    """End-to-end outcome returned by the AccessController / DataService."""

    decision: AccessDecision
    audit_id: str
    records: list[dict[str, Any]] = field(default_factory=list)
    affected_rows: int = 0
    message: str = ""


@dataclass(frozen=True, slots=True)
class AuditRecord:
    """Structured audit log entry persisted to SQLite."""

    audit_id: str
    timestamp: str
    user_id: str
    tenant_id: str
    resource_name: str
    requested_action: str
    decision: str
    matched_policy: str
    denial_reason: str | None
    source_ip: str
    secure_connection: bool
