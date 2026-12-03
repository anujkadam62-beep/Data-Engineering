"""Policy definitions and JSON repository loader."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

from abac.models import Action, DecisionEffect

SUPPORTED_OPERATORS: frozenset[str] = frozenset(
    {
        "equals",
        "not_equals",
        "in",
        "not_in",
        "contains",
        "not_contains",
        "clearance_gte",
        "clearance_lt",
        "time_between",
        "not_time_between",
        "ip_in_cidr",
        "ip_not_in_cidr",
    }
)

VALID_ACTIONS: frozenset[str] = frozenset({a.value for a in Action} | {"*"})


class PolicyLoadError(ValueError):
    """Raised when policy configuration cannot be loaded or fails validation."""


@dataclass(frozen=True, slots=True)
class PolicyCondition:
    """A single declarative attribute predicate inside a policy."""

    attribute: str
    operator: str
    value: Any

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> PolicyCondition:
        """Validate and construct a PolicyCondition from a JSON object."""
        if not isinstance(raw, dict):
            raise PolicyLoadError("Policy condition must be a JSON object.")

        attribute = raw.get("attribute")
        operator = raw.get("operator")
        if not isinstance(attribute, str) or not attribute.strip():
            raise PolicyLoadError("Policy condition requires a non-empty 'attribute' string.")
        if not isinstance(operator, str) or operator not in SUPPORTED_OPERATORS:
            raise PolicyLoadError(f"Unsupported policy operator: {operator!r}")
        if "value" not in raw:
            raise PolicyLoadError(f"Policy condition for {attribute!r} is missing 'value'.")

        return cls(attribute=attribute.strip(), operator=operator, value=raw["value"])


@dataclass(frozen=True, slots=True)
class Policy:
    """Declarative ABAC policy rule."""

    policy_id: str
    description: str
    effect: DecisionEffect
    actions: tuple[str, ...]
    conditions: tuple[PolicyCondition, ...]
    priority: int = 100

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Policy:
        """Validate and construct a Policy from a JSON object."""
        if not isinstance(raw, dict):
            raise PolicyLoadError("Policy definition must be a JSON object.")

        policy_id = raw.get("policy_id")
        description = raw.get("description", "")
        effect_raw = raw.get("effect")
        actions_raw = raw.get("actions")
        conditions_raw = raw.get("conditions", [])
        priority = raw.get("priority", 100)

        if not isinstance(policy_id, str) or not policy_id.strip():
            raise PolicyLoadError("Each policy must define a non-empty 'policy_id'.")
        if not isinstance(description, str):
            raise PolicyLoadError(f"Policy {policy_id!r} has an invalid 'description'.")

        try:
            effect = DecisionEffect(str(effect_raw))
        except ValueError as exc:
            raise PolicyLoadError(
                f"Policy {policy_id!r} has invalid effect {effect_raw!r}."
            ) from exc

        if not isinstance(actions_raw, list) or not actions_raw:
            raise PolicyLoadError(f"Policy {policy_id!r} must define a non-empty 'actions' list.")

        actions: list[str] = []
        for action in actions_raw:
            if not isinstance(action, str) or action not in VALID_ACTIONS:
                raise PolicyLoadError(
                    f"Policy {policy_id!r} specifies unsupported action {action!r}."
                )
            actions.append(action)

        if not isinstance(conditions_raw, list):
            raise PolicyLoadError(f"Policy {policy_id!r} 'conditions' must be a list.")

        conditions = tuple(PolicyCondition.from_dict(item) for item in conditions_raw)

        if not isinstance(priority, int) or isinstance(priority, bool):
            raise PolicyLoadError(f"Policy {policy_id!r} 'priority' must be an integer.")

        return cls(
            policy_id=policy_id.strip(),
            description=description.strip(),
            effect=effect,
            actions=tuple(actions),
            conditions=conditions,
            priority=priority,
        )

    def applies_to_action(self, action: str) -> bool:
        """Return True if this policy applies to the requested action."""
        return "*" in self.actions or action in self.actions


class PolicyRepository:
    """Loads and validates ABAC policies from JSON configuration or memory."""

    def __init__(self, policies: list[Policy] | tuple[Policy, ...] | None = None) -> None:
        self._policies: tuple[Policy, ...] = tuple(policies or ())

    @property
    def policies(self) -> tuple[Policy, ...]:
        """Return all loaded policies."""
        return self._policies

    @classmethod
    def from_file(cls, path: str | Path) -> PolicyRepository:
        """Load and validate policies from a JSON file."""
        policy_path = Path(path)
        if not policy_path.is_file():
            raise PolicyLoadError(f"Policy configuration file not found: {policy_path}")

        try:
            payload = json.loads(policy_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise PolicyLoadError(f"Invalid JSON in policy file {policy_path}: {exc}") from exc

        if not isinstance(payload, dict) or not isinstance(payload.get("policies"), list):
            raise PolicyLoadError("Policy file must be a JSON object containing a 'policies' list.")

        policies = [Policy.from_dict(item) for item in payload["policies"]]
        seen_ids: set[str] = set()
        for policy in policies:
            if policy.policy_id in seen_ids:
                raise PolicyLoadError(f"Duplicate policy_id detected: {policy.policy_id!r}")
            seen_ids.add(policy.policy_id)

        return cls(policies)

    def get_applicable_policies(self, action: str) -> list[Policy]:
        """Retrieve policies matching the requested action, sorted by priority."""
        matching = [policy for policy in self._policies if policy.applies_to_action(action)]
        return sorted(matching, key=lambda p: (p.priority, p.policy_id))
