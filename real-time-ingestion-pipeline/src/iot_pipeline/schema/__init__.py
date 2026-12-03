"""Schema management, drift detection, compatibility checking, and validation."""

from .drift_detector import SchemaDriftDetector
from .normalizer import normalize_payload_keys, to_snake_case
from .registry import SchemaRegistry
from .validator import SchemaValidator

__all__ = [
    "SchemaRegistry",
    "SchemaDriftDetector",
    "SchemaValidator",
    "normalize_payload_keys",
    "to_snake_case",
]
