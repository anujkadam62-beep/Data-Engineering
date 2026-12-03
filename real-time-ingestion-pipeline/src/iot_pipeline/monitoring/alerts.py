"""Alerting manager for schema drift, validation/quality failures, and processing errors."""

from __future__ import annotations

import json
import logging
import threading
import uuid
from pathlib import Path
from typing import Any

from iot_pipeline.models import AlertEvent, AlertSeverity, SchemaDiff, TypeDriftEvent
from iot_pipeline.monitoring.metrics import PipelineMetrics
from iot_pipeline.warehouse.base import WarehouseWriter


class AlertManager:
    """Emits structured alerts to alerts log, logger, metrics, and warehouse audit table."""

    def __init__(
        self,
        alerts_file: str | Path = "logs/alerts.log",
        metrics: PipelineMetrics | None = None,
        warehouse: WarehouseWriter | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.alerts_file = Path(alerts_file)
        self.alerts_file.parent.mkdir(parents=True, exist_ok=True)
        self.metrics = metrics
        self.warehouse = warehouse
        self.logger = logger or logging.getLogger("iot_pipeline.alerts")
        self._lock = threading.Lock()
        self._recent_alerts: list[AlertEvent] = []

    def emit(
        self,
        alert_type: str,
        severity: AlertSeverity,
        message: str,
        details: dict[str, Any] | None = None,
    ) -> AlertEvent:
        alert = AlertEvent(
            alert_id=str(uuid.uuid4()),
            alert_type=alert_type,
            severity=severity,
            message=message,
            details=details or {},
        )
        payload = {
            "alert_id": alert.alert_id,
            "created_at": alert.created_at.isoformat(),
            "alert_type": alert.alert_type,
            "severity": alert.severity.value,
            "message": alert.message,
            "details": alert.details,
        }

        with self._lock:
            self._recent_alerts.append(alert)
            if len(self._recent_alerts) > 500:
                self._recent_alerts = self._recent_alerts[-500:]
            with self.alerts_file.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(payload, default=str) + "\n")

        log_level = {
            AlertSeverity.INFO: logging.INFO,
            AlertSeverity.WARNING: logging.WARNING,
            AlertSeverity.ERROR: logging.ERROR,
            AlertSeverity.CRITICAL: logging.CRITICAL,
        }[severity]
        self.logger.log(log_level, "[ALERT:%s] %s", alert_type, message, extra={"alert": payload})

        if self.metrics is not None:
            self.metrics.inc_alert(alert_type, severity.value)

        if self.warehouse is not None:
            try:
                self.warehouse.record_alert(alert)
            except Exception as exc:
                self.logger.error("Failed to persist alert to warehouse: %s", exc)

        return alert

    def alert_schema_evolution(self, diff: SchemaDiff) -> AlertEvent:
        if self.metrics:
            if diff.added_fields:
                self.metrics.inc_drift("added_fields")
            if diff.removed_fields:
                self.metrics.inc_drift("removed_fields")
            if diff.modified_fields:
                self.metrics.inc_drift("modified_fields")
        return self.emit(
            alert_type="SCHEMA_EVOLUTION_DETECTED",
            severity=AlertSeverity.WARNING,
            message=f"Compatible schema evolution detected: {diff.from_version} -> {diff.to_version}",
            details=diff.to_dict(),
        )

    def alert_type_drift(self, schema_version: str, drifts: list[TypeDriftEvent], device_id: str | None = None) -> AlertEvent:
        if self.metrics:
            self.metrics.inc_drift("type_coerced", len(drifts))
        return self.emit(
            alert_type="SCHEMA_TYPE_DRIFT",
            severity=AlertSeverity.WARNING,
            message=f"Compatible field type drift coerced for schema {schema_version}",
            details={
                "device_id": device_id,
                "schema_version": schema_version,
                "drifts": [
                    {
                        "field": d.field_name,
                        "expected": d.expected_type,
                        "actual": d.actual_type,
                        "coerced": d.coerced,
                        "original_value": d.original_value,
                        "coerced_value": d.coerced_value,
                    }
                    for d in drifts
                ],
            },
        )

    def alert_schema_incompatible(self, diff: SchemaDiff, offset: int = -1) -> AlertEvent:
        if self.metrics:
            self.metrics.inc_drift("breaking")
        return self.emit(
            alert_type="SCHEMA_COMPATIBILITY_FAILURE",
            severity=AlertSeverity.ERROR,
            message=f"Incompatible schema change rejected: {diff.from_version} -> {diff.to_version}",
            details={**diff.to_dict(), "kafka_offset": offset},
        )

    def alert_validation_failure(
        self,
        category: str,
        errors: list[str],
        device_id: str | None = None,
        offset: int = -1,
    ) -> AlertEvent:
        alert_type = (
            "DATA_QUALITY_FAILURE"
            if category == "data_quality_error"
            else "SCHEMA_VALIDATION_FAILURE"
        )
        return self.emit(
            alert_type=alert_type,
            severity=AlertSeverity.ERROR,
            message=f"{alert_type} for device={device_id or 'unknown'}: {'; '.join(errors)}",
            details={
                "category": category,
                "device_id": device_id,
                "kafka_offset": offset,
                "errors": errors,
            },
        )

    def alert_processing_error(self, message: str, details: dict[str, Any] | None = None) -> AlertEvent:
        return self.emit(
            alert_type="PROCESSING_ERROR",
            severity=AlertSeverity.CRITICAL,
            message=message,
            details=details or {},
        )

    def get_recent_alerts(self) -> list[AlertEvent]:
        with self._lock:
            return list(self._recent_alerts)
