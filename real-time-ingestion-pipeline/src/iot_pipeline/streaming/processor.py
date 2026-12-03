"""Micro-batch event processor connecting schema drift, transformation, warehouse, and alerts."""

from __future__ import annotations

import json
import logging
import time
import uuid
from typing import Callable

from iot_pipeline.models import (
    FailureCategory,
    QuarantinedRecord,
    RawMessage,
    TransformedRecord,
)
from iot_pipeline.monitoring.alerts import AlertManager
from iot_pipeline.monitoring.metrics import PipelineMetrics
from iot_pipeline.schema.registry import SchemaRegistry
from iot_pipeline.schema.validator import SchemaValidator
from iot_pipeline.transform.transformer import DataTransformer
from iot_pipeline.warehouse.base import WarehouseWriter


class EventProcessor:
    """Validates, transforms, batches, and persists consumed IoT events."""

    def __init__(
        self,
        registry: SchemaRegistry,
        validator: SchemaValidator,
        transformer: DataTransformer,
        warehouse: WarehouseWriter,
        metrics: PipelineMetrics,
        alerts: AlertManager,
        batch_size: int = 25,
        batch_timeout_seconds: float = 1.0,
        dlq_publisher: Callable[[QuarantinedRecord], None] | None = None,
        dlq_flusher: Callable[[], None] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.registry = registry
        self.validator = validator
        self.transformer = transformer
        self.warehouse = warehouse
        self.metrics = metrics
        self.alerts = alerts
        self.batch_size = batch_size
        self.batch_timeout_seconds = batch_timeout_seconds
        self.dlq_publisher = dlq_publisher
        self.dlq_flusher = dlq_flusher
        self.logger = logger or logging.getLogger("iot_pipeline.processor")

        self._valid_buffer: list[TransformedRecord] = []
        self._quarantine_buffer: list[QuarantinedRecord] = []
        self._last_flush_time: float = time.monotonic()
        self.total_valid_written: int = 0
        self.total_quarantined: int = 0

        # Record initial baseline schemas into warehouse audit table
        for ver in self.registry.list_versions():
            schema = self.registry.get_schema(ver)
            if schema is not None:
                self.warehouse.record_schema_version(ver, schema, None)

    @property
    def pending_count(self) -> int:
        return len(self._valid_buffer) + len(self._quarantine_buffer)

    def check_schema_hot_reload(self) -> None:
        """Reload schema files added at runtime and handle compatibility/alerts."""
        updates = self.registry.reload_if_needed()
        for version, diff in updates:
            schema = self.registry.get_schema(version)
            if diff is not None and not diff.compatible and self.registry.compatibility_mode != "NONE":
                self.alerts.alert_schema_incompatible(diff)
                continue
            if schema is not None:
                self.warehouse.record_schema_version(version, schema, diff)
            if diff is not None and diff.has_changes:
                if diff.added_fields:
                    self.warehouse.ensure_evolved_columns(diff.added_fields)
                self.alerts.alert_schema_evolution(diff)

    def process_message(self, raw_msg: RawMessage) -> bool:
        """Process one RawMessage into either the valid or quarantine micro-batch buffer.

        Returns True if the message passed validation and transformation, False if quarantined.
        """
        self.check_schema_hot_reload()
        self.metrics.inc_consumed()

        raw_text = raw_msg.raw_bytes.decode("utf-8", errors="replace")
        try:
            payload = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            err = f"Invalid JSON payload: {exc}"
            self._quarantine(
                FailureCategory.JSON_DECODE_ERROR,
                err,
                raw_text,
                raw_msg,
            )
            self.alerts.alert_validation_failure(
                FailureCategory.JSON_DECODE_ERROR.value,
                [err],
                offset=raw_msg.offset,
            )
            return False

        if not isinstance(payload, dict):
            err = f"Expected JSON object payload, got {type(payload).__name__}"
            self._quarantine(
                FailureCategory.SCHEMA_VALIDATION_ERROR,
                err,
                raw_text,
                raw_msg,
            )
            self.alerts.alert_validation_failure(
                FailureCategory.SCHEMA_VALIDATION_ERROR.value,
                [err],
                offset=raw_msg.offset,
            )
            return False

        try:
            validation = self.validator.validate(payload)
            device_hint = (
                str(validation.normalized_payload.get("device_id"))
                if validation.normalized_payload.get("device_id") is not None
                else None
            )

            if validation.schema_diff is not None and validation.schema_diff.has_changes:
                if validation.schema_diff.compatible or self.registry.compatibility_mode == "NONE":
                    schema_obj = self.registry.get_schema(validation.schema_version)
                    if schema_obj is not None:
                        self.warehouse.record_schema_version(
                            validation.schema_version,
                            schema_obj,
                            validation.schema_diff,
                        )
                    if validation.evolved_fields:
                        self.warehouse.ensure_evolved_columns(validation.evolved_fields)
                    self.alerts.alert_schema_evolution(validation.schema_diff)
                else:
                    self.alerts.alert_schema_incompatible(validation.schema_diff, offset=raw_msg.offset)

            coerced_drifts = [d for d in validation.type_drifts if d.coerced]
            if coerced_drifts and validation.is_valid:
                self.alerts.alert_type_drift(
                    validation.schema_version,
                    coerced_drifts,
                    device_id=device_hint,
                )

            if not validation.is_valid:
                category = validation.failure_category or FailureCategory.SCHEMA_VALIDATION_ERROR
                err_msg = "; ".join(validation.errors)
                self._quarantine(
                    category,
                    err_msg,
                    raw_text,
                    raw_msg,
                    schema_version=validation.schema_version,
                    device_id=device_hint,
                )
                if category != FailureCategory.SCHEMA_INCOMPATIBLE_ERROR:
                    self.alerts.alert_validation_failure(
                        category.value,
                        validation.errors,
                        device_id=device_hint,
                        offset=raw_msg.offset,
                    )
                return False

            transformed = self.transformer.transform(validation, raw_msg)
            self._valid_buffer.append(transformed)
            return True

        except Exception as exc:
            err_msg = f"Unexpected processing error: {exc}"
            self.logger.exception(err_msg)
            self._quarantine(
                FailureCategory.PROCESSING_ERROR,
                err_msg,
                raw_text,
                raw_msg,
            )
            self.alerts.alert_processing_error(
                err_msg,
                details={
                    "topic": raw_msg.topic,
                    "partition": raw_msg.partition,
                    "offset": raw_msg.offset,
                },
            )
            return False

    def _quarantine(
        self,
        category: FailureCategory,
        error_message: str,
        raw_payload: str,
        raw_msg: RawMessage,
        schema_version: str | None = None,
        device_id: str | None = None,
    ) -> None:
        self.metrics.inc_failed(category.value)
        q_id = (
            str(
                uuid.uuid5(
                    uuid.NAMESPACE_URL,
                    f"dlq:{raw_msg.topic}:{raw_msg.partition}:{raw_msg.offset}",
                )
            )
            if raw_msg.offset >= 0
            else str(uuid.uuid4())
        )
        record = QuarantinedRecord(
            quarantine_id=q_id,
            failure_category=category,
            error_message=error_message,
            raw_payload=raw_payload,
            schema_version=schema_version,
            device_id=device_id,
            kafka_topic=raw_msg.topic,
            kafka_partition=raw_msg.partition,
            kafka_offset=raw_msg.offset,
        )
        self._quarantine_buffer.append(record)

    def should_flush(self) -> bool:
        if self.pending_count == 0:
            return False
        if self.pending_count >= self.batch_size:
            return True
        return (time.monotonic() - self._last_flush_time) >= self.batch_timeout_seconds

    def flush(self) -> tuple[int, int]:
        """Persist buffered valid and quarantined records to warehouse and DLQ."""
        valid_count = 0
        quarantine_count = 0

        if self._valid_buffer:
            start = time.monotonic()
            try:
                valid_count = self.warehouse.write_batch(self._valid_buffer)
                elapsed = time.monotonic() - start
                self.metrics.record_batch_write(elapsed)
                for rec in self._valid_buffer:
                    self.metrics.inc_processed(rec.schema_version)
                self.total_valid_written += valid_count
                self._valid_buffer.clear()
            except Exception as exc:
                self.alerts.alert_processing_error(
                    f"Warehouse batch write failed: {exc}",
                    details={"batch_size": len(self._valid_buffer)},
                )
                raise

        if self._quarantine_buffer:
            try:
                quarantine_count = self.warehouse.write_quarantine(self._quarantine_buffer)
                if self.dlq_publisher is not None:
                    for q_rec in self._quarantine_buffer:
                        self.dlq_publisher(q_rec)
                    if self.dlq_flusher is not None:
                        self.dlq_flusher()
                self.total_quarantined += quarantine_count
                self._quarantine_buffer.clear()
            except Exception as exc:
                self.alerts.alert_processing_error(
                    f"Quarantine/DLQ write failed: {exc}",
                    details={"quarantine_size": len(self._quarantine_buffer)},
                )
                raise

        self._last_flush_time = time.monotonic()
        self.metrics.flush_snapshot()
        return valid_count, quarantine_count
