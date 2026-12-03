"""Unit and failure-scenario tests for streaming processor, consumer rebalance, and error handling."""

from __future__ import annotations

import shutil
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from iot_pipeline.config import KafkaConfig
from iot_pipeline.models import RawMessage
from iot_pipeline.monitoring.alerts import AlertManager
from iot_pipeline.monitoring.metrics import PipelineMetrics
from iot_pipeline.schema.drift_detector import SchemaDriftDetector
from iot_pipeline.schema.registry import SchemaRegistry
from iot_pipeline.schema.validator import SchemaValidator
from iot_pipeline.streaming.consumer import IoTStreamingConsumer
from iot_pipeline.streaming.processor import EventProcessor
from iot_pipeline.transform.transformer import DataTransformer
from iot_pipeline.warehouse.duckdb_writer import DuckDBWarehouseWriter


def _build_processor(tmp_path: Path, dlq_publisher=None, dlq_flusher=None):
    schema_dir = tmp_path / "schemas"
    shutil.copytree("schemas/iot_sensor", schema_dir)
    reg = SchemaRegistry(schema_dir, default_version="1.0.0")
    detector = SchemaDriftDetector(reg)
    validator = SchemaValidator(reg, detector)
    transformer = DataTransformer()
    warehouse = DuckDBWarehouseWriter(tmp_path / "wh.duckdb", max_retries=2, retry_backoff_seconds=0.01)
    warehouse.initialize()
    metrics = PipelineMetrics(tmp_path / "metrics.json")
    alerts = AlertManager(tmp_path / "alerts.log", metrics=metrics, warehouse=warehouse)
    processor = EventProcessor(
        registry=reg,
        validator=validator,
        transformer=transformer,
        warehouse=warehouse,
        metrics=metrics,
        alerts=alerts,
        batch_size=10,
        batch_timeout_seconds=1.0,
        dlq_publisher=dlq_publisher,
        dlq_flusher=dlq_flusher,
    )
    return processor, warehouse, metrics, alerts


def test_consumer_rebalance_revoke_flushes_and_updates_counts(tmp_path: Path) -> None:
    processor, warehouse, _, _ = _build_processor(tmp_path)
    kafka_cfg = KafkaConfig(bootstrap_servers="127.0.0.1:9092", group_id="test-rebalance")
    consumer = IoTStreamingConsumer(kafka_cfg, processor)
    consumer._consumer = MagicMock()
    consumer._dlq_producer = MagicMock()
    consumer._dlq_producer.flush.return_value = 0

    valid_msg = RawMessage(
        topic="iot-sensor-events",
        partition=0,
        offset=10,
        raw_bytes=b'{"schema_version":"1.0.0","device_id":"d-1","timestamp":"2026-12-03T00:00:00Z","temperature":21.5,"humidity":45.0}',
    )
    bad_msg = RawMessage(
        topic="iot-sensor-events",
        partition=0,
        offset=11,
        raw_bytes=b"{not json",
    )

    assert processor.process_message(valid_msg) is True
    assert processor.process_message(bad_msg) is False
    assert processor.pending_count == 2

    consumer._on_revoke(consumer._consumer, [])

    assert processor.pending_count == 0
    assert consumer._total_valid == 1
    assert consumer._total_quarantined == 1
    consumer._consumer.commit.assert_called_once_with(asynchronous=False)
    summary = warehouse.query_summary()
    assert summary["events_count"] == 1
    assert summary["quarantined_count"] == 1
    warehouse.close()


def test_warehouse_write_failure_retains_buffer_and_emits_alert(tmp_path: Path) -> None:
    processor, warehouse, metrics, alerts = _build_processor(tmp_path)
    msg = RawMessage(
        topic="iot-sensor-events",
        partition=0,
        offset=1,
        raw_bytes=b'{"schema_version":"1.0.0","device_id":"d-1","timestamp":"2026-12-03T00:00:00Z","temperature":21.5,"humidity":45.0}',
    )
    assert processor.process_message(msg) is True

    def _boom(_records):
        raise OSError("disk full")

    warehouse.write_batch = _boom  # type: ignore[method-assign]

    with pytest.raises(OSError, match="disk full"):
        processor.flush()

    assert len(processor._valid_buffer) == 1
    assert processor.total_valid_written == 0
    assert metrics.snapshot()["events_processed"] == 0
    assert any(a.alert_type == "PROCESSING_ERROR" for a in alerts.get_recent_alerts())
    warehouse.close()


def test_dlq_publish_failure_retains_quarantine_buffer_and_emits_alert(tmp_path: Path) -> None:
    published = []

    def _fail_flush() -> None:
        raise RuntimeError("DLQ flush incomplete (remaining=1, errors=['broker down'])")

    processor, warehouse, _, alerts = _build_processor(
        tmp_path,
        dlq_publisher=lambda rec: published.append(rec),
        dlq_flusher=_fail_flush,
    )
    bad_msg = RawMessage(
        topic="iot-sensor-events",
        partition=0,
        offset=2,
        raw_bytes=b"{broken",
    )
    assert processor.process_message(bad_msg) is False

    with pytest.raises(RuntimeError, match="DLQ flush incomplete"):
        processor.flush()

    assert len(published) == 1
    assert len(processor._quarantine_buffer) == 1
    assert processor.total_quarantined == 0
    assert any(a.alert_type == "PROCESSING_ERROR" for a in alerts.get_recent_alerts())
    warehouse.close()


def test_duplicate_kafka_offset_is_idempotent_in_warehouse(tmp_path: Path) -> None:
    processor, warehouse, _, _ = _build_processor(tmp_path)
    raw = b'{"schema_version":"1.0.0","device_id":"d-dup","timestamp":"2026-12-03T00:00:00Z","temperature":22.0,"humidity":50.0}'
    msg = RawMessage(topic="iot-sensor-events", partition=0, offset=99, raw_bytes=raw)

    processor.process_message(msg)
    processor.flush()
    processor.process_message(msg)
    processor.flush()

    summary = warehouse.query_summary()
    assert summary["events_count"] == 1
    warehouse.close()
