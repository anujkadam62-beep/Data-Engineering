"""End-to-end functional test against a live Apache Kafka broker and DuckDB warehouse."""

from __future__ import annotations

import json
import shutil
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from confluent_kafka import Consumer

from iot_pipeline.config import KafkaConfig
from iot_pipeline.monitoring.alerts import AlertManager
from iot_pipeline.monitoring.logger import setup_logging
from iot_pipeline.monitoring.metrics import PipelineMetrics
from iot_pipeline.schema.drift_detector import SchemaDriftDetector
from iot_pipeline.schema.registry import SchemaRegistry
from iot_pipeline.schema.validator import SchemaValidator
from iot_pipeline.streaming.consumer import IoTStreamingConsumer
from iot_pipeline.streaming.processor import EventProcessor
from iot_pipeline.streaming.producer import IoTEventProducer, ensure_topics_exist
from iot_pipeline.transform.transformer import DataTransformer
from iot_pipeline.warehouse.duckdb_writer import DuckDBWarehouseWriter


def test_end_to_end_kafka_pipeline_all_scenarios(tmp_path: Path) -> None:
    run_id = uuid.uuid4().hex[:8]
    bootstrap = "127.0.0.1:9092"
    input_topic = f"iot-test-events-{run_id}"
    dlq_topic = f"iot-test-dlq-{run_id}"
    group_id = f"iot-test-group-{run_id}"

    ensure_topics_exist(bootstrap, [input_topic, dlq_topic])

    schema_dir = tmp_path / "schemas"
    shutil.copytree("schemas/iot_sensor", schema_dir)

    db_path = tmp_path / "warehouse.duckdb"
    log_file = tmp_path / "pipeline.log"
    alerts_file = tmp_path / "alerts.log"
    metrics_file = tmp_path / "metrics.json"

    logger = setup_logging(log_file=log_file, level="INFO", logger_name=f"iot_test_{run_id}")
    registry = SchemaRegistry(
        registry_dir=schema_dir,
        default_version="1.0.0",
        compatibility_mode="BACKWARD",
        allow_type_coercion=True,
        reload_interval_seconds=0.1,
    )
    detector = SchemaDriftDetector(registry, auto_evolve_compatible=True, allow_type_coercion=True)
    validator = SchemaValidator(registry, detector)
    transformer = DataTransformer()

    warehouse = DuckDBWarehouseWriter(db_path=db_path)
    warehouse.initialize()

    metrics = PipelineMetrics(metrics_file=metrics_file)
    alerts = AlertManager(alerts_file=alerts_file, metrics=metrics, warehouse=warehouse, logger=logger)

    processor = EventProcessor(
        registry=registry,
        validator=validator,
        transformer=transformer,
        warehouse=warehouse,
        metrics=metrics,
        alerts=alerts,
        batch_size=4,
        batch_timeout_seconds=0.5,
        logger=logger,
    )
    kafka_cfg = KafkaConfig(
        bootstrap_servers=bootstrap,
        input_topic=input_topic,
        dlq_topic=dlq_topic,
        group_id=group_id,
        auto_offset_reset="earliest",
        poll_timeout_seconds=0.2,
    )
    consumer = IoTStreamingConsumer(kafka_cfg, processor, logger=logger)

    expected_total = 10
    consumer_stats: dict[str, int] = {}

    def _run() -> None:
        consumer_stats.update(
            consumer.run(
                max_messages=expected_total,
                idle_timeout_seconds=15.0,
                install_signal_handlers=False,
            )
        )

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    time.sleep(1.5)  # wait for Kafka group join/assignment

    producer = IoTEventProducer(bootstrap_servers=bootstrap, topic=input_topic)
    now = datetime.now(timezone.utc).isoformat()

    # Test 1: Normal ingestion (v1.0.0)
    producer.send_event(
        {
            "schema_version": "1.0.0",
            "device_id": "sensor-normal-01",
            "timestamp": now,
            "temperature": 23.0,
            "humidity": 48.0,
            "location": "hall-1",
        }
    )

    # Test 2a: Compatible schema evolution (v1.1.0 with new optional fields)
    producer.send_event(
        {
            "schema_version": "1.1.0",
            "device_id": "sensor-evolved-02",
            "timestamp": now,
            "temperature": 29.5,
            "humidity": 41.0,
            "battery_pct": 91.0,
            "firmware_version": "2.4.0",
            "pressure_hpa": 1013.2,
        }
    )

    # Test 2b: Dynamic unregistered fields ('vibration_hz', 'co2_ppm')
    producer.send_event(
        {
            "schema_version": "1.1.0",
            "device_id": "sensor-dyn-03",
            "timestamp": now,
            "temperature": 42.5,
            "humidity": 35.0,
            "vibration_hz": 16.4,
            "co2_ppm": 440,
        }
    )

    # Test 2c: Hot-reload a newly dropped schema file v2.1.0.json while consumer is running
    v2_schema = json.loads((schema_dir / "v2.0.0.json").read_text(encoding="utf-8"))
    v2_schema["version"] = "2.1.0"
    v2_schema["properties"]["noise_db"] = {"type": "number", "minimum": 0, "maximum": 160}
    (schema_dir / "v2.1.0.json").write_text(json.dumps(v2_schema), encoding="utf-8")

    # Also drop an incompatible v3.0.0.json removing required device_id
    bad_schema = json.loads((schema_dir / "v1.0.0.json").read_text(encoding="utf-8"))
    bad_schema["version"] = "3.0.0"
    bad_schema["required"] = ["timestamp", "temperature", "humidity"]
    bad_schema["properties"].pop("device_id")
    (schema_dir / "v3.0.0.json").write_text(json.dumps(bad_schema), encoding="utf-8")
    producer.flush()
    time.sleep(0.4)

    producer.send_event(
        {
            "schema_version": "2.1.0",
            "device_id": "sensor-hotreload-04",
            "timestamp": now,
            "temperature": 24.0,
            "humidity": 52.0,
            "noise_db": 61.5,
        }
    )

    # Test 3: Compatible data type drift (numeric fields encoded as strings)
    producer.send_event(
        {
            "schema_version": "2.1.0",
            "device_id": "sensor-typedrift-05",
            "timestamp": now,
            "temperature": "26.4",
            "humidity": "55.0",
            "location": "bay-4",
        }
    )

    # Test 4: Failures (data quality, missing required field, uncoercible type, malformed JSON, incompatible schema)
    producer.send_event(
        {
            "schema_version": "1.0.0",
            "device_id": "sensor-dq-fail-06",
            "timestamp": now,
            "temperature": 999.0,
            "humidity": 50.0,
        }
    )
    producer.send_event(
        {
            "schema_version": "1.0.0",
            "timestamp": now,
            "temperature": 22.0,
            "humidity": 50.0,
        }
    )
    producer.send_event(
        {
            "schema_version": "1.0.0",
            "device_id": "sensor-badtype-08",
            "timestamp": now,
            "temperature": "NOT_A_NUMBER",
            "humidity": 50.0,
        }
    )
    producer.send_raw("{broken json")
    producer.send_event(
        {
            "schema_version": "3.0.0",
            "timestamp": now,
            "temperature": 22.0,
            "humidity": 50.0,
        }
    )

    delivered, failed = producer.flush()
    assert delivered == expected_total
    assert failed == 0

    thread.join(timeout=20.0)
    assert not thread.is_alive(), "Consumer did not finish in time"
    assert consumer_stats["consumed"] == expected_total
    assert consumer_stats["valid_written"] == 5
    assert consumer_stats["quarantined"] == 5

    # Test 5: Warehouse verification
    summary = warehouse.query_summary()
    assert summary["events_count"] == 5
    assert summary["quarantined_count"] == 5
    assert "vibration_hz" in summary["table_columns"]
    assert "co2_ppm" in summary["table_columns"]
    assert "noise_db" in summary["table_columns"]
    warehouse.close()

    conn = duckdb.connect(str(db_path), read_only=True)
    coerced_row = conn.execute(
        "SELECT temperature_c, humidity_pct, type_coerced FROM iot_sensor_events WHERE device_id = 'sensor-typedrift-05'"
    ).fetchone()
    assert coerced_row == (26.4, 55.0, True)

    dyn_row = conn.execute(
        "SELECT vibration_hz, co2_ppm, alert_level FROM iot_sensor_events WHERE device_id = 'sensor-dyn-03'"
    ).fetchone()
    assert dyn_row == (16.4, 440, "warning")

    categories = {
        r[0]
        for r in conn.execute("SELECT failure_category FROM quarantined_events").fetchall()
    }
    assert categories == {
        "data_quality_error",
        "schema_validation_error",
        "json_decode_error",
        "schema_incompatible_error",
    }
    conn.close()

    # Test 6: Monitoring & DLQ verification
    metrics_data = json.loads(metrics_file.read_text(encoding="utf-8"))
    assert metrics_data["events_consumed"] == 10
    assert metrics_data["events_processed"] == 5
    assert metrics_data["events_failed"] == 5
    assert metrics_data["schema_drift_events"]["added_fields"] >= 2
    assert metrics_data["schema_drift_events"]["type_coerced"] >= 2
    assert metrics_data["schema_drift_events"]["breaking"] >= 1

    alert_types = {
        json.loads(line)["alert_type"]
        for line in alerts_file.read_text(encoding="utf-8").splitlines()
    }
    assert {
        "SCHEMA_EVOLUTION_DETECTED",
        "SCHEMA_TYPE_DRIFT",
        "SCHEMA_COMPATIBILITY_FAILURE",
        "SCHEMA_VALIDATION_FAILURE",
        "DATA_QUALITY_FAILURE",
    }.issubset(alert_types)

    # Verify DLQ topic actually received the 5 failed messages
    dlq_consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"dlq-verify-{run_id}",
            "auto.offset.reset": "earliest",
        }
    )
    dlq_consumer.subscribe([dlq_topic])
    dlq_msgs = []
    deadline = time.monotonic() + 8.0
    while len(dlq_msgs) < 5 and time.monotonic() < deadline:
        m = dlq_consumer.poll(0.2)
        if m is not None and not m.error():
            dlq_msgs.append(json.loads(m.value().decode("utf-8")))
    dlq_consumer.close()
    assert len(dlq_msgs) == 5
