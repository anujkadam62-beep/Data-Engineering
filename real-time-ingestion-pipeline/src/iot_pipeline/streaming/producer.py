"""Apache Kafka IoT event producer and topic administration helpers."""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


def ensure_topics_exist(
    bootstrap_servers: str,
    topics: list[str],
    num_partitions: int = 1,
    replication_factor: int = 1,
    timeout: float = 10.0,
) -> None:
    """Ensure required Kafka topics exist before producing or consuming."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    metadata = admin.list_topics(timeout=timeout)
    existing = set(metadata.topics.keys())
    to_create = [
        NewTopic(t, num_partitions=num_partitions, replication_factor=replication_factor)
        for t in topics
        if t not in existing
    ]
    if not to_create:
        return
    futures = admin.create_topics(to_create)
    for topic, fut in futures.items():
        try:
            fut.result()
        except Exception as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise RuntimeError(f"Failed to create Kafka topic {topic!r}: {exc}") from exc


class IoTEventProducer:
    """Publishes JSON and raw IoT sensor payloads into Apache Kafka."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str = "iot-sensor-events",
        logger: logging.Logger | None = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.logger = logger or logging.getLogger("iot_pipeline.producer")
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
            }
        )
        self._delivered = 0
        self._failed = 0

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self._failed += 1
            self.logger.error("Kafka delivery failed: %s", err)
        else:
            self._delivered += 1

    def send_event(self, payload: dict[str, Any], key: str | None = None) -> None:
        msg_key = key or str(payload.get("device_id") or payload.get("deviceId") or "unknown")
        self._producer.produce(
            topic=self.topic,
            key=msg_key.encode("utf-8"),
            value=json.dumps(payload).encode("utf-8"),
            callback=self._on_delivery,
        )
        self._producer.poll(0)

    def send_raw(self, raw_text: str, key: str = "malformed") -> None:
        self._producer.produce(
            topic=self.topic,
            key=key.encode("utf-8"),
            value=raw_text.encode("utf-8"),
            callback=self._on_delivery,
        )
        self._producer.poll(0)

    def flush(self, timeout: float = 10.0) -> tuple[int, int]:
        self._producer.flush(timeout=timeout)
        return self._delivered, self._failed


def build_demo_events() -> list[dict[str, Any] | str]:
    """Generate a realistic sequence covering normal, evolved, type-drifted, and invalid events."""
    now = datetime.now(timezone.utc).isoformat()
    return [
        # 1. Normal v1.0.0 events
        {
            "schema_version": "1.0.0",
            "device_id": "sensor-boiler-01",
            "timestamp": now,
            "temperature": 22.4,
            "humidity": 45.2,
            "location": "plant-a-floor-1",
            "unit": "C",
        },
        {
            "schema_version": "1.0.0",
            "deviceId": "sensor-chiller-02",
            "timestamp": now,
            "temperature": 68.0,
            "humidity": 52.0,
            "location": "cold-storage",
            "unit": "F",
        },
        # 2. Schema evolution v1.1.0 (added optional fields: battery_pct, firmware_version, pressure_hpa, signal_strength_dbm)
        {
            "schema_version": "1.1.0",
            "device_id": "sensor-turbine-03",
            "timestamp": now,
            "temperature": 43.8,
            "humidity": 38.5,
            "location": "plant-b-roof",
            "battery_pct": 84.5,
            "firmware_version": "fw-2.3.1",
            "pressure_hpa": 1012.4,
            "signal_strength_dbm": -62,
        },
        # 3. Dynamic unregistered field evolution (adds brand-new field 'vibration_hz' & 'co2_ppm')
        {
            "schema_version": "1.1.0",
            "device_id": "sensor-motor-04",
            "timestamp": now,
            "temperature": 64.2,
            "humidity": 31.0,
            "location": "assembly-line-2",
            "battery_pct": 9.5,
            "vibration_hz": 18.75,
            "co2_ppm": 415,
        },
        # 4. Compatible type drift (numeric temperature & humidity sent as strings)
        {
            "schema_version": "2.0.0",
            "device_id": "sensor-ambient-05",
            "timestamp": now,
            "temperature": "25.6",
            "humidity": "58.4",
            "location": "warehouse-east",
            "air_quality_index": 42,
            "status": "active",
            "latitude": 37.7749,
            "longitude": -122.4194,
        },
        # 5. Data quality failure: out-of-range temperature (999.0 > 200.0)
        {
            "schema_version": "1.0.0",
            "device_id": "sensor-faulty-06",
            "timestamp": now,
            "temperature": 999.0,
            "humidity": 50.0,
            "location": "plant-a-floor-2",
        },
        # 6. Schema validation failure: missing required device_id
        {
            "schema_version": "1.0.0",
            "timestamp": now,
            "temperature": 21.0,
            "humidity": 44.0,
            "location": "unknown-zone",
        },
        # 7. Schema validation failure: uncoercible non-numeric temperature
        {
            "schema_version": "1.0.0",
            "device_id": "sensor-corrupt-07",
            "timestamp": now,
            "temperature": "NOT_A_NUMBER",
            "humidity": 48.0,
        },
        # 8. Malformed raw JSON
        "{invalid_json: true, broken",
    ]


def run_demo_producer(
    bootstrap_servers: str,
    topic: str,
    dlq_topic: str,
    delay_seconds: float = 0.05,
) -> tuple[int, int]:
    """Publish the demonstration sequence of IoT events to Kafka."""
    ensure_topics_exist(bootstrap_servers, [topic, dlq_topic])
    producer = IoTEventProducer(bootstrap_servers=bootstrap_servers, topic=topic)
    events = build_demo_events()
    for item in events:
        if isinstance(item, str):
            producer.send_raw(item)
        else:
            producer.send_event(item)
        if delay_seconds > 0:
            time.sleep(delay_seconds)
    return producer.flush()
