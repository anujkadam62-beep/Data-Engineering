"""Apache Kafka streaming consumer with reliable manual offset commits and DLQ publishing."""

from __future__ import annotations

import json
import logging
import signal
import time
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer

from iot_pipeline.config import KafkaConfig
from iot_pipeline.models import QuarantinedRecord, RawMessage
from iot_pipeline.streaming.processor import EventProcessor


class IoTStreamingConsumer:
    """Consumes IoT JSON telemetry from Kafka, processes micro-batches, and commits offsets reliably."""

    def __init__(
        self,
        kafka_cfg: KafkaConfig,
        processor: EventProcessor,
        logger: logging.Logger | None = None,
    ) -> None:
        self.kafka_cfg = kafka_cfg
        self.processor = processor
        self.logger = logger or logging.getLogger("iot_pipeline.consumer")
        self._running = False
        self._total_valid = 0
        self._total_quarantined = 0
        self._run_start_valid = 0
        self._run_start_quarantined = 0
        self._dlq_delivery_errors: list[str] = []

        self._consumer = Consumer(
            {
                "bootstrap.servers": kafka_cfg.bootstrap_servers,
                "group.id": kafka_cfg.group_id,
                "auto.offset.reset": kafka_cfg.auto_offset_reset,
                "enable.auto.commit": False,
                "enable.partition.eof": False,
            }
        )
        self._dlq_producer = Producer(
            {
                "bootstrap.servers": kafka_cfg.bootstrap_servers,
                "acks": "all",
            }
        )
        # Attach DLQ publisher & flusher callbacks onto processor
        self.processor.dlq_publisher = self._publish_to_dlq
        self.processor.dlq_flusher = self._flush_dlq

    def _on_dlq_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            err_msg = str(err)
            self._dlq_delivery_errors.append(err_msg)
            self.logger.error("DLQ delivery failed: %s", err_msg)

    def _publish_to_dlq(self, record: QuarantinedRecord) -> None:
        payload = {
            "quarantine_id": record.quarantine_id,
            "failure_category": record.failure_category.value,
            "error_message": record.error_message,
            "schema_version": record.schema_version,
            "device_id": record.device_id,
            "source_topic": record.kafka_topic,
            "source_partition": record.kafka_partition,
            "source_offset": record.kafka_offset,
            "failed_at": record.failed_at.isoformat(),
            "raw_payload": record.raw_payload,
        }
        self._dlq_producer.produce(
            topic=self.kafka_cfg.dlq_topic,
            key=(record.device_id or record.quarantine_id).encode("utf-8"),
            value=json.dumps(payload).encode("utf-8"),
            callback=self._on_dlq_delivery,
        )
        self._dlq_producer.poll(0)

    def _flush_dlq(self, timeout: float = 5.0) -> None:
        remaining = self._dlq_producer.flush(timeout=timeout)
        if self._dlq_delivery_errors or remaining > 0:
            errors = list(self._dlq_delivery_errors)
            self._dlq_delivery_errors.clear()
            raise RuntimeError(
                f"DLQ flush incomplete (remaining={remaining}, errors={errors})"
            )

    def _commit_offsets(self) -> None:
        self._flush_dlq(timeout=5.0)
        try:
            self._consumer.commit(asynchronous=False)
        except Exception as exc:
            if "NO_OFFSET" not in str(exc):
                self.logger.warning("Kafka offset commit warning: %s", exc)

    def _sync_totals(self) -> None:
        self._total_valid = self.processor.total_valid_written - self._run_start_valid
        self._total_quarantined = self.processor.total_quarantined - self._run_start_quarantined

    def _flush_and_commit(self) -> tuple[int, int]:
        try:
            v, q = self.processor.flush()
        finally:
            self._sync_totals()
        self._commit_offsets()
        return v, q

    def _on_assign(self, consumer: Consumer, partitions: list[Any]) -> None:
        self.logger.info("Kafka partitions assigned: %s", [(p.topic, p.partition) for p in partitions])

    def _on_revoke(self, consumer: Consumer, partitions: list[Any]) -> None:
        self.logger.info("Kafka partitions revoking: flushing pending batch before rebalance")
        if self.processor.pending_count > 0:
            self._flush_and_commit()

    def stop(self) -> None:
        self._running = False

    def run(
        self,
        max_messages: int | None = None,
        idle_timeout_seconds: float | None = None,
        install_signal_handlers: bool = True,
    ) -> dict[str, int]:
        """Start the streaming consumption loop until stopped or optional limits are reached."""
        self._running = True
        self._run_start_valid = self.processor.total_valid_written
        self._run_start_quarantined = self.processor.total_quarantined
        self._total_valid = 0
        self._total_quarantined = 0
        if install_signal_handlers:
            def _handle_signal(signum: int, frame: Any) -> None:
                self.logger.info("Received signal %s, initiating graceful shutdown", signum)
                self.stop()

            signal.signal(signal.SIGINT, _handle_signal)
            signal.signal(signal.SIGTERM, _handle_signal)

        self._consumer.subscribe(
            [self.kafka_cfg.input_topic],
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
        )
        self.logger.info(
            "Streaming consumer started on topic=%s bootstrap=%s group=%s",
            self.kafka_cfg.input_topic,
            self.kafka_cfg.bootstrap_servers,
            self.kafka_cfg.group_id,
        )

        consumed = 0
        last_message_time = time.monotonic()

        try:
            while self._running:
                self.processor.check_schema_hot_reload()
                msg = self._consumer.poll(timeout=self.kafka_cfg.poll_timeout_seconds)

                if msg is None:
                    if self.processor.should_flush():
                        self._flush_and_commit()
                    if idle_timeout_seconds is not None and (
                        time.monotonic() - last_message_time
                    ) >= idle_timeout_seconds:
                        self.logger.info("Idle timeout (%.1fs) reached; stopping consumer.", idle_timeout_seconds)
                        break
                    continue

                if msg.error():
                    err_code = msg.error().code()
                    if err_code == KafkaError._PARTITION_EOF:
                        continue
                    self.logger.error("Kafka consumer error: %s", msg.error())
                    self.processor.alerts.alert_processing_error(
                        f"Kafka consumer error: {msg.error()}",
                        details={"error_code": str(err_code)},
                    )
                    continue

                last_message_time = time.monotonic()
                consumed += 1
                raw_key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
                raw_msg = RawMessage(
                    topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    raw_bytes=msg.value() or b"",
                    key=raw_key,
                )
                self.processor.process_message(raw_msg)

                if self.processor.should_flush():
                    self._flush_and_commit()

                if max_messages is not None and consumed >= max_messages:
                    self.logger.info("Reached max_messages=%d; stopping consumer.", max_messages)
                    break

        finally:
            try:
                if self.processor.pending_count > 0:
                    self._flush_and_commit()
                else:
                    self._flush_dlq(timeout=5.0)
            finally:
                self._consumer.close()
                self.processor.metrics.flush_snapshot()
            self.logger.info(
                "Streaming consumer stopped. consumed=%d valid_written=%d quarantined=%d",
                consumed,
                self._total_valid,
                self._total_quarantined,
            )

        return {
            "consumed": consumed,
            "valid_written": self._total_valid,
            "quarantined": self._total_quarantined,
        }
