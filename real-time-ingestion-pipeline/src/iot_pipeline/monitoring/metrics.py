"""Prometheus and JSON snapshot metrics collector."""

from __future__ import annotations

import json
import threading
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from prometheus_client import CollectorRegistry, Counter, Histogram, start_http_server


class PipelineMetrics:
    """Thread-safe metrics tracker backed by Prometheus CollectorRegistry and JSON snapshots."""

    def __init__(
        self,
        metrics_file: str | Path = "logs/metrics.json",
        http_port: int = 0,
    ) -> None:
        self.metrics_file = Path(metrics_file)
        self._lock = threading.Lock()
        self.registry = CollectorRegistry()

        self.events_consumed = Counter(
            "iot_events_consumed_total",
            "Total messages consumed from Kafka",
            registry=self.registry,
        )
        self.events_processed = Counter(
            "iot_events_processed_total",
            "Total valid events transformed and written to warehouse",
            ["schema_version"],
            registry=self.registry,
        )
        self.events_failed = Counter(
            "iot_events_failed_total",
            "Total failed events routed to quarantine/DLQ",
            ["category"],
            registry=self.registry,
        )
        self.schema_drift_events = Counter(
            "iot_schema_drift_events_total",
            "Total schema drift and compatibility events detected",
            ["drift_type"],
            registry=self.registry,
        )
        self.batches_written = Counter(
            "iot_batches_written_total",
            "Total micro-batches committed to warehouse",
            registry=self.registry,
        )
        self.alerts_emitted = Counter(
            "iot_alerts_emitted_total",
            "Total monitoring alerts emitted",
            ["alert_type", "severity"],
            registry=self.registry,
        )
        self.batch_latency = Histogram(
            "iot_batch_write_latency_seconds",
            "Latency of warehouse micro-batch writes",
            registry=self.registry,
        )

        self._counts: dict[str, Any] = {
            "events_consumed": 0,
            "events_processed": 0,
            "events_processed_by_version": defaultdict(int),
            "events_failed": 0,
            "events_failed_by_category": defaultdict(int),
            "schema_drift_events": defaultdict(int),
            "batches_written": 0,
            "alerts_emitted": defaultdict(int),
            "last_batch_latency_seconds": 0.0,
        }

        if http_port > 0:
            start_http_server(http_port, registry=self.registry)

    def inc_consumed(self, count: int = 1) -> None:
        with self._lock:
            self.events_consumed.inc(count)
            self._counts["events_consumed"] += count

    def inc_processed(self, schema_version: str, count: int = 1) -> None:
        with self._lock:
            self.events_processed.labels(schema_version=schema_version).inc(count)
            self._counts["events_processed"] += count
            self._counts["events_processed_by_version"][schema_version] += count

    def inc_failed(self, category: str, count: int = 1) -> None:
        with self._lock:
            self.events_failed.labels(category=category).inc(count)
            self._counts["events_failed"] += count
            self._counts["events_failed_by_category"][category] += count

    def inc_drift(self, drift_type: str, count: int = 1) -> None:
        with self._lock:
            self.schema_drift_events.labels(drift_type=drift_type).inc(count)
            self._counts["schema_drift_events"][drift_type] += count

    def record_batch_write(self, duration_seconds: float) -> None:
        with self._lock:
            self.batches_written.inc()
            self.batch_latency.observe(duration_seconds)
            self._counts["batches_written"] += 1
            self._counts["last_batch_latency_seconds"] = round(duration_seconds, 6)

    def inc_alert(self, alert_type: str, severity: str) -> None:
        with self._lock:
            self.alerts_emitted.labels(alert_type=alert_type, severity=severity).inc()
            self._counts["alerts_emitted"][f"{severity}:{alert_type}"] += 1

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "events_consumed": self._counts["events_consumed"],
                "events_processed": self._counts["events_processed"],
                "events_processed_by_version": dict(self._counts["events_processed_by_version"]),
                "events_failed": self._counts["events_failed"],
                "events_failed_by_category": dict(self._counts["events_failed_by_category"]),
                "schema_drift_events": dict(self._counts["schema_drift_events"]),
                "batches_written": self._counts["batches_written"],
                "alerts_emitted": dict(self._counts["alerts_emitted"]),
                "last_batch_latency_seconds": self._counts["last_batch_latency_seconds"],
            }

    def flush_snapshot(self) -> Path:
        """Write current metrics snapshot atomically to JSON file."""
        data = self.snapshot()
        self.metrics_file.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.metrics_file.with_suffix(".json.tmp")
        with tmp_path.open("w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2)
        tmp_path.replace(self.metrics_file)
        return self.metrics_file
