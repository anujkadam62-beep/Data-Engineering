"""Unit tests for monitoring metrics and alert emission."""

from __future__ import annotations

import json
from pathlib import Path

from iot_pipeline.models import SchemaDiff, TypeDriftEvent
from iot_pipeline.monitoring.alerts import AlertManager
from iot_pipeline.monitoring.metrics import PipelineMetrics


def test_metrics_and_alerts_persistence(tmp_path: Path) -> None:
    metrics_file = tmp_path / "metrics.json"
    alerts_file = tmp_path / "alerts.log"

    metrics = PipelineMetrics(metrics_file=metrics_file)
    alerts = AlertManager(alerts_file=alerts_file, metrics=metrics)

    metrics.inc_consumed(3)
    metrics.inc_processed("1.0.0", 2)
    metrics.inc_failed("data_quality_error", 1)
    metrics.record_batch_write(0.015)

    diff = SchemaDiff(
        from_version="1.0.0",
        to_version="1.1.0",
        added_fields={"battery_pct": "number"},
        compatible=True,
    )
    alerts.alert_schema_evolution(diff)
    alerts.alert_type_drift(
        "1.0.0",
        [TypeDriftEvent("temperature", "number", "string", True, "22.5", 22.5)],
        device_id="dev-1",
    )
    alerts.alert_validation_failure("data_quality_error", ["temperature > 200"], device_id="dev-2", offset=9)

    out_path = metrics.flush_snapshot()
    snapshot = json.loads(out_path.read_text(encoding="utf-8"))
    assert snapshot["events_consumed"] == 3
    assert snapshot["events_processed"] == 2
    assert snapshot["events_failed"] == 1
    assert snapshot["schema_drift_events"]["added_fields"] == 1
    assert snapshot["schema_drift_events"]["type_coerced"] == 1

    alert_lines = [json.loads(line) for line in alerts_file.read_text(encoding="utf-8").splitlines()]
    assert [a["alert_type"] for a in alert_lines] == [
        "SCHEMA_EVOLUTION_DETECTED",
        "SCHEMA_TYPE_DRIFT",
        "DATA_QUALITY_FAILURE",
    ]
