"""End-to-end live demonstration script running consumer + producer against Apache Kafka."""

from __future__ import annotations

import json
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from iot_pipeline.main import build_consumer_components
from iot_pipeline.streaming.producer import build_demo_events


def main() -> int:
    config_path = sys.argv[1] if len(sys.argv) > 1 else "config/pipeline_config.yaml"
    consumer, processor, warehouse = build_consumer_components(config_path)

    events = build_demo_events()
    stats_holder: dict[str, int] = {}

    def _run_consumer() -> None:
        stats_holder.update(
            consumer.run(
                max_messages=len(events),
                idle_timeout_seconds=10.0,
                install_signal_handlers=False,
            )
        )

    consumer_thread = threading.Thread(target=_run_consumer, daemon=True)
    consumer_thread.start()

    # Allow consumer group rebalance to complete before producing
    time.sleep(2.0)

    from iot_pipeline.config import load_config
    from iot_pipeline.streaming.producer import IoTEventProducer

    cfg = load_config(config_path)
    producer = IoTEventProducer(cfg.kafka.bootstrap_servers, cfg.kafka.input_topic)
    for item in events:
        if isinstance(item, str):
            producer.send_raw(item)
        else:
            producer.send_event(item)
        time.sleep(0.05)
    delivered, failed = producer.flush()
    print(f"Produced {delivered} messages (failed={failed}). Waiting for consumer...")

    consumer_thread.join(timeout=20.0)
    if consumer_thread.is_alive():
        consumer.stop()
        consumer_thread.join(timeout=5.0)
    summary = warehouse.query_summary()
    metrics = processor.metrics.snapshot()
    warehouse.close()

    print("\n=== Consumer Run Stats ===")
    print(json.dumps(stats_holder, indent=2))
    print("\n=== Warehouse Summary ===")
    print(json.dumps(summary, indent=2))
    print("\n=== Metrics Snapshot ===")
    print(json.dumps(metrics, indent=2))
    alerts_path = Path(cfg.monitoring.alerts_file)
    if alerts_path.exists():
        print(f"\n=== Recent Alerts ({alerts_path}) ===")
        print(alerts_path.read_text(encoding="utf-8").strip())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
