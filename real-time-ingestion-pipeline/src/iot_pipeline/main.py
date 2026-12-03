"""CLI entrypoint for running the streaming consumer, demo producer, or warehouse status check."""

from __future__ import annotations

import argparse
import json
import sys

from iot_pipeline.config import load_config
from iot_pipeline.monitoring.alerts import AlertManager
from iot_pipeline.monitoring.logger import setup_logging
from iot_pipeline.monitoring.metrics import PipelineMetrics
from iot_pipeline.schema.drift_detector import SchemaDriftDetector
from iot_pipeline.schema.registry import SchemaRegistry
from iot_pipeline.schema.validator import SchemaValidator
from iot_pipeline.streaming.consumer import IoTStreamingConsumer
from iot_pipeline.streaming.processor import EventProcessor
from iot_pipeline.streaming.producer import ensure_topics_exist, run_demo_producer
from iot_pipeline.transform.transformer import DataTransformer
from iot_pipeline.warehouse import WarehouseWriter, create_warehouse_writer


def build_consumer_components(
    config_path: str | None = None,
) -> tuple[IoTStreamingConsumer, EventProcessor, WarehouseWriter]:
    cfg = load_config(config_path)
    logger = setup_logging(cfg.monitoring.log_file, cfg.monitoring.log_level)

    registry = SchemaRegistry(
        registry_dir=cfg.schema.registry_dir,
        default_version=cfg.schema.default_version,
        compatibility_mode=cfg.schema.compatibility_mode,
        allow_type_coercion=cfg.schema.allow_type_coercion,
        reload_interval_seconds=cfg.schema.reload_interval_seconds,
    )
    drift_detector = SchemaDriftDetector(
        registry=registry,
        auto_evolve_compatible=cfg.schema.auto_evolve_compatible,
        allow_type_coercion=cfg.schema.allow_type_coercion,
    )
    validator = SchemaValidator(registry=registry, drift_detector=drift_detector)
    transformer = DataTransformer()

    warehouse = create_warehouse_writer(cfg.warehouse, cfg.processing)
    warehouse.initialize()

    try:
        metrics = PipelineMetrics(
            metrics_file=cfg.monitoring.metrics_file,
            http_port=cfg.monitoring.metrics_http_port,
        )
        alerts = AlertManager(
            alerts_file=cfg.monitoring.alerts_file,
            metrics=metrics,
            warehouse=warehouse,
            logger=logger,
        )
        processor = EventProcessor(
            registry=registry,
            validator=validator,
            transformer=transformer,
            warehouse=warehouse,
            metrics=metrics,
            alerts=alerts,
            batch_size=cfg.processing.batch_size,
            batch_timeout_seconds=cfg.processing.batch_timeout_seconds,
            logger=logger,
        )
        ensure_topics_exist(
            cfg.kafka.bootstrap_servers,
            [cfg.kafka.input_topic, cfg.kafka.dlq_topic],
        )
        consumer = IoTStreamingConsumer(cfg.kafka, processor, logger=logger)
    except Exception:
        warehouse.close()
        raise
    return consumer, processor, warehouse


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Real-Time IoT Ingestion Pipeline with Schema Drift Handling")
    parser.add_argument("--config", default="config/pipeline_config.yaml", help="Path to YAML config file")
    sub = parser.add_subparsers(dest="command", required=True)

    consume_p = sub.add_parser("consume", help="Run the Kafka streaming consumer")
    consume_p.add_argument("--max-messages", type=int, default=None)
    consume_p.add_argument("--idle-timeout", type=float, default=None)

    produce_p = sub.add_parser("produce-demo", help="Produce sample events demonstrating schema drift & failures")
    produce_p.add_argument("--delay", type=float, default=0.05)

    sub.add_parser("status", help="Print warehouse summary and metrics")

    args = parser.parse_args(argv)
    cfg = load_config(args.config)

    if args.command == "consume":
        consumer, _, warehouse = build_consumer_components(args.config)
        try:
            stats = consumer.run(
                max_messages=args.max_messages,
                idle_timeout_seconds=args.idle_timeout,
            )
            print(json.dumps(stats, indent=2))
        finally:
            warehouse.close()
        return 0

    if args.command == "produce-demo":
        setup_logging(cfg.monitoring.log_file, cfg.monitoring.log_level)
        delivered, failed = run_demo_producer(
            bootstrap_servers=cfg.kafka.bootstrap_servers,
            topic=cfg.kafka.input_topic,
            dlq_topic=cfg.kafka.dlq_topic,
            delay_seconds=args.delay,
        )
        print(json.dumps({"delivered": delivered, "failed": failed}, indent=2))
        return 0 if failed == 0 else 1

    if args.command == "status":
        warehouse = create_warehouse_writer(cfg.warehouse, cfg.processing)
        warehouse.initialize()
        try:
            summary = warehouse.query_summary()
            print(json.dumps(summary, indent=2))
        finally:
            warehouse.close()
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
