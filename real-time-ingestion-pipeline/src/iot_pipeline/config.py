"""Configuration loading and environment overrides for the IoT pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass
class KafkaConfig:
    bootstrap_servers: str = "127.0.0.1:9092"
    input_topic: str = "iot-sensor-events"
    dlq_topic: str = "iot-sensor-dlq"
    group_id: str = "iot-schema-drift-consumer-group"
    auto_offset_reset: str = "earliest"
    poll_timeout_seconds: float = 0.5


@dataclass
class SchemaConfig:
    registry_dir: str = "schemas/iot_sensor"
    default_version: str = "1.0.0"
    compatibility_mode: str = "BACKWARD"
    auto_evolve_compatible: bool = True
    allow_type_coercion: bool = True
    reload_interval_seconds: float = 2.0


@dataclass
class ProcessingConfig:
    batch_size: int = 25
    batch_timeout_seconds: float = 1.0
    max_retries: int = 3
    retry_backoff_seconds: float = 0.5


@dataclass
class WarehouseConfig:
    backend: str = "duckdb"
    duckdb_path: str = "data/warehouse/iot_lakehouse.duckdb"
    parquet_export_dir: str = "data/lakehouse/parquet"
    enable_parquet_snapshot: bool = False
    postgres_dsn: str = "postgresql://iot_user:iot_pass@localhost:5432/iot_warehouse"
    table_name: str = "iot_sensor_events"


@dataclass
class MonitoringConfig:
    log_level: str = "INFO"
    log_file: str = "logs/pipeline.log"
    alerts_file: str = "logs/alerts.log"
    metrics_file: str = "logs/metrics.json"
    metrics_http_port: int = 0


@dataclass
class PipelineConfig:
    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    schema: SchemaConfig = field(default_factory=SchemaConfig)
    processing: ProcessingConfig = field(default_factory=ProcessingConfig)
    warehouse: WarehouseConfig = field(default_factory=WarehouseConfig)
    monitoring: MonitoringConfig = field(default_factory=MonitoringConfig)


def _apply_section(cls_instance: Any, data: dict[str, Any] | None) -> None:
    if not data:
        return
    for key, value in data.items():
        if hasattr(cls_instance, key):
            setattr(cls_instance, key, value)


def _apply_env_overrides(cfg: PipelineConfig) -> None:
    env_map: dict[str, tuple[Any, str, Any]] = {
        "KAFKA_BOOTSTRAP_SERVERS": (cfg.kafka, "bootstrap_servers", str),
        "KAFKA_INPUT_TOPIC": (cfg.kafka, "input_topic", str),
        "KAFKA_DLQ_TOPIC": (cfg.kafka, "dlq_topic", str),
        "KAFKA_GROUP_ID": (cfg.kafka, "group_id", str),
        "SCHEMA_REGISTRY_DIR": (cfg.schema, "registry_dir", str),
        "SCHEMA_COMPATIBILITY_MODE": (cfg.schema, "compatibility_mode", str),
        "WAREHOUSE_BACKEND": (cfg.warehouse, "backend", str),
        "WAREHOUSE_DUCKDB_PATH": (cfg.warehouse, "duckdb_path", str),
        "WAREHOUSE_POSTGRES_DSN": (cfg.warehouse, "postgres_dsn", str),
        "PROCESSING_BATCH_SIZE": (cfg.processing, "batch_size", int),
        "PROCESSING_BATCH_TIMEOUT": (cfg.processing, "batch_timeout_seconds", float),
        "MONITORING_LOG_LEVEL": (cfg.monitoring, "log_level", str),
        "MONITORING_LOG_FILE": (cfg.monitoring, "log_file", str),
        "MONITORING_ALERTS_FILE": (cfg.monitoring, "alerts_file", str),
        "MONITORING_METRICS_FILE": (cfg.monitoring, "metrics_file", str),
        "MONITORING_METRICS_PORT": (cfg.monitoring, "metrics_http_port", int),
    }
    for env_key, (target, attr, caster) in env_map.items():
        val = os.getenv(env_key)
        if val is not None and val != "":
            setattr(target, attr, caster(val))


def load_config(config_path: str | Path | None = None) -> PipelineConfig:
    """Load pipeline configuration from YAML and apply environment overrides."""
    cfg = PipelineConfig()
    path = Path(config_path) if config_path else Path("config/pipeline_config.yaml")
    if path.exists():
        with path.open("r", encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}
        _apply_section(cfg.kafka, raw.get("kafka"))
        _apply_section(cfg.schema, raw.get("schema"))
        _apply_section(cfg.processing, raw.get("processing"))
        _apply_section(cfg.warehouse, raw.get("warehouse"))
        _apply_section(cfg.monitoring, raw.get("monitoring"))
    _apply_env_overrides(cfg)
    return cfg
