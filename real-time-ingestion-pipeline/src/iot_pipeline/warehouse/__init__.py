"""Warehouse factory and exported classes."""

from iot_pipeline.config import ProcessingConfig, WarehouseConfig
from iot_pipeline.warehouse.base import WarehouseWriter
from iot_pipeline.warehouse.duckdb_writer import DuckDBWarehouseWriter
from iot_pipeline.warehouse.postgres_writer import PostgresWarehouseWriter


def create_warehouse_writer(
    warehouse_cfg: WarehouseConfig,
    processing_cfg: ProcessingConfig | None = None,
) -> WarehouseWriter:
    """Instantiate the configured warehouse backend."""
    max_retries = processing_cfg.max_retries if processing_cfg else 3
    retry_backoff = processing_cfg.retry_backoff_seconds if processing_cfg else 0.5
    backend = warehouse_cfg.backend.strip().lower()

    if backend == "duckdb":
        return DuckDBWarehouseWriter(
            db_path=warehouse_cfg.duckdb_path,
            table_name=warehouse_cfg.table_name,
            parquet_export_dir=warehouse_cfg.parquet_export_dir,
            enable_parquet_snapshot=warehouse_cfg.enable_parquet_snapshot,
            max_retries=max_retries,
            retry_backoff_seconds=retry_backoff,
        )
    if backend in {"postgres", "postgresql"}:
        return PostgresWarehouseWriter(
            dsn=warehouse_cfg.postgres_dsn,
            table_name=warehouse_cfg.table_name,
            max_retries=max_retries,
            retry_backoff_seconds=retry_backoff,
        )
    raise ValueError(f"Unsupported warehouse backend: {warehouse_cfg.backend!r}")


__all__ = [
    "WarehouseWriter",
    "DuckDBWarehouseWriter",
    "PostgresWarehouseWriter",
    "create_warehouse_writer",
]
