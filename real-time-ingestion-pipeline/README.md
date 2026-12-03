# Real-Time IoT Ingestion Pipeline with Schema Drift Handling

An end-to-end streaming data engineering pipeline that ingests JSON IoT sensor telemetry via **Apache Kafka**, detects and manages **JSON Schema evolution & drift** without downtime, normalizes/enriches payloads, writes micro-batches to an analytical warehouse (**DuckDB** by default, or **PostgreSQL**), and emits structured logs, metrics, alerts, and Dead-Letter Queue (DLQ) records.

## Architecture

```text
IoT Sensor JSON Events
        ↓
Apache Kafka (iot-sensor-events)
        ↓
Streaming Consumer (manual offset commits + rebalance hooks)
        ↓
Schema Registry, Drift Detection & Compatibility Check
        ↓
Validation & Data Quality Checks ──(invalid/incompatible)──▶ Quarantine Table + Kafka DLQ (iot-sensor-dlq)
        ↓ (valid)
Data Transformation & Enrichment (snake_case, unit C/F conversion, type casting, alert severity)
        ↓
Micro-Batch Writer (transactional batching + ALTER TABLE ADD COLUMN)
        ↓
Analytical Warehouse (DuckDB / PostgreSQL)
        ↓
Monitoring & Alerting (JSON logs, alerts.log, Prometheus metrics, metrics.json, pipeline_alerts table)
```

## Project Structure

```text
.
├── config/
│   └── pipeline_config.yaml      # Kafka, schema, batching, warehouse & monitoring config
├── schemas/
│   └── iot_sensor/
│       ├── v1.0.0.json           # Base IoT telemetry schema
│       ├── v1.1.0.json           # Compatible evolution (+battery, firmware, pressure, RSSI)
│       └── v2.0.0.json           # Compatible evolution (+AQI, status, latitude, longitude)
├── scripts/
│   ├── setup_kafka.sh            # Downloads Apache Kafka 4.4.0 locally (no Docker required)
│   ├── start_kafka.sh            # Starts single-node KRaft Kafka broker on 127.0.0.1:9092
│   ├── stop_kafka.sh             # Stops local Kafka broker
│   ├── run_demo.py               # Runs live Kafka producer + consumer demonstration
│   └── inspect_warehouse.py      # Prints analytical tables, schema history, DLQ & alerts
├── src/iot_pipeline/
│   ├── config.py                 # YAML + env var configuration loader
│   ├── main.py                   # CLI entrypoint (consume | produce-demo | status)
│   ├── models.py                 # Typed pipeline data models
│   ├── schema/
│   │   ├── normalizer.py         # Canonical snake_case & alias normalization
│   │   ├── registry.py           # Versioned JSON Schema registry, hot-reload & compatibility
│   │   ├── drift_detector.py     # Field addition/removal & coercible type drift detection
│   │   └── validator.py          # Draft 2020-12 JSON Schema & data quality validation
│   ├── transform/
│   │   └── transformer.py        # Normalization, casting, C/F conversion, enrichment
│   ├── warehouse/
│   │   ├── base.py               # WarehouseWriter interface & dynamic DDL helpers
│   │   ├── duckdb_writer.py      # DuckDB transactional micro-batch & ALTER TABLE sink
│   │   └── postgres_writer.py    # PostgreSQL transactional micro-batch & ALTER TABLE sink
│   ├── monitoring/
│   │   ├── logger.py             # Structured JSON logging
│   │   ├── metrics.py            # Prometheus CollectorRegistry + JSON snapshot metrics
│   │   └── alerts.py             # AlertManager (alerts.log + logger + warehouse audit)
│   └── streaming/
│       ├── processor.py          # Micro-batch validation, transformation, DLQ & flush logic
│       ├── consumer.py           # Kafka consumer with manual commits & rebalance callbacks
│       └── producer.py           # Kafka producer + topic creation + demo event generator
├── tests/
│   ├── test_schema_drift.py
│   ├── test_transformer.py
│   ├── test_warehouse.py
│   ├── test_monitoring.py
│   └── test_e2e_kafka.py
├── docker-compose.yml            # Optional Docker stack (Kafka KRaft + PostgreSQL)
├── pyproject.toml
└── requirements.txt
```

## Setup and Running from a Clean Environment

### 1. Install Python Dependencies

```bash
python3 -m pip install -r requirements.txt
python3 -m pip install -e .
```

### 2. Start Apache Kafka

**Option A: Local KRaft Kafka (no Docker/root required, requires Java 17+):**

```bash
chmod +x scripts/*.sh
./scripts/setup_kafka.sh
./scripts/start_kafka.sh
```

**Option B: Docker Compose (Kafka + PostgreSQL):**

```bash
docker compose up -d
# Optional: switch warehouse backend to PostgreSQL
export WAREHOUSE_BACKEND=postgres
```

### 3. Run the End-to-End Demo

Run the integrated live demo (starts consumer, produces normal, evolved, type-drifted, and invalid events through Kafka, and prints warehouse & monitoring outputs):

```bash
python3 scripts/run_demo.py
python3 scripts/inspect_warehouse.py
```

Or run the consumer and producer in separate terminals:

```bash
# Terminal 1: Start continuous streaming consumer
python3 -m iot_pipeline.main --config config/pipeline_config.yaml consume

# Terminal 2: Produce demo events
python3 -m iot_pipeline.main --config config/pipeline_config.yaml produce-demo

# Check warehouse summary
python3 -m iot_pipeline.main --config config/pipeline_config.yaml status
```

### 4. Run Automated Tests

Ensure Kafka is running (`./scripts/start_kafka.sh`), then run:

```bash
pytest
```

### 5. Stop Local Kafka (when finished)

```bash
./scripts/stop_kafka.sh
```
