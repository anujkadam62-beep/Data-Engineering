#!/usr/bin/env bash
set -euo pipefail

KAFKA_HOME="${KAFKA_HOME:-/tmp/kafka}"
DATA_DIR="${KAFKA_DATA_DIR:-/tmp/kafka-kraft-data}"
CONFIG_FILE="${KAFKA_DATA_DIR:-/tmp/kafka-kraft-data}/server.properties"
LOG_FILE="${KAFKA_LOG_FILE:-/tmp/kafka-server.log}"
PID_FILE="${KAFKA_PID_FILE:-/tmp/kafka-server.pid}"

if [[ ! -x "${KAFKA_HOME}/bin/kafka-server-start.sh" ]]; then
  echo "Kafka not found at ${KAFKA_HOME}. Run scripts/setup_kafka.sh first." >&2
  exit 1
fi

if [[ -f "${PID_FILE}" ]] && kill -0 "$(cat "${PID_FILE}")" 2>/dev/null; then
  echo "Kafka is already running (PID $(cat "${PID_FILE}"))."
  exit 0
fi

mkdir -p "${DATA_DIR}/logs"
cat > "${CONFIG_FILE}" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
inter.broker.listener.name=PLAINTEXT
advertised.listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
num.network.threads=3
num.io.threads=8
log.dirs=${DATA_DIR}/logs
num.partitions=1
offsets.topic.replication.factor=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
EOF

if [[ ! -f "${DATA_DIR}/logs/meta.properties" ]]; then
  CLUSTER_ID="$("${KAFKA_HOME}/bin/kafka-storage.sh" random-uuid | tail -n 1)"
  "${KAFKA_HOME}/bin/kafka-storage.sh" format --standalone -t "${CLUSTER_ID}" -c "${CONFIG_FILE}"
fi

nohup "${KAFKA_HOME}/bin/kafka-server-start.sh" "${CONFIG_FILE}" > "${LOG_FILE}" 2>&1 &
echo $! > "${PID_FILE}"

echo "Waiting for Kafka broker on 127.0.0.1:9092..."
for _ in $(seq 1 30); do
  if "${KAFKA_HOME}/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --list >/dev/null 2>&1; then
    echo "Kafka broker is ready (PID $(cat "${PID_FILE}"))."
    exit 0
  fi
  sleep 1
done

echo "Kafka failed to start within 30s. Check ${LOG_FILE}" >&2
tail -n 40 "${LOG_FILE}" >&2 || true
exit 1
