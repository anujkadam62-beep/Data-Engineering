#!/usr/bin/env bash
set -euo pipefail

KAFKA_HOME="${KAFKA_HOME:-/tmp/kafka}"
PID_FILE="${KAFKA_PID_FILE:-/tmp/kafka-server.pid}"

if [[ -f "${PID_FILE}" ]]; then
  PID="$(cat "${PID_FILE}")"
  if kill -0 "${PID}" 2>/dev/null; then
    echo "Stopping Kafka (PID ${PID})..."
    kill "${PID}" || true
    for _ in $(seq 1 15); do
      if ! kill -0 "${PID}" 2>/dev/null; then
        break
      fi
      sleep 1
    done
    if kill -0 "${PID}" 2>/dev/null; then
      kill -9 "${PID}" || true
    fi
  fi
  rm -f "${PID_FILE}"
  echo "Kafka stopped."
else
  "${KAFKA_HOME}/bin/kafka-server-stop.sh" || true
fi
