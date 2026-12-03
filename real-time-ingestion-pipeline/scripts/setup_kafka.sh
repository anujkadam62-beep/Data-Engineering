#!/usr/bin/env bash
set -euo pipefail

KAFKA_VERSION="${KAFKA_VERSION:-4.4.0}"
KAFKA_HOME="${KAFKA_HOME:-/tmp/kafka}"
KAFKA_TARBALL="kafka_2.13-${KAFKA_VERSION}.tgz"
KAFKA_URL="https://downloads.apache.org/kafka/${KAFKA_VERSION}/${KAFKA_TARBALL}"

if [[ -x "${KAFKA_HOME}/bin/kafka-server-start.sh" ]]; then
  echo "Apache Kafka already installed at ${KAFKA_HOME}"
  exit 0
fi

echo "Downloading Apache Kafka ${KAFKA_VERSION}..."
mkdir -p "${KAFKA_HOME}"
curl -fsSL "${KAFKA_URL}" -o "/tmp/${KAFKA_TARBALL}"
tar -xzf "/tmp/${KAFKA_TARBALL}" --strip-components=1 -C "${KAFKA_HOME}"
rm -f "/tmp/${KAFKA_TARBALL}"
echo "Apache Kafka ${KAFKA_VERSION} installed at ${KAFKA_HOME}"
