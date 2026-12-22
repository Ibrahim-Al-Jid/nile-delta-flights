#!/usr/bin/env bash
# Creates the Kafka topic of project 18 and describes it.
#
# Usage:
#   ./kafka/create-topic.sh
#   KAFKA_HOME=/opt/kafka ./kafka/create-topic.sh
#   BOOTSTRAP=localhost:9092 TOPIC=flights-egypt ./kafka/create-topic.sh
#
# On Windows run the same commands with kafka-topics.bat from a PowerShell window, or run this script
# inside WSL2, which the course document recommends for Kafka on Windows.

set -euo pipefail

KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka}"
KAFKA_BIN="${KAFKA_BIN:-$KAFKA_HOME/bin}"
BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"
TOPIC="${TOPIC:-flights-egypt}"
PARTITIONS="${PARTITIONS:-1}"
REPLICATION="${REPLICATION:-1}"

if [ ! -x "$KAFKA_BIN/kafka-topics.sh" ]; then
  echo "kafka-topics.sh not found under $KAFKA_BIN" >&2
  echo "Set KAFKA_HOME to your Kafka installation, for example:" >&2
  echo "  KAFKA_HOME=$HOME/kafka_2.13-3.9.0 ./kafka/create-topic.sh" >&2
  exit 1
fi

echo "bootstrap server : $BOOTSTRAP"
echo "topic            : $TOPIC"
echo "partitions       : $PARTITIONS"
echo "replication      : $REPLICATION"
echo

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists --topic "$TOPIC" \
  --partitions "$PARTITIONS" --replication-factor "$REPLICATION"

echo
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPIC"
