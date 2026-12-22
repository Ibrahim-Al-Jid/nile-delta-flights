#!/usr/bin/env bash
# Runs the Structured Streaming job of project 18 with the Kafka connector on the command line.
#
# Usage:
#   ./scripts/run-spark.sh                      # replay the topic from the beginning, print partial windows
#   MODE=append ./scripts/run-spark.sh          # print each window once the watermark has closed it
#   OFFSETS=latest ./scripts/run-spark.sh       # live demo, only new messages
#   CHECKPOINT=./checkpoint/live ./scripts/run-spark.sh
#
# Spark 3.5.1 on Scala 2.12, the combination in the course document's example. The connector version must
# match the Spark version exactly, and the Scala suffix must match the Spark build.

set -euo pipefail

SPARK_VERSION="${SPARK_VERSION:-3.5.1}"
SCALA_VERSION="${SCALA_VERSION:-2.12}"
PACKAGE="org.apache.spark:spark-sql-kafka-0-10_${SCALA_VERSION}:${SPARK_VERSION}"

BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"
TOPIC="${TOPIC:-flights-egypt}"
OFFSETS="${OFFSETS:-earliest}"
MODE="${MODE:-update}"
CHECKPOINT="${CHECKPOINT:-./checkpoint/flights-egypt}"
DRIVER_MEMORY="${DRIVER_MEMORY:-1g}"
JOB="$(cd "$(dirname "$0")/.." && pwd)/spark/flights_stream.py"

echo "spark   : $SPARK_VERSION, scala $SCALA_VERSION, local[*]"
echo "package : $PACKAGE"
echo "topic   : $TOPIC at $BOOTSTRAP, startingOffsets=$OFFSETS, outputMode=$MODE"
echo "checkpoint: $CHECKPOINT"
echo

exec spark-submit \
  --master 'local[*]' \
  --driver-memory "$DRIVER_MEMORY" \
  --packages "$PACKAGE" \
  "$JOB" \
  --bootstrap-servers "$BOOTSTRAP" \
  --topic "$TOPIC" \
  --starting-offsets "$OFFSETS" \
  --output-mode "$MODE" \
  --checkpoint "$CHECKPOINT" \
  --pretty
