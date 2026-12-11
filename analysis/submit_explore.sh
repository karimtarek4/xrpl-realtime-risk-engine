#!/usr/bin/env bash
# Submit the payments exploration job to the Spark master container.
#
# Runs in local[*] mode (driver only, no workers) — this is a one-shot batch
# analysis, not a streaming job, so distributed execution is unnecessary.

set -euo pipefail

CONTAINER="${SPARK_CONTAINER:-xrpl-spark-master}"
IVY_DIR="/tmp/.ivy2"
SCRIPT_PATH="/opt/spark/analysis/explore_payments.py"

docker exec \
  -e HOME=/tmp \
  -e SPARK_MASTER="local[*]" \
  "$CONTAINER" \
  /opt/spark/bin/spark-submit \
  --master "local[*]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  --conf spark.jars.ivy="$IVY_DIR" \
  "$SCRIPT_PATH"
