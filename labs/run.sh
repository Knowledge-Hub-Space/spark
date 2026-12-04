#!/usr/bin/env bash
# Usage: ./run.sh <lab/file.py> [spark4|spark35]
set -euo pipefail
LAB="${1:?lab file, e.g. 01_core_flow/lab.py}"
TARGET="${2:-spark4}"
SPARK4_IMAGE="${SPARK4_IMAGE:-apache/spark:4.0.0-python3}"
SPARK35_IMAGE="${SPARK35_IMAGE:-apache/spark:3.5.5-python3}"

case "$TARGET" in
  spark4)  IMAGE="$SPARK4_IMAGE" ;;
  spark35) IMAGE="$SPARK35_IMAGE" ;;
  *) echo "target must be spark4 or spark35" >&2; exit 1 ;;
esac

HERE="$(cd "$(dirname "$0")" && pwd)"
docker run --rm -u 0 -v "$HERE":/labs -w /labs "$IMAGE" \
  /opt/spark/bin/spark-submit --master 'local[2]' \
  --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=8 \
  "/labs/$LAB" "${@:3}" 2>&1 | grep -v -E '^(WARNING|WARN|[0-9]{2}/[0-9]{2}/[0-9]{2}|Setting default log|To adjust logging|Using Spark|Picked up|\{"ts")'
