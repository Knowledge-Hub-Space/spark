#!/usr/bin/env bash
# Usage: ./build-image.sh 4.0.0   -> tạo image spark-lab:4.0.0 (dùng: SPARK4_IMAGE=spark-lab:4.0.0 ./run.sh ...)
set -euo pipefail
V="${1:?version, e.g. 4.0.0}"
docker build -q --build-arg BASE="apache/spark:${V}-python3" -t "spark-lab:${V}" "$(cd "$(dirname "$0")" && pwd)"
