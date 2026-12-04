#!/usr/bin/env bash
# Chạy trong container (image 4.1.x trở lên có sẵn thư viện Connect server): seed -> start server -> client
set -e
cd /labs/07_spark4_on_supermart
/opt/spark/bin/spark-submit --master 'local[2]' seed.py 2>&1 | grep "seed ok"
/opt/spark/sbin/start-connect-server.sh >/tmp/connect.log 2>&1 || { tail -20 /tmp/connect.log; exit 1; }
for i in $(seq 1 40); do (echo > /dev/tcp/localhost/15002) 2>/dev/null && break; sleep 1; done
export PYTHONPATH=$(ls /opt/spark/python/lib/py4j-*-src.zip):/opt/spark/python; python3 c_connect.py 2>&1 | grep -v -E "WARN|WARNING"
