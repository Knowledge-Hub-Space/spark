#!/usr/bin/env bash
# Chạy BÊN TRONG container: seed dữ liệu -> spark-pipelines run -> đọc kết quả.
set -e
cd /labs/07_spark4_on_supermart
/opt/spark/bin/spark-submit --master 'local[2]' seed.py 2>&1 | grep -E "seed ok"
cd pipeline
rm -rf spark-warehouse metastore_db derby.log
echo "=== spark-pipelines dry-run (kiểm tra đồ thị, không ghi dữ liệu) ==="
/opt/spark/bin/spark-pipelines dry-run 2>&1 | grep -v -E "WARN|WARNING|^$" | tail -25
echo "=== spark-pipelines run ==="
/opt/spark/bin/spark-pipelines run 2>&1 | grep -v -E "WARN|WARNING|^$" | tail -40
echo "=== kết quả (đọc bảng materialized view từ spark-warehouse) ==="
cat > /tmp/show.py <<'PY'
from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[1]").getOrCreate(); spark.sparkContext.setLogLevel("OFF")
for t, o in [("orders_clean", "order_id"), ("revenue_by_region_product", "region, product_id"), ("top2_by_region", "region, rk"), ("sales_by_product", "product_id")]:
    print("--", t); spark.read.parquet("/labs/07_spark4_on_supermart/pipeline/spark-warehouse/" + t).orderBy(*[c.strip() for c in o.split(",")]).show()
PY
/opt/spark/bin/spark-submit --master 'local[1]' /tmp/show.py 2>&1 | grep -v -E "WARN|WARNING|^$|Setting|To adjust|Using Spark|Picked" 
