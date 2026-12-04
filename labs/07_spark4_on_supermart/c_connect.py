"""4.x: Spark Connect. Client chỉ dựng *unresolved plan* (protobuf) gửi qua gRPC; Driver làm Analyze→...→Task.
Chạy bên trong container sau khi start-connect-server (xem run_connect.sh)."""
import os, subprocess
from pyspark.sql import SparkSession, functions as F, Window
spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
print("client class:", type(spark).__module__, "| version (server):", spark.version)
print("client process có JVM không? ->", any("java" in l for l in subprocess.run(["ps", "-o", "pid,cmd", "--ppid", str(os.getpid())], capture_output=True, text=True).stdout.splitlines()))
orders = spark.read.parquet("/tmp/sm/orders"); stores = spark.read.parquet("/tmp/sm/stores")
q = (orders.filter("order_date >= '2026-10-01'").join(stores, "store_id").groupBy("region", "product_id")
     .agg(F.sum("amount").alias("revenue"))
     .withColumn("rk", F.row_number().over(Window.partitionBy("region").orderBy(F.desc("revenue")))).filter("rk <= 2"))
proto = q._plan.to_proto(spark.client)
txt = str(proto)
print("\n=== Plan client gửi lên (protobuf, rút gọn): các loại relation theo thứ tự lồng ===")
import re
print(" -> ".join(re.findall(r"^\s*(filter|join|aggregate|read|project|with_columns|data_source|window|sql|with_relations)\s*\{", txt, flags=re.M)[:14]) or txt[:300])
print("kích thước protobuf:", proto.ByteSize(), "bytes")
print("\n=== Kết quả trả về dạng Arrow ===")
q.orderBy("region", "rk").show()
print(q.toPandas().dtypes.to_dict())
print("\n=== explain (do server tính) ===")
q.explain()
