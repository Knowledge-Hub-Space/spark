"""Lab 04 - Structured Streaming: state store + watermark (3.x và 4.x).

Dùng nguồn `rate` và sink memory nên không cần Kafka. Cho thấy:
  - mỗi micro-batch = chạy lại pipeline plan (IncrementalExecution)
  - state tăng theo số key, watermark dọn state cũ
"""
import time
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("lab04-streaming")
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
         .getOrCreate())
spark.sparkContext.setLogLevel("OFF")
print("Spark version:", spark.version)

src = spark.readStream.format("rate").option("rowsPerSecond", 50).load()

agg = (src.withWatermark("timestamp", "10 seconds")
       .groupBy(F.window("timestamp", "5 seconds"), (F.col("value") % 5).alias("k"))
       .count())

q = (agg.writeStream.format("memory").queryName("agg")
     .outputMode("update").trigger(processingTime="2 seconds").start())

time.sleep(15)
print("\n=== Progress của micro-batch gần nhất ===")
p = q.lastProgress
if p:
    ops = p.get("stateOperators", [])
    print("batchId:", p["batchId"], "| numInputRows:", p["numInputRows"])
    for o in ops:
        print("stateOp:", {k: o[k] for k in ("numRowsTotal", "numRowsUpdated", "memoryUsedBytes") if k in o})
    print("eventTime watermark:", p.get("eventTime", {}).get("watermark"))
print("Quan sát: numRowsTotal ổn định thay vì tăng vô hạn nhờ watermark dọn state.")

print("\n=== Kết quả hiện tại (memory sink ở mode update giữ MỌI lần cập nhật => lấy max(count)) ===")
spark.sql("SELECT window, k, max(count) AS count FROM agg GROUP BY window, k ORDER BY window DESC, k LIMIT 10").show(truncate=False)

print("=== Plan của micro-batch ===")
q.explain()

q.stop()
spark.stop()
