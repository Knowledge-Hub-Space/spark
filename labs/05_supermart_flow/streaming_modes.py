"""Micro-batch và continuous (gần với 'pure streaming') trên 3.5 và 4.x.
1) Micro-batch: mỗi dòng phải chờ đến lần kích hoạt kế tiếp; đo độ trễ = thời điểm batch xử lý - thời điểm dòng sinh ra.
2) Continuous (thử nghiệm từ 2.3): thử map-only và thử groupBy để xem giới hạn."""
import time
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("modes").config("spark.sql.shuffle.partitions", "2").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
print("Spark", spark.version)

print("\n=== 1. Micro-batch, trigger 2 giây, 5 dòng/giây ===")
lat = []
def fb(df, bid):
    now = time.time()
    rows = df.select(F.col("timestamp").cast("double").alias("t")).collect()
    if rows:
        d = [now - r.t for r in rows]
        lat.append((bid, len(rows), min(d), max(d)))
q = (spark.readStream.format("rate").option("rowsPerSecond", 5).load()
     .writeStream.foreachBatch(fb).trigger(processingTime="2 seconds").start())
time.sleep(11); q.stop()
for bid, n, lo, hi in lat[1:]:
    print(f"  batch {bid}: {n} dòng, độ trễ từ lúc sinh dòng đến lúc xử lý: {lo:.2f}s .. {hi:.2f}s")

print("\n=== 2a. Continuous, map-only (chọn cột, lọc) ===")
try:
    q = (spark.readStream.format("rate").option("rowsPerSecond", 5).option("numPartitions", 1).load().where("value % 2 = 0")
         .writeStream.format("memory").queryName("c1").trigger(continuous="1 second").start())
    time.sleep(6)
    print("  trạng thái:", q.status["message"], "| số dòng đã nhận:", spark.table("c1").count())
    q.stop()
except Exception as e:
    print("  LỖI:", str(e).split("\n")[0][:250])

print("\n=== 2b. Continuous với groupBy (aggregation) ===")
try:
    q = (spark.readStream.format("rate").option("rowsPerSecond", 5).option("numPartitions", 1).load().groupBy((F.col("value") % 2).alias("k")).count()
         .writeStream.format("console").outputMode("update").trigger(continuous="1 second").start())
    time.sleep(3); q.stop()
except Exception as e:
    print("  LỖI:", str(e).split("\n")[0][:300])
spark.stop()
