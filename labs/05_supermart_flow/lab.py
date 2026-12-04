"""Lab 05 - Theo dõi dữ liệu SuperMart đi qua một job Spark (khớp docs/03-core-flow.md).

Dữ liệu nhỏ, phân vùng thủ công để có thể lần theo từng dòng.
Chạy: ./run.sh 05_supermart_flow/lab.py spark4   (hoặc spark35)
"""
import sys
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

AQE = (sys.argv[1] if len(sys.argv) > 1 else "false")
spark = (SparkSession.builder.appName("lab05")
         .config("spark.sql.adaptive.enabled", AQE)
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.files.minPartitionNum", "3")   # ~1 file nhỏ = 1 partition (giả lập 1 thùng)
         .getOrCreate())
spark.sparkContext.setLogLevel("OFF")
sc = spark.sparkContext
print("Spark", spark.version, "| AQE =", AQE)


def title(t):
    print(f"\n=== {t} ===")


# 12 hóa đơn, nằm trong 3 partition (3 "thùng"): P0, P1, P2
schema = StructType([StructField("order_id", IntegerType()), StructField("store_id", StringType()),
                     StructField("product_id", StringType()), StructField("amount", DoubleType()),
                     StructField("order_date", StringType())])
P0 = [(1, "S1", "Sua", 10.0, "2026-10-02"), (2, "S2", "Banh", 5.0, "2026-10-03"),
      (3, "S1", "Sua", 20.0, "2026-09-15"), (4, "S3", "Sua", 7.0, "2026-10-05")]
P1 = [(5, "S2", "Sua", 8.0, "2026-10-06"), (6, "S1", "Banh", 6.0, "2026-10-07"),
      (7, "S4", "Banh", 9.0, "2026-10-08"), (8, "S3", "Nuoc", 4.0, "2026-10-09")]
P2 = [(9, "S4", "Sua", 12.0, "2026-10-10"), (10, "S1", "Sua", 15.0, "2026-10-11"),
      (11, "S2", "Nuoc", 3.0, "2026-08-01"), (12, "S3", "Banh", 11.0, "2026-10-12")]
rdd = sc.parallelize([P0, P1, P2], 3).flatMap(lambda x: x)
import shutil
shutil.rmtree("/tmp/supermart", ignore_errors=True)
spark.createDataFrame(rdd, schema).write.parquet("/tmp/supermart/orders")      # 3 file = 3 thùng
spark.createDataFrame([("S1", "Bac"), ("S2", "Bac"), ("S3", "Nam"), ("S4", "Nam")],
                      ["store_id", "region"]).coalesce(1).write.parquet("/tmp/supermart/stores")
orders = spark.read.parquet("/tmp/supermart/orders")   # đọc lại để có Scan parquet + thống kê như thực tế
stores = spark.read.parquet("/tmp/supermart/stores")

title("Dữ liệu vào: orders theo partition")
orders.withColumn("pid", F.spark_partition_id()).orderBy("pid", "order_id").show()

q = (orders.filter("order_date >= '2026-10-01'")
     .join(stores, "store_id")
     .groupBy("region", "product_id")
     .agg(F.sum("amount").alias("revenue"))
     .withColumn("rk", F.row_number().over(Window.partitionBy("region").orderBy(F.desc("revenue"))))
     .filter("rk <= 2"))

title("EXPLAIN EXTENDED (Parsed / Analyzed / Optimized / Physical)")
q.explain(extended=True)

title("Dữ liệu sau từng bước (cùng partition id)")
f = orders.filter("order_date >= '2026-10-01'")
print("-- sau filter (chưa shuffle, partition giữ nguyên):")
f.withColumn("pid", F.spark_partition_id()).orderBy("pid", "order_id").show()
j = f.join(stores, "store_id")
print("-- sau join broadcast (vẫn chưa shuffle):")
j.withColumn("pid", F.spark_partition_id()).select("pid", "order_id", "region", "product_id", "amount").orderBy("pid", "order_id").show()
print("-- map-side: partial sum TRONG TỪNG task (trước shuffle #1), theo partition đầu vào:")
(j.withColumn("pid", F.spark_partition_id()).groupBy("pid", "region", "product_id")
  .agg(F.sum("amount").alias("partial_sum")).orderBy("pid", "region", "product_id").show())
partial = (j.groupBy("region", "product_id").agg(F.sum("amount").alias("revenue")))
print("-- sau shuffle #1 + sum cuối (partition = hash(region, product_id) % 4):")
partial.withColumn("pid", F.spark_partition_id()).orderBy("pid", "region", "product_id").show()

print("-- shuffle #2: gom theo region -> mỗi region về 1 partition, rồi rank:")
(partial.withColumn("rk", F.row_number().over(Window.partitionBy("region").orderBy(F.desc("revenue"))))
 .withColumn("pid", F.spark_partition_id()).orderBy("pid", "region", "rk").show())

title("KẾT QUẢ")
q.orderBy("region", "rk").show()

title("Job / stage / task thật")
sc.setJobGroup("g", "lab05")
q.collect()
title('Plan SAU khi chạy (AQE: isFinalPlan=true nếu bật)')
q.explain()
st = sc.statusTracker()
for jid in sorted(st.getJobIdsForGroup("g")):
    ji = st.getJobInfo(jid)
    print(f"job {jid}: status={ji.status}")
    for sid in ji.stageIds:
        si = st.getStageInfo(sid)
        print(f"   stage {sid}: numTasks={si.numTasks} completed={si.numCompletedTasks}")
spark.stop()
