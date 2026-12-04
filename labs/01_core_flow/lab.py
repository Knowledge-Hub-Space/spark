"""Lab 01 - Core flow: nhìn thấy các bước Catalyst -> stage -> AQE.

Chạy được trên Spark 3.x và 4.x.
"""
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("lab01-core-flow")
         .config("spark.sql.adaptive.enabled", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("OFF")
print("Spark version:", spark.version)


def title(t):
    print(f"\n=== {t} ===")


# Dữ liệu giả: orders (lớn) join customers (nhỏ)
orders = (spark.range(0, 2_000_000)
          .withColumn("customer_id", (F.col("id") % 1000).cast("int"))
          .withColumn("amount", (F.col("id") % 97).cast("double")))
customers = (spark.range(0, 1000).withColumnRenamed("id", "customer_id")
             .withColumn("customer_id", F.col("customer_id").cast("int"))
             .withColumn("tier", F.when(F.col("customer_id") % 3 == 0, "gold").otherwise("std")))

# (1) Lazy: chưa có job nào chạy ở đây
q = (orders.join(customers, "customer_id")
     .filter(F.col("tier") == "gold")
     .groupBy("customer_id")
     .agg(F.sum("amount").alias("total")))

title("Bước 2-6: 4 plan của Catalyst (Parsed/Analyzed/Optimized/Physical)")
q.explain(extended=True)
print("Quan sát: filter(tier) được đẩy xuống dưới join (predicate pushdown);"
      " customers nhỏ => BroadcastHashJoin; groupBy => Exchange (shuffle).")

title("Bước 8: Action kích hoạt job. Xem số stage qua statusTracker")
sc = spark.sparkContext
sc.setJobGroup("lab01", "core flow")
rows = q.collect()
job_ids = sc.statusTracker().getJobIdsForGroup("lab01")
for j in job_ids:
    info = sc.statusTracker().getJobInfo(j)
    print(f"job {j}: stages={list(info.stageIds)} status={info.status}")
print("Số dòng kết quả:", len(rows))
print("Quan sát: ranh giới stage nằm ở Exchange; mỗi stage có số task = số partition.")

title("Bước 11: AQE - đọc final plan sau khi chạy")
q.explain(mode="formatted")
print("Quan sát: có 'AdaptiveSparkPlan isFinalPlan=true'; số partition shuffle"
      " bị coalesce so với spark.sql.shuffle.partitions.")

title("So sánh: tắt AQE")
spark.conf.set("spark.sql.adaptive.enabled", "false")
q.explain()
spark.conf.set("spark.sql.adaptive.enabled", "true")

title("Thử join strategy: ép sort-merge bằng cách tắt broadcast")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.enabled", "false")
orders.join(customers, "customer_id").explain()
print("Quan sát: SortMergeJoin + 2 Exchange; so với BroadcastHashJoin ở trên.")

spark.stop()
