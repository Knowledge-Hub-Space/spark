"""SortMergeJoin hay BroadcastHashJoin? Cùng phép join orders x stores, khác nguồn đọc và khác AQE."""
import shutil
from pyspark.sql import SparkSession
spark = (SparkSession.builder.appName("join-switch").master("local[2]")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
sc = spark.sparkContext; sc.setLogLevel("OFF")
print("Spark", spark.version)
O = [(1,"S1",10.0),(2,"S2",5.0),(3,"S3",7.0),(4,"S4",8.0)]
S = [("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")]
shutil.rmtree("/tmp/js", ignore_errors=True)
spark.createDataFrame(O, "order_id INT, store_id STRING, amount DOUBLE").write.parquet("/tmp/js/o")
spark.createDataFrame(S, "store_id STRING, region STRING").write.parquet("/tmp/js/s")

def show(title, df):
    df.collect()
    print(f"\n=== {title} ===")
    plan = df._jdf.queryExecution().executedPlan().toString()
    for line in plan.splitlines():
        if any(k in line for k in ("Join", "Exchange", "ShuffleRead", "QueryStage", "isFinalPlan", "BroadcastQuery")):
            print("  " + line.strip()[:120])


def sizes(name, a, b):
    print(f"{name}: ước lượng size orders={a._jdf.queryExecution().optimizedPlan().stats().sizeInBytes()}  stores={b._jdf.queryExecution().optimizedPlan().stats().sizeInBytes()}")

# Nguồn 1: RDD  -> Spark không có thống kê kích thước
o_rdd = spark.createDataFrame(sc.parallelize(O, 2), "order_id INT, store_id STRING, amount DOUBLE")
s_rdd = spark.createDataFrame(sc.parallelize(S, 1), "store_id STRING, region STRING")
sizes("RDD    ", o_rdd, s_rdd)
# Nguồn 2: Parquet -> có kích thước file
o_pq = spark.read.parquet("/tmp/js/o"); s_pq = spark.read.parquet("/tmp/js/s")
sizes("Parquet", o_pq, s_pq)

for aqe in ("false", "true"):
    spark.conf.set("spark.sql.adaptive.enabled", aqe)
    show(f"RDD, AQE={aqe}", o_rdd.join(s_rdd, "store_id"))
    show(f"Parquet, AQE={aqe}", o_pq.join(s_pq, "store_id"))
