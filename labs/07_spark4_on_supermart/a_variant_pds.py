"""4.0: VARIANT cho cột payload + Python Data Source API (mỗi partition = 1 task). Dữ liệu SuperMart."""
import json
from pyspark.sql import SparkSession
from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

spark = SparkSession.builder.appName("a").config("spark.sql.shuffle.partitions", "4").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
print("Spark", spark.version)
P = [[(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05")],
     [(9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")],
     [(5,"S2","Sua",8.0,"2026-10-06"),(6,"S1","Banh",6.0,"2026-10-07"),(7,"S4","Banh",9.0,"2026-10-08"),(8,"S3","Nuoc",4.0,"2026-10-09")]]

# ---- Python Data Source: 3 "thùng" = 3 InputPartition = 3 task ----
class Part(InputPartition):
    def __init__(self, idx): self.idx = idx

class SMReader(DataSourceReader):
    def partitions(self): return [Part(i) for i in range(3)]
    def read(self, partition):
        import os
        for r in P[partition.idx]:
            yield r + (os.getpid(),)          # pid của worker Python xử lý partition này

class SMSource(DataSource):
    @classmethod
    def name(cls): return "supermart"
    def schema(self): return "order_id INT, store_id STRING, product_id STRING, amount DOUBLE, order_date STRING, worker_pid INT"
    def reader(self, schema): return SMReader()

spark.dataSource.register(SMSource)
orders = spark.read.format("supermart").load()
print("\n=== Python Data Source: số partition =", orders.rdd.getNumPartitions())
from pyspark.sql import functions as F
orders.withColumn("task_partition", F.spark_partition_id()).orderBy("task_partition", "order_id").show()
orders.explain()

# ---- VARIANT: payload JSON không cần schema cố định ----
payloads = {1: {"promo": {"id": 7, "pct": 10}, "device": "pos"}, 2: {"device": "app"},
            4: {"promo": {"id": 9, "pct": 5}, "device": "pos", "tags": ["vip", "new"]},
            9: {"promo": {"id": 7, "pct": 10}, "device": "app"}}
rows = [(k, json.dumps(v)) for k, v in payloads.items()]
spark.createDataFrame(rows, "order_id INT, payload_json STRING").createOrReplaceTempView("raw_payload")
print("\n=== VARIANT: parse_json + truy cập path ===")
spark.sql("""
 SELECT p.order_id,
        variant_get(v, '$.device', 'string')       AS device,
        variant_get(v, '$.promo.id', 'int')        AS promo_id,
        variant_get(v, '$.promo.pct', 'int')       AS promo_pct,
        variant_get(v, '$.tags[0]', 'string')      AS first_tag,
        schema_of_variant(v)                       AS inferred_schema,
        typeof(v)                                  AS t
 FROM (SELECT order_id, parse_json(payload_json) AS v FROM raw_payload) p ORDER BY order_id""").show(truncate=False)
print("=== Join VARIANT với orders: doanh thu theo promo ===")
orders.createOrReplaceTempView("orders")
spark.sql("""
 SELECT variant_get(v, '$.promo.id', 'int') AS promo_id, sum(amount) AS revenue, count(*) AS n
 FROM orders o JOIN (SELECT order_id, parse_json(payload_json) AS v FROM raw_payload) p USING (order_id)
 WHERE order_date >= '2026-10-01' GROUP BY 1 ORDER BY 1""").show()
spark.stop()
