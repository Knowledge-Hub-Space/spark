"""Lab 06 - Thử tính năng 4.1/4.2/4.3 trên bài SuperMart (mỗi khối độc lập, lỗi thì báo SKIP).

Chạy: SPARK4_IMAGE=apache/spark:4.3.0-python3 ./run.sh 06_new_versions/lab.py spark4
"""
import shutil
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("lab06").config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.files.minPartitionNum", "3").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
sc = spark.sparkContext
print("Spark", spark.version)

P = [[(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05")],
     [(5,"S2","Sua",8.0,"2026-10-06"),(6,"S1","Banh",6.0,"2026-10-07"),(7,"S4","Banh",9.0,"2026-10-08"),(8,"S3","Nuoc",4.0,"2026-10-09")],
     [(9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")]]
shutil.rmtree("/tmp/sm", ignore_errors=True)
cols = ["order_id", "store_id", "product_id", "amount", "order_date"]
spark.createDataFrame(sc.parallelize(P, 3).flatMap(lambda x: x), cols).write.parquet("/tmp/sm/orders")
spark.createDataFrame([("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")], ["store_id","region"]).coalesce(1).write.parquet("/tmp/sm/stores")
spark.read.parquet("/tmp/sm/orders").createOrReplaceTempView("orders")
spark.read.parquet("/tmp/sm/stores").createOrReplaceTempView("stores")
spark.sql("""SELECT region, product_id, sum(amount) AS revenue FROM orders JOIN stores USING (store_id)
             WHERE order_date >= '2026-10-01' GROUP BY region, product_id""").createOrReplaceTempView("rev")


def block(name, sql, n_stage=False):
    print(f"\n=== {name} ===")
    try:
        sc.setJobGroup("g", name)
        df = spark.sql(sql)
        df.show(truncate=False)
        if n_stage:
            st = sc.statusTracker()
            for j in sorted(st.getJobIdsForGroup("g")):
                ji = st.getJobInfo(j)
                print(f"  job {j}: " + ", ".join(f"stage {s}: {st.getStageInfo(s).numTasks} task" for s in ji.stageIds))
    except Exception as e:
        msg = [l for l in str(e).splitlines() if l.strip()]
        print("SKIP/ERROR:", (msg[0] if msg else type(e).__name__)[:220])


TOP2 = """SELECT region, product_id, revenue, rk FROM (
   SELECT *, row_number() OVER (PARTITION BY region ORDER BY revenue DESC) AS rk FROM rev) WHERE rk <= 2 ORDER BY region, rk"""

block("Baseline: top-2 bằng subquery + window (mọi version)", TOP2, n_stage=True)

block("4.2 QUALIFY: bỏ subquery lọc rank",
      "SELECT region, product_id, revenue FROM rev QUALIFY row_number() OVER (PARTITION BY region ORDER BY revenue DESC) <= 2 ORDER BY region, revenue DESC")

block("4.1 Recursive CTE", "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n < 5) SELECT * FROM t")

block("4.1 SQL scripting GA (không cần cờ)",
      "BEGIN DECLARE t INT DEFAULT 0; DECLARE i INT DEFAULT 1; WHILE i <= 4 DO SET t = t + i; SET i = i + 1; END WHILE; SELECT t AS tong; END")

block("4.0+ pipe + 4.2 aggregate trong pipe",
      "FROM orders |> JOIN stores USING (store_id) |> WHERE order_date >= '2026-10-01' |> AGGREGATE sum(amount) AS revenue GROUP BY region |> ORDER BY region")

block("4.3 JSON_TABLE",
      "SELECT * FROM JSON_TABLE('[{\"a\":1,\"b\":\"x\"},{\"a\":2,\"b\":\"y\"}]', '$[*]' COLUMNS (a INT PATH '$.a', b STRING PATH '$.b'))")

block("4.2 Geospatial: khoảng cách/ WKT",
      "SELECT ST_AsText(ST_GeomFromWKT('POINT(105.8 21.0)')) AS wkt")

print("\n##### 4.3 small-data single-task: so sánh số stage/task của CÙNG query #####")
block("Mặc định (AQE bật)", TOP2, n_stage=True)
spark.conf.set("spark.sql.adaptive.enabled", "false")
block("AQE tắt", TOP2, n_stage=True)
try:
    spark.conf.set("spark.sql.optimizer.singleTaskExecution.enabled", "true")
    block("singleTaskExecution = true (AQE tắt)", TOP2, n_stage=True)
    spark.sql(TOP2).explain()
except Exception as e:
    print("SKIP:", str(e)[:150])

spark.conf.set("spark.sql.adaptive.enabled", "true")
try:
    spark.conf.set("spark.sql.join.asofJoin.enabled", "true")
    spark.createDataFrame([("Sua","2026-10-01",20.0),("Sua","2026-10-09",22.0)], ["product_id","ts","price"]).createOrReplaceTempView("prices")
    block("4.3 ASOF JOIN (giá có hiệu lực gần nhất)",
          "SELECT o.order_id, o.order_date, p.price FROM orders o ASOF JOIN prices p MATCH_CONDITION (o.order_date >= p.ts) ON o.product_id = p.product_id WHERE o.product_id = 'Sua' ORDER BY o.order_id")
except Exception as e:
    print("SKIP ASOF:", str(e)[:150])
spark.stop()
