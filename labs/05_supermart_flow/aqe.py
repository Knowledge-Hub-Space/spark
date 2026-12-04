"""AQE trên truy vấn SuperMart với 2 executor thật (local-cluster[2,2,1024]).
Tham số: [advisory_bytes] [min_partition_size] [parallelismFirst true|false]
(mặc định: 64MB, 1MB, true = cấu hình mặc định của Spark)."""
import json, shutil, sys, urllib.request
from pyspark.sql import SparkSession, Window, functions as F

ADV = sys.argv[1] if len(sys.argv) > 1 else "67108864"
MINSZ = sys.argv[2] if len(sys.argv) > 2 else "1MB"
PF = sys.argv[3] if len(sys.argv) > 3 else "true"
spark = (SparkSession.builder.appName("aqe").master("local-cluster[2,2,1024]")
         .config("spark.ui.enabled", "true").config("spark.ui.port", "4051")
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", ADV)
         .config("spark.sql.adaptive.coalescePartitions.minPartitionSize", MINSZ)
         .config("spark.sql.adaptive.coalescePartitions.parallelismFirst", PF)
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.files.minPartitionNum", "3")
         .config("spark.executor.cores", "2").getOrCreate())
sc = spark.sparkContext; sc.setLogLevel("OFF")
print("Spark", spark.version, "| advisory =", ADV, "| minPartitionSize =", MINSZ, "| parallelismFirst =", PF)
P = [[(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05")],
     [(5,"S2","Sua",8.0,"2026-10-06"),(6,"S1","Banh",6.0,"2026-10-07"),(7,"S4","Banh",9.0,"2026-10-08"),(8,"S3","Nuoc",4.0,"2026-10-09")],
     [(9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")]]
shutil.rmtree("/tmp/aq", ignore_errors=True)
spark.createDataFrame(sc.parallelize(P, 3).flatMap(lambda x: x),
    "order_id INT, store_id STRING, product_id STRING, amount DOUBLE, order_date STRING").write.parquet("/tmp/aq/orders")
spark.createDataFrame([("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")], "store_id STRING, region STRING").coalesce(1).write.parquet("/tmp/aq/stores")
orders = spark.read.parquet("/tmp/aq/orders"); stores = spark.read.parquet("/tmp/aq/stores")
q = (orders.filter("order_date >= '2026-10-01'").join(stores, "store_id").groupBy("region", "product_id")
     .agg(F.sum("amount").alias("revenue"))
     .withColumn("rk", F.row_number().over(Window.partitionBy("region").orderBy(F.desc("revenue")))).filter("rk <= 2"))
rows = q.collect()
print("\n=== Kết quả ==="); [print(tuple(r)) for r in sorted(rows, key=lambda r:(r.region, r.rk))]
print("\n=== Plan cuối cùng (sau AQE) ==="); q.explain()

api = f"http://localhost:4051/api/v1/applications/{sc.applicationId}"
get = lambda p: json.load(urllib.request.urlopen(api + p))
print("\n=== Stage/task (REST) ===")
for st in sorted(get("/stages"), key=lambda s: s["stageId"]):
    if st["name"].startswith("parquet") or st["name"].startswith("save"): continue
    d = get(f"/stages/{st['stageId']}/{st['attemptId']}?details=true")
    print(f"-- stage {st['stageId']} [{st['status']}] {st['numTasks']} task (completed {st['numCompleteTasks']}, skipped {st.get('numSkippedTasks','')}): {st['name'][:45]}")
    for tid, t in sorted(d.get("tasks", {}).items(), key=lambda kv: kv[1]["index"]):
        m = t.get("taskMetrics", {}); sw = m.get("shuffleWriteMetrics", {}); sr = m.get("shuffleReadMetrics", {})
        print(f"   task {t['index']} TID {tid} @E{t['executorId']} read local {sr.get('localBytesRead',0)}B/{sr.get('localBlocksFetched',0)}blk remote {sr.get('remoteBytesRead',0)}B/{sr.get('remoteBlocksFetched',0)}blk | write {sw.get('bytesWritten',0)}B/{sw.get('recordsWritten',0)}rows")
print("\n=== Metric của node trong plan (REST /sql) ===")
sq = [x for x in get("/sql?details=true&planDescription=false") if "collect" in x.get("description","")]
for x in sq[-1:]:
    for n in x["nodes"]:
        ms = [f"{m['name']}={m['value']}" for m in n["metrics"] if any(k in m["name"] for k in ("partition", "data size", "records written", "number of output rows"))]
        if ms: print(f"{n['nodeId']:>3} {n['nodeName'][:34]:34} " + "; ".join(ms)[:200])
spark.stop()
