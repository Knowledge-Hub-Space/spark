"""Chạy truy vấn SuperMart trên 2 executor thật (local-cluster[2,2,1024]) rồi cho biết:
task nào chạy ở executor nào, file shuffle nằm ở thư mục executor nào, mỗi task ghi/đọc bao nhiêu."""
import glob, json, os, re, shutil, struct, urllib.request
from pyspark.sql import SparkSession, Window, functions as F

spark = (SparkSession.builder.appName("executors").master("local-cluster[2,2,1024]")
         .config("spark.ui.enabled", "true").config("spark.ui.port", "4050")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.files.minPartitionNum", "3")
         .config("spark.shuffle.service.removeShuffle", "false")
         .config("spark.executor.cores", "2")
         .getOrCreate())
sc = spark.sparkContext
sc.setLogLevel("OFF")
print("Spark", spark.version)

P = [[(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05")],
     [(5,"S2","Sua",8.0,"2026-10-06"),(6,"S1","Banh",6.0,"2026-10-07"),(7,"S4","Banh",9.0,"2026-10-08"),(8,"S3","Nuoc",4.0,"2026-10-09")],
     [(9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")]]
shutil.rmtree("/tmp/ex", ignore_errors=True)
spark.createDataFrame(sc.parallelize(P, 3).flatMap(lambda x: x),
    "order_id INT, store_id STRING, product_id STRING, amount DOUBLE, order_date STRING").write.parquet("/tmp/ex/orders")
spark.createDataFrame([("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")], "store_id STRING, region STRING").coalesce(1).write.parquet("/tmp/ex/stores")
orders = spark.read.parquet("/tmp/ex/orders"); stores = spark.read.parquet("/tmp/ex/stores")
q = (orders.filter("order_date >= '2026-10-01'").join(stores, "store_id").groupBy("region", "product_id")
     .agg(F.sum("amount").alias("revenue"))
     .withColumn("rk", F.row_number().over(Window.partitionBy("region").orderBy(F.desc("revenue")))).filter("rk <= 2"))
sc.setJobGroup("supermart", "supermart")
for r in sorted(q.collect(), key=lambda r: (r.region, r.rk)): print(tuple(r))

api = f"http://localhost:4050/api/v1/applications/{sc.applicationId}"
get = lambda p: json.load(urllib.request.urlopen(api + p))
print("\n=== Executor ===")
for e in get("/allexecutors"):
    print(e["id"], e["hostPort"], "cores", e["totalCores"])
print("\n=== Task theo stage (từ REST API của driver) ===")
for st in sorted(get("/stages?status=complete"), key=lambda s: s["stageId"]):
    if st["numTasks"] == 0 or st["name"].startswith("parquet"): continue
    d = get(f"/stages/{st['stageId']}/{st['attemptId']}?details=true&quantiles=0.5")
    print(f"-- stage {st['stageId']}: {st['numTasks']} task, {st['name'][:50]}")
    for tid, t in sorted(d["tasks"].items(), key=lambda kv: kv[1]["index"]):
        m = t.get("taskMetrics", {}); sw = m.get("shuffleWriteMetrics", {}); sr = m.get("shuffleReadMetrics", {})
        print(f"   task {st['stageId']}.{t['index']} (taskId {tid}) executor {t['executorId']} "
              f"đọc_shuffle: local {sr.get('localBytesRead',0)}B/{sr.get('localBlocksFetched',0)} block, "
              f"remote {sr.get('remoteBytesRead',0)}B/{sr.get('remoteBlocksFetched',0)} block | "
              f"ghi_shuffle {sw.get('bytesWritten',0)}B/{sw.get('recordsWritten',0)} dòng | run {t['taskMetrics']['executorRunTime']}ms")

print("\n=== File shuffle trên đĩa, theo thư mục executor ===")
for f in sorted(glob.glob("/tmp/**/shuffle_*.data", recursive=True) + glob.glob("/tmp/**/shuffle_*.index", recursive=True)):
    m = re.search(r"(executor-[0-9a-f-]+)|(app-[\d-]+/\d+)", f)
    print(f"{os.path.getsize(f):5d}B  {m.group(0) if m else '?'}  {os.path.basename(f)}")
print("\n=== Thư mục executor ===")
for d in sorted(glob.glob("/tmp/**/app-*/*/", recursive=True))[:10]: print(d, os.listdir(d))
spark.stop()
