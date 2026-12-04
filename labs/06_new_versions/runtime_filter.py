"""Runtime bloom filter: cùng truy vấn join (shuffle join) với bộ lọc trên bảng nhỏ, tắt/bật filter, đo số dòng đi qua shuffle.
Tham số: [bật_runtime_filter: true|false]. Chạy trên 3.5.x / 4.x để so sánh."""
import json, re, shutil, sys, urllib.request
from pyspark.sql import SparkSession
spark = (SparkSession.builder.appName("runtime-filter").master("local[2]")
         .config("spark.ui.enabled", "true").config("spark.ui.port", "4060")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.sql.autoBroadcastJoinThreshold", "-1")          # ép shuffle join: tình huống bảng nhỏ không broadcast được
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.optimizer.runtime.bloomFilter.enabled", "true")
         .config("spark.sql.optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold", "1")   # hạ ngưỡng 10GB xuống để thử trên dữ liệu nhỏ
         .getOrCreate())
sc = spark.sparkContext; sc.setLogLevel("OFF")
print("Spark", spark.version)
shutil.rmtree("/tmp/rf", ignore_errors=True)
N_ORDERS, N_STORES = 200000, 200
spark.range(N_ORDERS).selectExpr("id AS order_id", f"concat('S', cast(id % {N_STORES} AS string)) AS store_id",
                                 "concat('P', cast(id % 5 AS string)) AS product_id", "cast(id % 100 AS double) AS amount") \
     .repartition(4).write.parquet("/tmp/rf/orders")
spark.range(N_STORES).selectExpr("concat('S', cast(id AS string)) AS store_id",
                                 "CASE WHEN id < 20 THEN 'Bac' ELSE 'Nam' END AS region").coalesce(1).write.parquet("/tmp/rf/stores")
spark.read.parquet("/tmp/rf/orders").createOrReplaceTempView("orders")
spark.read.parquet("/tmp/rf/stores").createOrReplaceTempView("stores")
Q = """SELECT s.region, o.product_id, sum(o.amount) AS revenue
       FROM orders o JOIN stores s ON o.store_id = s.store_id WHERE s.region = 'Bac' GROUP BY s.region, o.product_id"""
def run(flag):
    spark.conf.set("spark.sql.optimizer.runtime.bloomFilter.enabled", flag)
    df = spark.sql(Q); rows = sorted(map(tuple, df.collect()))
    plan = df._jdf.queryExecution().executedPlan().toString()
    print(f"\n=== runtime bloom filter = {flag} ===")
    print("  join:", [l.strip()[:80] for l in plan.splitlines() if "Join" in l][:1])
    print("  có bloom filter trong plan:", bool(re.search(r"bloom|might_contain", plan, re.I)), "| số Exchange:", plan.count("Exchange hashpartitioning"))
    print("  kết quả (5 dòng đầu):", rows[:5])
    return plan
p_off = run("false"); p_on = run("true")
print("\n=== Plan khi bật (các dòng liên quan) ===")
for l in p_on.splitlines():
    if re.search(r"bloom|might_contain|Exchange hashpartitioning|Join|Scan parquet|Subquery|Filter", l, re.I): print("  " + l.strip()[:170])
api = f"http://localhost:4060/api/v1/applications/{sc.applicationId}"
get = lambda p: json.load(urllib.request.urlopen(api + p))
print("\n=== Số dòng ghi vào shuffle ở từng Exchange (REST /sql) ===")
qs = [x for x in get("/sql?details=true&planDescription=false") if "collect" in x.get("description", "")]
for tag, x in zip(("tắt", "bật"), qs[-2:]):
    out = []
    for n in x["nodes"]:
        if n["nodeName"] == "Exchange":
            m = {mm["name"]: mm["value"] for mm in n["metrics"]}
            out.append(m.get("shuffle records written", "?").replace(",", ""))
    print(f"  bloom filter {tag}: shuffle records written của các Exchange = {out}")
spark.stop()
