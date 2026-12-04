"""ASOF JOIN và JSON_TABLE đi qua flow thế nào: cùng câu SQL, xem plan ở từng bước (4.3.0), so với cách viết 3.x."""
from pyspark.sql import SparkSession
spark = (SparkSession.builder.appName("asof-json").master("local[2]")
         .config("spark.sql.adaptive.enabled", "false").config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.join.asofJoin.enabled", "true").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
print("Spark", spark.version)
O = [(1,"Sua","2026-10-02"),(4,"Sua","2026-10-05"),(5,"Sua","2026-10-06"),(9,"Sua","2026-10-10"),(10,"Sua","2026-10-11")]
spark.createDataFrame(O, "order_id INT, product_id STRING, order_date STRING").createOrReplaceTempView("orders")
spark.createDataFrame([("Sua","2026-10-01",20.0),("Sua","2026-10-09",22.0)], "product_id STRING, ts STRING, price DOUBLE").createOrReplaceTempView("prices")

def try_sql(title, sql):
    try:
        spark.sql(sql); print(f"{title}: câu lệnh được chấp nhận (chưa chạy job)")
    except Exception as e:
        print(f"{title}: LỖI ở driver trước khi có job nào: {[l for l in str(e).splitlines() if l.strip()][0][:170]}")

asof = """SELECT o.order_id, o.order_date, p.price FROM orders o
          ASOF JOIN prices p MATCH_CONDITION (o.order_date >= p.ts) ON o.product_id = p.product_id"""
old = """SELECT order_id, order_date, price FROM (
           SELECT o.order_id, o.order_date, p.price,
                  row_number() OVER (PARTITION BY o.order_id ORDER BY p.ts DESC) AS rn
           FROM orders o JOIN prices p ON o.product_id = p.product_id AND o.order_date >= p.ts) WHERE rn = 1"""
def show(title, sql, mode):
    print(f"\n=== {title} ==="); df = spark.sql(sql)
    if mode == "all": df.explain(extended=True)
    else: df.explain()
    print(sorted(map(tuple, df.collect())))
spark.conf.set("spark.sql.join.asofJoin.enabled", "false")
try_sql("ASOF JOIN khi cờ tắt", asof)
spark.conf.set("spark.sql.join.asofJoin.enabled", "true")
try_sql("ASOF JOIN khi cờ bật", asof)
show("ASOF JOIN: Parsed / Analyzed / Optimized / Physical", asof, "all")
show("Cách 3.x: join điều kiện bất đẳng thức + row_number lấy dòng gần nhất", old, "x")

js = """SELECT * FROM JSON_TABLE('[{"a":1,"b":"x"},{"a":2,"b":"y"}]', '$[*]' COLUMNS (a INT PATH '$.a', b STRING PATH '$.b'))"""
show("JSON_TABLE: Parsed / Analyzed / Optimized / Physical", js, "all")
old_js = """SELECT j.a, j.b FROM (SELECT explode(from_json('[{"a":1,"b":"x"},{"a":2,"b":"y"}]', 'array<struct<a:int,b:string>>')) AS j)"""
show("Cách 3.x: from_json + explode", old_js, "x")
spark.stop()
