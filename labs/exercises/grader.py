"""Dữ liệu và code kiểm tra kết quả của các bài tập. Người làm bài không cần sửa file này.

Mỗi bài gọi grade(<số bài>, globals()). File này chạy hàm của bạn trên 12 hóa đơn SuperMart rồi so với đáp án.
"""
import json
import os
import shutil
import sys

from pyspark.sql import SparkSession, Window, functions as F

P0 = [(1, "S1", "Sua", 10.0, "2026-10-02"), (2, "S2", "Banh", 5.0, "2026-10-03"),
      (3, "S1", "Sua", 20.0, "2026-09-15"), (4, "S3", "Sua", 7.0, "2026-10-05")]
P1 = [(5, "S2", "Sua", 8.0, "2026-10-06"), (6, "S1", "Banh", 6.0, "2026-10-07"),
      (7, "S4", "Banh", 9.0, "2026-10-08"), (8, "S3", "Nuoc", 4.0, "2026-10-09")]
P2 = [(9, "S4", "Sua", 12.0, "2026-10-10"), (10, "S1", "Sua", 15.0, "2026-10-11"),
      (11, "S2", "Nuoc", 3.0, "2026-08-01"), (12, "S3", "Banh", 11.0, "2026-10-12")]
ORDERS = "order_id INT, store_id STRING, product_id STRING, amount DOUBLE, order_date STRING"
STORES = [("S1", "Bac"), ("S2", "Bac"), ("S3", "Nam"), ("S4", "Nam")]
TOP2 = {("Bac", "Sua", 33.0), ("Bac", "Banh", 11.0), ("Nam", "Banh", 20.0), ("Nam", "Sua", 19.0)}

failed = []


class NotDone(Exception):
    """Bài còn để trống."""


def check(label, ok, hint=""):
    print(f"  [{'ĐÚNG' if ok else 'CHƯA'}] {label}")
    if not ok:
        failed.append(label)
        if hint:
            print(f"         Gợi ý: {hint}")


def need(value, what):
    if value is None:
        raise NotDone(what)
    return value


def session(**conf):
    builder = (SparkSession.builder.appName("exercise").config("spark.sql.shuffle.partitions", "4")
               .config("spark.sql.files.minPartitionNum", "3"))
    for key, value in conf.items():
        builder = builder.config(key.replace("__", "."), value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    print("Spark", spark.version)
    return spark


def supermart(spark):
    """orders (12 dòng, 3 file) và stores (4 dòng), đọc lại từ Parquet như dữ liệu thật."""
    root = "/tmp/exercise"
    shutil.rmtree(root, ignore_errors=True)
    rdd = spark.sparkContext.parallelize([P0, P1, P2], 3).flatMap(lambda rows: rows)
    spark.createDataFrame(rdd, ORDERS).write.parquet(f"{root}/orders")
    spark.createDataFrame(STORES, "store_id STRING, region STRING").coalesce(1).write.parquet(f"{root}/stores")
    return spark.read.parquet(f"{root}/orders"), spark.read.parquet(f"{root}/stores")


def plan(df):
    return df._jdf.queryExecution().executedPlan().toString()


def exchanges(text):
    return text.count("Exchange hashpartitioning")


def top2(orders, stores):
    by_revenue = Window.partitionBy("region").orderBy(F.desc("revenue"))
    return (orders.filter("order_date >= '2026-10-01'").join(stores, "store_id")
            .groupBy("region", "product_id").agg(F.sum("amount").alias("revenue"))
            .withColumn("rk", F.row_number().over(by_revenue)).filter("rk <= 2"))


def same_top2(df):
    missing = {"region", "product_id", "revenue"} - set(df.columns)
    check("có đủ cột region, product_id, revenue", not missing, f"còn thiếu {sorted(missing)}")
    if missing:
        return
    df.show()
    rows = [(r.region, r.product_id, float(r.revenue)) for r in df.collect()]
    check("đúng 4 dòng, 2 sản phẩm mỗi khu vực", len(rows) == 4, f"bạn trả về {len(rows)} dòng")
    check("doanh thu khớp đáp án", set(rows) == TOP2, "đơn 3 (tháng 9) và đơn 11 (tháng 8) không thuộc quý 4")


def ex1(work):
    spark = session()
    same_top2(need(work["top2_by_region"](*supermart(spark)), "top2_by_region"))


def ex2(work):
    guess = work["GUESS"]
    need(None if None in guess.values() else guess, "GUESS")
    spark = session(spark__sql__adaptive__enabled="false")
    orders, stores = supermart(spark)
    q = top2(orders, stores)
    q.explain()
    text = plan(q)
    join = next((name for name in ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin") if name in text), "?")
    check("số lần shuffle", guess["exchanges"] == exchanges(text), "đếm dòng 'Exchange hashpartitioning' trong plan ở trên")
    check("số stage của truy vấn", guess["stages"] == exchanges(text) + 1, "mỗi lần shuffle cắt thêm một stage")
    check("số task của stage đọc dữ liệu", guess["first_stage_tasks"] == orders.rdd.getNumPartitions(), "orders nằm trong mấy file?")
    check("cách join", str(guess["join"]).lower() == join.lower(), "stores chỉ có 4 dòng; tìm chữ Join trong plan")


def ex3(work):
    spark = session(spark__sql__adaptive__enabled="false", spark__sql__autoBroadcastJoinThreshold="-1")
    orders, stores = supermart(spark)
    plain = plan(orders.join(stores, "store_id"))
    print(f"Join thường: {exchanges(plain)} lần shuffle")
    mine = need(work["join_stores"](orders, stores), "join_stores")
    mine.explain()
    text = plan(mine)
    check("đủ 12 dòng và có cột region", mine.count() == 12 and "region" in mine.columns)
    check("không còn shuffle", exchanges(text) == 0, "chép bảng nhỏ tới mọi executor thì bảng lớn khỏi phải di chuyển")
    check("không đổi autoBroadcastJoinThreshold", spark.conf.get("spark.sql.autoBroadcastJoinThreshold") in ("-1", "-1b"),
          "giữ nguyên cấu hình, báo riêng cho lần join này")


def ex4(work):
    conf = need(work["CONF"] or None, "CONF")
    banned = {"spark.sql.adaptive.enabled", "spark.sql.adaptive.coalescePartitions.enabled", "spark.sql.shuffle.partitions"}
    spark = session()

    def partitions():
        orders, stores = supermart(spark)
        return (orders.filter("order_date >= '2026-10-01'").join(stores, "store_id")
                .groupBy("region", "product_id").agg(F.sum("amount").alias("revenue")).rdd.getNumPartitions())

    print(f"Cấu hình mặc định: 4 partition gộp còn {partitions()}")
    for key, value in conf.items():
        spark.conf.set(key, str(value))
    after = partitions()
    print(f"Cấu hình của bạn: 4 partition gộp còn {after}")
    check("không tắt AQE, không đổi shuffle.partitions", not banned & set(conf), f"bỏ {sorted(banned & set(conf))}")
    check("còn 2 hoặc 3 partition", 1 < after < 4, "dữ liệu chỉ vài trăm byte, còn mục tiêu mặc định là 64 MB và mức tối thiểu là 1 MB")


def ex5(work):
    spark = session(spark__sql__ansi__enabled="true")
    rows = [(1, "10.0"), (2, "5.0"), (4, "7.0"), (13, "N/A")]
    spark.createDataFrame(rows, "order_id INT, amount_str STRING").createOrReplaceTempView("raw")
    spark.table("raw").show()
    total = spark.sql(need(work["TOTAL_SQL"], "TOTAL_SQL")).collect()
    check("tổng là 22.0", len(total) == 1 and total[0][0] == 22.0, "bỏ qua dòng không đọc được thành số, đừng để cả truy vấn hỏng")
    bad = [r[0] for r in spark.sql(need(work["BAD_ROWS_SQL"], "BAD_ROWS_SQL")).collect()]
    check("chỉ ra được đơn 13 là dòng hỏng", bad == [13], f"bạn trả về {bad}")


def ex6(work):
    spark = session(spark__sql__shuffle__partitions="2")
    root = "/tmp/exercise_stream"
    shutil.rmtree(root, ignore_errors=True)
    os.makedirs(f"{root}/in")
    stores = spark.createDataFrame(STORES, "store_id STRING, region STRING")
    for i, (batch, bac) in enumerate(zip((P0, P2, P1), (15.0, 30.0, 44.0)), 1):
        with open(f"{root}/in/batch{i}.json", "w") as f:
            for row in batch:
                f.write(json.dumps(dict(zip(("order_id", "store_id", "product_id", "amount", "order_date"), row))) + "\n")
        seen = {}
        stream = (spark.readStream.schema(ORDERS).json(f"{root}/in").filter("order_date >= '2026-10-01'")
                  .join(stores, "store_id").groupBy("region").agg(F.sum("amount").alias("revenue")))
        query = need(work["run_once"](stream, lambda df, _: seen.update({r.region: r.revenue for r in df.collect()}),
                                      f"{root}/checkpoint"), "run_once")
        query.awaitTermination(120)
        read = sum(p["numInputRows"] for p in query.recentProgress)
        print(f"Đợt {i}: đọc {read} dòng, Bac = {seen.get('Bac')}, Nam = {seen.get('Nam')}")
        check(f"đợt {i}: Bac là {bac:g}", seen.get("Bac") == bac)
        # Bộ lọc ngày được đẩy xuống lúc đọc JSON nên số đếm có thể là 3 hoặc 4; đọc lại đợt cũ thì chắc chắn hơn 4.
        check(f"đợt {i}: không đọc lại đợt cũ", 0 < read <= 4, "truy vấn phải nhớ lần trước đã đọc tới đâu")


def ex7(work):
    sql = need(work["QUERY"], "QUERY")
    spark = session()
    if spark.version.startswith("3"):
        raise NotDone(None)
    orders, stores = supermart(spark)
    orders.createOrReplaceTempView("orders")
    stores.createOrReplaceTempView("stores")
    check("viết bằng pipe syntax, bắt đầu bằng FROM", sql.strip().upper().startswith("FROM") and "|>" in sql)
    same_top2(spark.sql(sql))


def grade(number, work):
    print(f"\n=== Bài {number} ===")
    try:
        globals()[f"ex{number}"](work)
    except NotDone as e:
        if e.args[0] is None:
            print("Chưa kiểm tra: bài này cần Spark 4.0 trở lên, hãy chạy với TARGET=spark4.")
            return
        print(f"Chưa làm: hãy điền {e}. Đề bài nằm ở đầu file, gợi ý ở labs/exercises/README.md.")
        return
    except Exception as e:  # noqa: BLE001
        lines = [line for line in str(e).splitlines() if line.strip()]
        check("chạy không lỗi", False)
        print(f"  {type(e).__name__}: {lines[0][:300] if lines else ''}")
    print(f"\nKết quả: còn {len(failed)} chỗ chưa đúng." if failed else "\nKết quả: ĐẠT.")
    sys.stdout.flush()
