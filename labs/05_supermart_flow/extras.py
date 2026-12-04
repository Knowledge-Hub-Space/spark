"""Mở rộng bài SuperMart: dữ liệu bẩn (ANSI), pipe syntax, collation. Chạy 3.5 và 4.x để so sánh."""
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("lab05x").config("spark.sql.shuffle.partitions", "4").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
print("Spark", spark.version, "| ansi =", spark.conf.get("spark.sql.ansi.enabled"))

rows = [(1, "S1", "Sua", "10.0"), (2, "S2", "Banh", "5.0"), (4, "S3", "Sua", "7.0"),
        (13, "S4", "Sua", "N/A")]            # đơn 13: amount bẩn từ CSV ("N/A")
spark.createDataFrame(rows, ["order_id", "store_id", "product_id", "amount_str"]).createOrReplaceTempView("raw")
spark.createDataFrame([("S1", "Bac"), ("S2", "bac"), ("S3", "Nam"), ("S4", "Nam")], ["store_id", "region"]).createOrReplaceTempView("stores")

def run(name, sql):
    print(f"\n--- {name}")
    try:
        spark.sql(sql).show()
    except Exception as e:
        print("ERROR:", [l for l in str(e).splitlines() if l.strip()][0][:170])

run("A. cast dữ liệu bẩn", "SELECT sum(CAST(amount_str AS DOUBLE)) AS total FROM raw")
run("B. try_cast", "SELECT sum(try_cast(amount_str AS DOUBLE)) AS total FROM raw")
run("C. region gõ lẫn 'Bac'/'bac': group mặc định", "SELECT region, count(*) c FROM stores GROUP BY region ORDER BY region")
if spark.version.startswith("4"):
    run("D. collation UTF8_LCASE", "SELECT region COLLATE UTF8_LCASE AS region, count(*) c FROM stores GROUP BY region COLLATE UTF8_LCASE")
    run("E. pipe syntax", """FROM raw |> JOIN stores USING (store_id) |> WHERE try_cast(amount_str AS DOUBLE) IS NOT NULL
        |> AGGREGATE sum(try_cast(amount_str AS DOUBLE)) AS revenue GROUP BY product_id |> ORDER BY revenue DESC""")
