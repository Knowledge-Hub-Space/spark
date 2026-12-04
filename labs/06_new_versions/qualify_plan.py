"""So sánh plan của top-2 viết bằng subquery (3.x) và bằng QUALIFY (4.2+): có khác nhau không?"""
import re
from pyspark.sql import SparkSession
spark = (SparkSession.builder.appName("qualify-plan").master("local[2]")
         .config("spark.sql.adaptive.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
print("Spark", spark.version)
spark.createDataFrame([("Bac","Sua",33.0),("Bac","Banh",11.0),("Nam","Banh",20.0),("Nam","Sua",19.0),("Nam","Nuoc",4.0)],
                      "region STRING, product_id STRING, revenue DOUBLE").createOrReplaceTempView("rev")
q_sub = """SELECT region, product_id, revenue FROM (
             SELECT *, row_number() OVER (PARTITION BY region ORDER BY revenue DESC) AS rk FROM rev) WHERE rk <= 2"""
q_qua = """SELECT region, product_id, revenue FROM rev
           QUALIFY row_number() OVER (PARTITION BY region ORDER BY revenue DESC) <= 2"""
def plan(q):
    """Chuỗi tên toán tử của physical plan (bỏ tham số, vì tên cột alias khác nhau)."""
    t = spark.sql(q)._jdf.queryExecution().executedPlan().toString()
    return [re.sub(r"^[\s+:\-|*()0-9]*", "", ln).split(" ")[0] for ln in t.splitlines() if ln.strip() and "==" not in ln]
a, b = plan(q_sub), plan(q_qua)
print("\n--- subquery ---");  spark.sql(q_sub).explain()
print("--- QUALIFY ---");   spark.sql(q_qua).explain()
print("Kết quả subquery:", sorted(map(tuple, spark.sql(q_sub).collect())))
print("Kết quả QUALIFY :", sorted(map(tuple, spark.sql(q_qua).collect())))
print("Dãy toán tử vật lý:", a)
print("Hai plan có cùng dãy toán tử:", a == b)
