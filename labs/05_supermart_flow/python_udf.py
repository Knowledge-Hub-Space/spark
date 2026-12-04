"""Python UDF trong Stage 1: tính phí dịch vụ cho từng hóa đơn. So sánh cách chuyển dữ liệu JVM <-> Python."""
import time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import udf
spark = SparkSession.builder.appName("udf").config("spark.sql.shuffle.partitions", "2").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
print("Spark", spark.version)
key = "spark.sql.execution.pythonUDF.arrow.enabled"
print("mặc định", key, "=", spark.conf.get(key))

def fee(amount): return amount * 0.02 + 1.0
orders = spark.createDataFrame([(1,"S1",10.0),(2,"S2",5.0),(3,"S3",7.0)], "order_id INT, store_id STRING, amount DOUBLE")
def node(df):
    import io, contextlib
    b = io.StringIO()
    with contextlib.redirect_stdout(b): df.explain()
    return [l.strip() for l in b.getvalue().split("\n") if "EvalPython" in l]
for arrow in (False, True):
    f = udf(fee, "double", useArrow=arrow)
    df = orders.select("order_id", f("amount").alias("fee"))
    print(f"\n--- useArrow={arrow}: toán tử trong plan:", node(df))
    df.orderBy("order_id").show()

print("\n--- udf(...) KHÔNG truyền useArrow (cách người dùng thường viết): toán tử:", node(orders.select(udf(fee, "double")("amount"))))

big = spark.range(0, 2_000_000).select((F.col("id") % 100 + 1).cast("double").alias("amount"))
print("\n--- 2.000.000 dòng, tổng phí (giây, một lần chạy, local[2])")
for arrow in (False, True):
    f = udf(fee, "double", useArrow=arrow)
    t = time.time(); s = big.select(F.sum(f("amount"))).collect()[0][0]
    print(f"  useArrow={arrow}: {time.time()-t:.1f}s  tổng={s:.1f}")
spark.stop()
