"""Lab 02 - ANSI mode: 3.5 (tắt mặc định) vs 4.0+ (bật mặc định).

Chạy cùng file trên 3.5 và 4.x rồi diff output.
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("lab02-ansi").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
print("Spark version:", spark.version)
print("spark.sql.ansi.enabled =", spark.conf.get("spark.sql.ansi.enabled"))

CASES = {
    "cast chuỗi sai sang int": "SELECT CAST('abc' AS INT) AS v",
    "chia cho 0": "SELECT 1 / 0 AS v",
    "overflow int": "SELECT 2147483647 + 1 AS v",
    "truy cập mảng ngoài biên": "SELECT array(1,2,3)[10] AS v",
    "truy cập map thiếu key": "SELECT map('a',1)['b'] AS v",
}


def run(sql):
    try:
        return spark.sql(sql).collect()[0][0]
    except Exception as e:  # noqa: BLE001
        return f"ERROR: {type(e).__name__}: {str(e).splitlines()[0][:90]}"


for mode in ("default", "false", "true"):
    if mode != "default":
        spark.conf.set("spark.sql.ansi.enabled", mode)
    print(f"\n=== ansi.enabled = {mode if mode!='default' else spark.conf.get('spark.sql.ansi.enabled')+' (mặc định)'} ===")
    for name, sql in CASES.items():
        print(f"{name:32s} -> {run(sql)}")

print("\n=== Cách viết 'an toàn' dùng được ở cả 2 mode ===")
spark.conf.set("spark.sql.ansi.enabled", "true")
for sql in ["SELECT try_cast('abc' AS INT)", "SELECT try_divide(1, 0)",
            "SELECT try_add(2147483647, 1)", "SELECT try_element_at(array(1,2,3), 10)"]:
    print(f"{sql:46s} -> {run(sql)}")

print("\nQuan sát: 3.5 mặc định trả NULL/wrap-around âm thầm; 4.x ném lỗi."
      " Mở rộng: chạy bộ test thực tế của hệ thống trên 3.5 với ansi.enabled=true để dò trước khi nâng cấp.")
spark.stop()
