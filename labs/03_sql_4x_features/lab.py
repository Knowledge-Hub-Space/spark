"""Lab 03 - Tính năng SQL mới của Spark 4.x (chỉ chạy trên 4.x).

Mỗi khối thử một tính năng; khối nào chưa có ở version đang chạy sẽ báo SKIP
thay vì làm hỏng cả lab (ví dụ SQL scripting là preview ở 4.0, GA ở 4.1).
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("lab03-sql4x").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
print("Spark version:", spark.version)
if int(spark.version.split(".")[0]) < 4:
    print("Lab này dành cho Spark 4.x. Thóat.")
    raise SystemExit(0)


def block(name, *stmts, show=True):
    print(f"\n=== {name} ===")
    try:
        df = None
        for s in stmts:
            df = spark.sql(s)
        if show and df is not None:
            df.show(truncate=False)
    except Exception as e:  # noqa: BLE001
        msg = [l for l in str(e).splitlines() if l.strip()]
        print("SKIP/ERROR:", (msg[0] if msg else type(e).__name__)[:200])


block("VARIANT (4.0, GA 4.1): lưu JSON linh hoạt, truy cập bằng path",
      "SELECT parse_json('{\"user\":{\"id\":7,\"tags\":[\"a\",\"b\"]}}') AS v",
      "SELECT variant_get(v, '$.user.id', 'int') AS id, "
      "variant_get(v, '$.user.tags[1]', 'string') AS tag "
      "FROM (SELECT parse_json('{\"user\":{\"id\":7,\"tags\":[\"a\",\"b\"]}}') AS v)")

block("Collation (4.0): so sánh không phân biệt hoa thường",
      "SELECT 'Spark' = 'SPARK' AS default_cmp, "
      "'Spark' COLLATE UTF8_LCASE = 'SPARK' COLLATE UTF8_LCASE AS lcase_cmp")

block("SQL UDF (4.0)",
      "CREATE OR REPLACE TEMPORARY FUNCTION vat(x DOUBLE) RETURNS DOUBLE RETURN x * 1.1",
      "SELECT vat(100.0) AS with_vat")

block("Session variable (4.0)",
      "DECLARE OR REPLACE VARIABLE n INT DEFAULT 5",
      "SELECT n * 2 AS doubled")

block("Pipe syntax (4.0): đọc từ trên xuống như dataflow",
      "FROM range(10) |> WHERE id % 2 = 0 |> SELECT id, id * id AS sq |> ORDER BY sq DESC |> LIMIT 3")

block("EXECUTE IMMEDIATE (4.0)",
      "EXECUTE IMMEDIATE 'SELECT ? + ? AS s' USING 40, 2")

spark.conf.set("spark.sql.scripting.enabled", "true")  # 4.0 preview cần bật; 4.1 mặc định bật
block("SQL scripting (preview 4.0, GA 4.1)",
      """BEGIN
  DECLARE total INT DEFAULT 0;
  DECLARE i INT DEFAULT 1;
  WHILE i <= 5 DO
    SET total = total + i;
    SET i = i + 1;
  END WHILE;
  SELECT total AS sum_1_to_5;
END""")

block("Recursive CTE (4.1; ở 4.0 sẽ báo lỗi - đúng kỳ vọng)",
      "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5) SELECT * FROM t")

spark.stop()
