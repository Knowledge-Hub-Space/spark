"""SQL UDF, biến phiên, SQL scripting, recursive CTE trên dữ liệu SuperMart (chạy trên 4.1.4; 4.0 báo lỗi ở recursive CTE)."""
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("sql-programming").master("local[2]").config("spark.sql.scripting.enabled", "true").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
print("Spark", spark.version)
O = [(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05"),
     (5,"S2","Sua",8.0,"2026-10-06"),(6,"S1","Banh",6.0,"2026-10-07"),(7,"S4","Banh",9.0,"2026-10-08"),(8,"S3","Nuoc",4.0,"2026-10-09"),
     (9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")]
spark.createDataFrame(O, "order_id INT, store_id STRING, product_id STRING, amount DOUBLE, order_date STRING").createOrReplaceTempView("orders")
spark.createDataFrame([("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")], "store_id STRING, region STRING").createOrReplaceTempView("stores")
def run(title, sql):
    print(f"\n=== {title} ===")
    try: spark.sql(sql).show(truncate=False)
    except Exception as e: print("LỖI:", str(e).splitlines()[0][:160])

spark.sql("CREATE OR REPLACE TEMPORARY FUNCTION vat(x DOUBLE) RETURNS DOUBLE RETURN round(x * 1.1, 2)")
run("SQL UDF: gọi trong truy vấn như hàm có sẵn (không viết Scala/Python)",
    "SELECT order_id, amount, vat(amount) AS amount_with_vat FROM orders WHERE order_id <= 3 ORDER BY order_id")
spark.sql("DECLARE OR REPLACE VARIABLE min_amount DOUBLE DEFAULT 8.0")
run("Biến phiên (session variable): dùng lại ở nhiều câu lệnh", "SELECT order_id, amount FROM orders WHERE amount >= min_amount ORDER BY order_id")
spark.sql("SET VAR min_amount = 12.0")
run("Đổi biến rồi chạy lại cùng câu", "SELECT order_id, amount FROM orders WHERE amount >= min_amount ORDER BY order_id")

run("SQL scripting: nhiều bước, có biến, rẽ nhánh, vòng lặp trong MỘT khối",
 """BEGIN
  DECLARE total DOUBLE DEFAULT 0;
  DECLARE target DOUBLE DEFAULT 80;
  SET total = (SELECT sum(amount) FROM orders WHERE order_date >= '2026-10-01');
  IF total >= target THEN
    SELECT concat('Dat chi tieu: ', cast(total AS STRING)) AS ket_luan;
  ELSE
    SELECT concat('Chua dat: ', cast(total AS STRING)) AS ket_luan;
  END IF;
END""")
run("SQL scripting: vòng lặp qua từng khu vực",
 """BEGIN
  DECLARE r STRING;
  DECLARE n INT DEFAULT 0;
  DECLARE out STRING DEFAULT '';
  FOR row AS SELECT region, sum(amount) AS rev FROM orders JOIN stores USING (store_id)
             WHERE order_date >= '2026-10-01' GROUP BY region ORDER BY region DO
    SET n = n + 1;
    SET out = concat(out, row.region, '=', cast(row.rev AS STRING), '; ');
  END FOR;
  SELECT n AS so_khu_vuc, out AS tong_ket;
END""")

spark.createDataFrame([("Toan quoc", None), ("Bac", "Toan quoc"), ("Nam", "Toan quoc"), ("S1", "Bac"), ("S2", "Bac"), ("S3", "Nam"), ("S4", "Nam")],
                      "name STRING, parent STRING").createOrReplaceTempView("org")
run("Recursive CTE: duyệt cây tổ chức, mỗi vòng đi xuống một cấp",
 """WITH RECURSIVE tree(name, level) AS (
      SELECT name, 0 FROM org WHERE parent IS NULL
      UNION ALL
      SELECT o.name, t.level + 1 FROM org o JOIN tree t ON o.parent = t.name)
    SELECT level, name FROM tree ORDER BY level, name""")
print("\n=== Plan: SQL UDF được khai triển vào Project; Python UDF thành BatchEvalPython ===")
spark.sql("SELECT vat(amount) FROM orders").explain()
spark.udf.register("vat_py", lambda x: round(x * 1.1, 2), "double")
spark.sql("SELECT vat_py(amount) FROM orders").explain()
spark.stop()
