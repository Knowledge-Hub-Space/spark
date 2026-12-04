"""singleTaskExecution (4.3) trên các truy vấn ĐƠN GIẢN trên một file nhỏ: scan+aggregate, scan+sort, join, window. Bật/tắt và so plan."""
import shutil
from pyspark.sql import SparkSession
spark = (SparkSession.builder.appName("single-simple").master("local[2]")
         .config("spark.sql.shuffle.partitions", "4").config("spark.sql.adaptive.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
sc = spark.sparkContext
print("Spark", spark.version)
rows = [(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05"),
        (5,"S2","Sua",8.0,"2026-10-06"),(6,"S1","Banh",6.0,"2026-10-07"),(7,"S4","Banh",9.0,"2026-10-08"),(8,"S3","Nuoc",4.0,"2026-10-09"),
        (9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")]
shutil.rmtree("/tmp/s2", ignore_errors=True)
spark.createDataFrame(rows, ["order_id","store_id","product_id","amount","order_date"]).coalesce(1).write.parquet("/tmp/s2/orders")
spark.createDataFrame([("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")], ["store_id","region"]).coalesce(1).write.parquet("/tmp/s2/stores")
spark.read.parquet("/tmp/s2/orders").createOrReplaceTempView("orders")
spark.read.parquet("/tmp/s2/stores").createOrReplaceTempView("stores")
QS = {
 "A. scan + aggregate (doanh thu theo sản phẩm)": "SELECT product_id, sum(amount) AS revenue FROM orders WHERE order_date >= '2026-10-01' GROUP BY product_id",
 "B. scan + sort (đơn lớn nhất)": "SELECT * FROM orders ORDER BY amount DESC",
 "C. scan + join broadcast + aggregate": "SELECT region, sum(amount) AS revenue FROM orders JOIN stores USING (store_id) GROUP BY region",
 "D. scan + window (top 2 theo sản phẩm)": "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY product_id ORDER BY amount DESC) rk FROM orders) WHERE rk <= 2",
}
def stats(q, flag):
    spark.conf.set("spark.sql.optimizer.singleTaskExecution.enabled", flag)
    gid = "g" + flag + str(abs(hash(q)) % 1000); sc.setJobGroup(gid, gid); df = spark.sql(q); res = sorted(map(tuple, df.collect()))
    plan = df._jdf.queryExecution().executedPlan().toString()
    st = sc.statusTracker(); tasks = [st.getStageInfo(s).numTasks for j in st.getJobIdsForGroup(gid) for s in st.getJobInfo(j).stageIds]
    ex = plan.count("Exchange hashpartitioning") + plan.count("Exchange rangepartitioning") + plan.count("Exchange SinglePartition")
    return res, ex, tasks
for title, q in QS.items():
    off = stats(q, "false"); on = stats(q, "true")
    print(f"\n{title}\n  tắt: {off[1]} Exchange, task theo stage {off[2]}\n  bật: {on[1]} Exchange, task theo stage {on[2]}\n  cùng kết quả: {off[0] == on[0]}")
spark.stop()
