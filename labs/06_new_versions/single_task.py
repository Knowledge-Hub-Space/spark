"""4.3 singleTaskExecution trên bài SuperMart khi orders chỉ có 1 partition (đúng điều kiện 'small single-partition scan')."""
import shutil
from pyspark.sql import SparkSession
spark = (SparkSession.builder.appName("single").config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.adaptive.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
sc = spark.sparkContext
print("Spark", spark.version)
rows = [(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05"),
        (5,"S2","Sua",8.0,"2026-10-06"),(6,"S1","Banh",6.0,"2026-10-07"),(7,"S4","Banh",9.0,"2026-10-08"),(8,"S3","Nuoc",4.0,"2026-10-09"),
        (9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")]
shutil.rmtree("/tmp/s1", ignore_errors=True)
spark.createDataFrame(rows, ["order_id","store_id","product_id","amount","order_date"]).coalesce(1).write.parquet("/tmp/s1/orders")
spark.createDataFrame([("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")], ["store_id","region"]).coalesce(1).write.parquet("/tmp/s1/stores")
spark.read.parquet("/tmp/s1/orders").createOrReplaceTempView("orders")
spark.read.parquet("/tmp/s1/stores").createOrReplaceTempView("stores")
Q = """SELECT region, product_id, revenue, rk FROM (SELECT *, row_number() OVER (PARTITION BY region ORDER BY revenue DESC) rk FROM
 (SELECT region, product_id, sum(amount) revenue FROM orders JOIN stores USING (store_id) WHERE order_date >= '2026-10-01' GROUP BY region, product_id)) WHERE rk <= 2 ORDER BY region, rk"""
def run(flag):
    spark.conf.set("spark.sql.optimizer.singleTaskExecution.enabled", flag)
    sc.setJobGroup("g" + flag, flag)
    rows = spark.sql(Q).collect()
    st = sc.statusTracker()
    print(f"\n--- singleTaskExecution={flag}: {len(rows)} dòng kết quả", [tuple(r) for r in rows])
    for j in sorted(st.getJobIdsForGroup("g" + flag)):
        print(f"  job {j}: " + ", ".join(f"stage {s}: {st.getStageInfo(s).numTasks} task" for s in st.getJobInfo(j).stageIds))
    plan = spark.sql(Q)._jdf.queryExecution().executedPlan().toString()
    print("  số Exchange trong plan:", plan.count("Exchange hashpartitioning") + plan.count("Exchange rangepartitioning"))
run("false"); run("true")
spark.stop()
