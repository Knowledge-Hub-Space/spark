"""Cùng luồng SuperMart streaming (3 đợt file hóa đơn) bằng groupBy có sẵn của 3.x: chạy được trên 3.5 và 4.x.
In: output từng micro-batch, số liệu state, plan có state, và thử đọc state như bảng (chỉ 4.0+)."""
import json, os, shutil
from pyspark.sql import SparkSession
spark = (SparkSession.builder.appName("flow").config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
print("Spark", spark.version)
for d in ("/tmp/sf_in", "/tmp/sf_ckpt"): shutil.rmtree(d, ignore_errors=True)
os.makedirs("/tmp/sf_in")
BATCHES = [
 [(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05")],
 [(9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")],
 [(5,"S2","Sua",8.0,"2026-10-06"),(6,"S1","Banh",6.0,"2026-10-07"),(7,"S4","Banh",9.0,"2026-10-08"),(8,"S3","Nuoc",4.0,"2026-10-09")]]
schema = "order_id INT, store_id STRING, product_id STRING, amount DOUBLE, order_date STRING"
stores = spark.createDataFrame([("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")], ["store_id","region"])
def run(i):
    with open(f"/tmp/sf_in/batch{i}.json", "w") as f:
        for r in BATCHES[i]: f.write(json.dumps(dict(zip(["order_id","store_id","product_id","amount","order_date"], r))) + "\n")
    out = (spark.readStream.schema(schema).json("/tmp/sf_in").filter("order_date >= '2026-10-01'")
           .join(stores, "store_id").groupBy("region").sum("amount").withColumnRenamed("sum(amount)", "revenue"))
    def show(df, bid):
        print(f"  [micro-batch id={bid}] output:"); df.orderBy("region").show()
    q = (out.writeStream.outputMode("update").foreachBatch(show).option("checkpointLocation", "/tmp/sf_ckpt")
         .trigger(availableNow=True).start())
    q.awaitTermination()
    p = q.lastProgress
    print("  numInputRows =", p["numInputRows"], "| stateOperators =",
          [{k: o.get(k) for k in ("numRowsTotal", "numRowsUpdated")} for o in p.get("stateOperators", [])])
    return q
for i in range(3):
    print(f"\n=== ĐỢT {i+1}: file batch{i}.json tới ({len(BATCHES[i])} hóa đơn) ===")
    q = run(i)
print("\n=== Đọc state như một bảng ===")
try:
    spark.read.format("statestore").option("path", "/tmp/sf_ckpt").load().show(truncate=False)
except Exception as e:
    print("  LỖI:", type(e).__name__, "|", " ".join(str(e).split())[:260])
spark.stop()
