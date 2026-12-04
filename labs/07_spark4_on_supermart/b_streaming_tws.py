"""4.0: transformWithState (Python) + State Data Source trên SuperMart.
3 đợt hóa đơn (P0, P1, P2) tới lần lượt như 3 file; mỗi đợt = 1 micro-batch; state giữ doanh thu cộng dồn theo region."""
import json, os, shutil
import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

spark = (SparkSession.builder.appName("b").config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
print("Spark", spark.version)
for d in ("/tmp/tws_in", "/tmp/tws_ckpt"):
    shutil.rmtree(d, ignore_errors=True)
os.makedirs("/tmp/tws_in")

BATCHES = [
 [(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05")],
 [(9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")],
 [(5,"S2","Sua",8.0,"2026-10-06"),(6,"S1","Banh",6.0,"2026-10-07"),(7,"S4","Banh",9.0,"2026-10-08"),(8,"S3","Nuoc",4.0,"2026-10-09")]]
def drop(i):
    with open(f"/tmp/tws_in/batch{i}.json", "w") as f:
        for r in BATCHES[i]:
            f.write(json.dumps(dict(zip(["order_id","store_id","product_id","amount","order_date"], r))) + "\n")

schema = "order_id INT, store_id STRING, product_id STRING, amount DOUBLE, order_date STRING"
stores = spark.createDataFrame([("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")], ["store_id","region"])

class RunningRevenue(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle) -> None:
        self.st = handle.getValueState("rev", StructType([StructField("revenue", DoubleType()), StructField("n", LongType())]))
    def handleInputRows(self, key, rows, timerValues):
        cur = self.st.get() if self.st.exists() else (0.0, 0)
        revenue, n = cur[0], cur[1]
        for pdf in rows:
            revenue += float(pdf["amount"].sum()); n += len(pdf)
        self.st.update((revenue, n))
        yield pd.DataFrame({"region": [key[0]], "revenue": [revenue], "orders": [n]})
    def close(self) -> None:
        pass

def run_one_batch(i):
    drop(i)
    src = (spark.readStream.schema(schema).json("/tmp/tws_in")
           .filter("order_date >= '2026-10-01'").join(stores, "store_id").select("region", "amount"))
    out = (src.groupBy("region").transformWithStateInPandas(
              statefulProcessor=RunningRevenue(), outputStructType="region STRING, revenue DOUBLE, orders LONG",
              outputMode="Update", timeMode="None"))
    def show(df, bid):
        print(f"  [micro-batch id={bid}] output:")
        df.orderBy("region").show()
    q = (out.writeStream.outputMode("update").foreachBatch(show)
         .option("checkpointLocation", "/tmp/tws_ckpt").trigger(availableNow=True).start())
    q.awaitTermination()
    print("  progress: numInputRows =", q.lastProgress["numInputRows"] if q.lastProgress else None,
          "| stateOperators =", [{k: o.get(k) for k in ("numRowsTotal", "numRowsUpdated")} for o in (q.lastProgress or {}).get("stateOperators", [])])

for i in range(3):
    print(f"\n=== ĐỢT {i+1}: file batch{i}.json vừa tới ({len(BATCHES[i])} hóa đơn) ===")
    run_one_batch(i)

print("\n=== State Data Source: đọc thẳng state của checkpoint như một bảng ===")
try:
    st = spark.read.format("statestore").option("path", "/tmp/tws_ckpt").option("stateVarName", "rev").load()
    st.printSchema()
    st.show(truncate=False)
except Exception as e:
    print("ERR", str(e)[:300])
try:
    print("metadata operator:")
    spark.read.format("state-metadata").option("path", "/tmp/tws_ckpt").load().show(truncate=False)
except Exception as e:
    print("ERR", str(e)[:200])
spark.stop()
