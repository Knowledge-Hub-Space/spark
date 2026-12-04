"""Vòng lặp của driver trong streaming: poll nguồn theo trigger, offset, checkpoint, state trong plan."""
import json, os, shutil, time
from pyspark.sql import SparkSession
spark = (SparkSession.builder.appName("loop").config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
print("Spark", spark.version)
for d in ("/tmp/sl_in", "/tmp/sl_ckpt"): shutil.rmtree(d, ignore_errors=True)
os.makedirs("/tmp/sl_in")
B = [
 [(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05")],
 [(9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")]]
def drop(i):
    with open(f"/tmp/sl_in/batch{i}.json", "w") as f:
        for r in B[i]: f.write(json.dumps(dict(zip(["order_id","store_id","product_id","amount","order_date"], r))) + "\n")
schema = "order_id INT, store_id STRING, product_id STRING, amount DOUBLE, order_date STRING"
stores = spark.createDataFrame([("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")], ["store_id","region"])
out = (spark.readStream.schema(schema).json("/tmp/sl_in").filter("order_date >= '2026-10-01'")
       .join(stores, "store_id").groupBy("region").sum("amount"))
t0 = time.time()
q = (out.writeStream.outputMode("update").format("memory").queryName("rev")
     .option("checkpointLocation", "/tmp/sl_ckpt").trigger(processingTime="2 seconds").start())
def tick(msg):
    print(f"[t={time.time()-t0:4.1f}s] {msg} | status: {q.status['message']} | batches đã chạy: {len(q.recentProgress)}")
time.sleep(5);  tick("sau 5 s, chưa có file nào")
drop(0); tick("vừa thả batch0.json")
time.sleep(4);  tick("4 s sau")
time.sleep(4);  tick("8 s sau (không thả thêm)")
drop(1); tick("vừa thả batch1.json")
time.sleep(4);  tick("4 s sau")
print("\n=== progress từng batch đã chạy ===")
for p in q.recentProgress:
    d = p["durationMs"]
    print(f"  batchId={p['batchId']} numInputRows={p['numInputRows']} start={json.dumps(p['sources'][0]['startOffset'])[:70]} "
          f"end={json.dumps(p['sources'][0]['endOffset'])[:70]}")
    print("    durationMs:", {k: d[k] for k in d})
    print("    stateOperators:", [{k: o.get(k) for k in ("numRowsTotal","numRowsUpdated")} for o in p["stateOperators"]])
print("\n=== plan của micro-batch (phần có state) ===")
import io, contextlib
buf = io.StringIO()
with contextlib.redirect_stdout(buf): q.explain()
for l in buf.getvalue().split("\n"):
    if any(k in l for k in ("StateStore", "Exchange", "HashAggregate", "BroadcastHashJoin", "FileScan", "Filter")): print(" ", l.strip()[:150])
print("\n=== checkpoint ===")
for r, ds, fs in sorted(os.walk("/tmp/sl_ckpt")):
    depth = r.count("/") - 2
    if depth <= 3: print("  " * depth + os.path.basename(r) + "/", sorted(fs)[:6])
print("\n=== offsets/0 ===");  print(open("/tmp/sl_ckpt/offsets/0").read())
print("=== commits/0 ===");   print(open("/tmp/sl_ckpt/commits/0").read())
q.stop(); spark.stop()
