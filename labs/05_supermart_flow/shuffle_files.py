"""Liệt kê file shuffle thật mà các map task ghi ra (chạy local, AQE tắt) và giải mã file .index."""
import glob, os, re, shutil, struct
from pyspark.sql import SparkSession, Window, functions as F

spark = (SparkSession.builder.appName("shuffle-files").master("local[2]")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.files.minPartitionNum", "3")
         .config("spark.shuffle.service.removeShuffle", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("OFF")
print("Spark", spark.version)

P = [[(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05")],
     [(5,"S2","Sua",8.0,"2026-10-06"),(6,"S1","Banh",6.0,"2026-10-07"),(7,"S4","Banh",9.0,"2026-10-08"),(8,"S3","Nuoc",4.0,"2026-10-09")],
     [(9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")]]
shutil.rmtree("/tmp/sf", ignore_errors=True)
spark.createDataFrame(spark.sparkContext.parallelize(P, 3).flatMap(lambda x: x),
    "order_id INT, store_id STRING, product_id STRING, amount DOUBLE, order_date STRING").write.parquet("/tmp/sf/orders")
spark.createDataFrame([("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")], "store_id STRING, region STRING").coalesce(1).write.parquet("/tmp/sf/stores")
orders = spark.read.parquet("/tmp/sf/orders"); stores = spark.read.parquet("/tmp/sf/stores")
q = (orders.filter("order_date >= '2026-10-01'").join(stores, "store_id").groupBy("region", "product_id")
     .agg(F.sum("amount").alias("revenue"))
     .withColumn("rk", F.row_number().over(Window.partitionBy("region").orderBy(F.desc("revenue")))).filter("rk <= 2"))
q.collect()

print("\n=== File shuffle còn trên đĩa sau khi job chạy xong ===")
files = sorted(glob.glob("/tmp/blockmgr-*/*/shuffle_*"))
for f in files:
    print(f"{os.path.getsize(f):6d} bytes  {os.path.relpath(f, '/tmp')}")

print("\n=== Giải mã file .index: N+1 offset 8 byte (big-endian) cho N reduce partition ===")
for f in files:
    if f.endswith(".index"):
        raw = open(f, "rb").read()
        offs = struct.unpack(">%dq" % (len(raw)//8), raw)
        sizes = [offs[i+1]-offs[i] for i in range(len(offs)-1)]
        name = os.path.basename(f)
        data = f[:-6] + ".data"
        txt = ""
        if os.path.exists(data):
            blob = open(data, "rb").read()
            txt = " | ".join(
              f"p{i}: " + ",".join(sorted(set(re.findall(rb"(Bac|Nam|Banh|Sua|Nuoc)", blob[offs[i]:offs[i+1]]) and [m.decode() for m in re.findall(rb"(Bac|Nam|Banh|Sua|Nuoc)", blob[offs[i]:offs[i+1]])])))
              for i in range(len(sizes)))
        print(f"{name}: offsets={list(offs)} -> kích thước đoạn p0..p{len(sizes)-1} = {sizes}")
        if txt: print("   chuỗi tìm thấy trong từng đoạn:", txt)
spark.stop()
