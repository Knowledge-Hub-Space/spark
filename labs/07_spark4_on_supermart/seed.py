import shutil
from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[2]").config("spark.sql.files.minPartitionNum","3").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
P = [[(1,"S1","Sua",10.0,"2026-10-02"),(2,"S2","Banh",5.0,"2026-10-03"),(3,"S1","Sua",20.0,"2026-09-15"),(4,"S3","Sua",7.0,"2026-10-05")],
     [(5,"S2","Sua",8.0,"2026-10-06"),(6,"S1","Banh",6.0,"2026-10-07"),(7,"S4","Banh",9.0,"2026-10-08"),(8,"S3","Nuoc",4.0,"2026-10-09")],
     [(9,"S4","Sua",12.0,"2026-10-10"),(10,"S1","Sua",15.0,"2026-10-11"),(11,"S2","Nuoc",3.0,"2026-08-01"),(12,"S3","Banh",11.0,"2026-10-12")]]
shutil.rmtree("/tmp/sm", ignore_errors=True)
spark.createDataFrame(spark.sparkContext.parallelize(P, 3).flatMap(lambda x: x),
    "order_id INT, store_id STRING, product_id STRING, amount DOUBLE, order_date STRING").write.parquet("/tmp/sm/orders")
spark.createDataFrame([("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")], "store_id STRING, region STRING").coalesce(1).write.parquet("/tmp/sm/stores")
print("seed ok")
