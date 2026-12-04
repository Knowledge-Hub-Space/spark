from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate(); spark.sparkContext.setLogLevel("OFF")
print(spark.version)
for q in ["SELECT st_srid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040')) AS srid",
          "SELECT hex(st_asbinary(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'))) AS wkb",
          "SELECT typeof(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040')) AS t"]:
    try: spark.sql(q).show(truncate=False)
    except Exception as e: print("ERR", [l for l in str(e).splitlines() if l.strip()][0][:200])
