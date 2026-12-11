"""Lời giải bài 1."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from pyspark.sql import Window, functions as F  # noqa: E402

from grader import grade  # noqa: E402


def top2_by_region(orders, stores):
    by_revenue = Window.partitionBy("region").orderBy(F.desc("revenue"))
    return (orders.filter("order_date >= '2026-10-01'")          # lọc sớm: bớt dòng trước khi shuffle
            .join(stores, "store_id")
            .groupBy("region", "product_id").agg(F.sum("amount").alias("revenue"))
            .withColumn("rk", F.row_number().over(by_revenue))
            .filter("rk <= 2").drop("rk"))


if __name__ == "__main__":
    grade(1, globals())
