"""Lời giải bài 3."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from pyspark.sql import functions as F  # noqa: E402

from grader import grade  # noqa: E402


def join_stores(orders, stores):
    return orders.join(F.broadcast(stores), "store_id")


if __name__ == "__main__":
    grade(3, globals())
