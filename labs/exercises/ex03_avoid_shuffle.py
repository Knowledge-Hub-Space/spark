"""Bài 3: bỏ một lần shuffle thừa.

Ngưỡng tự broadcast đã bị tắt (autoBroadcastJoinThreshold = -1), nên join thường phải shuffle cả hai bảng.
Viết lại phép join để không còn shuffle nào. Không đổi cấu hình.

Chạy: make exercise EX=3
"""
from pyspark.sql import functions as F  # noqa: F401

from grader import grade


def join_stores(orders, stores):
    return None  # TODO: orders nối stores theo store_id


if __name__ == "__main__":
    grade(3, globals())
