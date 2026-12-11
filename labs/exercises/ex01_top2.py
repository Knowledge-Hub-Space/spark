"""Bài 1: hai sản phẩm bán chạy nhất mỗi khu vực.

Viết truy vấn SuperMart bằng DataFrame. Kết quả gồm region, product_id, revenue:
  - chỉ tính hóa đơn từ 2026-10-01 trở đi;
  - khu vực (region) nằm ở bảng stores, nối bằng store_id;
  - mỗi khu vực lấy 2 sản phẩm có tổng amount lớn nhất.

Chạy: make exercise EX=1
"""
from pyspark.sql import Window, functions as F  # noqa: F401

from grader import grade


def top2_by_region(orders, stores):
    # orders: order_id, store_id, product_id, amount, order_date
    # stores: store_id, region
    return None  # TODO


if __name__ == "__main__":
    grade(1, globals())
