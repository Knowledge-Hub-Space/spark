"""Bài 7: viết lại bằng pipe syntax (Spark 4.0 trở lên).

Vẫn câu hỏi của bài 1, nhưng viết bằng SQL theo thứ tự xử lý: FROM orders |> ... |> ...
Hai bảng tạm: orders và stores. Kết quả có region, product_id, revenue.

Chạy: make exercise EX=7
"""
from grader import grade

QUERY = None  # TODO: """FROM orders |> ..."""

if __name__ == "__main__":
    grade(7, globals())
