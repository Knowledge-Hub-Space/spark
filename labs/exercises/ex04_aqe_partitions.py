"""Bài 4: chỉnh mức gộp của AQE.

Sau shuffle có 4 partition, nhưng dữ liệu quá nhỏ nên AQE gộp còn 1. Giả sử bạn muốn giữ lại 2 hoặc 3.
Điền cấu hình để AQE gộp vừa phải. Không được tắt AQE, không được đổi spark.sql.shuffle.partitions.

Chạy: make exercise EX=4
"""
from grader import grade

CONF = {
    # TODO: "spark.sql.adaptive....": "giá trị",
}

if __name__ == "__main__":
    grade(4, globals())
