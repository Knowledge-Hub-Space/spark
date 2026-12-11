"""Bài 5: một dòng hỏng không được làm hỏng cả truy vấn.

Bảng tạm raw có order_id và amount_str. Đơn 13 ghi "N/A". ANSI đang bật (mặc định từ Spark 4.0),
nên CAST('N/A' AS DOUBLE) ném lỗi.

Chạy: make exercise EX=5                    (chạy được cả TARGET=spark35)
"""
from grader import grade

TOTAL_SQL = None     # TODO: một số duy nhất, tổng amount của các dòng đọc được
BAD_ROWS_SQL = None  # TODO: order_id của những dòng không đọc được thành số

if __name__ == "__main__":
    grade(5, globals())
