"""Bài 2: đoán trước, rồi đọc plan.

Vẫn truy vấn của bài 1, AQE tắt, spark.sql.shuffle.partitions = 4. Hãy đoán trước khi chạy.
Chạy xong, so lời đoán với physical plan in ra.

Chạy: make exercise EX=2
"""
from grader import grade

GUESS = {
    "exchanges": None,          # TODO: có mấy lần shuffle?
    "stages": None,             # TODO: truy vấn bị cắt thành mấy stage? (không tính job chép bảng stores)
    "first_stage_tasks": None,  # TODO: stage đọc orders có mấy task?
    "join": None,               # TODO: "BroadcastHashJoin", "SortMergeJoin" hay "ShuffledHashJoin"?
}

if __name__ == "__main__":
    grade(2, globals())
