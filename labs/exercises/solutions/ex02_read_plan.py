"""Lời giải bài 2."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from grader import grade  # noqa: E402

GUESS = {
    "exchanges": 2,               # groupBy theo (region, product_id), rồi xếp hạng theo region
    "stages": 3,                  # hai lần shuffle cắt truy vấn thành ba stage
    "first_stage_tasks": 3,       # orders nằm trong 3 file nhỏ, mỗi file một partition
    "join": "BroadcastHashJoin",  # stores chỉ có 4 dòng, dưới ngưỡng 10 MB
}


if __name__ == "__main__":
    grade(2, globals())
