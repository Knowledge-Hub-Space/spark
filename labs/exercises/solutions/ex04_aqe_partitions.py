"""Lời giải bài 4."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from grader import grade  # noqa: E402

CONF = {
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "200",           # mục tiêu cho mỗi partition sau khi gộp
    "spark.sql.adaptive.coalescePartitions.minPartitionSize": "1b",     # mặc định 1 MB, lớn hơn cả bộ dữ liệu
    "spark.sql.adaptive.coalescePartitions.parallelismFirst": "false",  # mặc định true: bỏ qua mục tiêu ở trên
}


if __name__ == "__main__":
    grade(4, globals())
