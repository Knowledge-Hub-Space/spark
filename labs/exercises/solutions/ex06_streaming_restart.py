"""Lời giải bài 6."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from grader import grade  # noqa: E402


def run_once(stream, save, checkpoint):
    return (stream.writeStream
            .outputMode("update")                          # chỉ phát khu vực có số thay đổi
            .option("checkpointLocation", checkpoint)      # offset đã đọc và state nằm ở đây
            .trigger(availableNow=True)                    # xử lý hết phần đang có rồi dừng
            .foreachBatch(save)
            .start())


if __name__ == "__main__":
    grade(6, globals())
