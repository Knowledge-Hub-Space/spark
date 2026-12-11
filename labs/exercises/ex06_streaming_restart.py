"""Bài 6: streaming chạy lại mà không đọc lại.

Hóa đơn tới theo 3 đợt, mỗi đợt một file 4 dòng. Code kiểm tra gọi run_once một lần mỗi đợt, như một job chạy định kỳ.
Hãy khởi động truy vấn sao cho mỗi lần:
  - xử lý hết phần dữ liệu mới rồi tự dừng;
  - giao kết quả cho hàm save (dạng foreachBatch);
  - không đọc lại những dòng lần trước đã đọc.

Chạy: make exercise EX=6
"""
from grader import grade


def run_once(stream, save, checkpoint):
    # stream: DataFrame streaming đã groupBy region; save(df, batch_id); checkpoint: đường dẫn thư mục
    return None  # TODO: stream.writeStream ... .start()


if __name__ == "__main__":
    grade(6, globals())
