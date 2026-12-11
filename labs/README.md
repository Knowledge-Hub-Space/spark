# Labs

Có hai loại, đều chỉ cần Docker:

| | Bạn làm gì | Lệnh (từ thư mục gốc của repo) |
|---|---|---|
| [Bài tập](exercises/README.md) | Điền chỗ `TODO`, kết quả được so với đáp án | `make exercise EX=1` |
| Lab (trang này) | Chạy chương trình viết sẵn, đọc plan, stage, file thật | `make lab LAB=05_supermart_flow/lab.py` |

Mới học thì đọc sổ (`make web`), làm bài tập, rồi dùng lab để xem sâu hơn.

Mỗi lab là một file PySpark, phần lớn chạy được trên cả 3.5 và 4.x để so sánh hành vi (lab 03, 06 và 07 dành cho 4.x, ghi rõ ở bảng dưới). Số liệu trong [docs/03-core-flow.md](../docs/03-core-flow.md) đều lấy từ các lab này; mục "Tự tái hiện" ở cuối tài liệu đó liệt kê lệnh chạy từng thí nghiệm.

## Chạy

Yêu cầu: Docker. Dùng image chính thức `apache/spark`. Các lệnh `./run.sh` dưới đây chạy trong thư mục `labs/`; từ thư mục gốc, dùng `make lab LAB=<file> TARGET=spark4|spark35 ARGS=<tham số>`.

```bash
./run.sh 01_core_flow/lab.py spark4     # mặc định image apache/spark:4.0.0-python3
./run.sh 01_core_flow/lab.py spark35    # apache/spark:3.5.5-python3
SPARK4_IMAGE=apache/spark:4.1.0-python3 ./run.sh 02_ansi_behavior/lab.py spark4
```

Tag image có thể đổi bằng biến `SPARK4_IMAGE`, `SPARK35_IMAGE` (kiểm tra tag có tồn tại trên Docker Hub).

Hoặc chạy trực tiếp nếu đã `pip install pyspark` (cần JDK 17+ cho 4.x): `python 01_core_flow/lab.py`.

## Danh sách

Cột "Gắn với" trỏ tới mục tương ứng của [docs/03-core-flow.md](../docs/03-core-flow.md).

| Lab | Khái niệm | Gắn với | Version |
|---|---|---|---|
| [01_core_flow](01_core_flow/lab.py) | 4 plan của Catalyst, stage/shuffle, AQE, DPP (Dynamic Partition Pruning) | Phần 1 (1.2 đến 1.5, 1.10) | 3.5, 4.x |
| [02_ansi_behavior](02_ansi_behavior/lab.py) | Cùng query: 3.5 trả NULL, 4.x ném lỗi | N3a | 3.5, 4.x |
| [03_sql_4x_features](03_sql_4x_features/lab.py) | VARIANT, collation, SQL UDF, pipe syntax, scripting | N2b, N3b, N4 | 4.x |
| [04_streaming_state](04_streaming_state/lab.py) | State store, watermark, progress của micro-batch | N9 | 3.5, 4.x |
| [05_supermart_flow/lab.py](05_supermart_flow/lab.py) | Lần theo 12 dòng qua plan, stage, shuffle. Tham số: `./run.sh 05_supermart_flow/lab.py spark4 true\|false` (AQE) | Phần 1 (1.2 đến 1.9) | 3.5, 4.x |
| [05_supermart_flow/extras.py](05_supermart_flow/extras.py) | Dữ liệu bẩn (ANSI), collation, pipe syntax | N3, N4a | 3.5, 4.x |
| [05_supermart_flow/shuffle_files.py](05_supermart_flow/shuffle_files.py) | File shuffle `.data`/`.index` thật, giải mã từng đoạn | 1.7 | 3.5, 4.x |
| [05_supermart_flow/executors.py](05_supermart_flow/executors.py) | 2 executor thật (`local-cluster`): task nào chạy ở đâu, local và remote read | 1.6, 1.7 | 3.5, 4.x |
| [05_supermart_flow/aqe.py](05_supermart_flow/aqe.py) | AQE gộp partition, số task trước và sau; tham số `advisory minPartitionSize parallelismFirst` | 1.10 | 3.5, 4.x |
| [05_supermart_flow/join_switch.py](05_supermart_flow/join_switch.py) | SortMergeJoin hay Broadcast, AQE tắt và bật | 1.10.6 | 3.5, 4.x |
| [05_supermart_flow/streaming_driver_loop.py](05_supermart_flow/streaming_driver_loop.py) | Vòng lặp driver: trigger, offset, plan có `StateStore`, nội dung checkpoint | N9.1 đến N9.4 | 3.5, 4.x |
| [05_supermart_flow/streaming_flow.py](05_supermart_flow/streaming_flow.py) | Luồng SuperMart 3 đợt bằng `groupBy` (15/30/44), thử đọc state | N9.6 | 3.5, 4.x |
| [05_supermart_flow/streaming_modes.py](05_supermart_flow/streaming_modes.py) | Micro-batch (độ trễ theo trigger) so với continuous | N9.9 | 3.5, 4.x |
| [05_supermart_flow/python_udf.py](05_supermart_flow/python_udf.py) | Python UDF: `BatchEvalPython` hay `ArrowEvalPython` (cần `spark-lab`) | N10b | 3.5, 4.x |
| [06_new_versions/lab.py](06_new_versions/lab.py) | QUALIFY (4.2), JSON_TABLE và ASOF JOIN (4.3), scripting, recursive CTE (4.1). Đổi `SPARK4_IMAGE` sang 4.1.4, 4.2.1, 4.3.0 để thấy ranh giới version | N4 | 4.1 đến 4.3 |
| [06_new_versions/qualify_plan.py](06_new_versions/qualify_plan.py) | QUALIFY và subquery cho cùng chuỗi toán tử | N4b | 4.2 trở lên |
| [06_new_versions/sql_programming.py](06_new_versions/sql_programming.py) | SQL UDF, biến phiên, scripting, recursive CTE | N4c | 4.1 |
| [06_new_versions/asof_json_plan.py](06_new_versions/asof_json_plan.py) | Plan của ASOF JOIN và JSON_TABLE so với cách 3.x | N4d | 4.3 |
| [06_new_versions/runtime_filter.py](06_new_versions/runtime_filter.py) | Runtime bloom filter: 200.000 xuống 20.000 dòng qua shuffle | N6a | 3.5, 4.1 |
| [06_new_versions/single_task.py](06_new_versions/single_task.py), [single_task_simple.py](06_new_versions/single_task_simple.py) | Small-data single-task (opt-in) | N6b | 4.3 |
| [06_new_versions/geo.py](06_new_versions/geo.py) | Kiểu và hàm không gian | N10c | 3.5, 4.1, 4.2 |
| [07_spark4_on_supermart](07_spark4_on_supermart/README.md) | VARIANT và Python Data Source, `transformWithState` và State Data Source, Declarative Pipelines, Spark Connect (cần `./build-image.sh`) | N1, N2, N5, N9 | 4.x |

## Image tùy chỉnh (pandas, pyarrow, grpcio)

Image `apache/spark` chính thức không kèm `pandas`, `pyarrow`, `grpcio`. Các lab cần chúng (Python UDF dùng Arrow, `transformWithStateInPandas`, Spark Connect client) chạy qua image dựng thêm:

```bash
./build-image.sh 4.2.1                    # tạo spark-lab:4.2.1 từ Dockerfile
SPARK4_IMAGE=spark-lab:4.2.1 ./run.sh 05_supermart_flow/python_udf.py spark4
SPARK35_IMAGE=spark-lab:3.5.5 ./run.sh 05_supermart_flow/python_udf.py spark35   # sau ./build-image.sh 3.5.5
```

Nếu thiếu `pandas` hoặc `pyarrow`, Arrow UDF **âm thầm quay về** cách chuyển dữ liệu cũ (chỉ có `RuntimeWarning`), nên kết quả plan sẽ không như tài liệu.

## Cách đọc kết quả

Mỗi lab in các đoạn `=== tiêu đề ===`; nhiều lab có thêm dòng "Quan sát" giải thích cần nhìn gì. Hãy chạy cả hai version và `diff` output:

```bash
./run.sh 02_ansi_behavior/lab.py spark35 > /tmp/a35.txt
./run.sh 02_ansi_behavior/lab.py spark4  > /tmp/a4.txt
diff /tmp/a35.txt /tmp/a4.txt
```
