# Lab và web

Cập nhật: 12/2026. Nguồn: `labs/README.md`, `labs/run.sh`, `visual/README.md`, `Makefile`.

## Lệnh

| Việc | Lệnh |
|---|---|
| Chạy web | `make web` (cổng `PORT=8765`) hoặc `cd visual && python3 serve.py 8765` |
| Chạy lab | `make lab LAB=<dir>/<file>.py TARGET=spark4\|spark35 ARGS=...` = `cd labs && ./run.sh <dir>/<file>.py spark4 ...` |
| So 3.5 và 4.x | `make lab-both LAB=02_ansi_behavior/lab.py` |
| Dựng image phụ | `make image VERSION=4.2.1` → dùng `SPARK4_IMAGE=spark-lab:4.2.1` |
| Kiểm tra repo | `make check` = `python3 scripts/check.py` |

Image mặc định: `SPARK4_IMAGE=apache/spark:4.0.0-python3`, `SPARK35_IMAGE=apache/spark:3.5.5-python3`. Lab chạy bằng `spark-submit --master local[2]` trong Docker; thiếu pandas hoặc pyarrow thì Arrow UDF âm thầm quay về cách cũ.

## Lab (gắn với mục của core flow)

| Lab | Nội dung | Mục | Version |
|---|---|---|---|
| 01_core_flow | 4 plan, stage, AQE, DPP | 1.2 đến 1.5, 1.10 | 3.5, 4.x |
| 02_ansi_behavior | 3.5 trả NULL, 4.x ném lỗi | N3a | 3.5, 4.x |
| 03_sql_4x_features | VARIANT, collation, SQL UDF, pipe, scripting | N2b, N3b, N4 | 4.x |
| 04_streaming_state | state store, watermark, progress | N9 | 3.5, 4.x |
| 05_supermart_flow/lab.py (+ tham số `true\|false` cho AQE) | 12 dòng qua plan, stage, shuffle | 1.2 đến 1.9 | 3.5, 4.x |
| 05/extras.py, shuffle_files.py, executors.py | Dữ liệu bẩn, file `.data/.index`, 2 executor thật | N3, 1.7, 1.6 | 3.5, 4.x |
| 05/aqe.py, join_switch.py | Gộp partition, đổi join | 1.10 | 3.5, 4.x |
| 05/streaming_driver_loop.py, streaming_flow.py, streaming_modes.py | Vòng lặp driver, 15/30/44, micro-batch vs continuous | N9 | 3.5, 4.x |
| 05/python_udf.py | `BatchEvalPython` hay `ArrowEvalPython` (cần `spark-lab`) | N10b | 3.5, 4.x |
| 06_new_versions/lab.py, qualify_plan.py, sql_programming.py, asof_json_plan.py | QUALIFY 4.2; JSON_TABLE, ASOF 4.3; scripting, recursive CTE 4.1 | N4 | 4.1 đến 4.3 |
| 06/runtime_filter.py, single_task*.py, geo.py | Bloom filter, single-task 4.3, geospatial 4.2 | N6, N10c | xem lab |
| 07_spark4_on_supermart | VARIANT và Python Data Source, transformWithState, Pipelines, Connect (cần `build-image.sh`) | N1, N2, N5, N9 | 4.x |

Lệnh tái hiện đầy đủ từng thí nghiệm: cuối `docs/03-core-flow.md`, mục "Tự tái hiện".

## Web (`visual/`)

Trang chủ `index.html` nhúng các trang thành tab. Ba nhóm: **Kiến trúc chuyển động** (overview, catalyst, scheduler, shuffle, aqe, streaming; đều là `arch.html?p=<tên>`), **Mô phỏng từng bước và số liệu** (`batch-flow.html`, `shuffle-files.html`, `aqe.html`, `streaming.html`), **Tham chiếu** (`versions.html`).

- Engine chung `archengine.js`, mỗi trang có `arch/<tên>.js` định nghĩa `SPEC` (nodes, edges, options, scenarios). Mọi thứ là hàm của thời gian nên tua được.
- Huy hiệu 4.x: `badges` trong `build` của kịch bản; `rn: true` = theo release notes (nét đứt vàng).
- Giao diện sáng/tối: `assets/theme.js` + biến màu trong `assets/style.css` (`html[data-theme="light"]`); không dùng mã màu cố định.
- Số đo thật nằm ở `assets/data.js` (có `selfCheck()`).
- Thêm trang: thêm một dòng vào `TABS` trong `index.html`.
