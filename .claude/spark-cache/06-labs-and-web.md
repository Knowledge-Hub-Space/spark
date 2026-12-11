# Lab và web

Cập nhật: 12/2026. Nguồn: `labs/README.md`, `labs/exercises/README.md`, `labs/run.sh`, `visual/README.md`, `Makefile`.

## Lệnh

| Việc | Lệnh |
|---|---|
| Mở cuốn sổ (nơi đọc chính) | `make web` (cổng `PORT=4310`); lần đầu tự chạy `make setup` (Node 22+, tự clone `../docframes`) |
| Bộ mô phỏng bổ sung | `make visual` (cổng `VISUAL_PORT=8765`) hoặc `cd visual && python3 serve.py 8765` |
| Kiểm tra bài tập | `make exercise EX=1` (1 đến 7, thêm `TARGET=spark35`); lời giải: `make solution EX=1` |
| Chạy lab | `make lab LAB=<dir>/<file>.py TARGET=spark4\|spark35 ARGS=...` = `cd labs && ./run.sh <dir>/<file>.py spark4 ...` |
| So 3.5 và 4.x | `make lab-both LAB=02_ansi_behavior/lab.py` |
| Dựng image phụ | `make image VERSION=4.2.1` → dùng `SPARK4_IMAGE=spark-lab:4.2.1` |
| Kiểm tra repo | `make check` = `python3 scripts/check.py` |

Image mặc định: `SPARK4_IMAGE=apache/spark:4.0.0-python3`, `SPARK35_IMAGE=apache/spark:3.5.5-python3`. Lab chạy bằng `spark-submit --master local[2]` trong Docker; thiếu pandas hoặc pyarrow thì Arrow UDF âm thầm quay về cách cũ.

## Bài tập (`labs/exercises/`)

File có `TODO`, `grader.py` so kết quả với đáp án trên 12 hóa đơn, lời giải ở `solutions/`. Lời giải đạt trên 4.0.0 và 4.3.0; bài 1 đến 6 đạt trên 3.5.5.

| Bài | Nội dung | Mục |
|---|---|---|
| 1 | Top 2 sản phẩm mỗi khu vực bằng DataFrame | 0.2 |
| 2 | Đoán số shuffle (2), stage (3), task đọc (3), cách join (BroadcastHashJoin) | 1.4 đến 1.6 |
| 3 | `F.broadcast` để bỏ shuffle khi ngưỡng tự broadcast tắt | 1.4, 1.7 |
| 4 | Ba cấu hình gộp của AQE: 4 partition còn 2 hoặc 3 | 1.10 |
| 5 | `try_cast` với dòng "N/A", tổng 22.0 | N3a |
| 6 | Checkpoint và `availableNow`: 15/30/44, không đọc lại đợt cũ | N9 |
| 7 | Pipe syntax, cần 4.0 | N4a |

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

## Bộ mô phỏng bổ sung (`visual/`)

Trang chủ `index.html` nhúng các trang thành tab. Ba nhóm: **Kiến trúc chuyển động** (overview, catalyst, scheduler, shuffle, aqe, streaming; đều là `arch.html?p=<tên>`), **Mô phỏng từng bước và số liệu** (`batch-flow.html`, `shuffle-files.html`, `aqe.html`, `streaming.html`), **Tham chiếu** (`versions.html`).

- Engine chung `archengine.js`, mỗi trang có `arch/<tên>.js` định nghĩa `SPEC` (nodes, edges, options, scenarios). Mọi thứ là hàm của thời gian nên tua được.
- Huy hiệu 4.x: `badges` trong `build` của kịch bản; `rn: true` = theo release notes (nét đứt vàng).
- Giao diện sáng/tối: `assets/theme.js` + biến màu trong `assets/style.css` (`html[data-theme="light"]`); không dùng mã màu cố định.
- Số đo thật nằm ở `assets/data.js` (có `selfCheck()`).
- Thêm trang: thêm một dòng vào `TABS` trong `index.html`.

## Cuốn sổ (`site/`)

Nơi đọc chính, dựng từ nội dung `docs/` bằng framework Docframes (Next.js, repo `../docframes` nằm cạnh).

- Lệnh: `make web` (`/` mở cuốn sổ ở `/vi/notebook/spark`, địa chỉ duy nhất), `make site-check` (`docframes check --strict` + TypeScript).
- Trên mạng: https://knowledge-hub-space.github.io/spark/, do `.github/workflows/pages.yml` dựng khi `site/` trên `main` đổi. `make site-build` xuất trang tĩnh (`SITE_EXPORT`, `SITE_BASE` trong `next.config.ts`); trang nào không có trong `generateStaticParams` thì 404. Link trong MDX vẫn ghi `/vi/<slug>`, `mdx-site.tsx` đổi sang địa chỉ trong sổ.
- Cả site là cuốn sổ `spark.notebook.ts`, không có header hay cột trái. 9 chương, đúng thứ tự: intro, overview, example, architecture, steps, streaming, versions (gồm cả các trang `changes/*`), data-flow, ref. Trang MDX nằm trong `pages` của chương, địa chỉ `/vi/notebook/spark/{chương}/{phần cuối slug}`; trang mới không khai ở đó thì không mở được. Link cũ (`/vi/flow/shuffle`, `/vi/journey/supermart`) tự chuyển vào sổ (`src/app/[locale]/[[...slug]]/page.tsx`). Bìa chỉ ghi "Spark".
- Hai flow 3D, đều ở chương data-flow, đều đi theo hóa đơn số 7; chương architecture, steps, streaming có thẻ dẫn tới. Đăng ký ở `site/src/visuals/journeys.ts`.
  - `supermart` (`supermart.journey.ts`): chạy một lần, 7 trạm, AQE tắt, số từ lab.
  - `supermart-stream` (`supermart-stream.journey.ts`): đợt 3 của streaming, 8 trạm, số từ N9 (Bắc 30 thành 44, Nam 30 thành 43). Hai executor là minh họa (lab chạy `local[2]`); trạm "driver chết" là kiến thức nền, chưa chạy thử.
- Chương example: trang `spark/data` (hai bảng), `spark/query` (SQL đầy đủ, DataFrame, tự tính tay), `spark/example` (phòng kế toán). Câu SQL viết lại từ DataFrame của lab và mới chạy bằng SQLite trên 12 dòng, chưa chạy trên Spark.
- Trang (32, `content/vi`): sáu phần `spark/{what,problem,system-flow,data-flow,example,versions}` và hai trang ví dụ `spark/{data,query}`; `flow/{query-plan,stages-tasks,shuffle,aqe,failure}` (docs/03 phần 1, N7); `streaming/{loop,state,latency}` (N9); `changes/{problems-3x,overview-4x,connect,data-types,sql,pipelines,engine,data-python}` (phần 2, N1 đến N6, N8, N10); `ref/{architecture,components,compare,releases,migration,exercises,labs,evidence}` (docs/02, 04, 05, 06, REFERENCE, labs/README).
- Flow: `supermart-job` (9 bước, có bảng dòng dữ liệu mỗi bước và góc nhìn đời sống, số đo lab `05_supermart_flow`, AQE tắt) ở data-flow và example; `accounting-office` (theo `docs/01-overview.md` mục 2, quy mô 3 tỷ hóa đơn) ở example.
- Flow đi sâu: `query-plan` (7 bước), `shuffle-files` (6), `aqe-loop` (6), `streaming-loop` (7), `realtime-loop` (9, trang `streaming/latency`: Real-time Mode theo N9.9, từng đơn 5 đến 8 vào sổ 30/30 thành 44/43, minh họa, chưa chạy thử). Sơ đồ thêm: `spark-connect`, `pipeline-graph`, `python-udf` (cùng file `spark4x.diagram.ts`).
- Phiên bản: `versions.changes.ts` (3.0 đến 4.3, theo phần 2 và 3 của `docs/03-core-flow.md`), gắn vào sơ đồ `spark-pipeline`.
- Dữ liệu sơ đồ: `src/visuals/spark/*.diagram.ts`, `*.flow.ts`, `*.changes.ts`, đăng ký trong `src/visuals/index.ts`. Nhãn độ tin cậy là trường `claim` (`measured`, `release-notes`, `illustration`, `background`).
- Ví dụ phòng kế toán: executor là nhân viên, **task là phiếu việc** (xong thì nộp, ai cầm cũng ra cùng kết quả), shuffle là cất vào tủ ở bàn mình rồi bàn khác tới lấy. Không dùng ghi chú "chỗ ví dụ không còn đúng" (`breaks`); so sánh sai thì sửa chính so sánh.
- Chỉ có tiếng Việt; `/en/…` chuyển về `/vi/…`.
