# Core flow (không phụ thuộc version)

Cập nhật: 12/2026. Nguồn: `docs/03-core-flow.md` Phần 1 (mục 1.1 đến 1.11), `docs/02-architecture.md`.

## Một truy vấn đi qua

| Nhãn | Bước | Việc làm | Mục |
|---|---|---|---|
| Client | Cổng vào | SparkSession; Classic (client và driver cùng JVM) hoặc Connect (client gửi plan qua gRPC) | 1.1, N1 |
| [A] | Logical plan | Parse SQL hoặc DataFrame thành cây; Analyze: giải tên cột, kiểu | 1.2 |
| [B] | Optimized | Catalyst viết lại cây (đẩy filter xuống, cắt cột, gộp, DPP, runtime filter) | 1.3 |
| [C] | Physical plan | Chọn thuật toán: join (Broadcast, SortMerge), partial và final aggregate, Exchange | 1.4 |
| [D] | DAG | Cắt stage tại mỗi Exchange (ranh giới shuffle) | 1.5 |
| [E] | Executor | Mỗi partition một task; stage con đọc shuffle của stage cha | 1.6, 1.7 |
| [F] | AQE | Số liệu thật sau mỗi stage quay lại tối ưu phần còn lại | 1.10 |
| 1.9 | Chịu lỗi | Lineage: mất shuffle file thì chạy lại đúng task cha | 1.9 |

## Vai trò

- **Driver**: giữ SparkContext, DAGScheduler (cắt stage), TaskScheduler (giao task), MapOutputTracker (ghi "map output nằm ở đâu"), AQE.
- **Executor**: JVM chạy task, giữ block manager, ghi và phục vụ shuffle file.
- **Cluster manager**: cấp executor (Standalone, YARN, Kubernetes).
- **Action vs transformation**: transformation lười; action mới sinh job. **Narrow** (map, filter) cùng stage; **wide** (join, groupBy) phải shuffle.

## Shuffle (1.7)

- Map task ghi **một file `.data`** và **một `.index`** trên đĩa local của executor; mỗi reduce partition là một đoạn trong `.data`, `.index` giữ offset các đoạn.
- Ghi xong, task báo **MapStatus** cho **MapOutputTracker** ở driver. Reduce task hỏi tracker rồi lấy đoạn của mình: **local read** nếu file cùng executor, **remote fetch** nếu khác.
- Aggregate hai pha: `partial_sum` trong từng task trước shuffle, `sum` cuối sau shuffle; nhờ đó dòng qua shuffle ít hơn nhiều.

## AQE (1.10)

Ba việc: gộp partition nhỏ sau shuffle (coalesce), đổi SortMergeJoin thành Broadcast khi bảng một phía hóa ra nhỏ, tách partition lệch (skew join).

- Chỉ đổi **số task đọc** (reader), không đổi file Exchange stage cha đã ghi: remote fetch vẫn xảy ra với các file ở executor khác (lab `executors.py` đo local và remote read).
- Trên SuperMart: Exchange #1 648 byte gộp thành 1 partition, Stage 2 còn 1 task; Exchange #2 137 byte, Stage 3 còn 1 task.
- Điều kiện đổi thì kết quả đổi: thử mục tiêu nhỏ (1.10.5); đổi join và skew xem 1.10.6 (`join_switch.py`).
- Mặc định bật từ 3.2. `AdaptiveSparkPlan` hiện trong `explain`.

## Chịu lỗi (1.9, N7)

Spark không lưu kết quả trung gian bền; nó **tính lại từ lineage**. Executor giữ shuffle file chết → reduce task gặp `FetchFailed` → driver đánh dấu map output mất → chạy lại **chỉ** map task đó. Shuffle file trên executor là điểm yếu (4.x có checksum và retry, xem 03-versions).

## Hai câu dễ nhầm

- "Số dòng qua Exchange #1" bằng tổng số khóa mà mỗi task gặp, không phụ thuộc số hóa đơn.
- "Tổng số task" = tổng task của các stage; Stage 1 theo số input partition, Stage 2 và 3 theo số shuffle partition.
