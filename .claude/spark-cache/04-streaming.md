# Streaming

Cập nhật: 12/2026. Nguồn: `docs/03-core-flow.md` mục N9 (N9.0 đến N9.10), `visual/arch/streaming.js`, `visual/arch/overview.js`.

## Bốn thành phần mới so với batch

| Thành phần | Là gì |
|---|---|
| Trigger | Nhịp đồng hồ của driver (ví dụ 2 giây) |
| Offset | Vị trí đã đọc đến của nguồn (file: danh sách file; Kafka: số thứ tự message) |
| State | Sổ cộng dồn giữa các đợt, **một dòng cho mỗi khóa** (Bắc, Nam), không phải mỗi hóa đơn một dòng |
| Checkpoint | Thư mục bền ghi offset và state để làm tiếp sau khi chết |

State khác checkpoint: state là dữ liệu sống trong state store; checkpoint là bản ghi xuống đĩa. Phép gộp có sẵn (sum, count) tự dùng state; logic tự viết phải tự gọi hàm state (opt-in) ở cả 3.x lẫn 4.x.

## Vòng lặp của driver (đo ở 3.5.5 và 4.0.0, cùng mẫu)

Driver **tự hỏi** nguồn theo trigger (poll), nguồn không báo ngược. Không có gì mới: ~5 ms, không sinh job. Có file mới thì chạy một micro-batch, trình tự và thời gian (đợt 1 ở 3.5.5): `latestOffset` 60 ms, `walCommit` 26 ms (ghi `offsets/N` **trước**), `queryPlanning` 130 ms, `getBatch` 37 ms, `addBatch` 1853 ms, `commitOffsets` 27 ms (ghi `commits/N` **sau**). 4.1 đến 4.3: không thấy release notes đổi cách phát hiện dữ liệu (chưa kiểm chứng bằng lab).

## Checkpoint (3.5.5)

`metadata`, `offsets/N` (ghi trước khi chạy đợt), `commits/N` (ghi sau khi xong), `sources/0/N` (file đã nhận), `state/0/<phần>/<N>.delta`. Chết giữa `offsets/N` và `commits/N`: khởi động lại chạy lại đúng đợt N. Khác ở 4.0.0: có thêm `state/0/_metadata/metadata`.

## Số theo từng đợt (3.5.5 và 4.0.0 cùng số)

| Đợt | File | Màn hình | Khóa trong state |
|---|---|---|---|
| 1 | P0 | Bắc 15, Nam 7 | 2 |
| 2 | P1 | Bắc 30, Nam 30 | 2 |
| 3 | P2 | Bắc 44, Nam 43 | 2 |

Đợt 3 bằng kết quả chạy một lần. Mỗi đợt có 2 task giữ 2 phần state; task `k` giữ phần `k`.

## Thay đổi của 4.x

| Tính năng | Version | Nội dung | Kiểm chứng |
|---|---|---|---|
| transformWithState | 4.0 | Cùng ý với `flatMapGroupsWithState` (3.x) nhưng: nhiều biến state có tên và kiểu (ValueState, ListState, MapState), nhiều timer, TTL, API Python. Ví dụ: cảnh báo cửa hàng im 30 phút, quên cửa hàng đóng sau 30 ngày | Kết quả và biến state đã chạy 4.0.0; timer, TTL theo release notes |
| State Data Source | 4.0 | `spark.read.format("statestore").option("path", ckpt).load()` đọc `{Bac}→44`; `stateVarName` cho biến của transformWithState; `format("state-metadata")` cho metadata | Đã chạy: 3.5.5 báo `DATA_SOURCE_NOT_FOUND` |
| Độ bền state store | 4.0 đến 4.2 | RocksDB (3.2), changelog checkpoint (3.5), virtual column families (4.0), tự sửa snapshot (4.1), row checksum (4.2) | Theo release notes |
| Đặt tên nguồn và đích | 4.2 | Sửa truy vấn không lệch checkpoint khi đổi thứ tự khai báo | Theo release notes |
| AQE cho streaming không state | 4.1 | | Theo release notes |
| transformWithState qua Connect | 4.1 | | Theo release notes |
| Real-time Mode | 4.1 stateless (Scala), 4.3 stateful | Xem mục dưới | Theo release notes; chưa chạy lab |

## Real-time Mode

- Một **batch dài**: plan và DAG dựng **một lần**, task chạy **liên tục** (với Kafka: consumer luôn mở), các stage chạy **đồng thời** với pipelined shuffle (4.3); checkpoint theo nhịp batch.
- Độ trễ cỡ 100 ms là số của nhà cung cấp (blog Databricks), không phải số đo của repo. Micro-batch đã đo: 0,84 đến 2,67 s (3.5.5) và 0,62 đến 2,47 s (4.0.0) ở trigger 2 s.
- **Phụ thuộc nguồn**: nguồn file không khác micro-batch (hỗ trợ file source của Real-time Mode chưa kiểm chứng). Chỉ Kafka có ý nghĩa đầy đủ.
- Micro-batch với Kafka: end offset chốt trong `offsets/N` trước khi chạy. Lần chạy đầu dùng `startingOffsets` (mặc định `latest`, chưa kiểm chứng); các lần sau đọc từ checkpoint.
- Continuous Processing (3.x) không hỗ trợ aggregate (đã chạy: `groupBy` báo lỗi).

## Quan hệ trong web

Trang `arch.html?p=overview` có hai kịch bản streaming: **Streaming với file** (số đo thật) và **Streaming với Kafka** (tắt Spark 4.x = micro-batch 3.x; bật = Real-time Mode, minh họa). Có bước 0: client gọi `start()`, truyền query và `startingOffsets`.
