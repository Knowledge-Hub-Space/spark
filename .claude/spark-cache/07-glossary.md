# Thuật ngữ

Cập nhật: 12/2026.

| Thuật ngữ | Nghĩa trong repo này |
|---|---|
| Core flow | Khung code, plan, DAG, task, shuffle không đổi theo version |
| Delta | Phần khác của một version so với khung |
| SuperMart | Ví dụ xuyên suốt: 12 hóa đơn, 4 cửa hàng, 2 khu vực |
| Logical, optimized, physical plan | Ba giai đoạn của cây truy vấn: giải tên và kiểu; Catalyst viết lại; chọn thuật toán |
| Catalyst | Bộ tối ưu truy vấn của Spark SQL |
| Tungsten | Bộ thực thi hiệu năng (codegen, bộ nhớ ngoài heap) |
| Exchange | Toán tử shuffle; ranh giới giữa hai stage |
| Stage, task | Stage là nhóm task cùng chạy không shuffle; task xử lý một partition |
| MapStatus, MapOutputTracker | Báo cáo của map task; sổ ở driver ghi shuffle file nằm đâu |
| Local read, remote fetch | Đọc đoạn shuffle ở cùng executor hay lấy qua mạng từ executor khác |
| AQE | Adaptive Query Execution: tối ưu lại giữa chừng theo số liệu thật |
| DPP | Dynamic Partition Pruning: cắt partition lúc chạy |
| Lineage | Công thức tính lại; cơ sở của chịu lỗi |
| Classic, Connect | Client cùng JVM với driver; client mỏng gửi plan qua gRPC |
| ANSI mode | Chế độ SQL chuẩn: cast sai ném lỗi thay vì NULL; bật mặc định từ 4.0 |
| VARIANT | Kiểu bán cấu trúc (JSON nhị phân) từ 4.0 |
| Collation | Quy tắc so sánh chuỗi (ví dụ không phân biệt hoa thường) |
| Trigger | Nhịp driver kiểm tra dữ liệu mới |
| Offset | Vị trí đã đọc của nguồn |
| State, state store | Sổ cộng dồn theo khóa giữa các đợt; nơi lưu (RocksDB hoặc HDFS-backed) |
| Checkpoint | Thư mục bền cho offset, commit, state |
| Watermark | Mốc thời gian sự kiện để bỏ state cũ |
| Micro-batch | Mô hình streaming cổ điển: mỗi trigger chạy một lô nhỏ |
| Real-time Mode (RTM) | 4.1, 4.3: batch dài, task chạy liên tục, stage đồng thời |
| transformWithState | API state v2 của 4.0 (nhiều biến state, timer, TTL) |
| State Data Source | Đọc state trong checkpoint như một bảng (4.0) |
| Declarative Pipelines (SDP) | Khai báo bảng và view, Spark suy ra thứ tự chạy (4.1) |
| Nhãn "đã chạy / theo release notes / minh họa" | Xem 05-measured-vs-unverified.md |
