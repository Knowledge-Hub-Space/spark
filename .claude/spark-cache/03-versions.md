# 3.x và 4.x

Cập nhật: 12/2026. Nguồn: `docs/03-core-flow.md` Phần 2 và 3, `docs/05-versions/` (spark-3x, spark-4x, comparison, releases), `docs/06-migration-3x-to-4x.md`.

## Mô hình

Khung (core flow) giữ nguyên; mỗi tính năng mới **cắm vào một bước**. Loại: **Mới** (3.x chưa có), **Cải thiện** (3.x có, 4.x tốt hơn), **Đổi mặc định**.

## 3.x giải quyết 9 vấn đề của khung (Phần 2)

| Mã | Vấn đề | Cách 3.x |
|---|---|---|
| V1 | Số partition sau shuffle là phỏng đoán | AQE coalesce (3.0, mặc định 3.2) |
| V2 | Chọn join bằng ước lượng lúc lập plan | Join hints, AQE đổi join theo số liệu thật (3.0) |
| V3 | Skew | AQE skew join (3.0, không áp dụng cho truy vấn SuperMart); `WindowGroupLimit` (3.5, thấy trong plan 3.5.5) |
| V4 | Đọc thừa ở scan | DPP (3.0), theo release notes; runtime bloom filter (3.3, mặc định 3.4), đã đo ở N6a |
| V5 | Chi phí fetch shuffle | host-local read (3.1), push-based shuffle (3.2); theo release notes |
| V6 | Executor chết giữa hai stage | Node decommissioning (3.1); lineage vẫn là cơ chế gốc |
| V7 | Dữ liệu bẩn thành NULL | ANSI opt-in (3.0, 3.2), `try_cast`; mặc định 3.5.5 trả NULL (đã chạy) |
| V8 | Cùng logic cho dữ liệu liên tục | Structured Streaming, RocksDB state; đã chạy 15/30/44 trên 3.5.5 |
| V9 | Code client chạy ở đâu | Spark Connect (3.4, 3.5), Parameterized SQL; theo release notes |

## 4.x thêm gì (Phần 3, N1 đến N11)

| Mục | Tính năng | Version | Loại | Kiểm chứng |
|---|---|---|---|---|
| N1 | Spark Connect, `pyspark-client` (plan 721 B), JDBC (4.1), REST (4.3) | 4.0, 4.1, 4.3 | Cải thiện | Đã chạy 4.1.4 (client, plan) |
| N2a | Python Data Source API | 4.0 | Mới | Đã chạy 4.0.0 |
| N2b | VARIANT (GA 4.1) | 4.0 | Mới | Đã chạy 4.0.0 |
| N3a | ANSI mặc định (cast lỗi báo lỗi thay vì NULL) | 4.0 | Đổi mặc định | Đã chạy 3.5.5 và 4.0.0 |
| N3b | Collation | 4.0 | Mới | Đã chạy 4.0.0 |
| N4 | Pipe syntax `\|>`, SQL UDF, scripting GA (4.1), recursive CTE (4.1), `QUALIFY` (4.2), ASOF JOIN và JSON_TABLE (4.3) | 4.0 đến 4.3 | Mới | Đã chạy; 4.1.4 báo lỗi cú pháp với QUALIFY |
| N5 | Declarative Pipelines | 4.1 | Mới | Đã chạy 4.1.4 |
| N6a | Runtime bloom filter, BloomFilter V2 | 3.3, 4.1 | Cải thiện | Lab: 200.000 xuống 20.000 dòng qua shuffle; V2 theo release notes |
| N6b | Small-data single-task (opt-in) | 4.3 | Mới | Đã chạy 4.3.0: plan SuperMart không đổi |
| N7 | CRC32C, full stage retry (4.1), query-level retry (4.2) | 4.0 đến 4.2 | Cải thiện | Theo release notes |
| N8 | Web UI mới, so sánh plan AQE | 4.2 | Cải thiện | Theo release notes |
| N9 | transformWithState, State Data Source, Real-time Mode, độ bền state store | 4.0 đến 4.3 | Xem 04-streaming | Xem 04-streaming |
| N10 | CDC và SCD2 (4.2, 4.3), Arrow Python UDF mặc định (4.2), Geospatial (4.2), metric view | 4.2, 4.3 | Mới, Cải thiện | Arrow UDF và Geospatial đã chạy; CDC theo release notes |
| N11 | Scala 2.13 only, JDK 17, bỏ Mesos | 4.0 | Đổi mặc định | Phiên bản trong image đã đo |

Nhận xét tổng quát: tính năng **Mới** thêm khả năng ở đầu vào (cú pháp, kiểu, nguồn) và đầu ra (streaming, hệ sinh thái), không thay các bước của khung; tính năng **Cải thiện** nằm đúng bước mà 3.x đã xử lý.

## Yêu cầu nền tảng

| | 3.5 | 4.0 | 4.1 | 4.3 |
|---|---|---|---|---|
| Scala | 2.12 (2.13 tùy chọn) | 2.13 | 2.13 | 2.13 |
| Java | 8/11/17 | 17 mặc định | 17+ | 17+ |
| Python tối thiểu | 3.8 | 3.9 | 3.10 | 3.11 |
| Mesos | có | gỡ | | |

## Lịch phát hành (theo news của Apache)

- 3.0.0 18/06/2020; 3.1.1 02/03/2021; 3.2.0 13/10/2021; 3.3.0 16/06/2022; 3.4.0 13/04/2023.
- 3.5.0 13/09/2023; 3.5.10 22/11/2026 (chỉ vá bảo mật, đến 11/2027).
- 4.0.0 23/05/2025; 4.1.0 16/12/2025; 4.2.0 14/07/2026; 4.3.0 30/10/2026 (từ 4.3 là nhịp quý).
- Bản vá mới nhất cùng ngày 27/10/2026: 4.0.5, 4.1.4, 4.2.1. 4.5 dự kiến 02/2027, là LTS của dòng 4.
- Chỉ 4.0.1 (06/09/2025) có danh sách sửa lỗi chi tiết; 4.0.0 nên dùng 4.0.x mới nhất vì nhiều lỗi collation và SQL UDF.

## Nâng cấp 3.5 lên 4.x (06-migration)

Rủi ro cao nhất: **ANSI mặc định** (cast sai, overflow, chia 0 ném lỗi; tạm `spark.sql.ansi.enabled=false`, lâu dài `try_cast`, `try_divide`), Scala 2.13, JDK 17, Jetty 11 và Jersey 3 (`jakarta.*`), ORC mặc định ZSTD, `array_insert` chỉ số âm. Chiến lược: lên 3.5.x mới nhất, chạy test với ANSI bật trên 3.5, dựng 4.x song song so `explain`, cân nhắc Spark Connect.
