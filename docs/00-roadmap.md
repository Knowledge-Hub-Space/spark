# 00: Roadmap & cách học

## Mô hình "khung + delta"

```
            ┌───────────────────────────────────────────────┐
  KHUNG     │ API (SQL/DataFrame/RDD) → Plan → DAG → Task   │  ← học 1 lần (doc 03)
  (ổn định) │ Driver ⇄ Executors ⇄ Cluster Manager          │
            └───────────────────────────────────────────────┘
                 ▲        ▲         ▲          ▲         ▲
  DELTA         AQE     Connect   VARIANT   Real-time  Declarative
  (theo version) 3.0      3.4+      4.0/4.1    4.1/4.3    Pipelines 4.1
```

Mỗi tính năng mới của Spark gần như luôn "cắm" vào **đúng một điểm** của khung:

| Điểm cắm trong khung | Ví dụ tính năng | Version |
|---|---|---|
| Client / API layer | Spark Connect, SQL scripting, pipe syntax, pandas API on Spark | 3.2, 3.4, 4.0 |
| Parser/Analyzer | ANSI mode, collation, VARIANT, parameter markers | 3.0 → 4.1 |
| Optimizer (Catalyst) | DPP (Dynamic Partition Pruning), runtime/bloom filter, limit pushdown | 3.0, 3.3 |
| Physical plan / AQE | AQE, skew join, local shuffle reader | 3.0, 3.2 (default) |
| Shuffle & scheduler | push-based shuffle, checksum retry, RTM pipelined shuffle | 3.2, 4.1, 4.3 |
| Data source (DSv2) | catalog plugin, MERGE/UPDATE, join pushdown, Python Data Source | 3.0 → 4.1 |
| Streaming engine | RocksDB state, session window, transformWithState, Real-time Mode | 3.2, 4.0, 4.1, 4.3 |
| Deploy | K8s GA, decommission, K8s Operator | 3.1, 4.0 |

## Cấu trúc repo và thứ tự đọc

| Tài liệu | Trả lời câu hỏi | Dùng khi |
|---|---|---|
| [01-overview](01-overview.md) | Spark là gì, làm việc với dữ liệu thế nào (ví dụ SuperMart quy mô lớn) | Bắt đầu |
| [02-architecture](02-architecture.md) | Driver, executor, cluster manager, Classic và Connect | Cần bản đồ vai trò |
| [03-core-flow](03-core-flow.md) | Một truy vấn chạy từ code đến task như thế nào, trên 12 dòng dữ liệu có thể lần theo | **Tài liệu trung tâm**, đọc kỹ |
| [04-components](04-components/README.md) | Từng thành phần (SQL, AQE, shuffle, streaming, PySpark...) qua các version | Tra cứu theo thành phần |
| [05-versions](05-versions/) | Từng version 3.0 đến 4.3 thêm gì; bảng so sánh; lịch phát hành | Tra cứu theo version |
| [06-migration](06-migration-3x-to-4x.md) | Checklist nâng cấp 3.5 lên 4.x | Lên kế hoạch nâng cấp |
| [labs/exercises/](../labs/exercises/README.md) | Tự viết được chưa? 7 bài, có code kiểm tra kết quả | Sau mỗi phần |
| [labs/](../labs/README.md) | Chạy lại các số liệu trong tài liệu bằng image Docker chính thức | Kiểm chứng |

**Cách đọc 03-core-flow:** Phần 1 (1.1 đến 1.11) là khung không phụ thuộc version. Phần 2 (V1 đến V9) cho thấy 3.x giải quyết những điểm yếu nào của khung. Phần 3 (N1 đến N11) cho thấy 4.x cải thiện hoặc thêm gì, đặt vào đúng bước của khung; N9 mở rộng khung sang streaming.

## Bảng đối chiếu nhãn giữa các tài liệu

Các tài liệu dùng nhãn khác nhau cho cùng một dòng chảy; bảng này nối chúng.

| Nhãn trong 03-core-flow | Bước ở 01-overview (mục 3) | Sơ đồ ở 01-overview (mục 4.2) | Nội dung |
|---|---|---|---|
| Client | A | ① | Code, SparkSession, Classic hoặc Connect |
| [A] Logical plan | A | ② | Parse, Analyze |
| [B] Optimized | A | ② | Catalyst viết lại cây |
| [C] Physical plan | A | ② | Chọn thuật toán (join, aggregate) |
| [D] DAG | B, C | ③ | Cắt stage tại Exchange |
| [E] Task trên executor | B, D | ④, ⑤ | Cấp executor, chạy task, shuffle |
| [F] AQE | E | ⑥ | Số liệu thật quay lại tối ưu |
| 1.9 Chịu lỗi | E | ⑧ | Lineage, FetchFailed |

## Cách dùng repo

Thích học bằng hình thì chạy `make web` và đọc cuốn sổ: cùng nội dung, có sơ đồ động và flow 3D. Đọc bằng file Markdown thì theo thứ tự:

1. Đọc 01 và 02 để nắm vai trò, sau đó đọc **Phần 1 của 03-core-flow** và chạy `labs/05_supermart_flow` để tự thấy plan, stage, file shuffle với đúng 12 dòng dữ liệu. Sau đó làm bài tập 1 đến 4 (`make exercise EX=1`).
2. Đọc Phần 2 rồi Phần 3 của 03-core-flow. Mỗi mục có "hình dung đời thực", so sánh 3.x với 4.x và nhãn độ tin cậy (đã chạy hoặc theo release notes). Sau đó làm bài tập 5 đến 7.
3. Với từng version, tra `05-versions/` (mỗi file có bản đồ sang mục tương ứng của core flow).
4. Chạy lab tương ứng bằng **cả Spark 3.5 và 4.x** để thấy khác biệt hành vi (ANSI, State Data Source, Arrow UDF...).
5. Dùng `comparison.md` như cheat-sheet ôn tập.

## Checklist tự đánh giá

- [ ] Giải thích được action vs transformation, narrow vs wide dependency
- [ ] Vẽ lại được: query → parsed → analyzed → optimized → physical → stages → tasks
- [ ] Biết AQE làm 3 việc gì và đọc được `AdaptiveSparkPlan` trong `explain`
- [ ] Phân biệt Spark Classic vs Spark Connect, biết vì sao Connect là hướng đi của 4.x
- [ ] Biết 5 thay đổi hành vi lớn khi lên 4.0 (ANSI, Scala 2.13, JDK 17, …)
- [ ] Giải thích được 4 thành phần chỉ có ở streaming: trigger, offset, state, checkpoint, và nói được driver phát hiện dữ liệu mới bằng cách nào (N9)
- [ ] Phân biệt "checksum phát hiện block hỏng" với "nhận biết chạy lại cho kết quả khác" (N7)
- [ ] Với một tính năng bất kỳ, nói được nó **Mới**, **Cải thiện** hay **Đổi mặc định** so với 3.x và cắm vào bước nào của flow
