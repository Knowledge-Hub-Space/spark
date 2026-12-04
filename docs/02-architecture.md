# 02: Kiến trúc tổng quan

## 1. Các vai trò

```
 ┌──────────── Client ────────────┐
 │ app / notebook / spark-submit  │
 └───────────────┬────────────────┘
                 │ (Classic: chạy chung JVM driver)
                 │ (Connect: gRPC + Arrow, tách process)
        ┌────────▼─────────┐        ┌───────────────────┐
        │      DRIVER      │◄──────►│  CLUSTER MANAGER  │
        │ SparkSession     │ xin    │ Standalone/YARN/  │
        │ Catalyst         │ tài    │ Kubernetes        │
        │ DAGScheduler     │ nguyên └─────────┬─────────┘
        │ TaskScheduler    │                  │ cấp container/pod
        └────────┬─────────┘                  │
                 │ giao task          ┌───────▼────────┐
                 └───────────────────►│   EXECUTORS    │ ×N
                                      │ Task threads   │
                                      │ BlockManager   │
                                      │ Shuffle files  │
                                      └────────────────┘
```

| Thành phần | Trách nhiệm |
|---|---|
| **Driver** | Giữ SparkSession, biên dịch query thành plan, chia stage/task, theo dõi tiến độ, thu kết quả |
| **Executor** | JVM chạy task, cache dữ liệu, ghi/đọc shuffle |
| **Cluster manager** | Cấp phát tài nguyên (không hiểu query). 4.0: gỡ Mesos, thêm **Spark Kubernetes Operator** (SPARK-45923) |
| **External shuffle service / push-based shuffle** | Giữ shuffle data tách khỏi vòng đời executor |

## 2. Hai chế độ client: Classic vs Connect

| | Spark Classic | Spark Connect |
|---|---|---|
| Client ↔ Driver | cùng JVM (PySpark dùng Py4J) | tách process, **gRPC + Arrow** gửi *unresolved logical plan* |
| Phụ thuộc client | cả distribution Spark | client mỏng (`pyspark-client` ~1.5 MB ở 4.0) |
| Ngôn ngữ | Scala/Java/Python/R | + Go, Swift, Rust, Java client đầy đủ API |
| Cô lập | app crash/OOM có thể kéo driver | session cô lập, nâng cấp server không phá client |
| Xuất hiện | luôn có | 3.4 (Python/Scala client), 3.5 (GA Scala/Go, streaming, ML), 4.0 (parity cao, `spark.api.mode`), 4.1 (JDBC driver), 4.3 (REST endpoints) |

Bật Connect trong 4.x: tarball Connect-by-default, hoặc `spark.api.mode=connect`. Đường đi từ client đến driver ở hai chế độ, kèm số đo: N1 của [core flow](03-core-flow.md).

Lưu ý về vai trò: **client** là chương trình gửi truy vấn (script, notebook). Cửa hàng ghi file hoặc đẩy message vào Kafka là **nguồn dữ liệu**, không phải client; driver tự đọc từ nguồn.

## 3. Bộ nhớ & thực thi (Tungsten)

- Unified memory: execution + storage dùng chung vùng, nhường nhau.
- Off-heap + UnsafeRow (nhị phân), whole-stage codegen, vectorized Parquet/ORC reader.
- Spill ra đĩa khi thiếu bộ nhớ (sort, aggregate, shuffle).

## 4. Chịu lỗi

- **Lineage**: mất partition → tính lại từ cha.
- **Shuffle**: mất shuffle file → chạy lại task map đã tạo file (FetchFailed). Checksum block shuffle (3.2) phát hiện block hỏng. 4.1 thêm *checksum-based full stage retry* (SPARK-51756) để tránh kết quả sai khi chạy lại cho đầu ra khác bản cũ (task không tất định). Giải thích, kịch bản và phân biệt: N7 của [core flow](03-core-flow.md).
- **Decommission** (3.1+): executor/node sắp bị thu hồi thì di chuyển block/shuffle trước.
- **Streaming**: checkpoint (`offsets/` ghi trước đợt, `commits/` ghi sau đợt, `state/`) + state store (RocksDB từ 3.2). Nội dung checkpoint thật và logic phục hồi: N9 của [core flow](03-core-flow.md).

## 5. Các deployment mode

| Mode | Driver chạy ở đâu |
|---|---|
| local[*] | cùng process, dùng để học (các lab trong repo dùng `local[2]`, và `local-cluster` cho thí nghiệm 2 executor) |
| client | máy submit |
| cluster | trong cụm (YARN AM / K8s pod) |
