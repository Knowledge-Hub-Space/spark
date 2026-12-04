# So sánh theo thành phần (3.x → 4.x)

Ký hiệu: "Có" = hỗ trợ · "Một phần" = một phần hoặc thử nghiệm · "Tắt" = có nhưng mặc định tắt · — = chưa có.

## Nền tảng & yêu cầu môi trường

| Hạng mục | 3.0 | 3.2 | 3.5 | 4.0 | 4.1 | 4.3 |
|---|---|---|---|---|---|---|
| Scala | 2.12 | 2.12/2.13 | 2.12 (2.13 tùy chọn) | **2.13 only** | 2.13.17 | 2.13 |
| Java | 8/11 | 8/11 | 8/11/17 | **17 mặc định** | 17+ (image 4.1.4 đóng gói JDK 21) | 17+ |
| Python min | 3.6+ | 3.6+ | 3.8+ (bỏ 3.7) | 3.9+ (bỏ 3.8) | **3.10** | **3.11** (bỏ 3.10) |
| Mesos | Có | Có | Có | **gỡ** | — | — |
| SparkR | Có | Có | Có | deprecated | deprecated | deprecated |

## SQL

| Tính năng | 3.0 | 3.2 | 3.4 | 3.5 | 4.0 | 4.1 | 4.3 |
|---|---|---|---|---|---|---|---|
| ANSI mode | Một phần (opt-in) | Có GA (vẫn tắt) | Có | Có | **bật mặc định** | Có | Có |
| Interval ANSI types | — | Có | Có | Có | Có | Có | Có |
| DEFAULT column / LCA / `GROUP BY ALL` | — | — | Có | Có | Có | Có | Có |
| Parameterized SQL | — | — | Có | Có positional | Có | + pre-parser markers | Có |
| `IDENTIFIER()` | — | — | — | Có | Có | Có | Có |
| VARIANT | — | — | — | — | Có (tắt) | **GA** | + variant_set/insert/delete |
| Collation | — | — | — | — | Có | schema-level | Có |
| SQL UDF / session vars | — | — | — | — | Có | Có | Có |
| Pipe syntax `\|>` | — | — | — | — | Có | Có | Có |
| SQL scripting | — | — | — | — | preview | **GA** | Có |
| Recursive CTE | — | — | — | — | — | Có | Có |
| `EXECUTE IMMEDIATE` | — | — | — | — | Có | Có | Có |
| ASOF JOIN / JSON_TABLE / UNNEST | — | — | — | — | — | — | Có (ASOF mặc định tắt) |
| XML source built-in | — | — | — | — | Có | Có | Có |

## Hiệu năng/Optimizer

| | 3.0 | 3.2 | 3.3 | 3.4 | 4.0 | 4.1 | 4.3 |
|---|---|---|---|---|---|---|---|
| AQE | Có opt-in | **mặc định** | Có | Có | Có | + streaming stateless | Có |
| DPP (Dynamic Partition Pruning) | Có | Có trong AQE | Có | Có | Có | Có | Có |
| Runtime bloom filter | — | — | Có | **mặc định** | Có | BloomFilter V2 mặc định | Có |
| Push-based shuffle | — | Có | Có | Có | Có | Có | Có |
| Shuffle checksum/retry | — | Có checksum | Có | Có | CRC32C | **full stage retry** | Có |
| Small-data (no-shuffle single task) | — | — | — | — | — | — | Tắt (opt-in) |

## Streaming

| | 3.0 | 3.2 | 3.4 | 3.5 | 4.0 | 4.1 | 4.3 |
|---|---|---|---|---|---|---|---|
| Streaming UI | Có | Có | Có | Có | Có | Có | Có |
| RocksDB state store | — | Có | Có | changelog ckpt | Có + virtual col families | Có auto snapshot repair | Có |
| Session window | — | Có | Có | Có | Có | Có | Có |
| Arbitrary state | `flatMapGroupsWithState` | Có | Python | + | **transformWithState** | + connect support | Có |
| State Data Source | — | — | — | — | Có | Có | Có |
| Real-time Mode (batch dài, task chạy liên tục, stage chạy đồng thời) | — | — | — | — | — | Có stateless (Scala) | Có **stateful** |

Ghi chú: flow streaming đầy đủ (trigger, offset, checkpoint, state) với số đo trên 3.5.5 và 4.0.0 ở mục N9 của [03-core-flow.md](../03-core-flow.md).

## Python

| | 3.0 | 3.2 | 3.4 | 3.5 | 4.0 | 4.1 | 4.3 |
|---|---|---|---|---|---|---|---|
| Pandas UDF type hints | Có | Có | Có | Có | Có | Có | Có |
| pandas API on Spark | — | Có | Có | Có | pandas 2 | ANSI support | + mới |
| Python UDTF | — | — | — | Có | Có | Arrow UDTF | Có |
| Python Data Source API | — | — | — | — | Có | filter pushdown | Có |
| Plotting API | — | — | — | — | Có | Có | Có |

## Connect & Pipelines

| | 3.4 | 3.5 | 4.0 | 4.1 | 4.3 |
|---|---|---|---|---|---|
| Python/Scala client | Có preview | Có GA Scala, Go | parity cao, `pyspark-client`, Swift | JDBC driver, CloneSession | REST endpoints, local reuse |
| Streaming/ML trên Connect | — | Có | ML on Connect | Có | Có |
| Declarative Pipelines (SDP) | — | — | — | Có | SCD2 Auto CDC |

## Chọn version nào để học/triển khai?

- **Học khái niệm**: bất kỳ; khung giống nhau.
- **Dự án mới**: 4.x (4.0 đã ổn định với 4.0.1; 4.3 là bản mới nhất, nhịp quý).
- **Hệ thống cũ**: 3.5.x còn security fix tới 11/2027; nên lên kế hoạch [migration](../06-migration-3x-to-4x.md).

## Bổ sung: cột 4.2 (bảng trên chỉ có 4.0 / 4.1 / 4.3)

Nguồn: release notes 4.2.0 (14/07/2026). Cột ghi chú: "Đã chạy" = đã kiểm chứng trên image `apache/spark` (3.5.5, 4.0.0, 4.1.4, 4.2.1 hoặc 4.3.0, ghi rõ ở từng dòng); "Theo release notes" = chưa chạy thực nghiệm.

| Tính năng | 4.0 | 4.1 | 4.2 | 4.3 | Ghi chú |
|---|---|---|---|---|---|
| `QUALIFY` | — | — | Có | Có | 4.1.4 báo `PARSE_SYNTAX_ERROR` |
| Geospatial (`GEOMETRY`/`GEOGRAPHY`, `ST_*`) | — | tắt (`GEOSPATIAL_DISABLED`) | Có, mặc định bật | Có | Đã chạy: 3.5.5 báo `UNRESOLVED_ROUTINE`, 4.1.4 báo `GEOSPATIAL_DISABLED`, 4.2.1 chạy |
| `JSON_TABLE` | — | — | — | Có | 4.2.1 báo lỗi parse |
| `ASOF JOIN` (opt-in) | — | — | — | Có | cú pháp `MATCH_CONDITION` |
| Change Data Capture (`CHANGES`) + Auto CDC SCD1 | — | — | Có | + SCD2 | Theo release notes |
| Arrow Python UDF mặc định | opt-in từ 3.5 (`useArrow=True`) | có (opt-in) | Có, mặc định | Có | Đã chạy: conf mặc định `false` ở 3.5.5 và 4.0.0, `true` ở 4.2.1; cần pandas và pyarrow |
| `NEAREST BY` join | — | — | Có | Có | Theo release notes |
| Recursive CTE | — | Có | Có | Có | Đã chạy ở 4.1.4 |
| SQL scripting không cần cờ | cần cờ | Có GA | Có | Có | Có |
| Web UI mới (dark mode, so sánh plan AQE) | — | — | Có | Có | Theo release notes |
| Java 25 | — | — | Có | Có | Theo release notes |

Tính năng 4.3 *Small-data single-task* có điều kiện áp dụng hẹp, xem [spark-4x.md](spark-4x.md).

Mỗi dòng trong các bảng trên được đặt vào flow SuperMart ở [03-core-flow.md](../03-core-flow.md): Phần 2 cho 3.x (V1 đến V9), Phần 3 cho 4.x (N1 đến N11). Bản đồ chi tiết ở đầu [spark-3x.md](spark-3x.md) và [spark-4x.md](spark-4x.md).
