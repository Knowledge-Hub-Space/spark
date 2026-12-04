# 04: Các thành phần chính (đào sâu theo khung)

Mỗi mục: **vai trò → điểm cắm trong core flow → thay đổi 3.x → 4.x**. Nhãn [A] đến [F] theo 1.1 của [core flow](../03-core-flow.md); Phần 2 (V1 đến V9) và Phần 3 (N1 đến N11) của core flow là nơi mỗi thay đổi được đặt vào ví dụ SuperMart.

## 1. SQL engine (Catalyst + Tungsten)
- Điểm cắm: [A] đến [C] của [core flow](../03-core-flow.md) (1.2 đến 1.4). Trải nghiệm 4.x: N3, N4, N6 ở Phần 3.
- 3.x: ANSI nền tảng (3.0), ANSI GA (3.2), bloom/runtime filter (3.3), DEFAULT column, lateral column alias, `GROUP BY ALL`, `OFFSET`, unpivot (3.4), `IDENTIFIER`, named args (3.5).
- 4.x: **ANSI mặc định** (4.0), VARIANT, collation, SQL UDF, session variables, pipe syntax `|>`, `EXECUTE IMMEDIATE` (4.0); SQL scripting GA, recursive CTE, 77 hàm mới (4.1); QUALIFY, `NEAREST BY`, metric views, Geospatial (4.2); ASOF JOIN, JSON_TABLE, ANSI UNNEST (4.3). Đã chạy trong core flow: N3, N4.

## 2. Adaptive Query Execution
- Điểm cắm: [F] (1.10 và N8 của core flow). 3.0 ra mắt (coalesce, local shuffle reader, skew join, đổi join strategy); 3.2 mặc định + DPP trong AQE; 3.4 dùng thống kê stage đã xong; 4.1 mở rộng AQE cho stateless streaming.

## 3. Shuffle & scheduler
- 3.0 GPU/accelerator-aware scheduling; 3.1 stage-level scheduling, host-local shuffle read; 3.2 push-based shuffle; 4.0 CRC32C checksum, `ShuffleCleanupMode`, ZSTD song song; 4.1 checksum-based stage retry, Netty native; 4.2 query-level shuffle retry; 4.3 pipelined shuffle cho RTM. Checksum shuffle có từ 3.2 (SPARK-35275). Giải thích và phân biệt "phát hiện block hỏng" với "nhận biết chạy lại cho kết quả khác": N7 của core flow.

## 4. Data source (DSv2) & connector
- 3.0 Catalog plugin API; 3.2 aggregate pushdown, FunctionCatalog; 3.3 row-level operation API, top-N pushdown JDBC; 3.4 MERGE `NOT MATCHED BY SOURCE`; 3.5 MERGE/UPDATE delta-based; 4.0 XML built-in, Python Data Source API, stored-procedure catalog API; 4.1 table constraints, join pushdown (Oracle/Postgres/MySQL/SQL Server), MERGE schema evolution.

## 5. Structured Streaming
- 3.1 history server, stream-stream join mới; 3.2 RocksDB state, session window; 3.3 `Trigger.AvailableNow`; 3.4 async progress tracking, Python arbitrary stateful; 3.5 watermark propagation, `dropDuplicatesWithinWatermark`; 4.0 `transformWithState` (+timer, TTL, ListState/MapState), State Data Source (đọc state như bảng); 4.1 Real-time Mode, Python streaming data source; 4.2 stream-stream join state V4, đặt tên source/sink, row checksum cho state; 4.3 RTM stateful (~100–150ms). Flow streaming đầy đủ (trigger, offset, checkpoint, state) với số đo thật: N9 của core flow.

## 6. PySpark
- 3.0 pandas UDF type hints; 3.1 Project Zen (type hints, docs, pip); 3.2 pandas API on Spark; 3.3 UDF profiler, `mapInArrow`; 3.4 Connect Python client, memory profiler; 3.5 UDTF, Arrow UDF, error classes; 4.0 plotting API, Python Data Source, unified profiling, pandas 2; 4.1 Arrow UDF/UDTF; min Python 3.10; 4.2 Python UDF dùng Arrow mặc định (đã đo ở N10b); 4.3 bỏ 3.10, Python UDF transpilation (thử nghiệm).

## 7. Spark Connect
Xem [02-architecture](../02-architecture.md#2-hai-chế-độ-client-classic-vs-connect) và N1 của core flow (đường từ client đến driver, có số đo plan 721 B).

## 8. MLlib
- 3.x: sample weights, FM, RobustScaler (3.0), UnivariateFeatureSelector (3.1), TorchDistributor (3.4), DeepSpeed + ML trên Connect (3.5). 4.0: ML on Connect, Target Encoding. Phần ML ít thay đổi ở 4.1/4.3; dự án thường dùng Spark để chuẩn bị dữ liệu và framework khác để huấn luyện.

## 9. Deployment & vận hành
- 3.1 K8s GA, decommission; 3.3 executor rolling, Volcano; 3.4 YuniKorn/Volcano GA; 4.0 K8s Operator, structured logging, Prometheus mặc định, flamegraph/profiling UI; 4.1 Unix domain sockets; 4.2 Web UI mới (so sánh plan AQE đầu và cuối); 4.3 UI mặc định bảo mật hơn (CSP). Yêu cầu nền tảng (Scala, Java, Python) và cách kiểm kê trước khi nâng cấp: N11 của core flow.
