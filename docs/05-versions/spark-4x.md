# Spark 4.x: theo từng version

Điểm cắm xem [core flow](../03-core-flow.md). Nguồn: release notes chính thức + blog. Ngày phát hành, bản vá và chính sách hỗ trợ: [releases.md](releases.md).

## Bản đồ: tính năng 4.x nằm ở mục nào của core flow

Bảng dưới trỏ mỗi nhóm tính năng sang mục trong Phần 3 của [core flow](../03-core-flow.md), nơi tính năng đó được đặt vào flow SuperMart (kèm ví dụ đời thực, so sánh 3.x và thực nghiệm nếu có).

| Mục | Nội dung | Bước trên flow |
|---|---|---|
| N1 | Spark Connect, `pyspark-client`, JDBC (4.1), REST (4.3) | Client đến driver |
| N2 | Python Data Source, VARIANT | Đọc nguồn ở Stage 1 |
| N3 | ANSI mặc định, collation | Analyze |
| N4 | Pipe syntax, QUALIFY, SQL UDF, scripting, recursive CTE, ASOF JOIN, JSON_TABLE | Parse |
| N5 | Declarative Pipelines | Điều phối nhiều job |
| N6 | BloomFilter V2, single-task | Optimize, Stage 1 |
| N7 | Shuffle checksum, full stage retry, query-level retry | Shuffle, chịu lỗi |
| N8 | UI so sánh plan AQE | Quan sát AQE |
| N9 | transformWithState, State Data Source, Real-time Mode, state store | Streaming (cùng flow, thêm trigger, offset, state, checkpoint) |
| N10 | CDC, Arrow Python UDF, Geospatial, metric view | Đọc, tính, trả kết quả |
| N11 | Scala 2.13, JDK 17, Python tối thiểu, bỏ Mesos | Nền tảng

## 4.0 (công bố 23/05/2025): "Nền móng mới"
>5.100+ ticket, 390+ contributor.

| Nhóm | Tính năng | JIRA |
|---|---|---|
| Nền tảng | Bỏ Scala 2.12 (2.13 mặc định) · bỏ JDK 8/11 (JDK 17) · bỏ Mesos · bỏ Python 3.8 · Hive < 2.0 bỏ | SPARK-45314/45315/44442 |
| Nền tảng | **Spark Kubernetes Operator** | SPARK-45923 |
| SQL | **ANSI mode mặc định** | SPARK-44444 |
| SQL | **VARIANT** (bán cấu trúc) | SPARK-45827 |
| SQL | **String collation** | SPARK-46830 |
| SQL | **SQL UDF**, session variables, `EXECUTE IMMEDIATE` | SPARK-46057, SPARK-42849, SPARK-46246 |
| SQL | **Pipe syntax** `\|>` | SPARK-49555 |
| SQL | XML data source built-in | SPARK-44265 |
| Connect | `pyspark-client` (~1.5MB), tarball Connect mặc định, `spark.api.mode`, Swift client, ML on Connect, Java client đầy đủ | SPARK-50605 |
| PySpark | Plotting API, **Python Data Source API**, UDTF, unified UDF profiling, pandas 2 | SPARK-49530, SPARK-44076 |
| Streaming | **transformWithState** (state API v2: multi state var, timers, TTL) | SPARK-46815 |
| Streaming | **State Data Source** (đọc state như bảng; đã chạy: 3.5.5 báo `DATA_SOURCE_NOT_FOUND`, 4.0.0 đọc được) | SPARK-45511 |
| Core/Ops | Structured logging, CRC32C shuffle checksum, ShuffleCleanupMode, Prometheus + event log rolling mặc định, flamegraph | SPARK-47240, SPARK-49459 |
| Defaults | ORC nén ZSTD, shuffle service DB = RocksDB | SPARK-46648, SPARK-45351 |

> Giải thích chậm về state, `transformWithState`, State Data Source và độ bền state store: [03-core-flow.md](../03-core-flow.md), mục N9.4 đến N9.7.

## 4.1 (16/12/2025): "Declarative + Real-time"
>1.800+ ticket, 230+ contributor. Đã chạy thật trên 4.1.4: SQL scripting (không cần cờ), recursive CTE.

| Tính năng | JIRA | Ý nghĩa |
|---|---|---|
| **Declarative Pipelines (SDP)** | SPARK-51727 | Khai báo dataset + query; Spark dựng đồ thị phụ thuộc, song song, checkpoint, retry |
| **Real-time Mode** (stateless, Scala) | SPARK-53736 | Không phải micro-batch 100 ms: batch dài, task chạy liên tục, các stage chạy đồng thời; chi tiết ở N9.9 |
| SQL Scripting GA | SPARK-54499 | biến cục bộ, control flow, handler |
| VARIANT GA (+shredding, CSV/XML) | SPARK-54454 | |
| JDBC driver cho Spark Connect | SPARK-53484 | Tableau kết nối Connect qua JDBC |
| Python Arrow UDF / UDTF | SPARK-52214, SPARK-52979 | |
| Checksum-based full stage retry | SPARK-51756 | an toàn khi tính không tất định |
| Stored Procedures API cho Catalog | SPARK-44167 | |
| Recursive CTE, `approx_top_k`, KLL/Theta sketch (77 hàm mới) | SPARK-24497 | |
| DSv2: table constraints, join pushdown, MERGE schema evolution | SPARK-51207, SPARK-52187, SPARK-54274 | |
| Connect: CloneSession, idempotent ExecutePlan, transformWithState | SPARK-53455, SPARK-52397 | |
| Perf: BloomFilter V2, Netty native, Unix domain socket | SPARK-47547, SPARK-54032, SPARK-51688 | |
| Python tối thiểu 3.10, Python 3.14, Scala 2.13.17 | SPARK-52561 | |

## 4.2 (14/07/2026): "Geospatial, CDC, Arrow mặc định"
>Bản thứ 3 của dòng 4.x; 1.700+ ticket, 250+ contributor. Release notes: [spark-release-4-2-0.html](https://spark.apache.org/releases/spark-release-4-2-0.html) (URL dùng dấu gạch ngang; dạng `4.2.0` có dấu chấm trả 404). Phần cuối trang (bảng dependency) được đọc qua bản tóm tắt, không nguyên văn.

| Nhóm | Tính năng | JIRA | Đã kiểm chứng bằng chạy |
|---|---|---|---|
| Headline | **Geospatial**: kiểu `GEOMETRY`/`GEOGRAPHY`, hàm `ST_*`, WKB/WKT, I/O Parquet, SRID registry; **bật mặc định** | SPARK-51658, SPARK-56771 | Đã chạy: 4.2.1 chạy `st_geomfromwkb`, `st_srid`, `st_asbinary`; 4.1.4 báo `GEOSPATIAL_DISABLED` |
| Headline | **Change Data Capture**: mệnh đề SQL `CHANGES`, API DataFrame/PySpark/Connect, batch + streaming; Auto CDC (SCD Type 1) trong Declarative Pipelines | SPARK-55668, SPARK-56249 | Theo release notes |
| Headline | **Arrow-optimized Python UDF** và Arrow IPC của PySpark **bật mặc định** | SPARK-54555 | Đã chạy: `spark.sql.execution.pythonUDF.arrow.enabled` là `true` ở 4.2.1 (`false` ở 3.5.5 và 4.0.0), plan ra `ArrowEvalPython`; cần có pandas và pyarrow, thiếu thì quay về `BatchEvalPython` |
| Headline | **`NEAREST BY`** top-K ranking join (SPIP) | SPARK-56395 | Theo release notes |
| Headline | **DSv2 transaction management** | SPARK-55855 | Theo release notes |
| Headline | **SQL path-based name resolution** (`SET PATH`, `CURRENT_PATH()`) | SPARK-54806 | Theo release notes |
| Headline | **Metric views** (`CREATE VIEW ... WITH METRICS`) | SPARK-54119 | Theo release notes |
| Headline | **Web UI mới** (dark mode, trực quan hóa plan SQL, so sánh plan đầu/cuối AQE) | SPARK-55760, SPARK-55877 | Theo release notes |
| Headline | Build/chạy trên **Java 25** | SPARK-51167 | Theo release notes |
| SQL | **`QUALIFY`** (lọc theo window function, không cần subquery) | SPARK-31561 | Đã chạy: 4.2.1 và 4.3.0 chạy; 4.1.4 báo `PARSE_SYNTAX_ERROR` |
| SQL | Hàm aggregate và `GROUP BY` ngay trong `\|> SELECT`; `\|` làm alias của `\|>` | SPARK-54292, SPARK-51518 | Theo release notes. Khác với `\|> AGGREGATE ... GROUP BY`, vốn có từ 4.0 (đã chạy trên 4.0.0 và 4.3.0) |
| SQL | `TABLESAMPLE SYSTEM` (+DSv2 pushdown); `INSERT ... WITH SCHEMA EVOLUTION`, `REPLACE ON/USING`; `TIMESTAMP WITH LOCAL TIME ZONE`; SQL scripting cursors; default collation cho SQL UDF; hàm `time_bucket` | SPARK-55978, SPARK-54971, SPARK-56001, SPARK-55995, SPARK-54759, SPARK-55528, SPARK-56594 | Theo release notes |
| Streaming | Stream-stream join state V4; đặt tên source/sink (`DataStreamReader.name()`) để thêm/đổi thứ tự source không phá checkpoint; state store: snapshot repair tự động, row checksum; Real-time Mode trigger trong PySpark | SPARK-55628, SPARK-54909, SPARK-54121, SPARK-54106, SPARK-54660 | Theo release notes |
| Connect | `GetStatus`, tab Connect trong History Server, RDD API compat (`zipWithIndex`...), `head/take/tail` không full scan | SPARK-55606, SPARK-57601, SPARK-55227, SPARK-55887 | Theo release notes |
| Stability | **Query-level shuffle retry**, shuffle checksum rollback, snapshot upload khi lag mặc định bật, virtual thread cho REST server mặc định | SPARK-55064, SPARK-54556, SPARK-55999, SPARK-56298 | Theo release notes |
| Perf | Subplan merging, join pushdown qua union, pre-aggregation cho nhiều `COUNT(DISTINCT)`, whole-stage codegen cho Union, ORC serializer nhanh ~2× cho map/array/struct | SPARK-40193, SPARK-56034, SPARK-56315, SPARK-56482, SPARK-54754 | Theo release notes |
| Deploy | K8s Deployment API, heterogeneous executors, NetworkPolicy cho executor, resource manager API lên Stable | SPARK-54173, SPARK-55555, SPARK-55653, SPARK-56600 | Theo release notes |
| Security | So sánh secret hằng thời gian, file tạm chỉ owner đọc, redact JDBC URL/job description | SPARK-57066, SPARK-57920, SPARK-57580, SPARK-57262 | Theo release notes |
| Dependency | Jakarta Servlet 6, Jersey 3.1, Hadoop 3.5.0, Parquet 1.17, ORC 2.3, Netty 4.2.13, Scala 2.13.18; bỏ R 3.x (SPARK-57767) | — | tóm tắt |

**Đổi hành vi cần để ý ở 4.2** (theo các mục trong release notes): Arrow UDF mặc định; geospatial mặc định bật; `collect_set` gộp NaN/-0.0 (SPARK-57298); tùy chọn per-write ưu tiên hơn session config (SPARK-56414); `INSERT OVERWRITE` thay thế dynamic partition (SPARK-56588); đơn vị KiB/MiB/GiB cho config byte (SPARK-55051).

## 4.3 (30/10/2026): "Nhịp theo quý"
>1.100+ ticket, 210+ contributor. 4.3.0 là bản đầu của nhịp phát hành theo quý; 4.5.0 dự kiến là LTS của dòng 4.x (theo versioning policy).

| Tính năng | JIRA | Ý nghĩa |
|---|---|---|
| **RTM stateful** (aggregation, dropDuplicates, transformWithState) | SPARK-58635 | ~100ms (Apache) / P99 < 150ms (Databricks benchmark); vẫn là Structured Streaming, đổi cách thực thi (N9.9) |
| Pipelined shuffle + group scheduling | SPARK-58185, SPARK-58263 | cơ chế đứng sau RTM |
| **SCD Type 2 Auto CDC** trong Declarative Pipelines | SPARK-58321 | |
| **Small data** (shuffle-free single-task, Arrow cache); opt-in | SPARK-57851 | Conf `spark.sql.optimizer.singleTaskExecution.enabled`: chỉ áp cho "fragment đọc scan nhỏ 1 partition", bỏ shuffle trước sort/aggregate. Khi thử trên SuperMart (1 file) **plan không đổi** (vẫn 3 Exchange) → điều kiện áp dụng hẹp hơn mô tả tóm tắt |
| Connect **REST endpoints**, `SPARK_LOCAL_CONNECT_REUSE` | SPARK-57941 | |
| `JSON_TABLE`, VARIANT mutate functions | SPARK-58366, SPARK-57804 | Đã chạy: `JSON_TABLE(... COLUMNS (a INT PATH '$.a'))` chạy trên 4.3.0; 4.1.4/4.2.1 báo `PARSE_SYNTAX_ERROR` |
| **ASOF JOIN** (mặc định tắt, bật `spark.sql.join.asofJoin.enabled`) | SPARK-58092 | Đã chạy: chạy trên 4.3.0 với cú pháp `ASOF JOIN ... MATCH_CONDITION (...) ON ...`; 4.1.4/4.2.1 không parse được |
| ANSI UNNEST, time travel `@`, `COMMENT ON COLUMN` | SPARK-58419 | |
| Nanosecond timestamp (preview) | SPARK-56876 | |
| Python UDF transpilation (thử nghiệm) | SPARK-55206 | |
| Đọc file nén zip/7z (opt-in) | SPARK-57705 | |
| Bảo mật UI: CSP mặc định, restricted SQL mode (opt-in) | SPARK-58054, SPARK-59319 | |
| Bỏ Python 3.10, NumPy ≥ 1.23.2; `mapInPandas` phải trả iterator chặt | SPARK-56889, SPARK-58601 | breaking |

**Lưu ý**: Databricks blog nói P99 < 150ms (136–141ms qua 3 benchmark), Apache nói "~100ms"; số liệu phụ thuộc workload; coi là vendor-reported.
