# Spark 3.x: theo từng version

Cột cuối của mỗi bảng: **điểm cắm vào [core flow](../03-core-flow.md)**, dùng nhãn của 1.1: Client, [A] logical plan (Parse, Analyze), [B] Optimize, [C] Physical, [D] DAG, [E] task trên executor (scheduler), [F] AQE. Vấn đề tương ứng của từng tính năng nằm ở Phần 2 (V1 đến V9) của core flow. Nguồn: release notes chính thức (xem [REFERENCE.md](../../REFERENCE.md)).

## Bản đồ: tính năng 3.x nằm ở vấn đề nào của core flow

Phần 2 của [core flow](../03-core-flow.md) lấy flow của Phần 1 và chỉ ra 9 vấn đề (V1 đến V9) mà 3.x giải quyết. Mỗi tính năng dưới đây trả lời một trong số đó.

| Vấn đề trên flow | Tính năng 3.x | Version |
|---|---|---|
| V1 số partition sau shuffle là phỏng đoán | AQE coalesce | 3.0, mặc định 3.2 |
| V2 cách join chọn lúc lập plan | Join hints, AQE đổi join | 3.0 |
| V3 skew | AQE skew join, `WindowGroupLimit` | 3.0, 3.5 |
| V4 đọc thừa ở scan | DPP, runtime bloom filter | 3.0, 3.3 và 3.4 |
| V5 chi phí fetch shuffle | Host-local read, push-based shuffle | 3.1, 3.2 |
| V6 executor chết giữa hai stage | Node decommissioning, shuffle checksum | 3.1, 3.2 |
| V7 dữ liệu bẩn thành NULL | ANSI (opt-in), `try_cast` | 3.0, 3.2 |
| V8 dữ liệu đến liên tục | Structured Streaming, RocksDB state store | 3.x; flow đầy đủ ở N9 |
| V9 code của client chạy ở đâu | Spark Connect, Parameterized SQL | 3.4, 3.5 |

## 3.0 (vote 06/2020): "AQE + DPP (Dynamic Partition Pruning)"
>3.400 ticket, ~2× nhanh hơn 2.4 trên TPC-DS 30TB.

| Tính năng | JIRA | Bước |
|---|---|---|
| Adaptive Query Execution | SPARK-31412 | [F] AQE |
| Dynamic Partition Pruning | SPARK-11150 | [B] Optimize |
| Accelerator-aware scheduler (GPU) | SPARK-24615 | [E] Scheduler |
| Pandas UDF redesign + type hints, `mapInPandas`, cogroup | SPARK-28264 | Client |
| Structured Streaming UI | SPARK-29543 | vận hành |
| Catalog plugin API / DSv2 refactor | SPARK-31121 | data source |
| ANSI: store assignment, `spark.sql.ansi.enabled`, reserved keywords | SPARK-28989 | [A] Analyze |
| Proleptic Gregorian calendar | SPARK-26651 | [A] Analyze |
| Join hints, DELETE/UPDATE/MERGE trong Catalyst | SPARK-27225 | [B] Optimize |
| Java 11, Hadoop 3, Scala 2.12 GA (bỏ 2.11), Hive 2.3 | — | nền tảng |
| K8s: pod template, dynamic allocation không cần ESS | SPARK-24434 | deploy |
| Observable metrics API, `EXPLAIN FORMATTED` | SPARK-29345 | quan sát |

## 3.1: "Project Zen & K8s GA"
| Tính năng | JIRA | Bước |
|---|---|---|
| PySpark type hints, docs mới, cài qua PyPI | SPARK-32681 | Client |
| Kubernetes GA | SPARK-33005 | deploy |
| Node decommissioning (K8s/Standalone) | SPARK-20624 | fault tolerance |
| Stage-level resource scheduling | SPARK-27495 | [E] Scheduler |
| Shuffled hash join cải tiến, host-local shuffle read | SPARK-32461, SPARK-32077 | [C] Physical / shuffle |
| ANSI: char/varchar, lỗi runtime thay NULL | SPARK-33480, SPARK-33275 | [A] Analyze |
| Streaming: `readStream.table`, `toTable`, stream-stream semi/full outer join, History Server | SPARK-32885 | streaming |

## 3.2: "Mặc định hóa"
| Tính năng | JIRA | Bước |
|---|---|---|
| **AQE bật mặc định** | SPARK-33679 | [F] AQE |
| **Pandas API on Spark** (Koalas) | SPARK-34849 | Client |
| Push-based shuffle | SPARK-30602 | shuffle |
| RocksDB state store | SPARK-34198 | streaming |
| Session window | SPARK-10816 | streaming |
| ANSI mode GA, ANSI interval types | SPARK-35030, SPARK-27790 | [A] Analyze |
| Giảm độ trễ compile query | SPARK-35042 | [A]–[C] |
| Scala 2.13 hỗ trợ | SPARK-34218 | nền tảng |
| DSv2: aggregate pushdown, FunctionCatalog | SPARK-34952 | data source |
| `try_cast`, `try_add`, `try_divide`, `current_user` | SPARK-34881 | [A] Analyze |

## 3.3: "Lọc lúc chạy, thông báo lỗi tốt hơn"
| Tính năng | JIRA | Bước |
|---|---|---|
| Row-level runtime (bloom) filter | SPARK-32268 | [B] Optimize |
| Cải thiện thông báo lỗi (error classes) | SPARK-38781 | [A] Analyze |
| Hidden file metadata (`_metadata`) | SPARK-37273 | data source |
| `Trigger.AvailableNow` | SPARK-36533 | streaming |
| Complex types trong Parquet vectorized reader | SPARK-34863 | scan |
| Python/Pandas UDF profiler | SPARK-37443 | PySpark |
| Executor rolling, scheduler tùy biến, Volcano (K8s) | SPARK-37810 | deploy |
| log4j 1 → 2; build/run Java 17 | SPARK-37814, SPARK-33772 | nền tảng |
| Time travel `AS OF`, Storage Partitioned Join | SPARK-37219, SPARK-37375 | [B] Optimize |

## 3.4: "Spark Connect xuất hiện"
| Tính năng | JIRA | Bước |
|---|---|---|
| **Python client cho Spark Connect** + Scala client cơ bản | SPARK-39375 | Client |
| DEFAULT column values | SPARK-38334 | [A] Analyze |
| TIMESTAMP WITHOUT TIME ZONE | SPARK-35662 | [A] Analyze |
| Lateral column alias | SPARK-27561 | [A] Analyze |
| Bloom filter join mặc định | SPARK-38841 | [B] Optimize |
| Parameterized SQL | SPARK-41271 | [A] Parse |
| `GROUP BY ALL`, `ORDER BY ALL`, `OFFSET`, unpivot | SPARK-41635 | [A] Parse |
| Async progress tracking | SPARK-39591 | streaming |
| Python arbitrary stateful processing | SPARK-40434 | streaming |
| Protobuf `from_protobuf`/`to_protobuf` | SPARK-40654 | data source |
| PyTorch Distributor, memory profiler | SPARK-41589, SPARK-40281 | ML/PySpark |
| `Trigger.Once` deprecated, DStream deprecated | SPARK-39805 | streaming |

## 3.5: "Connect GA + LTS"
| Tính năng | JIRA | Bước |
|---|---|---|
| Scala client GA, Go client | SPARK-42554, SPARK-43351 | Client |
| Streaming + pandas API + ML (PyTorch) trên Connect | SPARK-42938, SPARK-42497 | Client |
| Python UDTF; Arrow Python UDF | SPARK-43797, SPARK-40307 | PySpark |
| `IDENTIFIER()`, named arguments, SQL functions trong Scala/Python | SPARK-43205, SPARK-43922 | [A] Parse |
| HyperLogLog sketches (DataSketches), bitmap functions | SPARK-16484 | functions |
| DeepSpeed distributor | SPARK-44264 | ML |
| RocksDB changelog checkpointing | SPARK-43421 | streaming |
| Watermark propagation, `dropDuplicatesWithinWatermark` | SPARK-42376, SPARK-42931 | streaming |
| Window group-limit (top-k) | SPARK-37099 | [B] Optimize |
| PySpark error classes, `assertDataFrameEqual` | SPARK-42986 | PySpark |

**Vòng đời 3.5**: LTS mở rộng, chỉ security fix, kết thúc **11/2027**; bản mới nhất ghi nhận 3.5.10 (22/11/2026). Mốc "Java 8/11 và Scala 2.12 bị bỏ ở major tiếp theo" đã được công bố ngay từ 3.5.
