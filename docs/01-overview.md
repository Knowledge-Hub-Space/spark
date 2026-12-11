# 01: Tổng quan Spark

Tài liệu này đi theo 4 câu hỏi, mỗi câu dựng trên câu trước:

1. Spark là gì và đứng ở đâu trong bức tranh dữ liệu?
2. Spark làm việc với dữ liệu như thế nào? (bằng một ví dụ đời thường)
3. Kiến trúc kỹ thuật nào hiện thực hóa cách làm đó?
4. Một luồng dữ liệu đi hết các thành phần của Spark trông ra sao?

---

## 1. Spark là gì, và đứng ở đâu trong bức tranh dữ liệu

### 1.1 Định nghĩa ngắn

**Apache Spark là một engine tính toán phân tán.** Người dùng gửi cho nó một yêu cầu xử lý dữ liệu (SQL, DataFrame, code Python/Scala), nó chia việc ra nhiều máy, chạy song song, rồi gom kết quả lại.

Hai điều Spark **không** phải:
- Không phải nơi lưu trữ dữ liệu. Nó không có "database của riêng nó"; nó đọc và ghi vào storage khác.
- Không phải hệ thống thu thập dữ liệu hay hệ thống phục vụ truy vấn người dùng cuối (OLTP, API thời gian thực từng request).

Điều Spark là: **"bộ não tính toán" cắm vào giữa storage và nơi tiêu thụ.**

### 1.2 Vị trí trong bức tranh Source → Ingestion → Storage → Transformation → Serving

```
 SOURCE            INGESTION           STORAGE              TRANSFORMATION        SERVING
 ───────           ─────────           ───────              ──────────────        ───────
 App DB (MySQL)    Kafka / CDC         Data lake            ┌───────────────┐     Tableau,
 Log, clickstream  Debezium            (S3/HDFS/ADLS)       │               │     Superset (báo cáo)
 API, file CSV     Flume, NiFi         + table format       │   S P A R K   │     Data warehouse
 IoT, sensor       Airbyte/Fivetran    (Delta/Iceberg/      │               │     Feature store
                                       Hudi/Parquet)        └───────────────┘     API / dashboard
                                                                  ▲   │            ML model
                         ┌────────────────────────────────────────┘   │
                         │ đọc                                  ghi    ▼
                         └─────────── Storage ◄────────────────────────┘
```

Sơ đồ vẽ đường thường gặp nhất, qua storage. Spark không bắt buộc phải đi đường đó: nó đọc thẳng được từ **source** (database qua JDBC, file log, CSV) và từ **Kafka** ở khâu ingestion.

| Giai đoạn | Công cụ điển hình | Vai trò của Spark |
|---|---|---|
| **Source** | DB nghiệp vụ, log, API, file | **Đọc thẳng được.** Spark có sẵn connector JDBC để đọc bảng từ database nghiệp vụ, và đọc được file log, CSV, JSON; kết quả cũng ghi ngược lại database được. Phù hợp khi nạp theo lô. Lưu ý (*kiến thức nền, chưa đo trong repo*): mặc định một bảng JDBC được đọc bằng **một** kết nối, tức một task; muốn song song phải khai `partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`, và mỗi kết nối là thêm tải lên database đang phục vụ khách. |
| **Ingestion** | Kafka, CDC, Airbyte | **Có thể tham gia.** Structured Streaming đọc Kafka và đẩy vào lake (ingestion tầng "đáy"); Spark batch cũng hay dùng để nạp file/JDBC với khối lượng lớn. Không thay thế message broker. |
| **Storage** | S3/HDFS + Parquet/Delta/Iceberg | **Không phải storage.** Spark đọc/ghi các định dạng này, tận dụng pushdown và partition pruning. |
| **Transformation** | Spark, dbt, Flink | **Vai trò chính.** Làm sạch, join, tổng hợp, tính feature, chạy mô hình ở quy mô lớn; batch và streaming. |
| **Serving** | Tableau, warehouse, API, ML | **Tham gia một phần.** Spark ghi kết quả ra bảng/warehouse/Kafka; Tableau (công cụ vẽ biểu đồ và báo cáo) có thể truy vấn trực tiếp qua Thrift/JDBC (4.1 thêm JDBC driver cho Spark Connect). Không dành cho truy vấn point-lookup độ trễ mili-giây cho từng người dùng. |

> **Nhớ một câu:** Spark mạnh nhất ở **Transformation**, hỗ trợ **Ingestion** và **Serving** ở hai đầu, và là "khách" của **Storage**.

### 1.3 Spark mạnh ở đâu / không phù hợp ở đâu

- Phù hợp: dữ liệu quá lớn cho một máy, join/aggregate nặng, ETL/ELT, xử lý luồng liên tục, feature engineering cho ML, một nơi dùng chung SQL + Python + streaming + ML.
- Không phù hợp: dữ liệu vừa trong một máy (DuckDB/Polars gọn hơn), giao dịch OLTP, truy vấn đơn lẻ cần phản hồi tức thì. Real-time Mode (4.1, stateful ở 4.3) hạ độ trễ streaming xuống cỡ ~100 ms nhưng vẫn không phải kiểu "microsecond".

---

## 2. Spark làm việc với dữ liệu như thế nào: hiểu qua một ví dụ đời thường

### 2.1 Bài toán: chuỗi siêu thị "SuperMart"

SuperMart có **1.000 cửa hàng**. Mỗi ngày cuối ngày, mỗi cửa hàng gửi về kho trung tâm các hóa đơn của mình. Sau một năm có **3 tỷ hóa đơn**, cất trong **hàng chục nghìn thùng giấy** ở nhiều kho. Mỗi hóa đơn ghi: *mã cửa hàng, sản phẩm, số lượng, giá, thời gian.*

Giám đốc hỏi: **"Doanh thu từng khu vực trong quý này, và 10 sản phẩm bán chạy nhất mỗi khu vực?"**

Biết thêm: danh mục *cửa hàng → khu vực* chỉ có 1.000 dòng, in trên một tờ A4.

### 2.2 Cách làm "một người" và vì sao nó thất bại

Một kế toán ngồi xử lý tuần tự: lật từng hóa đơn, tra khu vực, cộng vào sổ. 3 tỷ hóa đơn x vài giây = hàng chục năm. Dù kế toán có giỏi hơn, làm nhanh hơn (máy mạnh hơn), vẫn không đủ: một người không thể đọc hết, một bàn không chứa hết.

**Vấn đề thật sự:** dữ liệu *quá lớn để một bộ não đọc* và *quá lớn để một chỗ chứa*. Cần chia việc.

### 2.3 Cách Spark giải quyết: văn phòng kế toán có tổ chức

```
        ┌─────────────────────────────────────────────────────────┐
        │  Kế toán trưởng (Giám đốc điều hành việc tính)          │
        │  - nhận câu hỏi, lên kế hoạch, giao việc, tổng hợp      │
        └───────────────┬─────────────────────────────────────────┘
                        │ phát từng xấp thùng hóa đơn
     ┌──────────┬───────┴────┬───────────┐
     ▼          ▼            ▼           ▼
  Nhân viên 1  NV 2        NV 3   ...  NV N        (mỗi người vài bàn, vài thùng)
```

Các bước thực tế mà văn phòng đó làm:

**Bước A: Kế toán trưởng lập kế hoạch trước khi ai đụng vào giấy.**
Ông ấy không bắt đầu làm ngay. Ông viết ra kế hoạch và **tối ưu nó trên giấy**: "Chỉ cần hóa đơn quý này, vậy bỏ qua thùng của các quý khác. Chỉ cần 3 cột (cửa hàng, sản phẩm, tiền), đừng chép cả hóa đơn. Danh mục khu vực chỉ một tờ A4, phát cho mỗi nhân viên một bản thay vì xếp hóa đơn theo khu vực."
→ Đây là ý tưởng **lazy evaluation + tối ưu kế hoạch**: Spark thấy toàn bộ yêu cầu rồi mới làm.

**Bước B: Chia thùng, mỗi nhân viên xử lý phần của mình độc lập.**
Kế toán trưởng viết mỗi thùng (**partition**) một phiếu việc (**task**); mỗi nhân viên cầm được vài phiếu cùng lúc. Trên phiếu ghi đủ việc phải làm nên ai cầm cũng ra cùng kết quả. Nhân viên tự tra khu vực bằng tờ A4 của mình và cộng tạm: "khu vực Bắc – Sữa: 5.200 hộp". Không ai phải hỏi ai ở bước này, nên 1.000 người làm cùng lúc.
→ Đây là **xử lý song song theo partition**, bước cộng tạm cục bộ gọi là *partial aggregation*.

**Bước C: Gom theo khu vực: bước tốn công nhất.**
Muốn biết tổng khu vực Bắc, mọi con số "Bắc" nằm rải ở 1.000 nhân viên phải về cùng một chỗ. Mỗi nhân viên chia kết quả tạm của mình vào các hộp dán nhãn theo khu vực (Bắc, Trung, Nam...), rồi nhân viên phụ trách từng khu vực đến từng bàn lấy hộp của mình.
→ Đây là **shuffle**: phân phối lại dữ liệu theo khóa. Nó luôn là bước đắt nhất vì đi qua mạng và đĩa.

**Bước D: Cộng lần cuối và xếp hạng.**
Nhân viên phụ trách khu vực Bắc cộng tất cả con số tạm, xếp hạng 10 sản phẩm đầu và đưa kết quả cho kế toán trưởng.

**Bước E: Chuyện bất ngờ và cách xử lý.**
- *Một nhân viên ốm giữa chừng:* kế toán trưởng có sổ ghi "ai làm xấp nào, từ thùng nào", giao lại cho người khác làm lại **chỉ phần của người đó**. Đây là **lineage**: Spark không lưu mọi kết quả trung gian, nó nhớ *công thức* (phiếu việc) để dựng lại.
- *Khu vực Bắc có số hóa đơn gấp 50 lần khu vực khác:* nhân viên phụ trách khu Bắc làm mãi không xong trong khi người khác ngồi chơi. Giữa chừng, kế toán trưởng thấy vậy nên **chia khu Bắc cho nhiều người** (**skew handling**). Ông cũng **gộp** các hộp quá nhỏ cho một người xử lý. Đây là **AQE**: điều chỉnh kế hoạch khi đã thấy số liệu thật.
- *Nhân viên chậm bất thường (máy yếu):* giao thêm cho người khác làm bản sao, lấy bản nào xong trước (**speculative execution**).

### 2.4 Bảng dịch từ ví dụ sang Spark

| Đời thường | Spark |
|---|---|
| Văn phòng kế toán | **Cluster** |
| Kế toán trưởng | **Driver** |
| Nhân viên | **Executor** (chạy nhiều **task** cùng lúc) |
| Phiếu việc: ghi đủ việc phải làm với một thùng, xong thì nộp, ai cầm cũng ra cùng kết quả | **Task** |
| Người cấp phòng/bàn cho văn phòng | **Cluster manager** (Kubernetes, YARN, Standalone) |
| Thùng hóa đơn | **Partition** của dữ liệu trên storage |
| Câu hỏi của giám đốc | Query (SQL/DataFrame) |
| Kế hoạch viết trên giấy, tối ưu trước khi làm | **Catalyst optimizer** (logical → physical plan) |
| Chỉ lấy hóa đơn quý này, chỉ lấy 3 cột | **Partition pruning, column pruning, predicate pushdown** |
| Tờ A4 danh mục khu vực phát cho mọi người | **Broadcast join** |
| Cộng tạm tại bàn mình | **Partial aggregation** (map-side) |
| Chia vào hộp dán nhãn, cất vào tủ ở bàn mình, bàn khác tới lấy | **Shuffle** (ghi đĩa của executor, rồi đọc qua mạng) |
| Sổ ghi ai làm xấp nào | **Lineage / DAG** |
| Chia nhỏ khu Bắc, gộp hộp nhỏ | **AQE** (skew join, coalesce partitions) |
| Báo cáo hoàn tất | Action (`collect`, `write`, `show`) |

### 2.5 Mấy ý rút ra để "hiểu Spark" (trước khi đọc kỹ thuật)

1. **Chia để trị:** Spark chia dữ liệu thành partition, mỗi partition do một task xử lý độc lập.
2. **Đưa tính toán đến dữ liệu, không kéo dữ liệu về một chỗ.**
3. **Lên kế hoạch trước, làm sau** (lazy): chỉ khi có *action* mới thực sự chạy, và lúc đó Spark mới biết cách tối ưu nhất.
4. **Đắt nhất là gom lại (shuffle).** Phần lớn việc tối ưu Spark là tránh/giảm shuffle.
5. **Chịu lỗi bằng công thức, không bằng bản sao:** mất kết quả thì tính lại từ lineage.
6. **Streaming cùng tư duy:** hóa đơn không đến một lần cuối ngày mà đến liên tục; văn phòng cứ mỗi vài giây lại xử lý xấp mới và cập nhật bảng kết quả (Structured Streaming).

---

## 3. Kiến trúc tổng quan của Spark (bám theo luồng ví dụ ở mục 2)

Bám lại các bước A→E của ví dụ, mỗi bước tương ứng một khối kiến trúc.

```
 (client)  SparkSession  ───────────────►  DRIVER
                                           ├─ Parser / Analyzer / Optimizer   (Catalyst)      ← Bước A
                                           ├─ Physical planner + AQE                           ← Bước A, E
                                           ├─ DAGScheduler  → Stages                           ← Bước B, C
                                           ├─ TaskScheduler → Tasks                            ← Bước B
                                           └─ Block/Shuffle tracking, UI, metrics
                                                     │ xin tài nguyên
                                                     ▼
                                           CLUSTER MANAGER (K8s / YARN / Standalone)
                                                     │ cấp container/pod
                                                     ▼
                                           EXECUTORS (mỗi executor = 1 JVM)
                                           ├─ Task threads  (Tungsten: codegen, off-heap)      ← Bước B, D
                                           ├─ BlockManager  (cache, shuffle blocks)            ← Bước C
                                           └─ Shuffle write/read                               ← Bước C
                                                     │ đọc/ghi
                                                     ▼
                                           STORAGE (S3/HDFS + Parquet/Delta/Iceberg, Kafka, JDBC)
```

### 3.1 Bước A: Lập kế hoạch (trong Driver)

| Khái niệm | Ý nghĩa |
|---|---|
| **SparkSession** | Cửa vào duy nhất để gửi yêu cầu. |
| **DataFrame / Dataset / SQL** | API mô tả *cái gì cần tính*. DataFrame là bảng phân tán có schema (khác RDD tầng thấp). |
| **Lazy evaluation** | *Transformation* (`select`, `filter`, `join`, `groupBy`) chỉ xây cây; *action* (`write`, `collect`, `count`) mới kích hoạt. |
| **Catalyst** | Chuỗi: *Parse → Analyze (tra Catalog) → Optimize (rule + cost) → Physical plan*. Thực hiện pushdown, pruning, chọn loại join (broadcast/shuffled hash/sort-merge). |
| **Catalog / table format** | Nơi Spark tra tên bảng, schema, partition (Hive metastore, Unity, Iceberg/Delta catalog qua DSv2). |
| **ANSI mode** (mặc định từ 4.0) | Quy tắc kiểu dữ liệu & lỗi chặt chẽ khi Analyze: cast sai/overflow ném lỗi thay vì ra NULL. |

### 3.2 Bước B: Chia thùng và giao việc

| Khái niệm | Ý nghĩa |
|---|---|
| **Partition** | Mảnh dữ liệu, đơn vị song song. File Parquet được chia thành các split → partition. |
| **RDD graph** | Plan vật lý thực thi sinh ra đồ thị RDD, mỗi RDD biết cha của nó (lineage). |
| **DAGScheduler** | Cắt đồ thị thành **stage** tại ranh giới shuffle. |
| **TaskScheduler** | Mỗi partition của stage = một **task**; ưu tiên chạy gần dữ liệu (data locality). |
| **Cluster manager** | Cấp executor: Kubernetes (có **Spark Operator** từ 4.0), YARN, Standalone. |
| **Executor** | JVM chạy task, có thể bật dynamic allocation để xin thêm/trả bớt. |

### 3.3 Bước C: Shuffle (gom theo khóa)

| Khái niệm | Ý nghĩa |
|---|---|
| **Narrow vs wide dependency** | Narrow (map/filter) làm trong cùng task; wide (groupBy/join) cần shuffle. |
| **Exchange** | Toán tử trong plan thể hiện shuffle. |
| **Shuffle write/read** | Stage trước ghi file shuffle xếp theo reducer, stage sau fetch. Có **external shuffle service / push-based shuffle** (3.2) để giữ shuffle tách vòng đời executor. |
| **Checksum & stage retry** | Checksum cho block shuffle để phát hiện block hỏng (3.2; thêm CRC32C ở 4.0). Từ 4.1, chạy lại cả stage khi lần chạy lại cho đầu ra khác bản cũ (N7 của 03-core-flow). |

### 3.4 Bước D: Chạy thật trên executor (Tungsten)

- **Whole-stage codegen:** gộp chuỗi toán tử thành một hàm Java để tránh gọi ảo từng dòng.
- **Bộ nhớ nhị phân (UnsafeRow), off-heap, vectorized reader** cho Parquet/ORC.
- **Spill:** thiếu RAM thì ghi tạm ra đĩa, không sập.

### 3.5 Bước E: Bất ngờ và tự điều chỉnh

| Khái niệm | Ý nghĩa |
|---|---|
| **Lineage-based recovery** | Mất partition → tính lại từ cha. |
| **Task retry / stage retry** | Task lỗi thử lại; fetch-failed thì chạy lại stage cha. |
| **Speculative execution** | Task chậm → chạy bản sao. |
| **AQE** (3.0, mặc định 3.2) | Sau mỗi stage shuffle có thống kê thật → tối ưu lại phần còn lại: gộp partition nhỏ, đổi join sang broadcast, tách partition lệch. |
| **Decommission** (3.1+) | Node sắp bị thu hồi thì chuyển block đi trước. |

### 3.6 Các "biến thể" của cùng một khung

| Biến thể | Khác gì | Tư duy ví dụ |
|---|---|---|
| **Structured Streaming** | Cùng engine, nhưng lặp theo trigger, giữ **state store** (RocksDB từ 3.2), có **watermark**, checkpoint. 4.0: `transformWithState`; 4.1/4.3: **Real-time Mode**. | Hóa đơn đến liên tục, văn phòng cập nhật bảng mỗi vài giây. |
| **Spark Connect** (3.4+) | Client tách khỏi Driver, nói chuyện bằng gRPC + Arrow. | Người hỏi không cần ngồi trong văn phòng kế toán, chỉ gửi yêu cầu qua cổng tiếp nhận. |
| **PySpark** | Python điều khiển JVM; UDF Python chạy ở process Python riêng. Dữ liệu qua lại theo lô pickle (`BatchEvalPython`) mặc định đến 4.1, và theo lô **Arrow** (`ArrowEvalPython`) mặc định từ 4.2 (pandas UDF luôn dùng Arrow). Đã đo ở N10b của 03-core-flow. | Nhân viên cần dùng máy tính tay đặc biệt (Python) ở bàn bên cạnh. |
| **Declarative Pipelines** (4.1) | Khai báo bảng và quan hệ phụ thuộc, Spark tự lập đồ thị chạy. | Giám đốc giao "báo cáo A phụ thuộc B và C", không cần chỉ thứ tự từng việc. |
| **MLlib** | Thuật toán ML phân tán xây trên DataFrame. | Cùng văn phòng, thêm bộ phận phân tích. |

---

## 4. Một luồng dữ liệu đi qua toàn bộ các thành phần

### 4.1 Ví dụ cụ thể

Lấy đúng bài toán SuperMart, viết thành code. Đây là bản **quy mô lớn** (3 tỷ dòng, top 10). [03-core-flow](03-core-flow.md) dùng bản **thu nhỏ** cùng cấu trúc (12 hóa đơn, top 2 sản phẩm mỗi khu vực) để lần theo từng dòng dữ liệu và đối chiếu số liệu thật; hình dạng plan và số stage giống nhau.

```python
orders  = spark.read.format("delta").load("s3://lake/orders")        # 3 tỷ dòng, partition theo ngày
stores  = spark.read.table("dim.stores")                             # 1.000 dòng

result = (orders.filter("order_date >= '2026-10-01'")
          .join(stores, "store_id")
          .groupBy("region", "product_id")
          .agg(F.sum("amount").alias("revenue"))
          .withColumn("rk", F.row_number().over(
              Window.partitionBy("region").orderBy(F.desc("revenue"))))
          .filter("rk <= 10"))

result.write.mode("overwrite").saveAsTable("mart.top_products_by_region")
```

### 4.2 Sơ đồ end-to-end

```
 ┌──────────────────────────────────────────────────────────────────────────────────────────────┐
 │ ① CLIENT / API                                                                               │
 │   Code ở trên. Classic: chạy trong driver. Connect: gửi plan chưa phân giải qua gRPC.        │
 │   Vai trò: MÔ TẢ cái cần tính. Chưa có dữ liệu nào được đọc (lazy).                          │
 └───────────────────────────────────────────┬──────────────────────────────────────────────────┘
                                             │ gặp action: saveAsTable
 ┌───────────────────────────────────────────▼──────────────────────────────────────────────────┐
 │ ② DRIVER – CATALYST                                                                          │
 │   Parse → Analyze: tra Catalog lấy schema orders/stores, kiểm tra kiểu (ANSI).               │
 │   Optimize: đẩy filter ngày xuống scan (partition pruning), chỉ đọc cột cần (column pruning),│
 │             stores nhỏ → chọn BroadcastHashJoin; (nếu có) dynamic partition pruning/runtime   │
 │             filter.                                                                          │
 │   Vai trò: BIẾN yêu cầu thành kế hoạch rẻ nhất.                                              │
 └───────────────────────────────────────────┬──────────────────────────────────────────────────┘
                                             │ physical plan (AdaptiveSparkPlan)
 ┌───────────────────────────────────────────▼──────────────────────────────────────────────────┐
 │ ③ DRIVER – SCHEDULER                                                                         │
 │   Cắt DAG thành stage:                                                                       │
 │     Stage 1: scan orders → filter → broadcast-join stores → partial sum   ← map              │
 │     ── Exchange(region, product_id) ─── shuffle #1                                           │
 │     Stage 2: final sum → ── Exchange(region) ── shuffle #2                                   │
 │     Stage 3: window row_number → filter rk<=10 → write                                       │
 │   TaskScheduler: stage 1 có ~N task (mỗi file split một task), xếp theo locality.            │
 │   Vai trò: ĐIỀU PHỐI – cái gì chạy trước, chạy ở đâu.                                        │
 └───────────────────────────────────────────┬──────────────────────────────────────────────────┘
                                             │ xin executor
 ┌───────────────────────────────────────────▼──────────────────────────────────────────────────┐
 │ ④ CLUSTER MANAGER (K8s/YARN/Standalone)                                                      │
 │   Cấp pod/container cho executor (có thể co giãn theo dynamic allocation).                   │
 │   Vai trò: CẤP TÀI NGUYÊN, không biết gì về query.                                           │
 └───────────────────────────────────────────┬──────────────────────────────────────────────────┘
                                             │ executor đăng ký với driver
 ┌───────────────────────────────────────────▼──────────────────────────────────────────────────┐
 │ ⑤ EXECUTORS – THỰC THI                                                                       │
 │   Task stage 1: đọc Parquet từ S3 (chỉ cột/partition cần), codegen filter+join+partial agg,  │
 │                 ghi file shuffle theo (region, product_id).                                  │
 │   Task stage 2: fetch shuffle block, cộng lần cuối, ghi shuffle tiếp.                        │
 │   Task stage 3: sort+window, ghi Parquet/Delta ra storage.                                   │
 │   Vai trò: LÀM VIỆC THẬT trên dữ liệu; quản lý bộ nhớ/spill/shuffle.                         │
 └───────────────────────────────────────────┬──────────────────────────────────────────────────┘
                                             │ thống kê sau mỗi stage shuffle
 ┌───────────────────────────────────────────▼──────────────────────────────────────────────────┐
 │ ⑥ AQE (vòng phản hồi ở Driver)                                                               │
 │   "region=Bắc rất lệch" → tách partition; "shuffle #2 quá nhiều hộp nhỏ" → gộp.             │
 │   Vai trò: SỬA kế hoạch bằng số liệu thật.                                                   │
 └───────────────────────────────────────────┬──────────────────────────────────────────────────┘
                                             │
 ┌───────────────────────────────────────────▼──────────────────────────────────────────────────┐
 │ ⑦ STORAGE & CATALOG                                                                          │
 │   Commit file mới, cập nhật metadata bảng mart.top_products_by_region.                       │
 │   Vai trò: LƯU kết quả; Spark chỉ là bên ghi.                                                │
 └───────────────────────────────────────────┬──────────────────────────────────────────────────┘
                                             ▼
                                    SERVING: Tableau/warehouse/API đọc bảng kết quả
 ┌──────────────────────────────────────────────────────────────────────────────────────────────┐
 │ ⑧ XUYÊN SUỐT: Spark UI / event log / metrics (quan sát), retry & lineage (chịu lỗi)           │
 └──────────────────────────────────────────────────────────────────────────────────────────────┘
```

### 4.3 Bảng vai trò theo thành phần

| # | Thành phần | Nhận vào | Làm gì | Trả ra |
|---|---|---|---|---|
| ① | Client/SparkSession | Code của người dùng | Xây cây logical, chờ action | Plan chưa phân giải |
| ② | Catalyst | Plan chưa phân giải | Phân giải, tối ưu, chọn thuật toán | Physical plan |
| ③ | DAG/Task scheduler | Physical plan | Chia stage, task, xếp lịch, theo dõi | Task đã giao |
| ④ | Cluster manager | Yêu cầu tài nguyên | Cấp executor | Executor đang chạy |
| ⑤ | Executor | Task + dữ liệu partition | Đọc, tính, shuffle, ghi | Kết quả partition / shuffle block / file |
| ⑥ | AQE | Thống kê runtime | Tái tối ưu phần còn lại | Plan điều chỉnh |
| ⑦ | Storage/Catalog | File kết quả | Lưu và công bố bảng | Bảng có thể truy vấn |
| ⑧ | UI/metrics/lineage | Sự kiện của job | Quan sát, tái tính khi lỗi | Chẩn đoán, độ bền |

### 4.4 Nếu là streaming, luồng khác ở đâu?

Phần ①→⑦ giữ nguyên, nhưng ở bước đầu input là **offset mới của Kafka/file**, và sau ⑤ có thêm **State Store** (lưu kết quả tạm theo khóa, dọn bằng watermark) và **checkpoint** (offset + state) để khôi phục sau lỗi. Driver lặp lại chu trình này mỗi trigger (hoặc liên tục kiểu Real-time Mode). Driver **tự hỏi** nguồn xem có offset mới không (poll), nguồn không báo ngược. Flow đầy đủ với số đo thật: mục N9 của [03-core-flow](03-core-flow.md).

### 4.5 Nên đọc tiếp

- Đào sâu từng bước ②→⑥: [03-core-flow.md](03-core-flow.md) (bảng đối chiếu nhãn A đến E, ① đến ⑧ và [A] đến [F]: [00-roadmap](00-roadmap.md))
- Kiến trúc Driver/Executor/Connect chi tiết: [02-architecture.md](02-architecture.md)
- Xem tận mắt các plan này: [labs/01_core_flow](../labs/01_core_flow/lab.py)
- Các thay đổi theo version: [05-versions/](05-versions/)
