# 03: Core Flow: một job Spark chạy từ đầu đến cuối với dữ liệu cụ thể

Tài liệu này lấy bài toán **SuperMart** ở [01-overview.md](01-overview.md) và đi theo **đúng 12 dòng dữ liệu** từ file trên storage đến bảng kết quả.

## Quy ước nguồn thông tin

Tài liệu phân biệt hai loại nội dung:

- **Kết quả thực nghiệm**: plan, bảng dữ liệu, số stage/task và log được ghi nhận khi chạy các lab trong [labs/](../labs/README.md) trên image Docker chính thức của Apache Spark (3.5.5, 4.0.0, 4.1.4, 4.2.1, 4.3.0). Đây là loại nội dung mặc định, không gắn nhãn.
- ***Theo release notes*** (hoặc *kiến thức nền*): nội dung trích từ tài liệu phát hành chính thức của Apache Spark ([REFERENCE.md](../REFERENCE.md)) và áp vào ví dụ SuperMart để minh họa. Các nội dung này chưa được tái hiện bằng thực nghiệm trong tài liệu và có thể khác khi triển khai thực tế.

Một số thí nghiệm cần `pandas`, `pyarrow` hoặc `grpcio`, không có sẵn trong image chính thức; các thí nghiệm đó dùng image dựng từ [labs/Dockerfile](../labs/Dockerfile) (`spark-lab:<version>`, xem [labs/README.md](../labs/README.md)) và được ghi rõ ở từng mục. Số đo thời gian là một lần chạy trên máy cục bộ, chỉ cho xu hướng.

Toàn bộ tài liệu dùng chung một bộ dữ liệu và một truy vấn. Các lab liên quan: [05_supermart_flow](../labs/05_supermart_flow/lab.py), [06_new_versions](../labs/06_new_versions/lab.py), [07_spark4_on_supermart](../labs/07_spark4_on_supermart/README.md).

```
Phần 1  Core flow chi tiết (không phụ thuộc version)
Phần 2  Spark 3.x làm gì trên cùng ví dụ
Phần 3  Spark 4.x cải thiện gì trên cùng ví dụ
```

---

## 0. Dữ liệu và câu hỏi

### 0.1 Dữ liệu trên storage

`orders` là 3 file Parquet (3 "thùng"), tổng 12 hóa đơn. Cột: `order_id, store_id, product_id, amount, order_date`.

| File → partition | order_id | store_id | product_id | amount | order_date | Ghi chú |
|---|---|---|---|---|---|---|
| **part-0** → P0 | 1 | S1 | Sua | 10.0 | 2026-10-02 | |
| | 2 | S2 | Banh | 5.0 | 2026-10-03 | |
| | 3 | S1 | Sua | 20.0 | 2026-**09**-15 | ngoài quý, bị loại |
| | 4 | S3 | Sua | 7.0 | 2026-10-05 | |
| **part-1** → P1 | 9 | S4 | Sua | 12.0 | 2026-10-10 | |
| | 10 | S1 | Sua | 15.0 | 2026-10-11 | |
| | 11 | S2 | Nuoc | 3.0 | 2026-**08**-01 | ngoài quý, bị loại |
| | 12 | S3 | Banh | 11.0 | 2026-10-12 | |
| **part-2** → P2 | 5 | S2 | Sua | 8.0 | 2026-10-06 | |
| | 6 | S1 | Banh | 6.0 | 2026-10-07 | |
| | 7 | S4 | Banh | 9.0 | 2026-10-08 | |
| | 8 | S3 | Nuoc | 4.0 | 2026-10-09 | |

`stores` (1 file, 4 dòng): `S1→Bac, S2→Bac, S3→Nam, S4→Nam`.

> Số thứ tự partition (0,1,2) là thứ tự Spark liệt kê file khi chạy lab. Trong bài này gọi theo thứ tự đó: **P0 = {1,2,3,4}, P1 = {9,10,11,12}, P2 = {5,6,7,8}**.

### 0.2 Câu hỏi và code

*"Quý 4/2026: doanh thu từng khu vực, **top 2 sản phẩm** mỗi khu vực."*

```python
q = (orders.filter("order_date >= '2026-10-01'")
     .join(stores, "store_id")
     .groupBy("region", "product_id")
     .agg(F.sum("amount").alias("revenue"))
     .withColumn("rk", F.row_number().over(
         Window.partitionBy("region").orderBy(F.desc("revenue"))))
     .filter("rk <= 2"))
```

### 0.3 Đáp án (để đối chiếu khi lần theo dữ liệu)

| region | product_id | revenue | rk |
|---|---|---|---|
| Bac | Sua | 33.0 | 1 |
| Bac | Banh | 11.0 | 2 |
| Nam | Banh | 20.0 | 1 |
| Nam | Sua | 19.0 | 2 |

Tự kiểm: Bac–Sua = đơn 1 (10) + 10 (15) + 5 (8) = **33** (đơn 3 bị loại vì tháng 9).

---

# PHẦN 1: Core flow chi tiết (version-agnostic)

## 1.1 Bản đồ tổng thể

```
 code ──► [A] Logical plan ──► [B] Optimized ──► [C] Physical plan ──► [D] DAG/Stages ──► [E] Tasks trên Executors
 (lazy)    (Parse+Analyze)     (Catalyst rules)   (chọn thuật toán)     (cắt tại Exchange)   (đọc, tính, shuffle)
                                                                                                  │
                                                           [F] AQE: số liệu thật quay lại tối ưu ◄─┘
```

Chỉ khi gặp **action** (`collect`/`write`) mới chạy từ [A] đến hết. Trước đó, mọi dòng `filter/join/groupBy` chỉ xây cây.

## 1.2 [A] Từ code đến Logical Plan

Spark đọc chuỗi lệnh và dựng một cây toán tử *chưa nói gì về cách chạy*. Đọc từ dưới lên:

```
Filter (rk <= 2)                                          ← bước 7: lọc top 2
└─ Window [row_number() OVER (PARTITION BY region ORDER BY revenue DESC) AS rk]   ← bước 6
   └─ Aggregate [region, product_id], [sum(amount) AS revenue]                    ← bước 5
      └─ Join Inner (store_id = store_id)                                         ← bước 3
         ├─ Filter (order_date >= 2026-10-01)                                     ← bước 2
         │  └─ Relation orders [order_id, store_id, product_id, amount, order_date] parquet   ← bước 1
         └─ Relation stores [store_id, region] parquet
```

Ở bước **Analyze**, Spark tra Catalog để gắn tên cột với ID (`store_id#8`, `amount#10`...) và kiểm kiểu. Từ đây mỗi cột có ID duy nhất, cho phép optimizer di chuyển biểu thức mà không nhầm.

## 1.3 [B] Optimized Logical Plan: Catalyst viết lại cây

So sánh trước/sau (output thực nghiệm, rút gọn):

```
TRƯỚC (Analyzed)                               SAU (Optimized)
Filter (rk <= 2)                               Filter (rk <= 2)
 Window [rk]                                    Window [rk]
  Aggregate [region, product_id] sum(amount)     WindowGroupLimit [region] ... row_number(), 2     ◄─ (3)
   Project [store_id, order_id, product_id,       Aggregate [region, product_id] sum(amount)
           amount, order_date, region]             Project [product_id, amount, region]            ◄─ (2)
    Join Inner (store_id = store_id)                Join Inner (store_id = store_id)
     Filter (order_date >= 2026-10-01)               Project [store_id, product_id, amount]        ◄─ (2)
      Relation orders [5 cột]                         Filter (isnotnull(order_date) AND            ◄─ (1)
     Relation stores                                          order_date >= 2026-10-01
                                                              AND isnotnull(store_id))
                                                       Relation orders
                                                     Filter isnotnull(store_id)                    ◄─ (1)
                                                      Relation stores
```

Ba thay đổi:
1. **Thêm `isnotnull`**: join inner thì khóa NULL chắc chắn không khớp, Spark tự suy ra và lọc sớm.
2. **Column pruning**: `order_id` không dùng nên bị bỏ; chỉ còn 3 cột đi tiếp, giảm bytes đọc/shuffle.
3. **`WindowGroupLimit`**: nhận ra "chỉ lấy rank ≤ 2" nên mỗi nhóm chỉ cần giữ 2 dòng, cho phép cắt bớt **trước** khi shuffle (xem 1.7).

Filter ngày cũng được **đẩy xuống scan** (`DataFilters`/`PushedFilters` trong `FileScan`): với Parquet, Spark đọc min/max của từng row group, bỏ qua row group không thể thỏa. Trong ví dụ 12 dòng, mỗi file một row group chứa cả ngày hợp lệ lẫn không nên không bỏ qua được gì, nhưng ở 3 tỷ dòng, đây là chỗ tiết kiệm lớn nhất.

## 1.4 [C] Physical Plan: chọn thuật toán cụ thể

Output thực nghiệm (Spark 4.0.0, AQE tắt để thấy nguyên cây; số `*(n)` là mã whole-stage codegen):

```
*(5) Filter (rk <= 2)
+- Window [row_number() ... AS rk]
   +- WindowGroupLimit [region], [revenue DESC], row_number(), 2, Final
      +- *(4) Sort [region ASC, revenue DESC]
         +- Exchange hashpartitioning(region, 4)                                  ═══ SHUFFLE #2 ═══
            +- WindowGroupLimit [region], [revenue DESC], row_number(), 2, Partial
               +- *(3) Sort [region ASC, revenue DESC]
                  +- *(3) HashAggregate(keys=[region, product_id], functions=[sum(amount)])        ← cộng cuối
                     +- Exchange hashpartitioning(region, product_id, 4)           ═══ SHUFFLE #1 ═══
                        +- *(2) HashAggregate(keys=[region, product_id], functions=[partial_sum(amount)])  ← cộng tạm
                           +- *(2) Project [product_id, amount, region]
                              +- *(2) BroadcastHashJoin [store_id], [store_id], Inner, BuildRight
                                 :- *(2) Project [store_id, product_id, amount]
                                 :  +- *(2) Filter (isnotnull(order_date) AND order_date >= 2026-10-01 AND isnotnull(store_id))
                                 :     +- *(2) ColumnarToRow
                                 :        +- FileScan parquet [store_id, product_id, amount, order_date]   ← đọc orders
                                 +- BroadcastExchange HashedRelationBroadcastMode                            ← phát stores
                                    +- *(1) Filter isnotnull(store_id)
                                       +- *(1) FileScan parquet [store_id, region]                         ← đọc stores
```

Các quyết định của bước này:

| Quyết định | Vì sao |
|---|---|
| `stores` → **BroadcastHashJoin** | File nhỏ (dưới `spark.sql.autoBroadcastJoinThreshold`), nên gửi nguyên cả bảng cho mỗi executor, **orders không phải shuffle để join**. |
| `HashAggregate` tách thành **partial_sum** rồi **sum** | Cộng tạm trong từng task trước khi shuffle để giảm lượng dữ liệu chuyển đi (như nhân viên cộng tạm tại bàn mình). |
| 2 × **Exchange** | `groupBy(region, product_id)` cần mọi dòng cùng khóa về cùng chỗ; `Window PARTITION BY region` cần mọi dòng cùng region về cùng chỗ. Mỗi lần "về cùng chỗ" = một shuffle. |
| `Sort` trước Window | Window cần dữ liệu đã sắp theo `region, revenue DESC` để đếm rank. |

> Ghi chú: chiến lược join phụ thuộc vào kích thước ước tính của bảng. Với DataFrame tạo từ RDD (không có thống kê kích thước), Spark chọn `SortMergeJoin` kèm hai `Exchange` ở hai phía; với dữ liệu đọc từ file Parquet có thống kê, Spark chọn `BroadcastHashJoin`. Khi một join không broadcast như kỳ vọng, cần kiểm tra thống kê kích thước trước tiên.

## 1.5 [D] DAG: cắt tại ranh giới shuffle

Quy tắc: **narrow dependency** (filter, project, join-broadcast, partial agg) gộp chung một stage; **mỗi Exchange cắt một stage mới**.

```
 JOB A (chuẩn bị broadcast)                  JOB B (query chính)
 ┌──────────────────────────┐        ┌────────────────────────────────────────────────────────────┐
 │ Stage 0 - 1 task         │        │ Stage 1 - 3 task (3 file)                                  │
 │ scan stores → collect về │ ─────► │ scan orders → filter → join(broadcast) → partial_sum      │
 │ driver → phát broadcast  │ (bcast)│        ║ ghi shuffle file (Exchange #1)                    │
 └──────────────────────────┘        │        ▼                                                   │
                                     │ Stage 2 - 4 task (spark.sql.shuffle.partitions = 4)        │
                                     │ fetch shuffle → sum cuối → sort → WindowGroupLimit(Partial)│
                                     │        ║ ghi shuffle file (Exchange #2)                    │
                                     │        ▼                                                   │
                                     │ Stage 3 - 4 task                                           │
                                     │ fetch shuffle → sort → WindowGroupLimit → Window → Filter  │
                                     │        → ghi kết quả                                       │
                                     └────────────────────────────────────────────────────────────┘
```

Số liệu từ `statusTracker` (AQE tắt): `job 16: stage 22 numTasks=1` · `job 17: stage 23 numTasks=3, stage 24 numTasks=4, stage 25 numTasks=4`.

**Số task của từng stage:**
- Stage đọc file: **= số input partition** (mỗi file/split của file một task; 3 file → 3 task. Với dữ liệu thực tế: mỗi 128 MB một task theo `spark.sql.files.maxPartitionBytes`).
- Stage sau Exchange: **= số shuffle partition** (4, theo `spark.sql.shuffle.partitions`; giá trị mặc định là 200).

## 1.6 [E] Executor nhận việc

Giả sử cluster nhỏ để minh họa: **2 executor × 2 core = 4 slot** (lab chạy `local[2]` nhưng logic giống nhau).

```
 Driver (TaskScheduler)
   │ Stage 1 sẵn sàng: 3 task → 3 slot trống
   ├──► Executor 1 [slot a]  Task 1.0  ← P0  (part-0, gần nhất nếu data local)
   ├──► Executor 1 [slot b]  Task 1.1  ← P1
   └──► Executor 2 [slot a]  Task 1.2  ← P2        (Executor 2 slot b để trống ở stage này)
   │ Cả 3 xong → Stage 2: 4 task → 4 slot
   ├──► Executor 1 [a,b]     Task 2.0, 2.1
   └──► Executor 2 [a,b]     Task 2.2, 2.3
   │ ... Stage 3 tương tự
```

Cách xếp ở hình trên là minh họa. Số đo với 2 executor thật ở 1.7 xếp khác: Task 1.0 và 1.2 ở E1, Task 1.1 ở E0. Driver quyết định lúc chạy nên mỗi lần có thể khác.

Mỗi task là một vòng đời: *nhận (binary plan + partition + vị trí shuffle block) → chạy code đã codegen → ghi shuffle file hoặc kết quả → báo driver*. Task không biết gì về task khác; mọi trao đổi đi qua shuffle.

## 1.7 Dữ liệu chảy: lần theo từng dòng

### Stage 1: 3 task chạy song song (mỗi task một file)

**Bước S1.a: Scan + Filter (`order_date >= 2026-10-01`)**: kết quả thực nghiệm

| Task | Đầu vào | Sau filter | Bị loại |
|---|---|---|---|
| 1.0 (P0) | đơn 1, 2, 3, 4 | 1, 2, 4 | **3** (tháng 9) |
| 1.1 (P1) | đơn 9, 10, 11, 12 | 9, 10, 12 | **11** (tháng 8) |
| 1.2 (P2) | đơn 5, 6, 7, 8 | 5, 6, 7, 8 | — |

**Bước S1.b: BroadcastHashJoin với `stores`**: mỗi task có bản `stores` trong RAM (map `S1→Bac, S2→Bac, S3→Nam, S4→Nam`), tra từng dòng, **không có dòng nào rời khỏi task**.
| Task | order_id | store | → region | product | amount |
|---|---|---|---|---|---|
| 1.0 | 1 | S1 | Bac | Sua | 10.0 |
| 1.0 | 2 | S2 | Bac | Banh | 5.0 |
| 1.0 | 4 | S3 | Nam | Sua | 7.0 |
| 1.1 | 9 | S4 | Nam | Sua | 12.0 |
| 1.1 | 10 | S1 | Bac | Sua | 15.0 |
| 1.1 | 12 | S3 | Nam | Banh | 11.0 |
| 1.2 | 5 | S2 | Bac | Sua | 8.0 |
| 1.2 | 6 | S1 | Bac | Banh | 6.0 |
| 1.2 | 7 | S4 | Nam | Banh | 9.0 |
| 1.2 | 8 | S3 | Nam | Nuoc | 4.0 |

**Bước S1.c: `partial_sum` (HashAggregate map-side)**: mỗi task cộng tạm theo `(region, product_id)` trong bảng băm của nó.
| Task | (region, product) | partial_sum |
|---|---|---|
| 1.0 | (Bac, Banh) | 5.0 |
| 1.0 | (Bac, Sua) | 10.0 |
| 1.0 | (Nam, Sua) | 7.0 |
| 1.1 | (Bac, Sua) | 15.0 |
| 1.1 | (Nam, Banh) | 11.0 |
| 1.1 | (Nam, Sua) | 12.0 |
| 1.2 | (Bac, Banh) | 6.0 |
| 1.2 | (Bac, Sua) | 8.0 |
| 1.2 | (Nam, Banh) | 9.0 |
| 1.2 | (Nam, Nuoc) | 4.0 |

10 dòng sau join còn **10 dòng partial** (ví dụ nhỏ nên chưa gộp được; với 3 tỷ dòng và vài trăm khóa, mỗi task chỉ còn vài trăm dòng, đây là chỗ giảm hàng triệu lần).

**Bước S1.d: Shuffle write (Exchange #1)**

Sau khi cộng tạm, mỗi task phải chuyển kết quả sang Stage 2 sao cho **mọi mảnh của cùng một khóa về cùng một reduce task**. Việc này gồm hai khái niệm:

- **Reduce partition (p0, p1, p2, p3)**: 4 partition đầu ra của shuffle, tức 4 "ngăn" nhận dữ liệu ở Stage 2. Số ngăn bằng `spark.sql.shuffle.partitions` (= 4 trong lab). Mỗi ngăn do đúng một reduce task xử lý: p0 do Task 2.0, p1 do Task 2.1, p2 do Task 2.2, p3 do Task 2.3.
- **Hàm phân ngăn**: mỗi khóa `(region, product_id)` được gán vào ngăn `hash(khóa) % 4`. Cùng một khóa luôn vào cùng một ngăn, bất kể nó xuất hiện ở task nào.

Kết quả phân ngăn trong lab (đích lấy từ kết quả thực nghiệm; giá trị băm cụ thể do Spark tính):

| Khóa | Vào ngăn | Mảnh lấy từ |
|---|---|---|
| (Nam, Banh) | **p0** | Task 1.1 (11.0), Task 1.2 (9.0) |
| (Bac, Banh) | **p1** | Task 1.0 (5.0), Task 1.2 (6.0) |
| (Bac, Sua) | **p3** | Task 1.0 (10.0), Task 1.1 (15.0), Task 1.2 (8.0) |
| (Nam, Nuoc) | **p3** | Task 1.2 (4.0) |
| (Nam, Sua) | **p3** | Task 1.0 (7.0), Task 1.1 (12.0) |
| *(không khóa nào)* | **p2** | rỗng |

**Cấu trúc file shuffle.** Mỗi map task ghi **một file dữ liệu và một file index**. Bên trong file dữ liệu, các bản ghi được sắp theo ngăn đích, nên file chia thành 4 **đoạn** (segment), mỗi đoạn chứa các bản ghi dành cho đúng một ngăn. Task 1.0 có 3 khóa sau khi cộng tạm nên file của nó như sau:

```
File dữ liệu shuffle của Task 1.0

 +---------------+---------------------+---------------+--------------------------------+
 | đoạn cho p0   | đoạn cho p1         | đoạn cho p2   | đoạn cho p3                    |
 | (rỗng)        | (Bac,Banh) = 5.0    | (rỗng)        | (Bac,Sua) = 10.0               |
 |               |                     |               | (Nam,Sua) =  7.0               |
 +---------------+---------------------+---------------+--------------------------------+
   dành cho T2.0   dành cho T2.1         dành cho T2.2   dành cho T2.3
```

- Đoạn p1 có `(Bac,Banh)` vì khóa này có `hash % 4 = 1`; đoạn p3 có hai khóa còn lại vì chúng có `hash % 4 = 3`. Đoạn p0 và p2 rỗng vì Task 1.0 không có khóa nào thuộc hai ngăn đó.
- **File index** ghi vị trí bắt đầu của từng đoạn trong file dữ liệu. Nhờ đó reduce task chỉ đọc đúng đoạn của mình thay vì đọc cả file.
- Tên file thực tế có dạng `shuffle_<shuffleId>_<mapId>_0.data` và `.index`. Cách chia đoạn như trên là cấu trúc của sort-based shuffle mặc định.
- Dữ liệu trong file là các dòng nhị phân (UnsafeRow), không đọc được như văn bản; vị trí từng đoạn được xác định bằng file index.

**File shuffle thực tế** (Spark 4.0.0, `local[2]`, AQE tắt, 4 shuffle partition; lab `05_supermart_flow/shuffle_files.py`). Kích thước đoạn được giải mã từ file `.index`:

| Exchange | File (`shuffle_<shuffleId>_<mapId>_0`) | `.data` (byte) | Kích thước đoạn p0 / p1 / p2 / p3 (byte) |
|---|---|---|---|
| #1 | `shuffle_0_7_0` | 186 | 0 / 86 / 0 / 100 |
| #1 | `shuffle_0_8_0` | 186 | 86 / 0 / 0 / 100 |
| #1 | `shuffle_0_9_0` | 276 | 86 / 86 / 0 / 104 |
| #2 | `shuffle_1_10_0` | 86 | 0 / 0 / 86 / 0 |
| #2 | `shuffle_1_11_0` | 86 | 0 / 0 / 86 / 0 |
| #2 | `shuffle_1_12_0` | 113 | 0 / 0 / 113 / 0 |
| #2 | `shuffle_1_13_0` | 0 | 0 / 0 / 0 / 0 |

- File index có 40 byte: 5 số nguyên 8 byte (big-endian), là 5 vị trí bắt đầu/kết thúc của 4 đoạn. Ví dụ `shuffle_0_7_0.index` = `[0, 0, 86, 86, 186]` nghĩa là p0 rỗng, p1 = byte 0..86, p2 rỗng, p3 = byte 86..186. Hiệu hai vị trí liên tiếp là kích thước đoạn.
- Mẫu đoạn của `shuffle_0_7_0` (rỗng, có dữ liệu, rỗng, có dữ liệu) khớp với Task 1.0 ở sơ đồ trên. Phép gán `mapId` 7, 8, 9 cho Task 1.0, 1.1, 1.2 được đối chiếu bằng REST API trong lab `executors.py` (xem mục "Trạng thái trên từng executor"): `mapId` bằng TID của task.
- `shuffleId` 0 là Exchange #1 (aggregate theo `region, product_id`), `shuffleId` 1 là Exchange #2 (chia theo `region` cho window). `mapId` được đánh số liên tục toàn ứng dụng nên Exchange #2 bắt đầu từ 10.
- Mỗi map output còn kèm một file `.checksum.ADLER32` (32 byte) dùng kiểm tra toàn vẹn khi shuffle checksum được bật.
- Driver ghi nhớ file shuffle của từng map task nằm ở executor nào (qua MapOutputTracker) để reduce task biết nơi cần lấy.

### Stage 2: 4 reduce task, mỗi task lấy đoạn của ngăn mình phụ trách từ cả 3 file

**Bước S2.a: Shuffle read + cộng cuối (`sum`)**: khớp bảng "sau shuffle #1" của lab

Task 2.k phụ trách ngăn pk: nó dùng file index của từng map task để đọc **đoạn pk** trong file của Task 1.0, 1.1 và 1.2 (tổng cộng 3 đoạn), rồi cộng các mảnh cùng khóa. Ví dụ Task 2.3 đọc đoạn p3 của cả ba file (100 + 100 + 104 = 304 byte trong lần chạy thực tế ở bảng trên). Task 2.2 không có dữ liệu nên chỉ đọc các đoạn rỗng.

| Task | Fetch được | Sum cuối |
|---|---|---|
| 2.0 | (Nam,Banh): 11 + 9 | **(Nam, Banh) = 20.0** |
| 2.1 | (Bac,Banh): 5 + 6 | **(Bac, Banh) = 11.0** |
| 2.2 | *(không có)* | *(rỗng)* |
| 2.3 | (Bac,Sua): 10+15+8; (Nam,Nuoc): 4; (Nam,Sua): 7+12 | **(Bac, Sua) = 33.0**, **(Nam, Nuoc) = 4.0**, **(Nam, Sua) = 19.0** |

**Bước S2.b: Sort + `WindowGroupLimit (Partial)`**: sắp theo `region, revenue DESC`, mỗi region chỉ giữ tối đa 2 dòng đầu **trong task này**:

| Task | Sau sort+limit |
|---|---|
| 2.0 | (Nam, Banh, 20) |
| 2.1 | (Bac, Banh, 11) |
| 2.3 | (Bac, Sua, 33); (Nam, Sua, 19), (Nam, Nuoc, 4) |

(Ví dụ này mỗi region chưa vượt 2 dòng/task nên chưa cắt gì; nếu có thêm sản phẩm thứ 3 trong cùng task thì nó bị bỏ ở đây, **trước** khi ghi shuffle #2.)

**Bước S2.c: Shuffle write (Exchange #2)**

*Vì sao phải shuffle lần nữa.* Sau S2.a, dữ liệu đang được chia theo `hash(region, product_id)`: hai dòng cùng `region` nhưng khác `product_id` có thể nằm ở hai task khác nhau (Bac/Sua ở Task 2.3, Bac/Banh ở Task 2.1). Window `PARTITION BY region ORDER BY revenue DESC` cần **toàn bộ dòng của một region nằm trong cùng một task** thì mới xếp hạng đúng. Cách duy nhất để đưa dữ liệu về đúng chỗ là chia lại theo khóa mới `hash(region) % 4`, và vì dữ liệu phải chuyển giữa các task nên Spark chèn **Exchange** (shuffle) và cắt stage tại đó.

*Mỗi task ghi vào đâu.* Giống Exchange #1: mỗi task của Stage 2 ghi **một file `.data` + một file `.index` vào đĩa cục bộ của executor đang chạy task đó**, không gửi gì qua mạng ở bước ghi. Với 4 reduce partition của Stage 3, cả hai region (`Bac`, `Nam`) đều có `hash % 4 = 2`, nên mọi dòng rơi vào đoạn p2 và các đoạn p0, p1, p3 rỗng:

| Task (Stage 2) | Dòng đưa vào ghi | Ghi vào | File (`shuffle_1_<mapId>_0`) | Đoạn p0 / p1 / p2 / p3 |
|---|---|---|---|---|
| 2.0 | `(Nam, Banh, 20)` | đĩa executor chạy Task 2.0 | `shuffle_1_10_0` | 0 / 0 / 86 / 0 byte |
| 2.1 | `(Bac, Banh, 11)` | đĩa executor chạy Task 2.1 | `shuffle_1_11_0` | 0 / 0 / 86 / 0 byte |
| 2.2 | *(không có dòng)* | chỉ có file `.index` toàn số 0, không có `.data` | `shuffle_1_13_0` | 0 / 0 / 0 / 0 byte |
| 2.3 | `(Bac, Sua, 33)`, `(Nam, Sua, 19)`, `(Nam, Nuoc, 4)` | đĩa executor chạy Task 2.3 | `shuffle_1_12_0` | 0 / 0 / 113 / 0 byte |

(Số byte lấy từ lab `05_supermart_flow/executors.py` trên Spark 4.0.0. Task 2.2 ứng với `mapId` 13 và Task 2.3 ứng với `mapId` 12, tức `mapId` là mã task chứ không phải số thứ tự partition. Kích thước không tỷ lệ với số dòng vì mỗi đoạn là một khối đã serialize và nén. Hai region trùng partition 2 là ngẫu nhiên của hàm băm trên 2 khóa; với 1.000 region dữ liệu sẽ rải đều.)

*Phân ngăn ở Exchange #2.* Ở đây khóa chia chỉ còn `region`, và ngăn nhận là 4 task của Stage 3 (p0 do Task 3.0, p1 do Task 3.1, p2 do Task 3.2, p3 do Task 3.3):

| Khóa chia (`region`) | Vào ngăn | Dòng (mảnh) lấy từ |
|---|---|---|
| Bac | **p2** | Task 2.1: `(Bac, Banh, 11)`; Task 2.3: `(Bac, Sua, 33)` |
| Nam | **p2** | Task 2.0: `(Nam, Banh, 20)`; Task 2.3: `(Nam, Sua, 19)`, `(Nam, Nuoc, 4)` |
| *(không khóa nào)* | **p0, p1, p3** | rỗng |

Khác Exchange #1, ở đây không còn cộng gộp: các dòng chỉ được chuyển nguyên về ngăn p2, việc xếp hạng làm ở Stage 3.

**Cấu trúc file dữ liệu shuffle của từng task Stage 2** (cùng quy ước với file của Task 1.0 ở S1.d: bốn đoạn theo thứ tự p0, p1, p2, p3):

```
File dữ liệu shuffle của Task 2.0  (shuffle_1_10_0.data, 86 byte)

 +-------------+-------------+--------------------------+-------------+
 | đoạn cho p0 | đoạn cho p1 | đoạn cho p2              | đoạn cho p3 |
 | (rỗng)      | (rỗng)      | (Nam,Banh) = 20.0        | (rỗng)      |
 +-------------+-------------+--------------------------+-------------+
   dành cho T3.0 dành cho T3.1 dành cho T3.2              dành cho T3.3

File dữ liệu shuffle của Task 2.1  (shuffle_1_11_0.data, 86 byte)

 +-------------+-------------+--------------------------+-------------+
 | (rỗng)      | (rỗng)      | (Bac,Banh) = 11.0        | (rỗng)      |
 +-------------+-------------+--------------------------+-------------+

File dữ liệu shuffle của Task 2.2  (shuffle_1_13_0, chỉ có .index; không có dòng nào để ghi)

 +-------------+-------------+--------------------------+-------------+
 | (rỗng)      | (rỗng)      | (rỗng)                   | (rỗng)      |
 +-------------+-------------+--------------------------+-------------+

File dữ liệu shuffle của Task 2.3  (shuffle_1_12_0.data, 113 byte)

 +-------------+-------------+--------------------------+-------------+
 | (rỗng)      | (rỗng)      | (Bac,Sua)  = 33.0        | (rỗng)      |
 |             |             | (Nam,Sua)  = 19.0        |             |
 |             |             | (Nam,Nuoc) =  4.0        |             |
 +-------------+-------------+--------------------------+-------------+
```

Tại sao đoạn p2 của Task 2.3 chứa cả `Bac` lẫn `Nam`: một đoạn là *tất cả dòng có `hash(region) % 4` bằng cùng một giá trị*, nên hai region khác nhau có thể chung đoạn khi trùng giá trị băm. Reduce task của Stage 3 sẽ tách chúng bằng `PARTITION BY region` ở bước Window.

File index của từng file ở trên (giải mã từ lab) cho biết vị trí byte của bốn đoạn: `shuffle_1_10_0.index` và `shuffle_1_11_0.index` là `[0, 0, 0, 86, 86]` (p2 = byte 0..86), `shuffle_1_12_0.index` là `[0, 0, 0, 113, 113]` (p2 = byte 0..113), `shuffle_1_13_0.index` là `[0, 0, 0, 0, 0]`.

*Ghi (write) khác đọc (read) thế nào.* Cùng một Exchange, hai phía làm hai việc khác nhau:

| | Shuffle write (cuối Stage 2) | Shuffle read (đầu Stage 3) |
|---|---|---|
| Chạy ở đâu | Trong map task, tại executor đang giữ dữ liệu | Trong reduce task, tại executor được xếp việc |
| Việc chính | Tính `hash(region) % 4` cho từng dòng, gom theo ngăn, serialize, nén, ghi `.data` + `.index` | Hỏi driver vị trí các đoạn, lấy đoạn p2 của từng map output, giải nén, deserialize, đưa vào Sort/Window |
| Dùng mạng không | Không. Chỉ ghi đĩa cục bộ | Có, nếu đoạn nằm ở executor khác (fetch từ xa); đoạn cùng executor đọc thẳng từ đĩa |
| Chủ động | Ghi xong là xong, không biết ai sẽ đọc | Chủ động kéo dữ liệu (pull) |
| Báo cho driver | Gửi `MapStatus`: file nằm ở executor nào, kích thước từng đoạn | Hỏi `MapOutputTracker` của driver để biết cần lấy ở đâu |
| Khi nào xong | Task kết thúc | Khi đã lấy đủ đoạn từ mọi map output |

Đọc Exchange #2 hoàn toàn giống đọc Exchange #1 (S2.a): reduce task k lấy đoạn pk từ **mọi** map output của stage trước. Khác nhau chỉ ở số map output (3 ở Exchange #1, 4 ở Exchange #2) và khóa chia (`region, product_id` so với `region`). Bỏ qua các đoạn kích thước 0 vì driver đã biết kích thước trước khi reduce task bắt đầu fetch.

### Stage 3: 4 task, chỉ task 3.2 có dữ liệu

**Bước S3: fetch → Sort → `WindowGroupLimit (Final)` → `Window` → `Filter rk <= 2`**

*Fetch.* Task 3.2 phụ trách ngăn p2, nên nó lấy **đoạn p2 của cả 4 file shuffle** do Stage 2 ghi (Exchange #2). Với mỗi file, nó dùng file `.index` để biết đoạn p2 nằm ở byte nào:

| File nguồn | Task Stage 2 ghi | Executor giữ file | Đoạn p2 | Dòng lấy được | Cách đọc |
|---|---|---|---|---|---|
| `shuffle_1_10_0` | Task 2.0 | E1 | 86 byte | `(Nam, Banh, 20)` | đọc đĩa (cùng E1) |
| `shuffle_1_11_0` | Task 2.1 | E0 | 86 byte | `(Bac, Banh, 11)` | fetch qua mạng từ E0 |
| `shuffle_1_12_0` | Task 2.3 | E1 | 113 byte | `(Bac, Sua, 33)`, `(Nam, Sua, 19)`, `(Nam, Nuoc, 4)` | đọc đĩa (cùng E1) |
| `shuffle_1_13_0` | Task 2.2 | E0 | 0 byte | *(không có)* | bỏ qua, đoạn rỗng |

Task 3.2 chạy ở E1 (thực nghiệm): 199 byte local (86 + 113) và 86 byte remote, khớp bảng trên. Tổng cộng nhận **5 dòng** từ 3 task Stage 2; đoạn p0, p1, p3 của các file này (đều rỗng) không ai đọc, và Task 3.0, 3.1, 3.3 chỉ gặp đoạn rỗng của mình.

*Sort theo `region`, `revenue DESC`.* Cột "Lấy từ" cho biết mỗi dòng đi từ task nào của Stage 2:

| region | product | revenue | Lấy từ (task Stage 2 / file, đoạn p2) | rk | Giữ? |
|---|---|---|---|---|---|
| Bac | Sua | 33.0 | Task 2.3 / `shuffle_1_12_0` | 1 | Giữ |
| Bac | Banh | 11.0 | Task 2.1 / `shuffle_1_11_0` | 2 | Giữ |
| Nam | Banh | 20.0 | Task 2.0 / `shuffle_1_10_0` | 1 | Giữ |
| Nam | Sua | 19.0 | Task 2.3 / `shuffle_1_12_0` | 2 | Giữ |
| Nam | Nuoc | 4.0 | Task 2.3 / `shuffle_1_12_0` | 3 | Loại (rk > 2) |

Hai dòng của region `Bac` đến từ hai task khác nhau (2.3 và 2.1), ba dòng của `Nam` đến từ hai task (2.0 và 2.3). Chính vì vậy Exchange #2 là bắt buộc: chỉ khi gom về cùng Task 3.2 thì mới xếp hạng được `rk` trên đủ dòng của mỗi region.

Task 3.0, 3.1, 3.3 nhận phân vùng rỗng và kết thúc ngay. Task 3.2 trả/ghi 4 dòng kết quả → **đúng bảng đáp án ở 0.3**.

> Một điểm hay bị hiểu nhầm: **tất cả region về cùng một task ở stage 3**, nên với window `PARTITION BY region` mà có vài region lớn thì tải dồn vào ít task. Đó là gốc của *data skew* (xem 2.2 V3 và 1.10).

### Trạng thái trên từng executor qua các stage

Lab `05_supermart_flow/executors.py` chạy cùng truy vấn với **2 executor thật** (`local-cluster[2,2,1024]`: mỗi executor là một JVM riêng, 2 core, có thư mục đĩa riêng) và lấy số liệu từ REST API của driver. Stage 4 trong lab là job broadcast `stores`; Stage 5, 6, 7 lần lượt là Stage 1, 2, 3 của tài liệu. `TID` là mã task do driver cấp, đồng thời là `mapId` trong tên file shuffle.

| Task | TID | Executor | Ghi shuffle | Đọc shuffle (local / remote) |
|---|---|---|---|---|
| 1.0 | 7 | E1 | 186 B, 3 dòng (`shuffle_0_7_0`) | không |
| 1.1 | 8 | E0 | 186 B, 3 dòng (`shuffle_0_8_0`) | không |
| 1.2 | 9 | E1 | 276 B, 4 dòng (`shuffle_0_9_0`) | không |
| 2.0 | 10 | E1 | 86 B (`shuffle_1_10_0`) | 86 B / 86 B |
| 2.1 | 11 | E0 | 86 B (`shuffle_1_11_0`) | 0 / 172 B |
| 2.2 | 13 | E0 | không có dòng | không có gì để đọc |
| 2.3 | 12 | E1 | 113 B (`shuffle_1_12_0`) | 204 B / 100 B |
| 3.0 / 3.1 / 3.3 | 15 / 16 / 17 | E1 / E0 / E0 | không | không có gì để đọc |
| 3.2 | 14 | E1 | không (trả kết quả về driver) | 199 B / 86 B |

Diễn biến theo thời gian, tính theo vị trí file đã ghi (E0 và E1 là hai executor):

```
 Sau Stage 1 (3 task)
   E1: shuffle_0_7_0.{data,index}   shuffle_0_9_0.{data,index}      <- Task 1.0, 1.2 ghi vào đĩa E1
   E0: shuffle_0_8_0.{data,index}                                   <- Task 1.1 ghi vào đĩa E0
   Driver: MapOutputTracker nhớ  shuffle 0: map7@E1, map8@E0, map9@E1 + kích thước từng đoạn

 Stage 2 (4 task): mỗi task lấy đoạn pk của map7, map8, map9
   Task 2.0 @E1: đoạn p0 của map9 (cùng E1, đọc đĩa)  + đoạn p0 của map8 (E0, fetch qua mạng)
   Task 2.1 @E0: đoạn p1 của map7 và map9 (cả hai ở E1, fetch qua mạng)
   Task 2.3 @E1: đoạn p3 của map7 và map9 (đọc đĩa) + đoạn p3 của map8 (fetch qua mạng)
   -> file của Stage 1 VẪN nằm nguyên trên đĩa E0/E1 sau khi Stage 2 đọc xong
   Mỗi task Stage 2 lại ghi file shuffle_1_* vào đĩa executor của nó:
   E1: shuffle_1_10_0, shuffle_1_12_0       E0: shuffle_1_11_0, shuffle_1_13_0 (chỉ .index)

 Stage 3 (4 task): Task 3.2 @E1 lấy đoạn p2 của map10..map13
   map10, map12 ở E1 (đọc đĩa, 86 + 113 = 199 B), map11 ở E0 (fetch qua mạng, 86 B), map13 rỗng (bỏ qua)
   -> kết quả cuối đi thẳng về driver, không có shuffle write
```

Các số `local`, `remote` khớp với bảng vị trí file: ví dụ Task 3.2 chạy ở E1 nên 199 B (86 + 113) là hai file của chính E1 và 86 B là file của E0.

**Thông tin của task 1x còn nằm lại ở executor sau khi task xong không?** Phân biệt theo từng loại:

| Thông tin | Sau khi task 1x kết thúc |
|---|---|
| File shuffle `.data`/`.index` (kết quả của task) | **Còn.** Nằm trên đĩa cục bộ của executor dưới `blockmgr-*/<hash 2 ký tự>/` cho tới khi shuffle không còn được dùng (driver dọn khi RDD/DataFrame bị giải phóng) hoặc ứng dụng kết thúc. Kết quả lab giữ lại file nhờ `spark.shuffle.service.removeShuffle=false` |
| Bản broadcast của `stores` | **Còn** trong bộ nhớ/BlockManager của executor, các task sau dùng lại |
| Bảng băm của `partial_sum`, buffer Scan/Filter/Join | **Mất.** Bộ nhớ của task được giải phóng khi task kết thúc |
| Metric của task (thời gian chạy, byte ghi, số dòng) | Gửi về driver cùng kết quả task (hiển thị ở Spark UI/REST); driver giữ, executor không cần giữ |
| `MapStatus` (file nằm ở executor nào, kích thước từng đoạn) | **Nằm ở driver** (`MapOutputTracker`), không nằm trong executor |
| Log của task | Ghi vào log chung của executor (stdout/stderr), một file cho cả executor chứ không có file riêng cho từng task. Trong log có các dòng dạng `Running task 0.0 in stage 5.0 (TID 7)` và `Finished task 0.0 in stage 5.0 (TID 7)` |

(Mục "Log của task" và việc dọn file mô tả cơ chế của Spark; lab chỉ đo vị trí file, kích thước và số block đọc.)

**Hệ quả.** Task 2x không đọc "kết quả từ task 1x" qua driver. Nó hỏi driver *file nằm ở đâu*, rồi lấy trực tiếp từ đĩa của executor đã chạy task 1x (cùng máy thì đọc đĩa, khác máy thì fetch qua mạng). Vì vậy:

- Executor chạy xong task 1x vẫn phải **sống** để phục vụ file cho Stage 2. Nếu E1 chết giữa Stage 1 và Stage 2, các file `shuffle_0_7_0` và `shuffle_0_9_0` mất theo, reduce task báo `FetchFailed`, driver chạy lại đúng các map task đã mất (xem 1.9).
- Với external shuffle service hoặc push-based shuffle (3.2+), file có thể được phục vụ khi executor đã thoát; đây là lý do dynamic allocation có thể thu hồi executor mà không mất shuffle.
- Executor không giữ trạng thái của job ngoài các file shuffle, broadcast, cache; mỗi task chỉ mang theo nhận (plan đã serialize + số partition + vị trí shuffle) rồi chạy.

## 1.8 Tổng hợp luồng dữ liệu trên một hình

```
   S3 files                     STAGE 1 (3 task)                          STAGE 2 (4 task)                  STAGE 3 (4 task)
 ┌─────────┐   scan+filter   ┌───────────────────┐  shuffle #1       ┌──────────────────────┐ shuffle #2  ┌────────────────────┐
 │ part-0  │ ──────────────► │ T1.0  3→ 3 dòng   │──┐  hash(region,   │ T2.0 (Nam,Banh)=20   │──┐ hash     │ T3.0 rỗng          │
 │ 4 dòng  │   (loại đơn 3)  │ partial: 3 khóa   │  │   product)%4    │ T2.1 (Bac,Banh)=11   │  │ (region) │ T3.1 rỗng          │
 ├─────────┤                 ├───────────────────┤  ├──────────────►  │ T2.2 rỗng            │  ├───────►  │ T3.2 sort+rank+lọc │──► 4 dòng
 │ part-1  │ ──────────────► │ T1.1  3 dòng      │  │                 │ T2.3 (Bac,Sua)=33    │  │          │      → KẾT QUẢ     │
 │ 4 dòng  │  (loại đơn 11)  │ partial: 3 khóa   │──┤                 │      (Nam,Nuoc)=4    │──┘          │ T3.3 rỗng          │
 ├─────────┤                 ├───────────────────┤  │                 │      (Nam,Sua)=19    │             └────────────────────┘
 │ part-2  │ ──────────────► │ T1.2  4 dòng      │──┘                 └──────────────────────┘
 │ 4 dòng  │                 │ partial: 4 khóa   │
 └─────────┘                 └───────────────────┘
     stores (1 file) ──► Stage 0 ──► broadcast tới mọi executor (dùng trong join ở Stage 1)

 Khối lượng dữ liệu: 12 → 10 (filter) → 10 (join) → 10 (partial) → 5 (final sum) → 5 → 4 (limit+filter)
```

## 1.9 Khi có sự cố: chịu lỗi bằng lineage

Kịch bản: Stage 2 đang chạy thì **Executor 2** (đang giữ shuffle file của Task 1.2) chết.

```
 Task 2.x cố fetch block của T1.2 trên Executor 2 ──► FetchFailed
   Driver: đánh dấu map output của T1.2 là mất
   DAGScheduler: chạy lại CHỈ Task 1.2 (đọc lại part-2, lọc, join, partial_sum, ghi lại shuffle file)
   Các task 2.x còn lại tiếp tục từ các shuffle file còn sống của T1.0 và T1.1
```
Spark không lưu kết quả trung gian ở đâu cả; nó **tính lại từ công thức** (lineage). Đó là lý do shuffle file nằm trên đĩa executor là điểm yếu: mất chúng thì phải chạy lại stage cha.

## 1.10 [F] AQE: vòng phản hồi bằng số liệu thống kê khi chạy

Từ 1.4 đến 1.9, kế hoạch (plan) được chốt **trước khi chạy**: 3 stage, Stage 2 và Stage 3 mỗi stage 4 task vì `spark.sql.shuffle.partitions = 4`. Con số 4 này là phỏng đoán, Spark chưa biết dữ liệu thật lớn bao nhiêu. **AQE (Adaptive Query Execution)** thay phỏng đoán bằng số đo: chạy xong từng stage, đọc kích thước thật của dữ liệu vừa shuffle rồi mới quyết định cách chạy stage kế tiếp. AQE bật mặc định từ 3.2 nên các lab chạy mặc định đều ở chế độ này.

Phần này đi theo đúng các stage, task và file shuffle của 1.7, chỉ thêm vào *các quyết định của AQE ở giữa các stage*. Số liệu lấy từ lab `05_supermart_flow/aqe.py` (Spark 4.0.0, 2 executor thật như 1.7).

### 1.10.1 AQE chạy ở đâu và dựa vào đâu

- **Chạy ở driver**, không phải ở executor. Executor vẫn chỉ chạy task như cũ và không biết AQE tồn tại.
- **Cắt plan thành các query stage tại mỗi Exchange.** Plan cuối cùng của truy vấn có 4 query stage: `BroadcastQueryStage 0` (build bảng `stores`), `ShuffleQueryStage 1` (Exchange #1), `ShuffleQueryStage 2` (Exchange #2), `ResultQueryStage 3` (Stage 3, ra kết quả).
- **Số liệu AQE dùng chính là `MapStatus` mà map task báo về driver ở bước shuffle write** (xem S1.d và S2.c): kích thước từng đoạn p0..p3 của từng file. Cộng các đoạn cùng số của mọi file là có kích thước thật của từng reduce partition. Không cần quét lại dữ liệu.
- **Vòng lặp:** chạy các query stage lá, chờ xong, đọc kích thước thật, tối ưu lại phần plan chưa chạy, rồi chạy query stage kế tiếp.

**AQE không chia lại dữ liệu đã ghi.** Shuffle write luôn diễn ra trước khi AQE có số liệu, nên các file `.data`/`.index` vẫn chia 4 ngăn theo `hash(khóa) % 4` như S1.d. AQE chỉ đổi **phía đọc**: thay vì mỗi reduce task đọc đúng một đoạn pk từ mỗi file, một reduce task được giao một dải đoạn liền kề (ví dụ p0 đến p3) và đọc lần lượt từng đoạn trong dải đó từ mọi file. Bằng chứng trong lab: ba file Exchange #1 có kích thước giống hệt khi bật hay tắt AQE (186 / 186 / 276 byte), node `Exchange` vẫn báo `number of partitions=4`, và chỉ node `AQEShuffleRead` báo số partition đã gộp. Kết quả vẫn đúng vì cùng một khóa luôn nằm trong cùng một ngăn, nên dù một task đọc nhiều ngăn thì mọi mảnh của khóa đó vẫn về cùng một task; `HashAggregate` gom bằng bảng băm theo khóa nên không phụ thuộc ngăn nguồn.

```
 Driver (AQE)                                   Executor
 ------------                                   --------
 1. chạy query stage 0 (broadcast) + 1  ------> Task 1.0 / 1.1 / 1.2 ghi shuffle_0_7/8/9
 2. nhận MapStatus: kích thước p0..p3   <------ (báo cùng lúc task kết thúc)
 3. [Điểm quyết định A] tối ưu lại plan
 4. chạy query stage 2 với số task mới  ------> Stage 2 (1 task thay vì 4)
 5. nhận MapStatus của Exchange #2      <------
 6. [Điểm quyết định B] tối ưu lại plan
 7. chạy query stage 3 với số task mới  ------> Stage 3 (1 task thay vì 4)
```

### 1.10.2 Điểm quyết định A: sau Stage 1, trước Stage 2

**Số liệu AQE nhận được.** Kích thước đoạn của 3 file Exchange #1 (byte, từ `.index`, xem S1.d):

| Reduce partition | Từ `shuffle_0_7_0` (Task 1.0) | Từ `shuffle_0_8_0` (Task 1.1) | Từ `shuffle_0_9_0` (Task 1.2) | **Tổng** |
|---|---|---|---|---|
| p0 | 0 | 86 | 86 | **172** |
| p1 | 86 | 0 | 86 | **172** |
| p2 | 0 | 0 | 0 | **0** |
| p3 | 100 | 100 | 104 | **304** |
| Cộng | 186 | 186 | 276 | **648** |

**Luật áp dụng: gộp partition nhỏ (`CoalesceShufflePartitions`).** Spark tính kích thước mục tiêu của một partition rồi gộp các partition liền kề cho đến khi chạm mục tiêu. Điều kiện và cấu hình chính (mặc định):

| Cấu hình | Mặc định | Vai trò |
|---|---|---|
| `spark.sql.adaptive.coalescePartitions.enabled` | true | Bật/tắt luật gộp |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64 MB | Kích thước mong muốn của một partition |
| `spark.sql.adaptive.coalescePartitions.minPartitionSize` | 1 MB | Không gộp để ra partition mục tiêu nhỏ hơn mức này |
| `spark.sql.adaptive.coalescePartitions.parallelismFirst` | true | Ưu tiên song song hơn kích thước, nên mục tiêu chặn dưới bởi `minPartitionSize` |

Với số liệu trên, tổng 648 byte còn nhỏ hơn rất nhiều so với mục tiêu (1 MB) nên 4 partition được **gộp thành 1**.

**Kết quả thực nghiệm.** Stage 2 chỉ còn **1 task** (TID 10, chạy ở E0) thay vì 4. Task này đọc **cả 4 đoạn của cả 3 file**: 462 byte local (hai file của E0) + 186 byte remote (một file của E1) = 648 byte, đúng bằng tổng ở bảng trên.

Hệ quả phụ đáng chú ý: do một task thấy toàn bộ dữ liệu, `WindowGroupLimit (Partial)` ở cuối Stage 2 cắt được dòng `(Nam, Nuoc, 4)` ngay tại đây, trước khi shuffle. Khi chạy 4 task (1.7, S2.b) mỗi task chỉ thấy một phần nên chưa cắt được. Số dòng ghi ra Exchange #2 vì thế là **4** thay vì 5 (Task 2.3 trước đó ghi 3 dòng).

### 1.10.3 Điểm quyết định B: sau Stage 2, trước Stage 3

**Số liệu AQE nhận được.** Exchange #2 chỉ có **một file** do 1 task Stage 2 ghi: 137 byte, 4 dòng (`Bac Sua 33`, `Bac Banh 11`, `Nam Banh 20`, `Nam Sua 19`), toàn bộ rơi vào p2 như đã phân tích ở S2.c.

**Luật áp dụng:** cũng là gộp partition. Cả 4 reduce partition cộng lại chỉ 137 byte nên được gộp thành 1.

**Kết quả thực nghiệm.** Stage 3 chỉ còn **1 task** (TID 11, chạy ở E1) thay vì 4: đọc 137 byte từ một file ở E0 (fetch qua mạng) rồi chạy `Sort`, `WindowGroupLimit (Final)`, `Window`, `Filter rk <= 2` và trả 4 dòng đáp án. Ba task rỗng (3.0, 3.1, 3.3) của 1.7 không còn nữa.

### 1.10.4 So sánh trước và sau

| | Không AQE (1.7) | AQE mặc định (thực nghiệm) |
|---|---|---|
| Broadcast `stores` | 1 task | 1 task |
| Stage 1 (scan, join, partial_sum) | 3 task | 3 task, giống hệt (AQE chưa có số liệu để quyết định) |
| Stage 2 (sum cuối, sort, partial limit) | 4 task | **1 task** |
| Stage 3 (window, filter) | 4 task, 3 task rỗng | **1 task** |
| Tổng số task | 12 | **6** |
| File shuffle Exchange #1 | 3 file (`shuffle_0_7..9`) | 3 file, giống hệt |
| File shuffle Exchange #2 | 4 file (`shuffle_1_10..13`, một file rỗng) | **1 file** (137 byte) |
| Dòng ghi qua Exchange #2 | 5 | 4 |
| Kết quả | 4 dòng đáp án | 4 dòng đáp án, giống hệt |

Trong Spark UI/REST ở lần chạy này, stage `5` (Stage 1), `7` (Stage 2) và `10` (Stage 3) có trạng thái COMPLETE; các stage `6`, `8`, `9` có trạng thái SKIPPED. AQE gửi nhiều job nối tiếp nhau và mỗi job nhắc lại các stage đã có shuffle output, nên những stage này hiện ra nhưng không chạy lại task nào.

Plan cuối cùng (`isFinalPlan=true`) thể hiện rõ hai chỗ AQE đã chen vào, ở dòng `AQEShuffleRead coalesced`:

```
AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   ResultQueryStage 3
   +- *(5) Filter (rk <= 2)
      +- Window ...
         +- WindowGroupLimit ... Final
            +- *(4) Sort ...
               +- AQEShuffleRead coalesced             <- điểm quyết định B: 4 partition thành 1
                  +- ShuffleQueryStage 2
                     +- Exchange hashpartitioning(region, 4)
                        +- WindowGroupLimit ... Partial
                           +- *(3) Sort ... 
                              +- *(3) HashAggregate(... sum(amount))
                                 +- AQEShuffleRead coalesced   <- điểm quyết định A: 4 partition thành 1
                                    +- ShuffleQueryStage 1
                                       +- Exchange hashpartitioning(region, product_id, 4)
                                          ...
                                          +- BroadcastQueryStage 0
+- == Initial Plan ==  (giống plan vật lý ở 1.4)
```

Trong REST `/sql`, node `AQEShuffleRead` ở điểm A báo `number of partitions=1`, `number of coalesced partitions=1`, đồng thời node `Exchange` ngay dưới báo `number of partitions=4` (số partition lúc ghi). Hai con số này cho thấy partition được gộp ở phía đọc, còn phía ghi vẫn chia 4 ngăn như cũ (khớp S1.d).

### 1.10.5 Điều kiện thay đổi thì kết quả đổi: thử với mục tiêu nhỏ

Để thấy luật gộp thật sự phụ thuộc vào số liệu và cấu hình, chạy lại với mục tiêu rất nhỏ (`./run.sh 05_supermart_flow/aqe.py spark4 200 1b false`: advisory 200 byte, `minPartitionSize` 1 byte, `parallelismFirst=false`):

| | Mặc định (mục tiêu 1 MB) | Mục tiêu 200 byte |
|---|---|---|
| Stage 2 | 1 task đọc 648 byte | **3 task** đọc 172 / 172 / 304 byte |
| Cách gộp Exchange #1 | p0+p1+p2+p3 thành 1 | p0 riêng, p1 riêng (p2 rỗng gộp vào một ngăn kề), p3 riêng |
| Stage 3 | 1 task | 1 task (dữ liệu toàn nằm ở p2, các ngăn rỗng được gộp vào) |

Ba task Stage 2 đọc đúng các tổng ở bảng 1.10.2: p0 = 172 byte, p1 = 172 byte, p3 = 304 byte. Lúc này kết quả ghi Exchange #2 lại là 3 file với 5 dòng (1 + 1 + 3), vì mỗi task chỉ thấy một phần dữ liệu nên `WindowGroupLimit (Partial)` chưa cắt được dòng nào. Luật không thay đổi, chỉ đầu vào (kích thước thật) và ngưỡng khác nhau.

### 1.10.6 Đổi SortMergeJoin thành BroadcastHashJoin, và luật tách partition lệch

Ví dụ SuperMart không kích hoạt hai luật này (join `stores` đã là broadcast từ đầu). Mục này giải thích riêng luật đổi join, có thực nghiệm bằng lab `05_supermart_flow/join_switch.py` (Spark 4.0.0, `local[2]`, hai bảng 4 dòng).

**Spark chọn join strategy dựa vào kích thước ước lượng.** Khi lập plan (trước khi chạy), Spark ước lượng kích thước của từng phía join. Nếu một phía nhỏ hơn `spark.sql.autoBroadcastJoinThreshold` (10 MB mặc định) thì chọn BroadcastHashJoin, ngược lại thường chọn SortMergeJoin. Nguồn của ước lượng:

| Nguồn đọc | Ước lượng kích thước (lab) | Plan khi AQE tắt |
|---|---|---|
| DataFrame tạo từ RDD (`createDataFrame(rdd, ...)`) | Không biết: `9223372036854775807` (giá trị tối đa, coi như rất lớn) | **SortMergeJoin**: cả hai phía đều có `Exchange hashpartitioning(store_id)` |
| Đọc file Parquet | Biết từ kích thước file: orders 2043 byte, stores 1546 byte | **BroadcastHashJoin** ngay từ plan đầu |

Nghĩa là SortMergeJoin là lựa chọn khi *không biết hoặc không tin* kích thước nhỏ, không phải quy tắc tuyệt đối cho mọi trường hợp "không có thống kê" (hint `BROADCAST` hoặc join không phải bằng nhau sẽ cho kết quả khác). Việc có thống kê không nhất thiết phải qua catalog: đọc thẳng file Parquet đã có kích thước file.

**SortMergeJoin và BroadcastHashJoin khác nhau về dòng dữ liệu:**

| | SortMergeJoin | BroadcastHashJoin |
|---|---|---|
| Shuffle | Có, **cả hai phía** qua `Exchange hashpartitioning(khóa join)`, rồi sort từng phía và merge ở reduce task | Không shuffle phía lớn; phía nhỏ được gom về driver rồi broadcast |
| Dữ liệu đến executor | Mỗi executor chỉ nhận các đoạn thuộc ngăn mình đọc | Mỗi executor nhận **một bản đầy đủ** của bảng nhỏ, giữ trong bộ nhớ dưới dạng bảng băm (`HashedRelation`); mọi task trên executor đó dùng chung bản này |
| Tốn kém | Network, sort, đĩa shuffle | Bộ nhớ của driver và của mọi executor; bảng nhỏ phải thực sự nhỏ |

**SortMergeJoin chia thành 3 stage.** Vì hai phía đều phải shuffle theo khóa join, job có hai stage map (một cho mỗi bảng) và một stage reduce:

```
 Stage map A (bảng orders)   Task: đọc partition, tính hash(store_id) % N, ghi .data + .index   --+
                                                                                                   +--> Stage reduce
 Stage map B (bảng stores)   Task: đọc partition, tính hash(store_id) % N, ghi .data + .index   --+     Task k: lấy đoạn pk của
                                                                                                         CẢ HAI bảng, sort từng
 (hai stage map chạy song song, độc lập)                                                                 phía, merge theo store_id
```

Trong plan của lab, hai stage map là `ShuffleQueryStage 0` và `ShuffleQueryStage 1`, stage reduce là `ResultQueryStage 3`. Cơ chế ghi/đọc file giống hệt Exchange #1 và Exchange #2 ở 1.7: mỗi map task một file `.data` + `.index`, chia N ngăn, reduce task k đọc đoạn pk từ mọi file.

**AQE can thiệp ở khoảng giữa hai stage map và stage reduce.** Nó chờ cả hai stage map xong, nhận kích thước thật của từng phía (từ `MapStatus`, giống 1.10.1) rồi mới quyết định stage reduce chạy thế nào. Khi chuyển sang BroadcastHashJoin:

| | Stage reduce của SortMergeJoin | Stage reduce sau khi AQE đổi |
|---|---|---|
| Hai stage map | Đã chạy | Đã chạy, **không chạy lại**, file `.data` dùng nguyên |
| Phía nhỏ | Mỗi reduce task fetch đoạn pk, sort | Đọc lại shuffle output bằng local reader, gom về driver, broadcast tới mọi executor (`BroadcastQueryStage`) |
| Phía lớn | Mỗi reduce task fetch đoạn pk qua mạng, sort | Mỗi task đọc đoạn shuffle trên chính executor của nó (`AQEShuffleRead local`), tra bảng băm |
| Sort và merge | Có | Không |

Vì shuffle write của cả hai bảng đã diễn ra trước khi AQE có số liệu, AQE không tránh được chi phí đó. Nó chỉ bỏ được sort, merge và việc fetch qua mạng ở stage reduce.

**AQE đổi join khi nào.** Sau khi các query stage lá của hai phía chạy xong, AQE biết kích thước **thật** của từng phía. Nếu một phía nhỏ hơn ngưỡng broadcast thì AQE đổi plan thành BroadcastHashJoin. Kết quả thực nghiệm với DataFrame từ RDD, AQE bật:

```
 Plan đầu:  SortMergeJoin
            :- Exchange hashpartitioning(store_id)       (phía orders)
            +- Exchange hashpartitioning(store_id)       (phía stores)

 Plan cuối: BroadcastHashJoin BuildLeft
            :- BroadcastQueryStage
            :  +- BroadcastExchange
            :     +- AQEShuffleRead local
            :        +- ShuffleQueryStage 0
            :           +- Exchange hashpartitioning(store_id)
            +- AQEShuffleRead local
               +- ShuffleQueryStage 1
                  +- Exchange hashpartitioning(store_id)
```

Hai điểm cần chú ý trong plan cuối:

- **Hai `Exchange` vẫn còn.** Lúc AQE có số liệu thì shuffle write của cả hai phía đã xong, AQE không hủy được. Cái được tiết kiệm là bước sort và bước merge, và việc đọc qua mạng (xem điểm dưới).
- **`AQEShuffleRead local`** (local shuffle reader): khi đã chuyển sang broadcast, task đọc đoạn shuffle trên **chính executor đang chạy** thay vì fetch qua mạng từ mọi executor, vì không cần chia dữ liệu theo khóa join nữa.

Cũng trong thực nghiệm đó: khi đọc Parquet (đã biết kích thước), plan là BroadcastHashJoin từ đầu và AQE không có gì để đổi. Đây là trường hợp của lab `05_supermart_flow/lab.py`.

**Luật tách partition lệch (`OptimizeSkewedJoin`)**

Luật này chỉ tác động ở **shuffle read của SortMergeJoin** (stage reduce), không áp dụng cho việc đọc file nguồn, dataset hay RDD. Phần đọc file nguồn quá lớn do `spark.sql.files.maxPartitionBytes` xử lý, không liên quan AQE. Mô tả dưới đây theo cấu hình của Spark; lab chưa chạy trường hợp lệch vì dữ liệu quá nhỏ (p3 chỉ 304 byte so với ngưỡng 256 MB).

| | |
|---|---|
| Làm gì | Chia task reduce của một partition quá lớn thành nhiều task con chạy song song |
| Điều kiện | Kích thước partition lớn hơn `skewedPartitionFactor` (5) lần median **và** lớn hơn `skewedPartitionThresholdInBytes` (256 MB) |
| Số liệu dùng | `MapStatus` ở driver: kích thước đoạn pk của từng file map (xem S1.d), không đọc nội dung dữ liệu |
| Ở đâu trong flow SuperMart | Chỉ áp dụng cho SortMergeJoin. Truy vấn SuperMart không có SortMergeJoin; skew ở Stage 3 (một region quá lớn) thuộc dạng window/aggregate, luật này không xử lý (xem 2.2 V3) |

**Partition nằm ở file nào.** Một reduce partition không nằm trong một file mà **rải trong mọi file map** của bảng đó, mỗi file chứa một đoạn. Ví dụ ở Exchange #1 của lab, p3 gồm đoạn 100 byte trong `shuffle_0_7_0`, 100 byte trong `shuffle_0_8_0` và 104 byte trong `shuffle_0_9_0` (tổng 304 byte). Driver biết bảng kích thước này nên có thể chia các file map thành các nhóm.

**Ví dụ minh họa (giả định)**: join `orders` với `stores`, partition p3 của `orders` bị lệch. SortMergeJoin có **hai bộ file shuffle**, mỗi bảng một bộ: `orders` có 3 file map `A7`, `A8`, `A9`; `stores` có 2 file map `B1`, `B2`.

Trước khi tách, stage reduce có 4 task; Task 2.3 đọc đoạn p3 của **cả 5 file** (`A7`, `A8`, `A9`, `B1`, `B2`) rồi sort, merge. Sau khi tách, Task 2.3 gốc **không còn**; p3 được thay bằng 3 task con độc lập (chạy song song, có thể ở executor khác nhau):

| Task con của p3 | Phía `orders` (phía lệch, được chia) | Phía `stores` (phía còn lại, được nhân bản) |
|---|---|---|
| Task con 1 | Đoạn p3 của `A7` | Đoạn p3 của **cả `B1` và `B2`** |
| Task con 2 | Đoạn p3 của `A8` | Đoạn p3 của **cả `B1` và `B2`** |
| Task con 3 | Đoạn p3 của `A9` | Đoạn p3 của **cả `B1` và `B2`** |

Stage reduce lúc này có 6 task: Task 2.0, 2.1, 2.2 giữ nguyên và 3 task con thay cho Task 2.3.

- **Phía được chia:** mỗi task con đọc một nhóm file map của phía lệch. AQE nhóm các file sao cho tổng đoạn p3 của mỗi nhóm gần `advisoryPartitionSizeInBytes`; nếu một file rất lớn thì nó đứng riêng một nhóm, các file nhỏ gộp chung. Ở ví dụ, 3 file xấp xỉ nhau nên mỗi task con nhận một file.
- **Phía được nhân bản:** một dòng `orders` thuộc p3 có thể khớp với bất kỳ dòng `stores` nào cùng khóa, và các dòng đó nằm rải trong `B1` và `B2`. Vì vậy **mỗi** task con phải đọc đủ đoạn p3 của mọi file của `stores`. Đoạn p3 của `stores` bị đọc lặp 3 lần, một lần mỗi task con. Đây là cái giá của việc chia đều phía lệch.
- **Hạn chế theo loại join:** chỉ chia được phía "stream" mà kết quả không yêu cầu thấy đủ. Với left outer join chỉ chia được phía trái, vì phía phải phải được thấy đủ để biết dòng trái nào không khớp.

### 1.10.7 Tóm tắt

| Điểm quyết định | Thời điểm | AQE biết | AQE làm | Kết quả trên SuperMart |
|---|---|---|---|---|
| A | Sau Stage 1 | Exchange #1: 648 byte, 4 partition (172 / 172 / 0 / 304) | Gộp partition | Stage 2: 4 task thành 1 |
| B | Sau Stage 2 | Exchange #2: 137 byte, một file | Gộp partition | Stage 3: 4 task thành 1 |
| (không xảy ra) | - | Join đã là broadcast, không có SortMergeJoin | Đổi join, tách partition lệch (xem 1.10.6) | Không đổi |

## 1.11 Quy mô thực tế: cùng flow, số khác

Cột 3 tỷ hóa đơn là ước lượng minh họa dựa trên các giả định ghi ở dưới bảng, không phải kết quả đo.

| Thông số | Ví dụ 12 dòng (đo trong lab) | 3 tỷ hóa đơn, ~300 GB Parquet (ước lượng) |
|---|---|---|
| Input partition (số task Stage 1) | 3 | ~2.400 (300 GB / 128 MB mỗi partition) |
| Số dòng qua Exchange #1 | 10 dòng (3 + 3 + 4 dòng `partial_sum` của 3 task) | Tối đa số task × số khóa mà mỗi task gặp: 2.400 × 5.000 = **12 triệu dòng**, thay vì 3 tỷ |
| Shuffle partition (số reduce task mỗi stage) | 4; AQE gộp còn 1 | 200 (mặc định); AQE gộp theo `advisoryPartitionSizeInBytes` (64 MB) nên thường ít hơn 200 |
| Tổng số task (không tính job broadcast) | 3 + 4 + 4 = 11 (thêm 1 task broadcast là 12) | ~2.400 + 200 + 200 = ~2.800; Stage 2 và 3 giảm khi AQE bật |
| Điểm nghẽn | Không có | Stage 1 (đọc I/O); skew ở Stage 3 nếu vài region quá lớn |

Giải thích hai dòng hay gây nhầm:

- **Số dòng qua Exchange #1** là số dòng mà các task Stage 1 ghi vào file shuffle. Vì `partial_sum` gộp theo khóa trong từng task trước khi ghi (S1.c), mỗi task chỉ ghi tối đa một dòng cho mỗi khóa `(region, product_id)` nó gặp. Số dòng này chỉ phụ thuộc số task và số khóa, không phụ thuộc số dòng nguồn. Trong lab: 10 dòng ghi ra (khớp `shuffle records written=10`) từ 10 dòng sau filter của 3 task. Với dữ liệu thật nhiều dòng trùng khóa, mức giảm lớn hơn nhiều.
- **Tổng số task** là tổng task của ba stage, vì mỗi stage chạy số task bằng số partition của nó (Stage 1: số input partition; Stage 2 và 3: số shuffle partition).

Giả định của cột 3 tỷ dòng: 5 region × 1.000 sản phẩm = 5.000 khóa; partition input 128 MB (`spark.sql.files.maxPartitionBytes` mặc định); `spark.sql.shuffle.partitions` mặc định 200.

---

# PHẦN 2: Spark 3.x làm gì trên cùng ví dụ

## 2.0 Trả lời trước: 3.x có phải là core flow của Phần 1 cộng thêm vài bước không?

Gần như đúng. Các lab của Phần 1 chạy được trên cả Spark 3.5.5 và 4.0.0 và cho **cùng số liệu**: cùng optimized plan (sau khi chuẩn hóa ID cột), cùng 3 file shuffle Exchange #1 (186 / 186 / 276 byte), cùng số task khi bật AQE (3, 1, 1 và 1 task broadcast), cùng 4 dòng đáp án. Nghĩa là toàn bộ khung `Parse → Analyze → Optimize → Physical → DAG → Stage → Task → Shuffle` ở Phần 1 **chính là khung của 3.x**; không có một "luồng 3.x" tách riêng.

Cái 3.x thêm vào khung đó thuộc ba loại, và chỉ loại đầu là "thêm một bước" đúng nghĩa:

| Loại | Ý nghĩa | Ví dụ |
|---|---|---|
| Thêm điểm quyết định mới | Xuất hiện một bước chưa từng có trong flow | AQE: driver dừng giữa các stage để đọc số liệu thật và đổi plan |
| Thêm cách làm mới ở bước có sẵn | Bước vẫn ở chỗ cũ, bên trong làm khác | DPP (Dynamic Partition Pruning) và runtime filter ở bước scan; `WindowGroupLimit` ở bước window; push-based shuffle ở bước shuffle |
| Đổi hạ tầng hoặc giá trị mặc định | Flow giữ nguyên, độ bền và an toàn thay đổi | Node decommissioning, ANSI, Spark Connect |

Phần này vẽ lại flow end to end, đánh dấu các vấn đề V1 đến V9 ngay trên flow, rồi với mỗi vấn đề chỉ ra 3.x giải quyết ở đâu và tại sao. Quy ước nguồn thông tin như đầu tài liệu: không nhãn là kết quả thực nghiệm; nhãn *Theo release notes* là chưa tái hiện.

Mỗi vấn đề có một khối **Hình dung đời thực**, dùng lại văn phòng kế toán của SuperMart ở [01-overview](01-overview.md) (kế toán trưởng là driver, nhân viên là executor/task, thùng hóa đơn là partition, tờ A4 danh mục là broadcast, hộp dán nhãn là shuffle).

## 2.1 Flow end to end của Phần 1 với các điểm vấn đề

```
 CLIENT              DRIVER                                                       EXECUTOR E0 / E1
 ------              ------                                                       ----------------
 spark.sql(...)      Parse -> Analyze -> Optimize -> Physical plan -> DAG
   (V9 cổng vào)       (V7 cast lỗi)    (V4 lọc runtime)  (V2 chọn join)
        |                                                    |
        |                                                    v
        |            Stage 0: build bảng stores -----------------------------> broadcast về E0, E1
        |
        |            Stage 1 (3 task) -----------------------------------------> T1.0, T1.1, T1.2
        |                                                                          scan + filter    <- V4 đọc thừa ở scan
        |                                                                          BroadcastHashJoin
        |                                                                          partial_sum
        |                                                                          SHUFFLE WRITE #1 -> shuffle_0_7/8/9 (đĩa E0/E1)
        |                                                                                              V6 executor mất => mất file
        |            ---- Điểm quyết định A (AQE) ---- V1 số partition, V2 đổi join, V3 skew
        |
        |            Stage 2 (4 task, hoặc 1 nếu AQE gộp) --------------------> T2.0..T2.3
        |                                                                          SHUFFLE READ #1  <- V5 chi phí fetch
        |                                                                          sum cuối, sort
        |                                                                          WindowGroupLimit (Partial)   <- V3
        |                                                                          SHUFFLE WRITE #2 -> shuffle_1_10..13
        |            ---- Điểm quyết định B (AQE) ---- V1
        |
        |            Stage 3 (4 task, hoặc 1) --------------------------------> T3.x
        |                                                                          SHUFFLE READ #2  <- V5
        |                                                                          Window, Filter rk <= 2
        v                                                                          -> 4 dòng kết quả
   kết quả <---------------------------------------------------------------------
                                                                           V8: cùng pipeline nhưng dữ liệu đến liên tục
```

Khối lượng dữ liệu theo flow (xem 1.8): 12 → 10 (filter) → 10 (join) → 10 (partial) → 5 (sum cuối) → 4 (limit + filter).

## 2.2 Từng vấn đề trên flow và cách 3.x giải quyết

### V1. Số partition sau shuffle là phỏng đoán

> **Hình dung đời thực.** Văn phòng có quy định cứng: "luôn chuẩn bị 4 hộp dán nhãn ở bàn nhận cuối". Hôm nay chỉ có 5 tờ giấy cộng tạm, nhưng 4 nhân viên vẫn phải ngồi vào 4 bàn, 3 người ngồi không. Từ 3.x, kế toán trưởng chờ các nhân viên cộng tạm xong, đi xem chồng giấy trong các hộp chỉ cao vài trang rồi nói: "Một người xử lý hết là đủ, gộp 4 hộp thành một chỗ ngồi". Giấy trong hộp không bị đổ sang hộp khác, chỉ có **người ngồi đọc** là thay đổi (một người đọc nhiều hộp).

**Vấn đề (Stage 2 và Stage 3).** Số task của Stage 2 và 3 lấy từ `spark.sql.shuffle.partitions` = 4, được chốt trước khi chạy và không liên quan khối lượng dữ liệu. Với 12 dòng, 3 trong 4 task của Stage 3 rỗng; ở quy mô 3 tỷ dòng (1.11), 200 partition cố định có thể quá ít (task khổng lồ) hoặc quá nhiều (task li ti).

**3.x giải quyết.** *AQE* (3.0, bật mặc định từ 3.2): luật gộp partition nhỏ.

| | |
|---|---|
| Ở đâu | Ở driver, giữa hai stage (điểm quyết định A và B); chỉ đổi phía **đọc**, file đã ghi giữ nguyên (xem 1.10.1) |
| Tại sao | Sau shuffle write, driver có kích thước thật của từng reduce partition từ `MapStatus` nên không cần phỏng đoán |
| Kết quả đo trên 3.5.5 | Stage 2 còn 1 task (đọc 462 B local + 186 B remote = 648 B), Stage 3 còn 1 task; tổng 6 task thay vì 12; 3 file Exchange #1 vẫn 186 / 186 / 276 byte, giống hệt 4.0.0 |

Chi tiết từng điểm quyết định, điều kiện và cấu hình: xem 1.10.2 đến 1.10.5.

### V2. Cách join được chọn bằng ước lượng lúc lập plan

> **Hình dung đời thực.** Kế toán trưởng nhận hai chồng sổ nhưng không ai ghi chú chồng nào dày. Vì không biết, ông chọn cách an toàn: bắt cả hai chồng xếp theo mã cửa hàng, chia vào hộp cho từng bàn, mỗi bàn sắp thứ tự rồi so từng cặp (SortMergeJoin). Hộp chia xong, ông mới thấy chồng "danh mục cửa hàng" chỉ có 4 tờ. Ông liền photo 4 tờ phát cho mọi bàn, để mỗi nhân viên cầm tờ A4 tra thẳng trên chồng hóa đơn mình có, khỏi phải sắp thứ tự (BroadcastHashJoin). Hộp đã chia thì vẫn nằm đó, nhưng bước sắp xếp và so cặp được bỏ.

**Vấn đề (bước chọn join ở Physical plan).** Spark chọn BroadcastHashJoin hay SortMergeJoin bằng kích thước **ước lượng**. DataFrame tạo từ RDD không có thống kê nên ước lượng là giá trị tối đa (`9223372036854775807`), Spark chọn SortMergeJoin với hai `Exchange` và sort, dù thực tế hai bảng chỉ 4 dòng.

**3.x giải quyết.** *Join hints* (3.0: `BROADCAST`, `MERGE`, `SHUFFLE_HASH`, `SHUFFLE_REPLICATE_NL`) cho người viết truy vấn ép cách join, và *AQE đổi join* (3.0) sửa lại sau khi có kích thước thật.

| | |
|---|---|
| Ở đâu | Giữa hai stage map và stage reduce của SortMergeJoin, ở driver (xem 1.10.6) |
| Tại sao | Hai stage map đã chạy xong nên kích thước thật của từng phía đã biết; nếu một phía nhỏ hơn `autoBroadcastJoinThreshold` thì stage reduce được thay bằng BroadcastHashJoin |
| Kết quả đo trên 3.5.5 | DataFrame từ RDD, AQE tắt: SortMergeJoin; AQE bật: plan đầu SortMergeJoin, plan cuối BroadcastHashJoin. Đọc Parquet: BroadcastHashJoin từ đầu (ước lượng 1939 và 1464 byte). Hai `Exchange` vẫn còn vì shuffle write đã xảy ra; được tiết kiệm là sort, merge và fetch qua mạng (nhờ `AQEShuffleRead local`) |

### V3. Skew: một task gánh gần hết dữ liệu

> **Hình dung đời thực.** Khu Bắc bán chạy gấp 50 lần khu Nam, và cuối cùng chỉ **một** nhân viên xếp hạng sản phẩm cho cả Bắc, nên người này làm mãi trong khi mọi người đứng đợi. Có hai cách gỡ. **Cách 1 (3.5, `WindowGroupLimit`):** trước khi chuyển sổ cho người xếp hạng, nhân viên ở bàn trước đã gạch sẵn: trong sổ của mình, mỗi khu chỉ giữ 2 sản phẩm cao nhất, vì sản phẩm hạng 3 trở xuống trong sổ của mình chắc chắn không lọt top 2 của cả khu. Người xếp hạng cuối chỉ nhận vài dòng từ mỗi nhân viên, dù Bắc lớn đến đâu. **Cách 2 (3.0, skew join):** chia chồng sổ Bắc cho nhiều người đọc, mỗi người cũng được phát bản photo đầy đủ phía còn lại để so; nhưng cách này chỉ dùng khi hai chồng được ghép bằng SortMergeJoin, không dùng được cho bước xếp hạng này.

**Vấn đề (Stage 3).** Window `PARTITION BY region` đưa toàn bộ dòng của một region về một task (S2.c, S3). Nếu region Bac lớn gấp 50 lần Nam thì Task 3.2 xử lý gần hết dữ liệu và cả job chờ nó.

**3.x giải quyết bằng hai công cụ, mỗi công cụ một phạm vi:**

| Công cụ | Version | Ở đâu | Áp dụng cho truy vấn này? |
|---|---|---|---|
| `OptimizeSkewedJoin` của AQE | 3.0 | Stage reduce của SortMergeJoin; tách partition lệch thành các task con (xem 1.10.6) | Không: truy vấn SuperMart không có SortMergeJoin, còn skew của window thuộc loại khác |
| `WindowGroupLimit` | 3.5 | Bước `Window` cho `row_number() <= 2`: thêm một tầng `Partial` **trước shuffle #2**, mỗi task Stage 2 chỉ giữ tối đa 2 dòng cho mỗi region | Có: xuất hiện trong plan 3.5.5 dưới dạng `WindowGroupLimit ... Partial` và `Final` |

Tại sao `WindowGroupLimit` giúp: số dòng qua Exchange #2 bị chặn ở (số task Stage 2) × (số region) × 2, **không phụ thuộc dữ liệu lệch bao nhiêu**. Với region Bac khổng lồ, Task 3.2 vẫn nhận mọi region nhưng chỉ nhận vài dòng từ mỗi task Stage 2 thay vì hàng triệu dòng.

Đo trên 3.5.5: khi AQE gộp Stage 2 thành 1 task, `WindowGroupLimit (Partial)` cắt `(Nam, Nuoc, 4)` ngay trước shuffle: Exchange #2 ghi 4 dòng thay vì 5. Khi Stage 2 có nhiều task, mỗi task chỉ thấy một phần dữ liệu nên ở ví dụ này chưa cắt được dòng nào; hiệu quả thật sự chỉ rõ ở dữ liệu lớn.

### V4. Đọc thừa ở bước scan

> **Hình dung đời thực.** Giám đốc chỉ hỏi khu Bắc. Danh mục cho biết khu Bắc gồm cửa hàng S1 và S2. Nếu kho xếp thùng theo từng cửa hàng, kế toán trưởng tra danh mục **trước khi** cử nhân viên đi kho, nên họ chỉ khiêng thùng S1 và S2, không khiêng S3, S4 (DPP). Nếu kho không xếp theo cửa hàng, ông đưa mỗi nhân viên một "tờ lọc" ghi các mã cửa hàng khu Bắc: cầm từng hóa đơn đối chiếu, hóa đơn có mã không có trong tờ thì loại ngay tại bàn, khỏi phải chuyển đi gom rồi mới bỏ (runtime bloom filter).

**Vấn đề (Stage 1, bước S1.a và S1.b).** Stage 1 đọc mọi file của `orders`, lọc theo ngày, rồi mới join. Nếu truy vấn chỉ cần các cửa hàng ở region Bac (lọc trên `stores`), phần lớn dữ liệu `orders` vừa đọc vừa shuffle đều bị bỏ.

**3.x giải quyết.** DPP *theo release notes*; runtime bloom filter đã đo trên 3.5.5 và 4.1.4 ở N6a (200.000 xuống 20.000 dòng qua shuffle, trên dữ liệu dựng riêng). Cả hai dùng kết quả của phía nhỏ để lọc phía lớn **trong lúc chạy**:

| Tính năng | Version | Ở đâu | Tại sao |
|---|---|---|---|
| Dynamic Partition Pruning (DPP) | 3.0 | Trước scan `orders` | Kết quả lọc `stores` (ví dụ `region = 'Bac'` còn S1 và S2) được dùng để bỏ qua các partition `orders` của `store_id` khác, nên không đọc chúng |
| Runtime bloom filter | 3.3 (bật mặc định từ 3.4, theo release notes: SPARK-38841) | Trước shuffle của phía lớn | Dựng bloom filter từ `store_id` của phía nhỏ sau khi lọc rồi áp lên scan `orders`, loại các dòng chắc chắn không khớp trước khi shuffle |

Điều kiện: DPP (cắt tỉa partition động) cần `orders` được partition theo khóa join và có bộ lọc trên `stores`. Truy vấn SuperMart không có bộ lọc nào trên `stores` nên **không kích hoạt** hai tính năng này.

### V5. Chi phí fetch shuffle

> **Hình dung đời thực.** Ở bước gom, mỗi nhân viên phải đi đến từng bàn đồng nghiệp lấy một mẩu giấy nhỏ dành cho mình. Với 3 nhân viên và 4 hộp chỉ là 12 chuyến, nhưng với 2.400 nhân viên và 200 hộp là 480.000 mẩu giấy lẻ. **Host-local (3.1):** nhân viên cùng phòng lấy thẳng từ ngăn kéo cạnh mình, không qua tiếp tân. **Push-based (3.2):** ngay lúc ghi, người ghi đã bỏ các mẩu cùng nhãn vào chung một túi lớn đặt ở bàn đích; người nhận chỉ lấy vài túi lớn thay vì hàng trăm mẩu.

**Vấn đề (Stage 2 và 3, bước shuffle read).** Mỗi reduce task phải lấy một đoạn từ **mọi** file map. Ví dụ 3 file × 4 partition = 12 lần đọc nhỏ. Ở quy mô 2.400 map task × 200 reduce partition (1.11) là 480.000 block rất nhỏ. Trong lab: Task 2.1 đọc 172 byte từ 2 block remote, Task 3.2 đọc 199 byte local và 86 byte remote.

**3.x giải quyết.** *Theo release notes.*

| Tính năng | Version | Ở đâu | Tại sao |
|---|---|---|---|
| Host-local shuffle read | 3.1 | Shuffle read | Block nằm cùng host được đọc thẳng từ đĩa, không đi qua shuffle service |
| Push-based shuffle | 3.2 | Giữa shuffle write và shuffle read | Block của cùng một reduce partition được đẩy và gộp lại ở node đích, nên reduce task đọc ít block lớn thay vì nhiều block nhỏ; dữ liệu cũng không còn gắn với executor đã ghi |

### V6. Executor chết giữa hai stage

> **Hình dung đời thực.** Nhân viên E1 nghỉ việc và mang theo tủ hồ sơ đã chia hộp của mình (`shuffle_0_7_0` và `shuffle_0_9_0`). Người nhận hộp tìm không thấy, kế toán trưởng phải giao hai xấp của E1 cho người khác làm lại từ đầu. Với **node decommissioning (3.1)**, E1 được báo trước "cuối tuần phòng bị thu hồi" (máy spot): trước khi đi, anh chuyển tủ hồ sơ sang bàn đồng nghiệp, nên không ai phải làm lại.

**Vấn đề (1.9).** Nếu E1 mất sau Stage 1, các file `shuffle_0_7_0` và `shuffle_0_9_0` nằm trên đĩa E1 mất theo. Reduce task báo `FetchFailed` và driver phải chạy lại Task 1.0 và 1.2.

**3.x giải quyết.** *Theo release notes.* *Node decommissioning* (3.1, Kubernetes và Standalone): khi node bị thu hồi **có báo trước** (spot hoặc preemption), executor chuyển các file shuffle và block đã cache sang executor khác trước khi rời đi, nên không phải chạy lại các map task. Push-based shuffle (V5) cũng giữ bản sao đã gộp ở node khác. Với executor chết đột ngột không báo trước, cơ chế chạy lại bằng lineage của 1.9 vẫn là cách phục hồi.

### V7. Dữ liệu bẩn âm thầm thành NULL

> **Hình dung đời thực.** Hóa đơn 13 ghi "N/A" ở ô số tiền. Nhân viên 3.x coi ô đó là trống, bỏ qua rồi ghi tổng 22.0, không báo cho ai. **ANSI** là quy định mới: gặp ô không đọc được, nhân viên dừng lại và hỏi "Hóa đơn 13 ghi N/A, tôi làm sao?". **`try_cast`** là lệnh chủ động: "nếu không đọc được thì coi như trống, tôi chấp nhận". Ở 3.x quy định này có nhưng mặc định tắt.

**Vấn đề (bước Analyze và phép cast trong Project).** Giả sử đơn 13 có `amount = "N/A"`. `SELECT sum(CAST(amount_str AS DOUBLE))` ra **22.0** trên 3.5.5 (lab `05_supermart_flow/extras.py`): dòng lỗi thành NULL một cách âm thầm và bị bỏ khỏi tổng. Tổng sai nhưng không có báo lỗi nào.

**3.x giải quyết.** *Theo release notes* cho cơ chế bên dưới; hành vi mặc định 22.0 ở trên là kết quả đo.

| Tính năng | Version | Ở đâu | Tại sao |
|---|---|---|---|
| ANSI mode (`spark.sql.ansi.enabled`) | 3.0 opt-in, GA 3.2 nhưng **tắt mặc định** | Phép cast và số học ở runtime | Báo lỗi thay vì trả NULL khi cast không hợp lệ |
| `try_cast`, `try_add`, `try_divide` | 3.2 | Người viết truy vấn chọn từng chỗ | Cho phép chủ động chấp nhận NULL ở đúng chỗ cần |

Vì ANSI tắt mặc định ở 3.x, người dùng không bật cờ này vẫn nhận kết quả sai âm thầm. Mục N3a ở Phần 3 mô tả việc 4.0 đảo giá trị mặc định.

### V8. Cùng logic cho dữ liệu đến liên tục

> **Hình dung đời thực.** Hóa đơn không đến theo thùng một lần mà chạy trên băng chuyền liên tục. Kế toán giữ một cuốn sổ cộng dồn theo khu vực (state) và mỗi lô hóa đơn mới trên băng chuyền được cộng thêm vào sổ. Sổ nhỏ thì để ngăn kéo (bộ nhớ); sổ dày thì để trong tủ hồ sơ có chỉ mục (**RocksDB**, 3.2). **Session window** gom các lần mua của một khách vào một "lượt mua" nếu không ngưng quá 30 phút.

**Vấn đề.** `orders` không còn là 3 file cố định mà đến liên tục từ Kafka.

**3.x giải quyết.** *Structured Streaming* chạy lại đúng pipeline này cho mỗi micro-batch (flow chi tiết, checkpoint, state và số đo thật trên 3.5.5: mục N9 ở Phần 3, dùng chung cho 3.x và 4.x). Phần `partial_sum` và `sum` thành phép toán có **state**: tổng tạm theo `(region, product_id)` được giữ giữa các batch. 3.2 thêm state store RocksDB (state lớn không còn nằm trọn trong bộ nhớ) và session window; 3.3 thêm `Trigger.AvailableNow`; 3.4 thêm async progress tracking.

### V9. Cổng vào: code của client chạy ở đâu

> **Hình dung đời thực.** Ở 3.x muốn hỏi kế toán trưởng, khách phải ngồi **chung phòng** với ông (cùng tiến trình): khách làm đổ cà phê thì bàn ông cũng ướt. **Spark Connect (3.4)** giống gọi điện: khách đọc câu hỏi qua điện thoại (gRPC), ông xử lý ở phòng mình rồi gửi lại bảng kết quả (Arrow). **Parameterized SQL** giống phiếu yêu cầu mẫu có chỗ trống "ngày bắt đầu: ___": khách chỉ điền ô trống thay vì viết lại cả phiếu (và không thể viết chèn lệnh khác vào phiếu).

**Vấn đề (từ client đến driver).** Code Python/Scala của người dùng chạy **trong cùng tiến trình với driver** (PySpark nối với JVM bằng py4j). Client crash hoặc dùng quá nhiều bộ nhớ thì cả driver bị ảnh hưởng; client phải cùng version với Spark.

**3.x giải quyết.** *Theo release notes.*

| Tính năng | Version | Ở đâu | Tại sao |
|---|---|---|---|
| Spark Connect | 3.4 (Python), GA cho Scala ở 3.5 | Ranh giới client / driver | Client gửi *logical plan chưa phân giải* (bước [A]) qua gRPC; driver làm tiếp từ Analyze, kết quả trả về dạng Arrow batch. Client nhẹ, tách khỏi driver |
| Parameterized SQL | 3.4 | Câu lệnh gửi đi | `spark.sql("... WHERE order_date >= :d", args={"d": "2026-10-01"})` thay cho nối chuỗi, an toàn hơn và plan dễ cache |

## 2.3 Tổng hợp: 3.x gắn vào flow ở đâu

| Vấn đề | Tính năng 3.x | Version | Gắn vào bước | Loại | Trạng thái kiểm chứng |
|---|---|---|---|---|---|
| V1 số partition | AQE coalesce | 3.0 (mặc định 3.2) | Giữa các stage | Thêm điểm quyết định | Đã chạy trên 3.5.5 |
| V2 chọn join | Join hints, AQE đổi join | 3.0 | Giữa stage map và stage reduce | Thêm điểm quyết định | Đã chạy trên 3.5.5 |
| V3 skew | AQE skew join | 3.0 | Stage reduce của SortMergeJoin | Thêm điểm quyết định | Theo release notes (không áp dụng cho truy vấn này) |
| V3 skew | `WindowGroupLimit` | 3.5 | Trước shuffle #2 | Cách làm mới ở bước có sẵn | Đã thấy trong plan 3.5.5 |
| V4 đọc thừa | DPP | 3.0 | Trước scan | Cách làm mới ở bước có sẵn | Theo release notes |
| V4 đọc thừa | Runtime bloom filter | 3.3, mặc định 3.4 | Trước shuffle | Cách làm mới ở bước có sẵn | Đã chạy trên 3.5.5 và 4.1.4 (N6a); truy vấn SuperMart gốc không kích hoạt |
| V5 fetch | Host-local read, push-based shuffle | 3.1, 3.2 | Shuffle read | Cách làm mới ở bước có sẵn | Theo release notes |
| V6 executor mất | Node decommissioning | 3.1 | Vận hành quanh shuffle file | Đổi hạ tầng | Theo release notes |
| V7 dữ liệu bẩn | ANSI (opt-in), `try_cast` | 3.0, 3.2 | Phép cast ở Project | Đổi giá trị mặc định (ở 4.0) | Hành vi mặc định đã chạy trên 3.5.5; ANSI theo release notes |
| V8 streaming | Structured Streaming, RocksDB | 3.x | Toàn pipeline | Cách chạy khác | Đã chạy trên 3.5.5: streaming `groupBy` ra 15/30/44, checkpoint, plan có `StateStore` (N9); RocksDB theo release notes |
| V9 cổng vào | Spark Connect, Parameterized SQL | 3.4, 3.5 | Client đến driver | Đổi hạ tầng | Theo release notes |

Mỗi tính năng 3.x ở bảng trên đều trả lời một câu hỏi bắt đầu từ flow: *bước này đang lãng phí hoặc rủi ro ở đâu?* Cách đọc tương tự cho 4.x ở Phần 3.

---

# PHẦN 3: Spark 4.x cải thiện gì trên cùng ví dụ

## 3.0 Trả lời trước: 4.x khác 3.x ở đâu trên cùng flow

Khung của Phần 1 không đổi: `Parse → Analyze → Optimize → Physical → DAG → Stage → Task → Shuffle` và vòng AQE ở 1.10 vẫn là xương sống của 4.x (plan của truy vấn SuperMart trên 3.5.5 và 4.0.0 giống nhau sau khi chuẩn hóa ID cột). Phần 2 đã chỉ ra 3.x thêm gì lên khung đó. Phần 3 chỉ ra 4.x thêm gì lên **khung và lên 3.x**, và mỗi tính năng được gắn một trong ba nhãn:

| Nhãn | Ý nghĩa | Cách đọc |
|---|---|---|
| **Mới** | 3.x không có tính năng tương đương | Người dùng làm được việc mà trước đây không làm được hoặc phải tự dựng |
| **Cải thiện** | 3.x đã có tính năng cho cùng vấn đề; 4.x làm nó tốt hơn, đầy đủ hơn hoặc bền hơn | So sánh trực tiếp với 3.x ở cùng bước của flow |
| **Đổi mặc định** | Cùng tính năng, nhưng hành vi mặc định đảo ngược | Không phải tính năng mới mà là khác biệt gây lỗi khi nâng cấp |

Mỗi tính năng có một khối **Hình dung đời thực** dùng lại văn phòng kế toán của SuperMart ở 01-overview và Phần 2.

Quy ước nguồn thông tin như đầu tài liệu: không nhãn là kết quả thực nghiệm (4.0.0, 4.1.4, 4.2.1 hoặc 4.3.0, ghi rõ ở từng mục); nhãn *Theo release notes* là chưa tái hiện.

**Điều quan trọng nhất cần nhớ:** phần lớn tính năng **Mới** của 4.x nằm ở hai đầu của flow (cú pháp và kiểu dữ liệu ở đầu vào, streaming và hệ sinh thái ở đầu ra), không phải ở động cơ chạy giữa các stage. Phần động cơ (shuffle, chịu lỗi, AQE) chủ yếu là **Cải thiện** so với 3.x. Điều này khớp với thực nghiệm ở N6b: tối ưu mới nhất của 4.3 (single-task) không đổi plan của truy vấn SuperMart.

## 3.1 Flow end to end với các điểm của 4.x

Cùng sơ đồ ở 2.1; nhãn N1 đến N11 là điểm 4.x tác động. Chữ trong ngoặc là loại: M = Mới, C = Cải thiện, Đ = Đổi mặc định.

```
 CLIENT                DRIVER                                                        EXECUTOR E0 / E1
 ------                ------                                                        ----------------
 N1 Spark Connect (C)  N4 cú pháp truy vấn (M): pipe |>, QUALIFY, SQL UDF,
 client không JVM      scripting, recursive CTE, ASOF JOIN, JSON_TABLE
        |
        | spark.sql / DataFrame
        v              Parse -> Analyze -> Optimize -> Physical plan -> DAG
                          |        |           |            |
                          |        |           |            +-- N6 single-task (M, điều kiện hẹp)
                          |        |           +-- N6 BloomFilter V2 (C)
                          |        +-- N3 ANSI mặc định (Đ), collation (M)
                          +-- N5 Declarative Pipelines (M): nhiều view = nhiều job thế này

        |              Stage 0: build bảng stores ------------------------------> broadcast về E0, E1

        |              Stage 1 (3 task) -----------------------------------------> T1.0, T1.1, T1.2
        |                                                                           scan   <- N2 Python Data Source (M), cột VARIANT (M)
        |                                                                           CAST   <- N3 lỗi thay vì NULL (Đ)
        |                                                                           SHUFFLE WRITE #1 <- N7 CRC32C checksum (C)
        |              ---- Điểm quyết định A (AQE) ---- N8 UI so sánh plan đầu/cuối (C)

        |              Stage 2 -------------------------------------------------> T2.x
        |                                                                           SHUFFLE READ #1  <- N7 retry cả stage / cả query (C)
        |              ---- Điểm quyết định B (AQE) ----
        |              Stage 3 -------------------------------------------------> T3.x
        v                                                                           -> 4 dòng kết quả
   kết quả

   N9 Streaming (cùng flow, thêm trigger/offset/state/checkpoint): đặt tên nguồn (C), transformWithState (C so với flatMapGroupsWithState), State Data Source (M), Real-time Mode (M)
   N10 Mở rộng dữ liệu và Python: CDC (M), Arrow UDF mặc định (C), Geospatial (M), metric view/JDBC/REST (M)
   N11 Nền tảng: Scala 2.13 / JDK 17 duy nhất, bỏ Mesos (Đ)
```

## 3.2 Từng điểm trên flow

### N1. Cổng vào: Spark Connect (Cải thiện)

Phần này đi theo đường của một câu hỏi, từ người hỏi đến driver, rồi so sánh 3.x với 4.x. Câu hỏi là bài top-2 doanh thu mỗi khu vực ở 0.2.

> **Hình dung đời thực.** Chị Lan là nhân viên phân tích, muốn hỏi kế toán trưởng (driver) "top 2 sản phẩm mỗi khu vực". Ở 3.x chị phải **ngồi chung phòng** với kế toán trưởng, dùng chung bàn làm việc. Ở 4.x chị ngồi ở nhà và **gọi điện**: nói câu hỏi, chờ nhận bảng kết quả. Ngoài chị còn có thêm những người khác gọi vào bằng cách riêng của họ: máy chạy Tableau (công cụ vẽ biểu đồ và báo cáo), dịch vụ web.

#### Spark 3.x: client và driver ở sát nhau

```
 Máy của chị Lan
 +-----------------------------+     py4j (cầu nối nội bộ)     +-----------------------+
 | Code Python (PySpark)       | <---------------------------> | Driver (JVM)          |
 | spark.sql("... top 2 ...")  |    cùng máy, cùng vòng đời    | Parse, Analyze,       |
 +-----------------------------+                               | Optimize, DAG, ...    |
                                                               +-----------------------+
                                                                          |
                                                                          v  giao task
                                                                       Executors
```

1. Chị Lan viết `spark.sql(...)` hoặc DataFrame. Code đó chạy trong ứng dụng của chị: với Scala/Java thì **chính là driver** (cùng một JVM), với PySpark thì là một tiến trình Python nối với driver JVM qua py4j trên cùng máy.
2. Driver nhận lệnh, làm tiếp Parse, Analyze, Optimize, Physical, DAG, rồi giao task cho executor (Phần 1).
3. Kết quả (ví dụ `collect()`) đổ về bộ nhớ của ứng dụng của chị.

Hệ quả:
- **Máy của chị phải có cả bộ Spark** (JVM, jar) và **cùng version** với cụm, vì client và driver là một.
- **Một lỗi ở phía client ảnh hưởng driver:** chị `collect()` quá lớn gây hết bộ nhớ thì cả driver sập theo, kéo theo mọi query đang chạy của ứng dụng đó.
- **Tableau không đi đường này.** Tableau (công cụ vẽ biểu đồ và báo cáo) đi một đường riêng qua Spark Thrift Server (JDBC chuẩn kiểu HiveServer2), tách khỏi cách chị làm việc.

#### Spark 3.4 và 3.5: Spark Connect ra đời ở dạng cơ bản

*Theo release notes.* Ý tưởng: **tách client khỏi driver** bằng một cuộc "gọi điện".

```
 Máy của chị Lan                                          Cụm Spark
 +-----------------------+     gRPC (mạng)     +--------------------------------+
 | Client nhẹ            | ------------------> | Spark Connect server (trong    |
 | dựng "plan chưa kiểm  |   gửi plan (protobuf)| driver)                       |
 | tra" (bước [A])       | <------------------ | Analyze -> Optimize -> ... ->  |
 |                       |   nhận kết quả      | Task                           |
 +-----------------------+   (Arrow batch)     +--------------------------------+
```

- Client chỉ dựng *logical plan chưa phân giải* (bước [A] ở Phần 1) rồi gửi qua gRPC. Từ **Analyze** trở đi (bước [B] đến [E]) nằm ở driver.
- Kết quả trả về dạng Arrow batch.
- 3.4 có Python client ở dạng preview, 3.5 GA cho Scala và thêm Go. Nhưng ở 3.x phạm vi còn hẹp: nhiều API chưa đủ nên code PySpark cũ có thể chưa chạy được nguyên si.

#### Spark 4.x: cùng cơ chế, nhưng dễ dùng hơn và nhiều cửa vào hơn

Cơ chế gọi điện không đổi. 4.x làm ba việc *(theo release notes, trừ phần đo thực nghiệm ở dưới)*:

| Mục đích | 4.x làm gì | Hình dung với chị Lan |
|---|---|---|
| **Giảm gánh nặng cho client** | Gói `pyspark-client` nhẹ, không cần JVM (4.0) | Chị chỉ cần một ứng dụng điện thoại nhỏ thay vì cả bộ máy của phòng kế toán |
| **Để code cũ chạy được** | Parity API cao hơn, kể cả ML chạy trên Connect (4.0) | Chị không phải sửa câu hỏi cũ khi chuyển từ "ngồi chung phòng" sang "gọi điện" |
| **Thêm cửa vào** | JDBC driver nói bằng giao thức Connect (4.1), REST endpoints (4.3), client Swift (4.0) | Máy chạy Tableau gọi bằng đường điện thoại chuẩn; một dịch vụ web gọi như gọi API; một app trên Mac/iOS cũng gọi được |

Câu chuyện SuperMart sau khi nâng cấp:
- Chị Lan viết notebook ở nhà, dùng `pyspark-client`; máy chị không có JVM.
- Anh Minh mở Tableau, kết nối bằng JDBC driver, xem bảng `top2_by_region`.
- Dịch vụ web của công ty gọi REST (4.3) để lấy doanh thu hiển thị lên trang nội bộ.
- Khi cụm Spark nâng cấp, ba người thường **không phải cài lại** gì (trong phạm vi tương thích của giao thức Connect): vì client chỉ gửi plan chưa kiểm tra, phía server mới tự xử lý.

Lưu ý để khỏi nhầm: ở 3.x Tableau **đã** có JDBC qua Thrift Server. JDBC driver của 4.1 là một đường khác, đi qua cùng cơ chế Connect với các client còn lại, nên Tableau và code của chị Lan cùng một cổng.

#### Tóm tắt: 3.x so với 4.x trên đường từ client đến driver

| | 3.x | 4.x |
|---|---|---|
| Client và driver | Cùng máy, cùng vòng đời (py4j hoặc cùng JVM) | Tách qua mạng (Connect) |
| Client cần gì | Cả bộ Spark và JVM, cùng version với cụm | Client nhẹ, không JVM |
| Lỗi hoặc hết bộ nhớ ở client | Có thể kéo theo driver | Tách biệt với driver |
| Tableau | Thrift Server (đường riêng) | Thêm JDBC trên Connect |
| Dịch vụ web | Phải dựng lớp bao bên ngoài | REST endpoints (4.3) |
| Phạm vi API trên Connect | Hẹp, preview/GA từng phần (3.4, 3.5) | Parity cao, kể cả ML (4.0) |

Kết quả thực nghiệm trên 4.1.4:

Cùng câu truy vấn top-2, nhưng client là `pyspark.sql.connect` nói chuyện với server `sc://localhost:15002`:

| Quan sát | Giá trị |
|---|---|
| Lớp session phía client | `pyspark.sql.connect.session` |
| Client có tiến trình JVM con không | **Không** (`False`) |
| Plan client gửi lên | protobuf **721 bytes**: `filter → with_columns → aggregate → join → filter → read(data_source) → read(data_source) → window` |
| Dữ liệu trả về | Arrow → pandas: `region: object, revenue: float64, rk: int32` |
| `explain()` | do **server** tính; chính là plan ở 1.4 (Window + WindowGroupLimit, 2 Exchange, `BroadcastHashJoin`) |

Tức là bước **[A] "dựng logical plan"** diễn ra ở client dưới dạng *unresolved plan* (chưa có kiểu/ID cột), còn **Analyze → Optimize → Physical → Stage → Task** (bước [B]–[E]) 100% ở server. Nếu server Spark nâng cấp, client không phải đổi. (Số partition shuffle trong lần chạy này là 200, giá trị mặc định, vì lab Connect không đặt `spark.sql.shuffle.partitions` như các lab khác.)

### N2. Nguồn dữ liệu và kiểu dữ liệu (Mới)

Mục này đi theo đường của dữ liệu **vào** flow: từ nơi lưu hóa đơn, qua bước scan ở Stage 1, đến khi mỗi dòng nằm trong bộ nhớ task.

#### N2a. Python Data Source API (Mới, 4.0)

**Phân biệt hai loại nguồn.** Với nguồn chuẩn như 3 file Parquet ở Phần 1, cả 3.x lẫn 4.x đều **không cần viết gì**: Spark có sẵn bộ đọc, tự chia thành 3 task (mỗi file một task), đẩy bộ lọc `order_date >= ...` xuống bộ đọc và chỉ đọc các cột cần dùng. Mục này chỉ nói về **nguồn không chuẩn**, ví dụ một hệ thống nội bộ không phải file Parquet, JDBC hay Kafka, nơi Spark không có sẵn bộ đọc nên phải có người viết hướng dẫn "có bao nhiêu thùng và mỗi thùng lấy dữ liệu thế nào".

> **Hình dung đời thực.** Chi nhánh online của SuperMart lưu hóa đơn trong một hệ thống nội bộ cũ chỉ có cổng nói chuyện bằng Python. Kế toán trưởng muốn nhân viên đến lấy hóa đơn ở đó **giống như lấy ở các thùng bình thường**, mỗi nhân viên một thùng.

**Spark 3.x: ba cách, mỗi cách một cái giá**

```
 (1) Viết connector Scala/Java        (2) Python kéo hết về một chỗ          (3) Xuất ra file rồi đọc file
     hệ thống ->[jar DSv2]-> Executors     hệ thống -> Python (driver) -> chia lại    hệ thống -> file -> Executors
     song song, nhưng phải có người         đọc qua MỘT chỗ, không song song          thêm một bước, dữ liệu cũ ngay
     biết Scala, đóng jar, cài lên cụm                                                 khi xuất xong
```

**Spark 4.0: tự viết "người khuân vác" bằng Python.** Người viết khai báo hai việc: `partitions()` ("hệ thống này có 3 thùng") và `read(thùng)` ("thùng i thì lấy những hóa đơn này"). Spark làm phần còn lại:

```
 Driver:   gọi partitions()  ->  3 InputPartition (3 "thùng")
 Stage 1:  3 task, mỗi task chạy read(thùng i) trong một worker Python trên executor  ->  scan song song
 Từ đây:   Filter, Join, Shuffle ... giống hệt Phần 1
```

Mục đích: **giảm công sức** viết connector (không cần Scala, không cần đóng jar) mà **vẫn giữ song song** (một thùng một task) như Parquet.

Viết nguồn dữ liệu tùy biến thuần Python (ví dụ đọc từ API nội bộ). `partitions()` trả danh sách `InputPartition`, mỗi phần tử sẽ thành **một task** ở Stage 1; đây chính là quy tắc "số task stage đọc = số input partition" ở mục 1.5.

```python
class SMReader(DataSourceReader):
    def partitions(self): return [Part(0), Part(1), Part(2)]      # 3 "thùng"
    def read(self, partition): yield from P[partition.idx]         # chạy trong worker Python của task đó
spark.read.format("supermart").load()
```

Kết quả: `getNumPartitions() = 3`; `spark_partition_id()` cho thấy 12 hóa đơn rơi đúng 4 + 4 + 4 vào partition 0, 1, 2; physical plan chỉ có `BatchScan supermart[...] (Python)`; **không có `FileScan`**, nghĩa là đây là DSv2 scan do Python cung cấp. Từ đó trở đi (filter, join, shuffle...) giống hệt Phần 1.

#### N2b. VARIANT (Mới, 4.0; GA ở 4.1 theo release notes)

> **Hình dung đời thực.** Mỗi hóa đơn kèm một tờ ghi chú viết tay khác nhau: tờ có khuyến mãi, tờ chỉ ghi thiết bị, tờ ghi thêm thẻ "vip". Kế toán cần tìm "mã khuyến mãi" trên từng tờ để tính doanh thu theo chương trình.

**Spark 3.x: ghi chú giữ dạng chữ, có hai cách xử lý.** Tại Stage 1, task phải xử lý chuỗi JSON của từng dòng:

```
 Cách 1: get_json_object                                  Cách 2: from_json + schema khai báo trước
   get_json_object(payload, '$.promo.id')  parse cả tờ      payload --from_json(schema)--> cột struct (parse MỘT lần)
   get_json_object(payload, '$.device')    parse lại        struct.promo.id, struct.device (lấy từ struct, không parse lại)
   mỗi lần lấy 1 mục = 1 lần parse lại chuỗi                 phải liệt kê trước mọi trường có thể có
```

- **Cách 1** dễ viết, không cần schema, nhưng lấy 3 mục từ một dòng là parse 3 lần.
- **Cách 2** là cách Spark 3.x khuyến nghị khi cấu trúc ổn định: định nghĩa cấu trúc một lần, parse một lần, các trường có kiểu rõ ràng.
- Giới hạn của cách 2: schema phải biết trước. Các tờ ở đây có cấu trúc **không đồng nhất** (tờ 2 không có `promo`, tờ 4 có thêm `tags`), nên schema phải gom hết mọi trường có thể có; trường lạ xuất hiện sau đó sẽ bị bỏ qua.

**Spark 4.0: kiểu `VARIANT`.** VARIANT **không tự nhận diện schema chung cho cả cột và cũng không cần truyền schema**. `parse_json` mã hóa **từng giá trị** thành dạng nhị phân tự mô tả: cấu trúc nằm ngay trong giá trị đó, nên mỗi dòng có thể có cấu trúc khác nhau. Tờ ghi chú được "chụp" một lần thành mẫu có đánh dấu vị trí từng mục:

```
 Nạp dữ liệu:   parse_json(payload)  ->  cột kiểu variant (nhị phân, mỗi giá trị tự mô tả cấu trúc của nó)
 Stage 1:       variant_get(col, '$.promo.id')   nhảy thẳng tới mục cần, không parse lại chuỗi
                tờ không có mục đó  ->  trả NULL, không báo lỗi
 Xem cấu trúc:  schema_of_variant(col)   báo cấu trúc của TỪNG giá trị (dòng 1 có promo, dòng 2 chỉ có device)
```

So sánh ba cách:

| | `get_json_object` (3.x) | `from_json` + schema (3.x) | `VARIANT` (4.0) |
|---|---|---|---|
| Parse | Mỗi lần gọi, mỗi dòng | Một lần | Một lần |
| Cần khai báo schema | Không | Có | Không |
| Cấu trúc không đồng nhất hoặc hay đổi | Xử lý được | Dễ mất trường lạ | Xử lý được |
| Kiểu dữ liệu | Chuỗi | Có kiểu | Có kiểu khi lấy ra |

Mục đích: **bỏ yêu cầu schema cố định** cho dữ liệu nửa cấu trúc mà vẫn **parse một lần**. Nếu cấu trúc ổn định thì `from_json` với schema vẫn là lựa chọn tốt. Lab chưa đo tốc độ so sánh `from_json` với `VARIANT`, nên tài liệu không khẳng định cách nào nhanh hơn.

App gửi kèm mỗi hóa đơn một chuỗi JSON (khuyến mãi, thiết bị...). Cấu trúc **không đồng nhất** giữa các đơn:

| order_id | payload_json |
|---|---|
| 1 | `{"promo":{"id":7,"pct":10},"device":"pos"}` |
| 2 | `{"device":"app"}` |
| 4 | `{"promo":{"id":9,"pct":5},"device":"pos","tags":["vip","new"]}` |
| 9 | `{"promo":{"id":7,"pct":10},"device":"app"}` |

`parse_json` biến chuỗi thành kiểu `variant` (nhị phân, giữ cấu trúc). Truy cập bằng đường dẫn, **thiếu thì ra NULL chứ không lỗi** (kết quả thực nghiệm):

| order_id | device | promo_id | promo_pct | first_tag | `schema_of_variant` |
|---|---|---|---|---|---|
| 1 | pos | 7 | 10 | NULL | `OBJECT<device: STRING, promo: OBJECT<id: BIGINT, pct: BIGINT>>` |
| 2 | app | NULL | NULL | NULL | `OBJECT<device: STRING>` |
| 4 | pos | 9 | 5 | vip | `OBJECT<device: STRING, promo: ..., tags: ARRAY<STRING>>` |
| 9 | app | 7 | 10 | NULL | `OBJECT<device: STRING, promo: ...>` |

Join với `orders` (quý 4, đơn 1, 4, 9; đơn 2 không có promo) rồi `GROUP BY promo_id` ra: **promo 7 → 22.0 (2 đơn: #1=10 + #9=12), promo 9 → 7.0 (đơn #4), NULL → 5.0 (đơn #2)**: khớp tính tay.

Trong flow: VARIANT là **kiểu dữ liệu** nên đi qua Analyze như mọi kiểu khác, chỉ khác là `variant_get` được thực thi ở Stage 1 trên bytes nhị phân, không phải parse lại chuỗi JSON. Không cần cột "tags" tồn tại ở mọi dòng.

### N3. Analyze: kiểm tra kiểu và so sánh chuỗi

Mục này đi theo đường của dữ liệu **bẩn**: nó xuất hiện ở Stage 1 (phép `CAST`, so sánh khóa), rồi ảnh hưởng đến kết quả qua shuffle.

#### N3a. ANSI mặc định (Đổi mặc định, 4.0)

> **Hình dung đời thực.** Hóa đơn 13 ghi "N/A" ở ô số tiền. Nhân viên cần cộng tổng doanh thu.

```
 Spark 3.x (ANSI tắt mặc định)                     Spark 4.0 (ANSI bật mặc định)
 Stage 1, Task có hóa đơn 13:                       Stage 1, Task có hóa đơn 13:
   CAST("N/A" AS DOUBLE) -> NULL (im lặng)            CAST("N/A" AS DOUBLE) -> NÉM LỖI, job dừng
   sum bỏ qua NULL                                    thông báo nêu giá trị "N/A" và cách sửa
   kết quả: 22.0, không ai biết thiếu 1 đơn           người dùng quyết định: sửa nguồn hay try_cast
```

Điểm cần nhớ: ANSI **không phải tính năng mới** (có từ 3.0, GA ở 3.2). 4.0 chỉ đảo công tắc mặc định, nên nâng cấp từ 3.x sẽ gặp lỗi ở những báo cáo cũ từng "chạy được" nhờ dữ liệu bẩn bị che. Giảm rủi ro số liệu sai im lặng, đổi lại phải xử lý lỗi rõ ràng.

Cùng truy vấn tổng trên đơn 13 (`amount="N/A"`):

| Version | `sum(CAST(amount_str AS DOUBLE))` | `sum(try_cast(...))` |
|---|---|---|
| 3.5.5 (ANSI tắt) | **22.0** (im lặng bỏ dòng lỗi) | 22.0 |
| 4.0.0 (ANSI bật) | **ERROR `[CAST_INVALID_INPUT] The value 'N/A' ... cannot be cast to "DOUBLE"`** | 22.0 |

Trong flow: lỗi nổ ở **Stage 1 (task 1.x)** lúc tính `CAST`, nên job fail ngay và thông báo chỉ rõ giá trị và cách sửa. Người dùng chọn một trong hai hướng: sửa dữ liệu nguồn, hoặc dùng `try_cast` để chủ động chấp nhận NULL. Đây là thay đổi hành vi lớn nhất khi nâng cấp ([06-migration](06-migration-3x-to-4x.md)).

#### N3b. Collation (Mới, 4.0)

> **Hình dung đời thực.** Danh mục cửa hàng có hai dòng "Bac" và "bac" do người nhập tay. Kế toán xếp hộp theo nhãn đúng từng chữ, nên khu Bắc bị tách thành hai hộp.

```
 Spark 3.x:  GROUP BY region                          ->  3 nhóm: Bac, Nam, bac  (hai hộp Bắc, doanh thu bị chia đôi)
             muốn gộp: phải tự bọc lower(region) ở mọi chỗ
 Spark 4.0:  GROUP BY region COLLATE UTF8_LCASE       ->  2 nhóm: Bac(2), Nam(2)  (hai spelling vào chung một hộp)
```

Mục đích: đưa quy tắc so sánh chuỗi vào **kiểu dữ liệu** thay vì rải `lower()` khắp truy vấn. Trong flow, collation ảnh hưởng cách `hashpartitioning` gom khóa ở shuffle #1: hai spelling cùng về một reduce partition.

Danh mục store có `Bac` và `bac` (nhập tay):

| Truy vấn | Kết quả |
|---|---|
| `GROUP BY region` (cả 3.5.5 và 4.0.0) | `Bac`:1, `Nam`:2, `bac`:1; **3 nhóm**, doanh thu Bắc bị tách đôi |
| 4.0 `GROUP BY region COLLATE UTF8_LCASE` | `Bac`:2, `Nam`:2; **2 nhóm** |

Trong flow: collation đi vào bước **Analyze**, ảnh hưởng cách `hashpartitioning` gom khóa ở shuffle #1: hai spelling cùng về một reduce partition.

### N4. Cú pháp truy vấn (Mới)

Mục này đi theo đường của **người viết truy vấn**: cùng một câu hỏi, 3.x viết thế này, 4.x viết thế kia. Phần lớn các tính năng đi qua Parse và Analyze rồi cho ra **cùng plan vật lý** như câu SQL truyền thống (pipe, QUALIFY, SQL UDF, JSON_TABLE), nên Stage, Task, Shuffle ở Phần 1 không đổi; thay đổi nằm ở công sức và độ dễ đọc của người viết. **ASOF JOIN là ngoại lệ**: nó đi kèm một toán tử vật lý mới nên đổi hình dạng plan (xem N4d).

#### N4a. Pipe syntax (4.0)

> **Hình dung đời thực.** Cùng một công thức nấu ăn, nhưng 3.x ghi kiểu "món ăn gồm A trong B trên C" lồng nhau, còn 4.0 cho ghi theo thứ tự nấu: lấy hóa đơn, ghép danh mục, loại hóa đơn lỗi, cộng theo sản phẩm, xếp giảm dần.

```
 SQL 3.x (đọc từ trong ra ngoài)                     Pipe 4.0 (đọc từ trên xuống, như dòng chảy ở 1.8)
 SELECT product_id, sum(...) AS revenue              FROM raw
 FROM (SELECT ... FROM raw JOIN stores ...           |> JOIN stores USING (store_id)
       WHERE try_cast(...) IS NOT NULL)              |> WHERE try_cast(amount_str AS DOUBLE) IS NOT NULL
 GROUP BY product_id ORDER BY revenue DESC           |> AGGREGATE sum(...) AS revenue GROUP BY product_id
                                                     |> ORDER BY revenue DESC
```

Kết quả trên 4.0.0 (`Sua 17.0`, `Banh 5.0` trên dữ liệu mini của `extras.py`):

```sql
FROM raw
|> JOIN stores USING (store_id)
|> WHERE try_cast(amount_str AS DOUBLE) IS NOT NULL
|> AGGREGATE sum(try_cast(amount_str AS DOUBLE)) AS revenue GROUP BY product_id
|> ORDER BY revenue DESC
```
Cùng Catalyst, cùng logical plan như SQL truyền thống, chỉ khác cách viết (đọc từ trên xuống như Stage 1 → Stage 3 ở 1.8).

#### N4b. QUALIFY (4.2)

> **Hình dung đời thực.** Muốn "top 2 sản phẩm mỗi khu", ở 3.x kế toán phải lập hai bảng: bảng xếp hạng, rồi bảng lọc hạng ≤ 2. Từ 4.2 chỉ cần một dòng ghi chú: "lấy top 2 mỗi khu".

```
 Spark 3.x  (2 tầng):                                  Spark 4.2 (1 tầng):
 SELECT region, product_id, revenue FROM (             SELECT region, product_id, revenue FROM rev
   SELECT *, row_number() OVER (PARTITION BY region    QUALIFY row_number() OVER (
        ORDER BY revenue DESC) AS rk FROM rev )           PARTITION BY region ORDER BY revenue DESC) <= 2
 WHERE rk <= 2
```

Kết quả thực nghiệm trên 4.2.1 và 4.3.0: trả **đúng 4 dòng của đáp án** (Bac/Sua 33, Bac/Banh 11, Nam/Banh 20, Nam/Sua 19). Ở 4.1.4 báo `PARSE_SYNTAX_ERROR`. Là cú pháp: physical plan vẫn là Window + `WindowGroupLimit` như 1.4.

**QUALIFY có làm nhanh hơn không?** Không. Đây là cú pháp gọn hơn, không phải tối ưu hiệu năng. Câu subquery ở 3.x không tạo ra "bảng thứ hai": subquery chỉ là một nút trong cây plan, Catalyst nhập nó vào cùng cây như mọi câu lệnh khác. Kiểm chứng trên 4.2.1 (`06_new_versions/qualify_plan.py`): hai cách viết cho **cùng dãy toán tử vật lý** `Project, Filter, Window, WindowGroupLimit, Sort, Exchange, WindowGroupLimit, Sort, Scan` và cùng kết quả 4 dòng. Hai plan chỉ khác tên cột alias (`rk` so với `row_number() OVER (...)`). `WindowGroupLimit` (3.5) cũng xuất hiện ở cả hai nên lợi ích cắt sớm trước shuffle không đến từ QUALIFY. Lợi ích của QUALIFY là ở người viết: ngắn hơn, không phải đặt tên cột phụ `rk`, đọc đúng ý "lọc theo kết quả window". Pipe `|> AGGREGATE ... GROUP BY` (có từ 4.0, xem N4a) trên dữ liệu SuperMart ra Bac 44.0, Nam 43.0, khớp tính tay (10+5+8+6+15=44; 7+4+9+11+12=43).

#### N4c. SQL UDF, biến phiên, SQL scripting, recursive CTE (4.0 và 4.1)

Bốn tính năng này cùng một ý: **đưa logic vốn phải viết ngoài SQL (Python, Scala, shell) vào trong SQL**. Kết quả thực nghiệm trên 4.1.4 (lab `06_new_versions/sql_programming.py`, dữ liệu 12 hóa đơn của SuperMart).

> **Hình dung đời thực.** **SQL UDF** là công thức tính VAT viết một lần rồi dán lên tường cho cả phòng dùng, thay vì mỗi người tự chép. **Biến phiên** là tờ giấy nhớ "ngưỡng hôm nay = 8" mà mọi phiếu việc trong buổi đó cùng nhìn. **SQL scripting** là phiếu việc nhiều bước ("tính tổng quý; nếu đủ chỉ tiêu thì báo đạt, không thì báo chưa đạt; rồi ghi từng khu vực"). **Recursive CTE** là "tìm tất cả cấp dưới của một quản lý": tìm cấp 1, rồi cấp dưới của cấp 1, cứ thế đến hết.

##### SQL UDF và biến phiên: viết thẳng trong SQL, gửi vào Spark như mọi câu SQL

Đúng, hàm được định nghĩa và gọi bằng câu SQL bình thường, không cần jar Scala hay đăng ký hàm Python:

```sql
CREATE OR REPLACE TEMPORARY FUNCTION vat(x DOUBLE) RETURNS DOUBLE RETURN round(x * 1.1, 2);
SELECT order_id, amount, vat(amount) AS amount_with_vat FROM orders WHERE order_id <= 3;
-- (1, 10.0, 11.0) (2, 5.0, 5.5) (3, 20.0, 22.0)
```

Thân hàm là một **biểu thức SQL**, không phải code Python hay Scala. Dạng `TEMPORARY` chỉ sống trong session hiện tại. Khác biệt quan trọng với UDF Python ở 3.x nằm ở plan (kết quả đo):

```
 SQL UDF 4.1.4                                           Python UDF (cách 3.x)
 Project [round((amount * 1.1), 2) AS vat(amount)]      Project [pythonUDF0 AS vat_py(amount)]
   (thân hàm nằm thẳng trong Project,                    +- BatchEvalPython [vat_py(amount)]     <- gửi dữ liệu sang tiến trình
    Catalyst thấy và tối ưu được)                            (tiến trình Python tách riêng,       Python rồi nhận lại
                                                              Catalyst không nhìn vào được)
```

Biến phiên: `DECLARE OR REPLACE VARIABLE min_amount DOUBLE DEFAULT 8.0` rồi dùng trong nhiều truy vấn của cùng session; đổi bằng `SET VAR min_amount = 12.0`. Cùng câu `SELECT order_id, amount FROM orders WHERE amount >= min_amount` trả 7 dòng khi `min_amount = 8.0` (đơn 1, 3, 5, 7, 9, 10, 12) và 3 dòng khi đổi sang 12.0 (đơn 3, 9, 10), mà không phải sửa câu truy vấn.

| | Spark 3.x | Spark 4.x |
|---|---|---|
| Hàm tự định nghĩa | UDF Scala (biên dịch, đóng jar) hoặc Python (`BatchEvalPython`, gửi dữ liệu sang tiến trình Python) | **SQL UDF**: viết bằng SQL, gọi ngay trong SQL; thân hàm nằm trong plan |
| Tham số dùng lại giữa các câu | Ghép chuỗi ở ứng dụng, hoặc thay thế văn bản bằng `SET key=value` | **Biến phiên** có kiểu: `DECLARE`, `SET VAR` |

##### SQL scripting: nhiều bước trong một khối

Khối `BEGIN ... END` chạy nhiều câu lệnh với biến, rẽ nhánh `IF`, vòng lặp `WHILE`/`FOR` trong **một lần gửi**. Hai ví dụ chạy thật trên 4.1.4:

```sql
BEGIN
  DECLARE total DOUBLE DEFAULT 0;
  DECLARE target DOUBLE DEFAULT 80;
  SET total = (SELECT sum(amount) FROM orders WHERE order_date >= '2026-10-01');
  IF total >= target THEN SELECT concat('Dat chi tieu: ', cast(total AS STRING)) AS ket_luan;
  ELSE                    SELECT concat('Chua dat: ',     cast(total AS STRING)) AS ket_luan;
  END IF;
END
-- ket_luan = "Dat chi tieu: 87.0"   (87 = 44 Bac + 43 Nam, khớp tính tay ở 0.3)
```

```sql
BEGIN
  DECLARE n INT DEFAULT 0;  DECLARE out STRING DEFAULT '';
  FOR row AS SELECT region, sum(amount) AS rev FROM orders JOIN stores USING (store_id)
             WHERE order_date >= '2026-10-01' GROUP BY region ORDER BY region DO
    SET n = n + 1;  SET out = concat(out, row.region, '=', cast(row.rev AS STRING), '; ');
  END FOR;
  SELECT n AS so_khu_vuc, out AS tong_ket;
END
-- so_khu_vuc = 2, tong_ket = "Bac=44.0; Nam=43.0; "
```

Vị trí trong flow: các câu `SELECT` bên trong vẫn là truy vấn bình thường, mỗi câu đi qua đủ Parse → Analyze → Optimize → Stage ở Phần 1. Cái mới là phần điều khiển (biến, `IF`, vòng lặp) nằm **trong chính câu SQL**. Ở 3.x muốn làm vậy phải viết script Python gọi `spark.sql(...)` nhiều lần, hoặc nhờ công cụ ngoài (shell, Airflow). Ở 4.0 cần bật `spark.sql.scripting.enabled`; từ 4.1 (GA) không cần cờ.

##### Recursive CTE: truy vấn tự gọi chính nó

Dùng cho dữ liệu dạng cây: mỗi vòng lặp đi xuống một cấp, đến khi không còn dòng mới. Ví dụ cây tổ chức của SuperMart: `Toan quoc → {Bac, Nam}`, `Bac → {S1, S2}`, `Nam → {S3, S4}`:

```sql
WITH RECURSIVE tree(name, level) AS (
    SELECT name, 0 FROM org WHERE parent IS NULL             -- vòng 0: gốc
    UNION ALL
    SELECT o.name, t.level + 1 FROM org o JOIN tree t ON o.parent = t.name)   -- mỗi vòng: con của vòng trước
SELECT level, name FROM tree ORDER BY level, name
```

| Vòng | Dòng thêm vào | Lý do |
|---|---|---|
| 0 | `Toan quoc` | Mệnh đề gốc: dòng không có `parent` |
| 1 | `Bac`, `Nam` | Con của `Toan quoc` |
| 2 | `S1`, `S2`, `S3`, `S4` | Con của `Bac` và `Nam` |
| 3 | không có | Dừng: không ai là con của `S1..S4` |

Kết quả thực nghiệm đúng bảng trên (7 dòng, `level` 0, 1, 1, 2, 2, 2, 2). Ở 3.x muốn duyệt cây phải lặp ở ứng dụng (truy vấn từng cấp, ghép tay) hoặc viết self-join với độ sâu cố định. Kết quả đo: **trên 4.0.0 cùng câu này báo lỗi**, từ 4.1 chạy được.

| Tính năng | 3.x | 4.0 | 4.1 trở lên |
|---|---|---|---|
| SQL UDF, biến phiên | Không có | Có | Có |
| SQL scripting | Không có | Có khi bật `spark.sql.scripting.enabled` | GA, không cần cờ |
| Recursive CTE | Không có | Báo lỗi (đã đo) | Có |

#### N4d. ASOF JOIN và JSON_TABLE (Mới, 4.3)

Hai tính năng này đi vào flow **từ câu SQL mà client gửi**, rồi mỗi bước của driver (Parse, Analyze, Optimize, Physical) xử lý một phần. Dưới đây lần theo từng bước với số liệu thật từ lab `06_new_versions/asof_json_plan.py` (4.3.0, 4.1.4).

> **Hình dung đời thực.** **ASOF JOIN:** giá sữa có hai mốc: 1/10 giá 20, 9/10 giá 22. Đơn bán ngày 5/10 áp giá "gần nhất trước ngày bán" là 20; đơn ngày 10/10 áp 22. Không có dòng nào khớp ngày chính xác nên join thường không làm được. **JSON_TABLE:** bóc tờ ghi chú viết tay thành bảng có cột rõ ràng ngay trong câu hỏi.

##### ASOF JOIN: từ câu SQL đến task

Câu SQL client gửi (5 đơn sữa, 2 mốc giá):

```sql
SELECT o.order_id, o.order_date, p.price
FROM orders o ASOF JOIN prices p MATCH_CONDITION (o.order_date >= p.ts) ON o.product_id = p.product_id
```

| Bước trong flow | Chuyện gì xảy ra | Quan sát thực nghiệm |
|---|---|---|
| **1. Client** | Chỉ chuyển **chuỗi SQL** tới driver (không hiểu cú pháp). Cờ `spark.sql.join.asofJoin.enabled` phải bật (mặc định tắt) | Cờ tắt trên 4.3.0: `[UNSUPPORTED_FEATURE.ASOF_JOIN] ... Set "spark.sql.join.asofJoin.enabled" to true` |
| **2. Driver: Parse** | Bộ phân tích cú pháp của driver phải **biết từ khóa `ASOF JOIN`** và `MATCH_CONDITION`; nhận ra thì tạo nút logical mới `AsOfJoin` | Trên 4.1.4 (bộ phân tích chưa có từ khóa): `[PARSE_SYNTAX_ERROR] Syntax error at or near 'ASOF'`, lỗi ngay ở driver, **chưa có job nào** chạy. Trên 4.3.0: Parsed plan có `'AsOfJoin true, ('o.product_id = 'p.product_id), Inner` |
| **3. Driver: Analyze** | Gắn tên cột với ID, kiểm kiểu của điều kiện `MATCH_CONDITION` | Analyzed: `AsOfJoin (order_date#2 >= ts#4), (product_id#1 = product_id#3), Inner` |
| **4. Driver: Optimize** | Catalyst áp các luật như mọi plan (bỏ view, cắt cột) | Optimized plan vẫn là một nút `AsOfJoin` hai nhánh `LogicalRDD` |
| **5. Driver: Physical** | Chọn toán tử vật lý **mới** `SortMergeAsOfJoin`: shuffle **cả hai bảng theo `product_id`**, sort theo `(product_id, ngày)`, rồi merge một lượt | Plan: `SortMergeAsOfJoin [product_id], [product_id], [order_date], [ts], ...` với 2 `Exchange hashpartitioning(product_id, 4)` + 2 `Sort` |
| **6. DAG và task** | 2 Exchange nên có 2 stage map (scan `orders`, scan `prices`) và 1 stage reduce; cơ chế ghi/đọc file shuffle giống Exchange ở 1.7 | Giống Phần 1 |

Dữ liệu chảy qua stage reduce: sau shuffle theo `product_id = 'Sua'`, mọi dòng của sản phẩm này về cùng một reduce task, được sort theo ngày, rồi task đi một lượt từ trái sang phải và **nhớ giá gần nhất đã thấy** (mô tả cơ chế merge):

```
 Sort theo ngày: [10-01 giá 20] [10-02 đơn 1] [10-05 đơn 4] [10-06 đơn 5] [10-09 giá 22] [10-10 đơn 9] [10-11 đơn 10]
 Giá đang nhớ:        20             20             20             20             22             22             22
 Kết quả:                         đơn 1 = 20     đơn 4 = 20     đơn 5 = 20                    đơn 9 = 22    đơn 10 = 22
```

Kết quả thực nghiệm đúng bảng trên: đơn 1, 4, 5 → **20.0**; đơn 9, 10 → **22.0**.

**So với 3.x (không có ASOF JOIN).** Cách viết quen thuộc: join với điều kiện bất đẳng thức `o.order_date >= p.ts`, rồi `row_number() OVER (PARTITION BY order_id ORDER BY ts DESC)` và giữ `rn = 1`. Plan đo được trên 4.3.0 cho cùng kết quả 5 dòng nhưng nặng hơn:

| | Cách 3.x (join bất đẳng thức + window) | ASOF JOIN (4.3) |
|---|---|---|
| Số `Exchange` | **3** (shuffle `orders` và `prices` theo `product_id`, rồi shuffle lại theo `order_id` cho window) | **2** |
| Số stage | 4 | 3 |
| Dòng sau join | Mỗi đơn khớp với **mọi** giá trước nó rồi mới cắt: ở ví dụ là 7 dòng (đơn 1, 4, 5 một giá; đơn 9, 10 hai giá; tính tay) trước khi giữ 5 | Mỗi đơn chỉ ra một dòng |
| Toán tử | `SortMergeJoin` + `Window` + `WindowGroupLimit` | `SortMergeAsOfJoin` |

Nên ASOF JOIN khác QUALIFY (N4b): QUALIFY chỉ là cú pháp (cùng plan), còn ASOF JOIN đi kèm **toán tử vật lý mới** và bớt một lần shuffle. Số dòng trung gian của cách 3.x tăng theo số mốc giá; ví dụ 2 mốc giá chưa thấy rõ, nhưng nếu mỗi sản phẩm có hàng nghìn mốc giá thì mỗi đơn khớp với hàng nghìn dòng trước khi bị cắt.

##### JSON_TABLE: từ câu SQL đến task

```sql
SELECT * FROM JSON_TABLE('[{"a":1,"b":"x"},{"a":2,"b":"y"}]', '$[*]'
                         COLUMNS (a INT PATH '$.a', b STRING PATH '$.b'))
```

| Bước trong flow | Chuyện gì xảy ra | Quan sát thực nghiệm |
|---|---|---|
| **1. Client** | Chỉ chuyển chuỗi SQL | |
| **2. Driver: Parse** | Nhận `JSON_TABLE(... COLUMNS (...))`, tạo nút `Generate json_table(...)` mang theo danh sách cột, đường dẫn `PATH` và cách xử lý lỗi | 4.1.4 và 4.2.1 báo lỗi cú pháp; 4.3.0: `'Generate json_table(..., JsonTableColumn(a,IntegerType,Some($.a),Value), ..., NullOnError, ...)` |
| **3. Analyze, Optimize** | Gắn kiểu cho các cột `a INT`, `b STRING` | Analyzed: `a: int, b: string` |
| **4. Physical** | Giữ nguyên `Generate` ở trong stage của scan, **không có Exchange** | `Generate json_table(...)` trên `Scan OneRowRelation` |
| **5. Task** | Mỗi dòng đầu vào sinh ra 0 hoặc nhiều dòng, chạy ngay trong task đang xử lý dòng đó (narrow) | 2 dòng `(1, x)`, `(2, y)` |

**So với 3.x:** cách viết `from_json(chuỗi, 'array<struct<a:int,b:string>>')` rồi `explode` ra plan `Generate explode(...)` cùng hình dạng, cùng kết quả 2 dòng. Nghĩa là JSON_TABLE **không đổi hình dạng plan hay số stage**; giá trị của nó là một cú pháp SQL chuẩn để khai báo cột và `PATH` ngay trong câu hỏi, thay vì phải viết schema `from_json` riêng.

### N5. Điều phối nhiều job: Declarative Pipelines (Mới, 4.1)

#### Context: N5 nằm ở đâu, khác gì với "một câu SQL"

Tất cả các mục trước đi theo **một truy vấn**: client gửi một câu SQL, driver biến nó thành các stage và task (Phần 1), kết quả trả về client. Với một câu SQL như vậy **không có câu hỏi "thứ tự" ở tầng này**: thứ tự các stage bên trong câu đó (Stage 1 rồi Stage 2 rồi Stage 3) do Spark tự suy ra từ plan, và bạn đã thấy ở Phần 1.

N5 nói về chuyện **ở trên một mức**: một hệ thống thật không chỉ có một câu SQL mà có **nhiều bảng dẫn xuất**, bảng này đọc từ bảng kia, và cả chuỗi phải chạy định kỳ (ví dụ mỗi đêm). "Thứ tự" ở đây là **thứ tự giữa các bảng**: bảng B đọc bảng A thì A phải chạy xong trước.

| | Một câu SQL (Phần 1 đến N4) | Một pipeline (N5) |
|---|---|---|
| Đầu vào | Một câu SQL hoặc DataFrame | Nhiều file định nghĩa bảng |
| Đầu ra | Kết quả trả về client | **Nhiều bảng được lưu** vào storage (Parquet, Delta, Iceberg) |
| "Thứ tự" nghĩa là | Thứ tự stage trong một job, Spark tự suy ra | Thứ tự **giữa các bảng**, dựa trên bảng nào đọc bảng nào |
| Ai kích hoạt | Người dùng gõ câu hỏi, đợi kết quả | Lịch chạy hoặc lệnh `spark-pipelines run` |

Trong bức tranh Source → Ingestion → Storage → Transformation → Serving ở [01-overview](01-overview.md), pipeline là một phần của **Transformation**: đọc dữ liệu trong Storage, ghi các bảng kết quả trở lại Storage để **Serving** (Tableau, dashboard) đọc. Mỗi bảng trong pipeline khi chạy **vẫn là một truy vấn bình thường** đi qua đủ Phần 1; pipeline chỉ là lớp điều phối bên trên.

> **Hình dung đời thực.** Giám đốc SuperMart không hỏi một câu rồi thôi. Mỗi sáng 6 giờ, 4 bảng báo cáo phải sẵn sàng trên Tableau: hóa đơn quý này đã lọc, doanh thu theo khu vực và sản phẩm, top 2 mỗi khu, doanh thu theo sản phẩm. Bảng "top 2" lấy từ bảng "doanh thu theo khu vực", bảng này lấy từ bảng "hóa đơn đã lọc". Kế toán trưởng phải biết **làm bảng nào trước** và **bảng nào làm cùng lúc được**.

#### Spark 3.x: người viết tự giữ thứ tự

Mỗi bảng là một lệnh riêng (một script `spark-submit`, hoặc một lần `spark.sql("CREATE TABLE ... AS SELECT ...")`). Thứ tự và song song do **người viết hoặc công cụ ngoài** (Airflow, dbt, cron) quyết định:

```
 Lịch 6h (Airflow/cron)
   |
   v  người viết khai báo thứ tự trong DAG của công cụ ngoài
 job 1: orders_clean              (CREATE TABLE AS SELECT ...)
   |
   +--> job 2: revenue_by_region_product --> job 3: top2_by_region
   |
   +--> job 4: sales_by_product            (chỉ chạy song song nếu người viết nhớ khai báo)
```

Hệ quả: thêm một bảng mới, đổi tên bảng hoặc đổi nguồn của bảng thì phải sửa **cả định nghĩa bảng lẫn thứ tự** ở hai nơi khác nhau, và thứ tự khai báo sai thì chạy sai hoặc chạy chậm.

#### Spark 4.1: người viết khai báo bảng, Spark suy ra thứ tự

Dự án pipeline là một thư mục: một file cấu hình `spark-pipeline.yml` và các file SQL, mỗi file khai báo **một bảng** bằng `CREATE MATERIALIZED VIEW`. Không file nào ghi thứ tự chạy:

```
 pipeline/
   spark-pipeline.yml                       name, storage, libraries (gom mọi file trong transformations/)
   transformations/
     01_orders_clean.sql                    CREATE MATERIALIZED VIEW orders_clean AS
                                              SELECT ... FROM parquet.`/tmp/sm/orders` WHERE order_date >= '2026-10-01'
     02_revenue_by_region_product.sql       CREATE MATERIALIZED VIEW revenue_by_region_product AS
                                              SELECT ... FROM orders_clean o JOIN ... GROUP BY ...
     03_top2_by_region.sql                  CREATE MATERIALIZED VIEW top2_by_region AS
                                              SELECT ... FROM revenue_by_region_product ... WHERE rk <= 2
     04_sales_by_product.sql                CREATE MATERIALIZED VIEW sales_by_product AS
                                              SELECT ... FROM orders_clean GROUP BY product_id
```

**Thứ tự đến từ đâu?** Từ chính mệnh đề `FROM`: file 02 viết `FROM orders_clean`, nên Spark suy ra "02 phụ thuộc 01". File 04 cũng chỉ đọc `orders_clean`, không đọc 02, nên 04 **độc lập** với 02 và 03.

```
 Lệnh:  spark-pipelines run              (chạy từ terminal hoặc bộ lập lịch, không phải spark.sql)
   |
   v  Driver đọc mọi file SQL, thấy 4 bảng và các mệnh đề FROM
 Đồ thị phụ thuộc (suy ra tự động):

     orders_clean
        |---------------------.
        v                     v
     revenue_by_region_product   sales_by_product      <- hai nhánh độc lập: chạy ĐỒNG THỜI
        |
        v
     top2_by_region                                    <- chỉ chạy sau khi revenue_by_region_product xong

 Mỗi bảng khi đến lượt: chạy như một truy vấn bình thường (Parse -> Analyze -> Optimize -> Physical -> Stage -> Task, Phần 1),
 ghi kết quả ra storage (bảng materialized view).
```

Mục đích: người viết chỉ nói **cái gì** (4 bảng và công thức của từng bảng), framework quyết định **thứ tự và song song**. Thêm một bảng mới chỉ là thêm một file SQL; thứ tự tự cập nhật theo các mệnh đề `FROM`.

#### Kết quả thực nghiệm (4.1.4)

`spark-pipelines run` dựng đồ thị `orders_clean → {revenue_by_region_product → top2_by_region, sales_by_product}` và chạy (log thực nghiệm, rút gọn):

```
orders_clean              QUEUED → PLANNING → STARTING → RUNNING → COMPLETED     (chạy trước vì mọi view khác phụ thuộc nó)
sales_by_product          PLANNING → RUNNING        ┐ chạy ĐỒNG THỜI sau khi orders_clean xong
revenue_by_region_product PLANNING → RUNNING        ┘
top2_by_region            PLANNING ... chỉ sau khi revenue_by_region_product COMPLETED
Run is COMPLETED.
```

Dữ liệu các view (đọc từ `spark-warehouse`), khớp từng bước ở 1.7:

| View | Nội dung |
|---|---|
| `orders_clean` | 10 dòng (đơn 3 và 11 bị lọc) |
| `revenue_by_region_product` | Bac/Banh 11, Bac/Sua 33, Nam/Banh 20, Nam/Nuoc 4, Nam/Sua 19 (**đúng bảng "sau shuffle #1" ở 1.7**) |
| `top2_by_region` | Bac/Sua 33 (rk 1), Bac/Banh 11 (rk 2), Nam/Banh 20 (rk 1), Nam/Sua 19 (rk 2) (**đúng đáp án 0.3**) |
| `sales_by_product` | Banh 4 đơn 31.0; Nuoc 1 đơn 4.0; Sua 5 đơn 52.0 |

Mỗi view là một job Spark bình thường đi qua đủ [A] đến [F] ở Phần 1: ví dụ `revenue_by_region_product` chính là Stage 1 đến shuffle #1 của 1.7, và `top2_by_region` là shuffle #2 đến Stage 3. Môi trường Python cần có `pyyaml` và `zstandard` (đã có trong image lab).

### N6. Optimize và Stage 1: bớt dữ liệu và bớt shuffle trước khi chạy tiếp

#### Context: N6 nằm ở đâu trong flow

Hai tính năng này tác động ở hai chỗ của flow Phần 1:

```
 Parse -> Analyze -> OPTIMIZE (Catalyst viết lại plan) -> Physical -> DAG
                        ^                                    ^
                        |                                    +-- N6b: bỏ Exchange (bỏ ranh giới stage) với scan nhỏ
                        +-- N6a: chèn thêm một bộ lọc chạy lúc chạy vào plan

 Stage 1:  scan orders -> [N6a: loại dòng chắc chắn không khớp] -> join/aggregate -> SHUFFLE WRITE
```

Cả hai cùng một mục đích: **giảm lượng dữ liệu hoặc giảm số lần shuffle trước khi chúng tốn chi phí**. Khác nhau ở tình huống áp dụng, nên mỗi tính năng dưới đây có một tình huống cụ thể và số đo.

#### N6a. Runtime bloom filter và BloomFilter V2 (Cải thiện, 4.1)

**Tình huống.** Ở Phần 1, bảng `stores` nhỏ nên được broadcast, không có shuffle phía `orders`. Giờ SuperMart lớn lên: `stores` đủ lớn để **không broadcast được** (V2 ở Phần 2), nên join thành SortMergeJoin và **cả hai bảng phải shuffle theo `store_id`**. Giám đốc chỉ hỏi khu Bắc, tức một phần nhỏ cửa hàng:

```sql
SELECT s.region, o.product_id, sum(o.amount) AS revenue
FROM orders o JOIN stores s ON o.store_id = s.store_id
WHERE s.region = 'Bac' GROUP BY s.region, o.product_id
```

Lab dựng 200.000 hóa đơn và 200 cửa hàng, trong đó 20 cửa hàng thuộc khu Bắc (10%), ép SortMergeJoin bằng `autoBroadcastJoinThreshold = -1`.

**Không có bộ lọc runtime (cách 3.x cũ, hoặc tắt cờ).** Điều kiện `region = 'Bac'` chỉ nằm ở phía `stores`. Phía `orders` không biết, nên:

```
 Stage 1  scan orders        ->  200.000 dòng
          SHUFFLE WRITE      ->  ghi 200.000 dòng (đo thực nghiệm)
 Stage 2  đọc shuffle, join với 20 cửa hàng Bắc  ->  chỉ 20.000 dòng khớp
          => 180.000 dòng bị shuffle rồi bỏ đi
```

**Có runtime bloom filter (3.3, mặc định từ 3.4 theo release notes).** Catalyst, ở bước **Optimize**, nhận ra phía `stores` được lọc rất chặt và chèn vào plan một bộ lọc cho phía `orders`:

```
 Bước trước Stage 1:  một truy vấn con nhỏ quét stores (region='Bac'), lấy 20 store_id,
                      dựng một "bloom filter" (một bản tóm tắt nhỏ gọn "những store_id nào có thể khớp")   -> 1 bản ghi
 Stage 1:             scan orders -> Filter might_contain(bloom, store_id)  -> loại dòng chắc chắn không khớp
          SHUFFLE WRITE ->  ghi 20.000 dòng (đo thực nghiệm), thay vì 200.000
 Stage 2:             đọc shuffle, join -> cùng kết quả
```

Kết quả đo trên 3.5.5 và 4.1.4 (lab `06_new_versions/runtime_filter.py`):

| | Tắt bộ lọc | Bật bộ lọc |
|---|---|---|
| Dòng `orders` ghi vào shuffle | **200.000** | **20.000** (giảm 10 lần, đúng tỷ lệ 20/200 cửa hàng) |
| Kết quả truy vấn | 5 dòng | 5 dòng, giống hệt |
| Plan | `SortMergeJoin` + 3 `Exchange` | thêm `Filter ... might_contain(Subquery scalar-subquery, xxhash64(store_id))` ở scan `orders`, và truy vấn con `bloom_filter_agg(...)` ở phía `stores` |

Bộ lọc này **không bao giờ loại nhầm dòng có khớp** (chỉ có thể để lọt một số dòng không khớp, gọi là dương tính giả), nên join phía sau vẫn cho kết quả chính xác; ở lab không có dòng dương tính giả nào (đúng 20.000 dòng).

**Điều kiện áp dụng (cấu hình):** `spark.sql.optimizer.runtime.bloomFilter.enabled`; phía tạo (`stores` đã lọc) nhỏ hơn `creationSideThreshold` (mặc định 10 MB); phía áp (`orders`) lớn hơn `applicationSideScanSizeThreshold` (mặc định 10 GB). **Trong lab tôi hạ ngưỡng 10 GB xuống 1 byte** để dữ liệu nhỏ vẫn kích hoạt; ở quy mô thật ngưỡng này chỉ cho bộ lọc chạy khi bảng đủ lớn để đáng làm. Với Phần 1 (bảng `stores` được broadcast), không có shuffle phía `orders` để bớt, nên không kích hoạt.

**BloomFilter V2 (4.1, theo release notes)** là phiên bản mới của chính cấu trúc bộ lọc này, mặc định từ 4.1. Trong lab, plan trên 3.5.5 và 4.1.4 **giống nhau** (cùng `bloom_filter_agg`, cùng `might_contain`) và cùng số dòng shuffle, nên khác biệt của V2 nằm ở bên trong cấu trúc bộ lọc (độ chính xác, tốc độ) chứ không thấy ở plan hay số dòng; tài liệu không đo được và không khẳng định số liệu cho phần này.

#### N6b. Small-data single-task (Mới, 4.3, opt-in)

**Tình huống.** Nhiều truy vấn thực tế (dashboard, kiểm tra nhanh) chỉ đọc **một file nhỏ** rồi cộng hoặc sắp xếp. Ở 3.x vẫn có Exchange và 4 reduce task cho vài chục dòng; AQE chỉ gộp phía đọc, Exchange vẫn tồn tại (1.10).

Cấu hình `spark.sql.optimizer.singleTaskExecution.enabled` (SPARK-57851, mặc định tắt). Lab dựng 12 hóa đơn trong **một file** và thử bốn truy vấn, bật và tắt cờ (4.3.0, `06_new_versions/single_task_simple.py`):

| Truy vấn | Tắt cờ | Bật cờ | Kết quả |
|---|---|---|---|
| **A.** scan + `GROUP BY product_id` | 1 `Exchange`, hai stage (1 task, rồi 4 task) | **0 `Exchange`, một stage, 1 task** | Giống hệt |
| **B.** scan + `ORDER BY amount DESC` | 1 `Exchange`, stage 1 task, 4 task, 1 task | **0 `Exchange`, một stage, 1 task** | Giống hệt |
| **C.** scan + join broadcast + `GROUP BY region` | 1 `Exchange` | 1 `Exchange` (không đổi) | Giống hệt |
| **D.** scan + window `PARTITION BY product_id` | 1 `Exchange` | 1 `Exchange` (không đổi) | Giống hệt |

Hình dung với truy vấn A:

```
 Tắt cờ:  Stage 1 (1 task): scan + partial_sum  --Exchange-->  Stage 2 (4 task): sum cuối
 Bật cờ:  Stage 1 (1 task): scan + sum, xong    (không Exchange, không stage thứ hai)
```

**Điều kiện:** tối ưu chỉ áp dụng cho truy vấn **đơn giản trên một scan nhỏ một partition** rồi sort hoặc aggregate (A, B). Truy vấn có join hoặc window (C, D) hoặc nhiều tầng shuffle như bài top-2 của SuperMart (3 `Exchange`, plan không đổi dù bật cờ, đo bằng `06_new_versions/single_task.py`) **không thuộc phạm vi**. Vì vậy trong flow đầy đủ của Phần 1, N6b không làm thay đổi gì; nó hữu ích cho các truy vấn nhỏ lặp đi lặp lại, nơi chi phí lên lịch thêm stage và 4 task so với vài chục dòng là đáng kể. Tài liệu chưa đo thời gian chạy.

### N7. Shuffle và chịu lỗi (Cải thiện)

#### Context: N7 nằm ở đâu trong flow

N7 nằm ở hai chỗ đã thấy ở Phần 1: **shuffle write và shuffle read** (S1.d, S2.a, S2.c) và **phục hồi sau sự cố** (1.9). Khi một file shuffle mất hoặc hỏng giữa hai stage, Spark phải chạy lại các map task đã tạo ra file đó. Câu hỏi của N7 là: *chạy lại có an toàn không, và Spark có biết khi nào chạy lại một task thì chưa đủ?*

#### "Tất định" là gì

Nói đơn giản: **một task là tất định (deterministic) nếu chạy lại nhiều lần với cùng đầu vào thì lần nào cũng cho cùng đầu ra**. Ngược lại là **không tất định** (non-deterministic, release notes 4.2 dùng từ *indeterminate*).

| Tất định (chạy lại cho kết quả y hệt) | Không tất định (chạy lại có thể khác) |
|---|---|
| Task 1.2 cộng tạm theo khóa `(region, product_id)` ở Phần 1: chạy lại luôn ra `(Nam,Banh)=9`, `(Bac,Sua)=8`, ... | Gán ngẫu nhiên: `rand()`, `uuid()` |
| Filter `order_date >= '2026-10-01'` | Lấy thời điểm hiện tại: `now()`, `current_timestamp()` |
| Join, sum, sort theo khóa | Đọc từ nguồn đang thay đổi, hoặc phân phối dòng theo thứ tự đến (ví dụ `repartition(n)` kiểu round-robin) |

> **Hình dung đời thực.** Kế toán được bảo: "mỗi hóa đơn, hãy gieo xúc xắc để xếp vào một trong 4 nhóm kiểm toán". Nếu kế toán đó phải làm lại xấp hóa đơn của mình, lần gieo thứ hai gần như chắc chắn **khác** lần đầu: hóa đơn số 5 lần trước rơi vào nhóm 1, lần này rơi vào nhóm 3.

#### Vì sao không tất định làm hỏng shuffle (minh họa, không phải số đo)

Phần 1 an toàn vì mọi task đều tất định. Xét một biến thể của truy vấn: ngay ở Stage 1, mỗi hóa đơn được **gán ngẫu nhiên vào một trong 4 nhóm** (`rand()`) rồi shuffle theo nhóm. Mô phỏng sự cố:

```
 t1  Task 1.2 chạy lần 1: hóa đơn 5 -> nhóm 1, hóa đơn 6 -> nhóm 3. Ghi file shuffle_0_9_0 (E1).
 t2  Task 2.1 (phụ trách nhóm 1) đọc đoạn nhóm 1 của file này: có hóa đơn 5.     => đã tính hóa đơn 5
 t3  E1 chết: file shuffle_0_9_0 mất.
 t4  Task 2.3 (phụ trách nhóm 3) báo FetchFailed. Spark chạy lại Task 1.2 (lần 2).
 t5  Task 1.2 lần 2: hóa đơn 5 -> nhóm 3, hóa đơn 6 -> nhóm 0 (gieo xúc xắc lại).
 t6  Task 2.3 đọc đoạn nhóm 3 của file mới: có hóa đơn 5.                         => hóa đơn 5 tính LẦN HAI
     hóa đơn 6 -> nhóm 0, nhưng Task 2.0 (nhóm 0) đã đọc xong từ trước => hóa đơn 6 không được tính
 Kết quả: hóa đơn 5 bị tính 2 lần, hóa đơn 6 bị bỏ sót, không có báo lỗi nào.
```

Đây là vấn đề của **chạy lại một phần**: một số reduce task đã dùng bản cũ của đầu ra, số còn lại dùng bản mới, nhưng hai bản không khớp nhau.

#### Spark cải thiện theo từng version (nguồn: release notes)

| Version | Tính năng | JIRA | Giúp gì trên flow |
|---|---|---|---|
| 3.2 | "Add checksum for shuffle blocks" | SPARK-35275 | Mỗi block shuffle có checksum, phát hiện block **hỏng** khi đọc (S2.a) |
| 4.0 | "Support CRC32C for Shuffle Checksum" | SPARK-49459 | Thêm thuật toán checksum CRC32C |
| 4.0 | "Cleanup shuffle dependencies based on `ShuffleCleanupMode`" | SPARK-47764 | Chọn thời điểm dọn file shuffle (đĩa executor ở 1.7) |
| 4.1 | "Checksum-based shuffle stage full retry to avoid incorrect results" | SPARK-51756 | Khi chạy lại cho kết quả sai lệch, **chạy lại cả stage** thay vì chỉ task mất (chống tình huống t1 đến t6 ở trên) |
| 4.1 | "Fast fail when shuffle fetch failure happens" | SPARK-52395 | Phát hiện lỗi đọc shuffle nhanh hơn |
| 4.1 | "Prefer to use native Netty transports by default" | SPARK-54032 | Đường truyền shuffle qua mạng (fetch remote ở S2.a) dùng bản native |
| 4.2 | "Support query-level indeterminate shuffle retry" | SPARK-55064 | Mở rộng chạy lại không tất định tới **mức cả query** |
| 4.2 | "Roll back and fully retry succeeding shuffle map stages when a shuffle checksum mismatch is detected" | SPARK-54556 | Khi checksum lệch, quay lui và chạy lại các stage map phía sau |
| 4.2 | "Enable zero-copy sendfile for FileRegion in native Netty transports" | SPARK-56279 | Gửi file shuffle qua mạng bớt sao chép bộ nhớ |

#### Hai việc khác nhau: phát hiện block hỏng và nhận biết chạy lại cho kết quả khác

Hai việc này dễ bị gộp thành một, nên tách ra:

| Việc cần làm | Câu hỏi | 3.x | 4.x |
|---|---|---|---|
| Phát hiện block hỏng | "Block shuffle đọc lên có còn nguyên vẹn không?" | Checksum (SPARK-35275, 3.2): so checksum khi đọc ở S2.a | Giữ nguyên, thêm CRC32C (4.0) |
| Xử lý file shuffle mất (executor chết) | "File không còn, làm gì?" | `FetchFailed`, chạy lại map task tạo ra file đó. Không dùng checksum | Giữ nguyên, thêm fast fail (SPARK-52395, 4.1) |
| Nhận biết chạy lại có cho đầu ra khác không | "Chạy lại Task 1.2 có ra đúng như lần trước không?" | Suy đoán theo loại toán tử trong stage (có `rand()`, round-robin hay không); nếu nghi không tất định thì chạy lại cả stage. Không dùng checksum (kiến thức nền, chưa kiểm chứng) | Từ 4.1 (SPARK-51756), theo tên tính năng: so checksum đầu ra giữa lần chạy đầu và lần chạy lại để biết có khác thật không, khác thì chạy lại cả stage. 4.2 mở rộng đến mức cả query (SPARK-55064, SPARK-54556) |

Trên kịch bản t1 đến t6: ở 3.x, checksum 3.2 không giúp gì cho lỗi này, vì block ở t6 không hỏng, chỉ là khác bản cũ. Việc bảo vệ dựa vào suy đoán theo toán tử. Từ 4.1, việc nhận biết dựa trên so sánh đầu ra thật (kết quả mong đợi: Stage 1 chạy lại đủ 3 task, mọi reduce task đọc cùng một bản). Lợi ích có thể có là không phải đoán: đầu ra giống hệt thì không cần chạy lại cả stage.

**Ghi chú về độ tin cậy.** Bảng trên chép nguyên tên mục trong release notes chính thức. Hai phần chưa được kiểm chứng trong tài liệu: (1) cơ chế bên trong của SPARK-51756 (so sánh checksum giữa hai lần chạy) được suy ra từ tên tính năng; (2) việc 3.x đã có cách nhận biết stage không tất định dựa trên loại toán tử là kiến thức nền, các trang release notes 3.0 và 3.2 không nhắc đến. Lab không tái hiện được sự cố (cần ép executor chết giữa hai stage), nên kịch bản t1 đến t6 là minh họa.

### N8. Quan sát AQE: UI mới (Cải thiện, 4.2)

> **Hình dung đời thực.** Bảng điều khiển của kế toán trưởng hiện hai kế hoạch cạnh nhau: kế hoạch viết trên giấy trước khi làm và kế hoạch sau khi ông sửa theo thực tế (ví dụ gộp 4 hộp thành 1). Người xem thấy ngay ông đã đổi chỗ nào và vì sao, thay vì phải đoán.

*Theo release notes.* Ở 3.x muốn so sánh `Initial Plan` với `Final Plan` ở 1.10, người dùng đọc từ `explain()` hoặc tìm trong Spark UI. Web UI mới của 4.2 (dark mode, plan SQL zoom được, so sánh plan đầu và cuối AQE) đặt hai plan cạnh nhau. 4.3 đặt Content Security Policy mặc định an toàn hơn. Đây là cải thiện vận hành, không đổi flow.

### N9. Streaming: cùng flow của Phần 1, nhưng chạy dài hạn

Mục này đi lại đúng các bước của Phần 1 ([A] logical plan, [B] optimize, [C] physical, [D] stage, [E] task, 1.7 dữ liệu chảy, 1.9 sự cố, [F] AQE) trên **cùng dữ liệu SuperMart**, và ở mỗi bước chỉ ra thành phần nào **mới chỉ có ở streaming** (offset, trigger, checkpoint, state) rồi 3.x và 4.x khác nhau thế nào ở thành phần đó.

#### N9.0 Tình huống và điểm khác với chạy một lần

> **Tình huống.** Giám đốc SuperMart muốn màn hình **doanh thu quý 4 theo khu vực, tự cập nhật** mỗi khi cửa hàng gửi thêm file hóa đơn. Hóa đơn đến theo 3 đợt file P0, P1, P2 (đúng 3 file của Phần 1, nhưng nay đến lần lượt). Truy vấn rút gọn so với Phần 1: lọc quý 4, join bảng cửa hàng để lấy region, cộng doanh thu theo region (bỏ phần xếp hạng top 2).

Phần 1 là **chạy một lần**: đọc cả 12 hóa đơn, ra kết quả, kết thúc. Streaming khác ở chỗ truy vấn **không kết thúc** và phải nhớ những gì đã xử lý. Vì vậy xuất hiện bốn thành phần không có ở Phần 1:

| Thành phần mới | Là gì | Ví dụ trong tình huống |
|---|---|---|
| **Trigger** | Nhịp đồng hồ của driver: cứ mỗi khoảng thời gian thì kiểm tra có việc mới không | `trigger(processingTime="2 seconds")`: mỗi 2 giây kiểm tra một lần |
| **Offset** | "Vị trí đã đọc đến" của nguồn | Nguồn file: danh sách file đã nhận. Kafka: số thứ tự message |
| **State (sổ cộng dồn)** | Kết quả tạm được giữ **giữa các đợt**, theo từng khóa | Doanh thu hiện tại của Bắc và Nam: 2 dòng, dù đã qua hàng chục hóa đơn |
| **Checkpoint** | Thư mục trên đĩa bền (HDFS, S3) ghi offset và state để làm tiếp sau khi chết | Gồm `offsets/`, `commits/`, `sources/`, `state/` (xem N9.2) |

> **Hình dung đời thực.** Trước đây: giao cả xấp 12 hóa đơn cho kế toán, làm xong ra về. Nay: kế toán ngồi cạnh hộp thư. Cứ mỗi 2 phút (trigger), kế toán nhìn hộp thư xem có file mới không (offset). Có thì lấy ra xử lý, **cộng vào cuốn sổ cộng dồn** (state), rồi ghi vào nhật ký "đã xong đến file nào, sổ đang ghi gì" (checkpoint). Nếu kế toán nghỉ đột xuất, người thay thế mở nhật ký và sổ, làm tiếp đúng chỗ dừng.

#### N9.1 Vòng lặp của driver: ai biết có dữ liệu mới, và biết bằng cách nào

Câu hỏi: khi cửa hàng ghi `batch1.json` vào thư mục, **driver biết bằng cách nào**? Thực nghiệm (lab [streaming_driver_loop.py](../labs/05_supermart_flow/streaming_driver_loop.py), trigger 2 giây, thả file ở giây thứ 5 và 13):

```
 t=0s    start()    Driver bật vòng lặp. Mỗi 2 giây có một lần trigger.
 mỗi trigger:  driver tự HỎI nguồn "có gì mới kể từ offset đã xử lý?"   (đo được: latestOffset)
    - Không có gì mới:  ~5 ms rồi thôi, KHÔNG sinh job, KHÔNG tốn số batch
    - Có file mới:      chạy một micro-batch (bên dưới)
 micro-batch (đo được trên đợt 1, 3.5.5):
    latestOffset 60 ms   hỏi nguồn, nhận offset mới
    walCommit    26 ms   GHI offset của đợt này vào checkpoint/offsets/0  (trước khi chạy)
    queryPlanning 130 ms dựng plan cho đợt này
    getBatch     37 ms   xác định dữ liệu của đợt (file batch0.json)
    addBatch  1853 ms    chạy job thật: stage, task, shuffle, ghi state
    commitOffsets 27 ms  GHI dấu hoàn tất vào checkpoint/commits/0 (sau khi chạy xong)
```

Điểm cần nhớ: **ở cả 3.5.5 và 4.0.0, driver tự hỏi nguồn theo trigger (poll), nguồn không báo ngược về driver.** Cả hai bản cho cùng mẫu số liệu (4.0.0 đợt 1: `latestOffset` 53 ms, `addBatch` 1392 ms; lần trigger không có dữ liệu: `latestOffset` 3 ms, `triggerExecution` 5 ms). Số `batchId` chỉ tăng khi thật sự có dữ liệu: các trigger rỗng không tạo batch.

Về câu hỏi "4.x có cách nào để driver được báo có dữ liệu thay vì tự hỏi": trong các version đã chạy (3.5.5, 4.0.0) không có. Các release notes 4.1 đến 4.3 không đề cập đến thay đổi cách nguồn được phát hiện. Cải tiến độ trễ của 4.x là **Real-time Mode**, đổi cách một đợt *chạy* (xem N9.9), không phải đổi cách phát hiện dữ liệu.

#### N9.2 Checkpoint chứa gì (thực nghiệm)

Sau 2 đợt, thư mục checkpoint (trích từ lab, 3.5.5):

```
 checkpoint/
 ├─ metadata                  id của truy vấn
 ├─ offsets/0, offsets/1      GHI TRƯỚC khi chạy đợt N: "đợt N sẽ đọc đến offset nào"   {"logOffset":0}, {"logOffset":1}
 ├─ commits/0, commits/1      GHI SAU khi chạy xong đợt N: "đợt N đã hoàn tất"
 ├─ sources/0/0, 1            danh sách file nguồn đã nhận (nguồn file)
 └─ state/0/                  sổ cộng dồn của toán tử state số 0
      ├─ 0/1.delta, 2.delta    phần state 0: thay đổi của đợt 1, đợt 2
      └─ 1/1.delta, 2.delta    phần state 1: thay đổi của đợt 1, đợt 2
```

Hai cặp file cho thấy logic phục hồi (theo thiết kế của Structured Streaming): nếu chết **giữa `offsets/N` và `commits/N`**, lúc khởi động lại driver thấy "đợt N đã được lên kế hoạch nhưng chưa hoàn tất" nên chạy lại đợt N trên **đúng khoảng offset cũ**, không đọc lệch. State có 2 phần (`0/` và `1/`) vì `spark.sql.shuffle.partitions = 2` trong lab: mỗi reduce task của stage có state giữ một phần cố định.

**Khác biệt quan sát được giữa 3.5.5 và 4.0.0:** thư mục `state/0/` ở 4.0.0 có thêm `_metadata/metadata`, ở 3.5.5 không có. Đây là siêu dữ liệu mô tả toán tử state; Phục vụ State Data Source và `state-metadata` của 4.0 (N9.6), chưa kiểm chứng cơ chế đọc.

#### N9.3 [A] Từ code đến logical plan

**Phần 1:** code dựng cây toán tử `Relation orders → Filter → Join → Aggregate`; chạy khi gặp action.

**Streaming:** nguồn là `readStream` thay vì `read`, và không có action: `writeStream.start()` bắt đầu vòng lặp ở N9.1. Cây logic được dựng **một lần**, rồi mỗi đợt Spark tạo bản thực thi riêng cho khoảng offset của đợt đó (mục `queryPlanning`: 130 ms ở đợt đầu, 26 ms ở đợt sau).

| | 3.x | 4.x |
|---|---|---|
| Client gửi `start()` | Cùng JVM với driver; streaming qua Spark Connect có từ 3.5 (*theo release notes*) | `transformWithState` (N9.5) dùng được qua Spark Connect từ 4.1 (*theo release notes*) |
| Nguồn trong checkpoint | Nhận diện nguồn theo thứ tự khai báo (*kiến thức nền, chưa kiểm chứng*) | Đặt **tên** cho source/sink để thêm hoặc đổi thứ tự nguồn không phá checkpoint (4.2, *theo release notes*) |

> **Hình dung đời thực (đặt tên nguồn).** 3.x: nhật ký ghi "đã xử lý đến hộp thư số 1, số 2". Thêm hộp thư mới (đơn online) vào giữa làm số cũ lệch. 4.x: mỗi hộp thư có nhãn tên ("cửa hàng", "đơn online"), thêm hộp thư mới không làm lệch nhãn cũ.

**Lưu ý về vai trò:** client chỉ gửi `start()` **một lần**. Cửa hàng ghi file vào thư mục hoặc đẩy message vào Kafka **không phải là client**; chúng là nguồn dữ liệu, driver tự đọc theo N9.1.

#### N9.4 [B] và [C] Optimize và Physical plan: toán tử state được chèn vào

**Phần 1:** `Aggregate` thành `partial_sum → Exchange → sum` (hai bước).

**Streaming:** vì tổng phải **cộng dồn qua các đợt**, Spark chèn thêm hai toán tử đọc và ghi state. Plan thật của micro-batch (đọc từ dưới lên, trích từ lab, giống nhau về hình dạng ở 3.5.5 và 4.0.0):

```
 HashAggregate(sum)                          [cộng cuối]
 StateStoreSave        <- GHI tổng mới vào sổ cộng dồn
 HashAggregate(merge_sum)
 StateStoreRestore     <- ĐỌC tổng cũ từ sổ cộng dồn
 HashAggregate(merge_sum)
 Exchange hashpartitioning(region, 2)        [shuffle theo region, như Exchange #1 ở Phần 1]
 HashAggregate(partial_sum)                  [cộng tạm trong từng task]
 BroadcastHashJoin (stores broadcast)
 Filter (order_date >= 2026-10-01)
 FileScan json                               [chỉ đọc file của đợt này]
```

So với Phần 1: cùng `Filter → Join → partial_sum → Exchange`, nhưng sau Exchange có cặp `StateStoreRestore` / `StateStoreSave` bao quanh phép cộng. Tên lý do của Exchange khác nhau giữa hai bản: 3.5.5 ghi `ENSURE_REQUIREMENTS`, 4.0.0 ghi `REQUIRED_BY_STATEFUL_OPERATOR` (hình dạng plan giữ nguyên, chỉ nhãn lý do rõ hơn).

| | 3.x | 4.x |
|---|---|---|
| Phép gộp có sẵn (`sum`, `count`) | Spark tự chèn `StateStoreRestore/Save`, state = một giá trị cho mỗi khóa | Giữ nguyên (đã chạy trên 4.0.0) |
| Logic tự viết (ví dụ "cửa hàng im lặng 30 phút") | `flatMapGroupsWithState` (Scala/Java), `applyInPandasWithState` (Python, 3.4): **một** đối tượng state cho mỗi khóa, một timeout | `transformWithState` (4.0): **nhiều biến state có kiểu**, timer, TTL; có Python |

> **Hình dung đời thực.** 3.x: mỗi khu vực có **một ô duy nhất** trong sổ; muốn ghi thêm gì cũng phải nhét vào ô đó, và chỉ có một đồng hồ báo cho cả khu. 4.0: mỗi khu vực có **nhiều ngăn có nhãn** (tổng tiền, số đơn, lần cuối có hóa đơn), mỗi ngăn tự đặt giờ nhắc và hạn hết hiệu lực riêng.

*Cột 3.x và timer, TTL của 4.0 là theo release notes và kiến thức nền; chưa chạy lại.*

**Giải thích chậm: state là gì và `transformWithState` đổi gì.**

1. **State là sổ cộng dồn, theo từng khóa.** Mỗi đợt chỉ có hóa đơn mới, nhưng muốn biết "tổng doanh thu từ đầu tới giờ" thì phải nhớ kết quả của các đợt trước. Chỗ nhớ đó là state. Sổ có **một dòng cho mỗi khóa** (khu vực Bắc một dòng, Nam một dòng), không phải một dòng cho mỗi hóa đơn; logic cũng chạy riêng cho từng khóa.
2. **State và checkpoint không đồng nghĩa.** State là dữ liệu sống mà toán tử đang giữ trong state store. Checkpoint là nơi state được ghi xuống đĩa định kỳ (`state/0/k/N.delta`) để khôi phục sau sự cố. State có trước, checkpoint là bản sao lưu.
3. **Phép gộp có sẵn tự dùng state, logic tự viết thì không.** `sum`, `count` được Spark tự chèn `StateStoreRestore/Save` (3.x và 4.x giống nhau). Còn logic như "30 phút không có hóa đơn thì cảnh báo" phải gọi hàm riêng (`flatMapGroupsWithState` ở 3.x, `transformWithState` ở 4.0), tự khai báo state, tự chọn có dùng timer hay không (ở lab, `timeMode="None"` nghĩa là không dùng). Cả hai đều là opt-in: Spark chỉ lưu state và gọi hàm lúc có dữ liệu hoặc lúc timer đến hạn; nhớ gì, hẹn bao lâu, cảnh báo gì là code của người dùng.
4. **Cả hai cùng ý tưởng, khác cách tổ chức.** Cùng là "đọc state của khóa, chạy logic, ghi lại, có hẹn giờ". 3.x gom mọi thứ vào **một** đối tượng state và **một** timeout. 4.0 cho **nhiều biến có tên và có kiểu**, **nhiều timer** (ví dụ 30 phút và 50 phút), **TTL** theo từng biến để tự xóa state cũ (cửa hàng đóng cửa lâu thì tự quên, sổ không phình mãi), và API Python (`transformWithStateInPandas`).
5. **Timer là thứ phát hiện "không có gì mới".** Dữ liệu không đổi (Bắc 10, Nam 5) thì không có hóa đơn nào kích hoạt logic; chính timer đến hạn kích hoạt logic của khóa đó, dù không có dữ liệu mới. Không khai báo TTL thì state vẫn giữ mãi.

*Mức kiểm chứng:* đã chạy 4.0.0 là biến state có kiểu và kết quả `{44.0, 5}`, `{43.0, 5}`. Timer và TTL theo release notes. Cách chọn loại timeout ở 3.x và việc timer chạy khi không có dữ liệu mới là kiến thức nền, chưa kiểm chứng trong repo.

#### N9.5 [D] và [E] Stage và task: mỗi đợt chạy lại, state gắn với task

**Phần 1:** Stage 1 đọc 3 file bằng 3 task; Stage 2 có 4 task sau Exchange; kết thúc khi job xong.

**Streaming:** mỗi đợt tạo một job mới có cùng hình dạng (Stage đọc và lọc, Exchange, Stage có state), nhưng:
- Stage đầu **chỉ đọc file mới của đợt** (đợt 1: 1 file `batch0.json`).
- Stage sau Exchange có **số task cố định = số partition của state** (2 trong lab). Task `k` luôn giữ phần state `k`: mở `state/0/k/N.delta` của đợt trước, cộng dòng mới, ghi `N+1.delta`. Vì vậy mỗi đợt thấy hai file `delta` mới ở mỗi thư mục `state/0/0` và `state/0/1` (mục N9.2).
- Do state được chia cố định theo số partition, đổi `spark.sql.shuffle.partitions` sau khi đã có checkpoint không đổi được số partition của state (*kiến thức nền, chưa kiểm chứng*). Điều này khác với Phần 1, nơi AQE tự đổi số task sau shuffle.

Ví dụ `transformWithState` (4.0.0) với biến state `rev` kiểu `{revenue, n}` (đã chạy):

```python
class RunningRevenue(StatefulProcessor):
    def init(self, handle):  self.st = handle.getValueState("rev", "revenue DOUBLE, n LONG")
    def handleInputRows(self, key, rows, timers):
        revenue, n = self.st.get() if self.st.exists() else (0.0, 0)
        for pdf in rows: revenue += pdf["amount"].sum(); n += len(pdf)
        self.st.update((revenue, n));  yield pd.DataFrame({"region": [key[0]], "revenue": [revenue], "orders": [n]})
out = stream.groupBy("region").transformWithStateInPandas(RunningRevenue(), ..., outputMode="Update", timeMode="None")
```

> Yêu cầu môi trường: `transformWithStateInPandas` cần `pyarrow`, `pandas` **và** `grpcio`/`protobuf` (state server). Image `apache/spark:4.0.0-python3` không kèm các gói này; lab dùng image dựng thêm từ `labs/Dockerfile`. Khi thiếu `grpcio`, worker báo "crashed" mà không nêu nguyên nhân.

#### N9.6 Dữ liệu chảy: lần theo từng đợt (thực nghiệm trên 3.5.5 và 4.0.0, cùng số)

Lab [streaming_flow.py](../labs/05_supermart_flow/streaming_flow.py) dùng `groupBy` có sẵn; mỗi đợt chạy trên cùng một checkpoint:

| Đợt | File tới | Dòng qua lọc quý 4 và join | Số trên màn hình | Số khóa trong sổ cộng dồn |
|---|---|---|---|---|
| 1 (batch id=0) | P0: đơn 1, 2, 3, 4 | 3 (đơn 3 tháng 9 bị lọc) | Bắc **15**, Nam **7** | 2 |
| 2 (batch id=1) | P1: đơn 9, 10, 11, 12 | 3 (đơn 11 tháng 8 bị lọc) | Bắc **30**, Nam **30** | 2 |
| 3 (batch id=2) | P2: đơn 5, 6, 7, 8 | 4 | Bắc **44**, Nam **43** | 2 |

Đợt 3 ra 44 và 43, đúng bằng kết quả chạy một lần ở Phần 1. Sổ cộng dồn **chỉ có 2 dòng** sau cả 3 đợt, không phải 12 dòng: state có kích thước theo số khóa, không theo số hóa đơn. `transformWithState` ở N9.5 cho **cùng 15 / 30 / 44 và 7 / 30 / 43**, kèm số đơn (Bắc 2, 3, 5; Nam 1, 3, 5): nó không đổi kết quả của bài toán này, chỉ đổi mức tự do khi logic phức tạp hơn phép cộng.

**Xem sổ cộng dồn (kiểm tra, vận hành).** Giám đốc hỏi "Bắc đang là 44, số đó đúng không?".

- **3.x:** không có cách chính thức. Trên 3.5.5, `spark.read.format("statestore")` báo `DATA_SOURCE_NOT_FOUND`.
- **4.0 (Mới): State Data Source.** Trên 4.0.0, đọc trực tiếp checkpoint như một bảng:

```
spark.read.format("statestore").option("path", ckpt).load()
+-----+------+------------+
|key  |value |partition_id|
+-----+------+------------+
|{Bac}|{44.0}|0           |
|{Nam}|{43.0}|0           |
```

Với truy vấn `transformWithState`, thêm `.option("stateVarName", "rev")` thì thấy `{44.0, 5}`, `{43.0, 5}` (doanh thu, số đơn). `format("state-metadata")` cho biết toán tử, số partition (2), batch nhỏ nhất và lớn nhất (0 và 2).

> **Hình dung đời thực.** 3.x: sổ khóa trong két, muốn biết số dư phải hỏi kế toán. 4.0: giám đốc mở trực tiếp cuốn sổ ra đọc, kế toán không phải ngừng việc.

#### N9.7 1.9 Khi có sự cố: khôi phục từ checkpoint

**Phần 1:** executor chết, Spark chạy lại task mất theo lineage; không có gì lưu lại.

**Streaming:** ngoài sự cố executor (xử lý như Phần 1 trong từng đợt), còn có sự cố **cả truy vấn dừng** (driver chết, cluster khởi động lại). Khi đó nhật ký ở N9.2 quyết định làm tiếp thế nào: đọc `commits/` để biết đợt nào hoàn tất, nạp state từ `state/`, nếu có đợt "đã có offsets nhưng chưa có commits" thì chạy lại đợt đó đúng offset cũ.

| | 3.x | 4.x (*theo release notes*) |
|---|---|---|
| Lưu state | RocksDB state store (3.2); changelog checkpoint, chỉ ghi phần thay đổi (3.5) | Virtual column families (4.0), tự sửa snapshot khi hỏng (4.1), row checksum (4.2) |

**Giải thích:** đây là về **độ bền của state**, tách khỏi State Data Source (đọc state để kiểm tra). State thường là thứ khó phục hồi nhất: mất nó thì "Bắc 44" không tính lại được nếu hóa đơn cũ đã bỏ. Ba lớp bảo vệ: changelog checkpoint (3.5) chỉ ghi phần thay đổi giữa hai snapshot; **snapshot repair** tự dựng lại snapshot hỏng từ changelog thay vì dừng truy vấn; **row checksum** (4.2) đánh dấu từng dòng state để phát hiện hỏng sớm. Cả ba mới chỉ theo release notes, chưa tái hiện.

> **Hình dung đời thực.** Cuốn sổ bị rách một trang khi di chuyển. 3.x: kế toán phải dừng, tìm bản sao. 4.x: sổ có mã kiểm tra từng dòng và tự dựng lại trang rách từ bản ghi các lần thay đổi.

#### N9.8 [F] AQE trong streaming

**Phần 1:** AQE đổi số task và cách join dựa trên số đo thật sau mỗi stage.

**Streaming:** stage có state không đổi được số partition (N9.5), nên AQE có chỗ dùng hẹp hơn. Ở 3.x không áp dụng. Từ 4.1 AQE được mở rộng cho truy vấn streaming **không state** (*theo release notes*), tức phần Stage đọc, lọc, join trước Exchange của mỗi đợt.

#### N9.9 Độ trễ: từ lúc file tới đến lúc màn hình đổi số

Mỗi đợt là một job nên độ trễ bị chặn dưới bởi nhịp trigger. Có hai kiểu xử lý dữ liệu liên tục:

| | Micro-batch | Pure streaming (xử lý từng bản ghi) |
|---|---|---|
| Cách làm | Gom bản ghi đến trong một khoảng thành một lô, chạy như job (đúng N9.1) | Toán tử chạy thường trực; mỗi bản ghi đến được xử lý và chuyển sang toán tử kế tiếp ngay |
| Độ trễ | Cỡ trigger cộng thời gian chạy đợt | Cỡ mili giây |
| Chi phí | Dùng lại plan, stage, shuffle, chịu lỗi theo stage như batch; chỉ cần tài nguyên khi có đợt | Phải giữ tài nguyên chạy thường trực |
| Engine ví dụ | Spark Structured Streaming (mặc định) | Flink, Kafka Streams |

> **Hình dung đời thực.** Micro-batch giống **xe buýt chạy theo giờ**: hóa đơn đến lúc nào cũng phải chờ chuyến kế tiếp, rồi cả xe được xử lý cùng nhau. Pure streaming giống **băng chuyền**: mỗi hóa đơn rơi xuống là kế toán bên cạnh nhận ngay, nhưng phải có người đứng cạnh băng chuyền suốt.

**Đo micro-batch.** Lab [streaming_modes.py](../labs/05_supermart_flow/streaming_modes.py): nguồn sinh 5 dòng mỗi giây, trigger 2 giây (mỗi đợt 10 dòng). Độ trễ từ lúc dòng sinh ra đến lúc đợt xử lý đến dòng đó: **0,84 đến 2,67 giây (3.5.5)** và **0,62 đến 2,47 giây (4.0.0)**. Dòng đến ngay sau khi đợt trước bắt đầu phải chờ gần trọn 2 giây trigger. Độ trễ bị chặn dưới bởi cỡ trigger, không phải do tính toán chậm.

**3.x có chế độ gần pure streaming không?** Có, **Continuous Processing** (từ 2.3, thử nghiệm): `trigger(continuous="1 second")`, task chạy thường trực. Thực nghiệm trên cả 3.5.5 và 4.0.0:

| Truy vấn | Kết quả |
|---|---|
| Chọn cột, lọc | Chạy, mỗi epoch (1 giây) commit một lần |
| `groupBy(...).count()` | Lỗi `Continuous processing does not support Aggregate operations` |

Luồng SuperMart có `groupBy` theo region và state (N9.4), nên Continuous Processing **không dùng được cho đúng luồng này**.

**4.x: Real-time Mode (Mới)** lấp khoảng trống đó (*theo release notes và kiến thức nền về thiết kế; chưa chạy thực nghiệm trong repo*).

**Hiểu đúng trước: đây không phải micro-batch 100 ms.** Một chu trình micro-batch (hỏi offset, lập plan, dựng DAG, giao task, ghi, lưu checkpoint) đã tốn cỡ giây ở lab (N9.9 đo ở trên: pha `addBatch` một mình 1853 ms), nên lặp mỗi 100 ms là không khả thi. Real-time Mode đi hướng khác: vẫn là Structured Streaming (cùng API `readStream`/`writeStream`, cùng nguồn, offset, checkpoint, state, Catalyst, driver, stage, task), nhưng đổi **cách thực thi**:

| | Micro-batch (3.x, mặc định 4.x) | Real-time Mode (4.1, 4.3) |
|---|---|---|
| Đơn vị xử lý | Một lô dữ liệu mỗi trigger | Từng dòng, ngay khi đến |
| Hỏi offset, lập plan, dựng DAG, giao task | Mỗi trigger | Một lần ở đầu mỗi **batch dài** (cỡ phút, cấu hình được) |
| Task | Đọc xong khoảng offset đã chốt rồi kết thúc | Chạy liên tục suốt batch dài, đọc dòng nào đến xử lý dòng đó |
| Stage | Stage sau chờ mọi task Stage trước ghi xong file shuffle | Các stage chạy đồng thời |
| Shuffle | Ghi file `.data/.index`, rồi reduce đọc | Đẩy dòng qua luôn (pipelined shuffle) |
| Checkpoint | Sau mỗi lô | Theo nhịp batch dài |
| Độ trễ | Bị chặn dưới bởi trigger (đo 0,62 đến 2,67 s ở trigger 2 s) | Cỡ 100 ms (số của nhà cung cấp) |

```
 Micro-batch (3.x):   Stage 1 ======= xong ======>  Stage 2 =======>    (Stage 2 phải chờ Stage 1 xong)
 Real-time Mode:      Stage 1 ======>
                            Stage 2 =====>                              (chạy đồng thời, pipelined shuffle)
```

**Một lần cho mỗi batch dài, task chạy liên tục** nghĩa là gì, theo dòng thời gian *minh họa* (không đo):

```
Micro-batch (trigger 2 s)                       Real-time Mode (batch dài 5 phút)
t=0.0  driver hỏi Kafka: tới offset 109          t=0.0   driver đọc checkpoint: bắt đầu từ offset 100
t=0.1  chốt offsets/N: [100..109], lập plan,             lập plan, dựng DAG, giao task CHO CẢ HAI STAGE
       dựng DAG, giao task                       t=0..300 các task chạy mãi, mỗi task giữ một consumer Kafka:
t=0.3  Stage 1 đọc đúng 100..109, rồi kết thúc            poll -> có dòng -> xử lý -> đẩy sang Stage 2
t=0.6  ghi file shuffle                          t=1.10  hóa đơn tới Kafka
t=0.7  Stage 2 đọc file shuffle, cộng, ghi state t=1.15  Stage 1 đọc được, lọc, join, đẩy sang Stage 2
t=0.9  ghi kết quả, ghi checkpoint               t=1.20  Stage 2 cộng vào state, in "Bắc +7"
t=1.0  xong, chờ trigger kế (t=2.0)              t=300   hết batch dài: chốt offset và state vào checkpoint
t=1.1  hóa đơn tới: PHẢI CHỜ tới t=2.0                   rồi dựng batch dài kế tiếp
```

**Task biết có dữ liệu mới bằng cách nào, và offset ở checkpoint dùng làm gì.** Với nguồn Kafka (*mô hình suy từ thiết kế chung của nguồn Kafka, chưa kiểm chứng cho Real-time Mode*):

| | Micro-batch | Real-time Mode |
|---|---|---|
| Offset **cuối** | Driver hỏi Kafka rồi **chốt trước** vào `offsets/N` (khoảng `[100..109]`) | Không chốt trước: không có offset cuối cố định trong batch dài |
| Task đọc thế nào | Đọc đúng khoảng đã chốt của partition mình rồi dừng | Giữ consumer Kafka, liên tục `poll` partition của mình; Kafka là bên biết có dữ liệu mới |
| Offset ở checkpoint dùng để | Biết khoảng đọc và chạy lại đúng khoảng đó sau sự cố | Chỉ là điểm **bắt đầu** của batch dài, và là nơi ghi lại điểm đã tới khi batch kết thúc |
| Vị trí đọc lúc đang chạy | Không cần (khoảng đã cố định) | Nằm trong bộ nhớ của task (consumer), chưa vào checkpoint |

**Chạy lần đầu so với chạy tiếp hoặc chạy lại.** Client là bên truyền truy vấn: `readStream.format("kafka")` cùng các option (`kafka.bootstrap.servers`, `subscribe`, `startingOffsets`) và `writeStream` với `checkpointLocation` nằm trong code; `start()` gửi truy vấn sang driver, các option nằm trong plan nên Catalyst biết nguồn là Kafka. Lần đầu chưa có checkpoint nên batch đầu lấy điểm bắt đầu từ `startingOffsets` (mặc định `latest` cho truy vấn streaming, *kiến thức nền về nguồn Kafka, chưa kiểm chứng*). Từ batch sau, và khi khởi động lại sau sự cố, điểm bắt đầu lấy từ checkpoint. Sơ đồ chuyển động (kịch bản Streaming với Kafka) bắt đầu bằng bước 0 là `start()`, rồi bước 1 chọn điểm bắt đầu từ `startingOffsets`; bước 9 mới đọc checkpoint.

**Cái giá (suy luận từ thiết kế, chưa kiểm chứng):** task chạy liên tục chiếm slot suốt batch dài, nên cần đủ core cho các stage chạy đồng thời. Vị trí đọc trong lúc chạy chưa vào checkpoint nên nếu truy vấn chết giữa batch dài, phần sau lần chốt gần nhất phải đọc lại; cam kết đúng một lần phụ thuộc loại đích ghi, cần xem tài liệu chính thức trước khi dựa vào.

**Real-time Mode phụ thuộc nguồn.** Lợi ích đến từ việc task giữ một consumer đọc liên tục từng dòng (như Kafka). Nguồn **file** (thư mục có file mới, như lab của repo) không có kiểu đọc liên tục đó: file tới theo từng tệp và driver tự hỏi thư mục theo trigger. Vì vậy với nguồn file, luồng 4.x **không khác micro-batch 3.x ở phần lõi**: đã đo trên 3.5.5 và 4.0.0 cùng vòng trigger, cùng thứ tự offsets trước commits sau, cùng kết quả 15/30/44 và 7/30/43. Khác biệt đã thấy chỉ ở rìa: nhãn lý do của Exchange (`ENSURE_REQUIREMENTS` so với `REQUIRED_BY_STATEFUL_OPERATOR`), thêm `state/0/_metadata`, State Data Source, `transformWithState`. Real-time Mode có hỗ trợ nguồn file hay không, và danh sách nguồn, đích được hỗ trợ: *chưa kiểm chứng, cần xem tài liệu chính thức của bản dùng*.

**Cùng luồng hay khác luồng?** Cùng *khái niệm* và cùng API (nguồn, offset, state, checkpoint, Catalyst, stage), khác *chế độ thực thi* (không còn chu trình lặp mỗi lô). Gần với Continuous Processing (2.3) hơn micro-batch ở chỗ task chạy thường trực; khác ở chỗ hỗ trợ shuffle và state:
- 4.1: chỉ truy vấn **không state** (lọc, chuyển đổi), bằng Scala.
- 4.3: thêm truy vấn **có state** như `groupBy`, nhờ **pipelined shuffle** (reduce task bắt đầu đọc khi map task còn ghi) và **lên lịch đồng thời các stage**. Đây là thứ luồng SuperMart cần.

Số độ trễ: Apache nói cỡ 100 ms; Databricks báo P99 dưới 150 ms (136 đến 141 ms qua 3 benchmark của họ). Coi là số của nhà cung cấp, phụ thuộc workload.

> **Hình dung đời thực.** Micro-batch: xe buýt chạy theo giờ, mỗi chuyến phải gọi điều phối, xếp tuyến, phát vé. Real-time Mode: băng chuyền chạy suốt ca; điều phối chỉ làm một lần đầu ca, hóa đơn rơi xuống là có người nhận ngay, cuối ca mới chốt sổ.

#### N9.10 Tóm tắt: luồng SuperMart streaming, 3.x so với 4.x

**Thay đổi lớn nhất của 4.x lên luồng streaming (đánh giá của tài liệu này, dựa trên mức tác động tới luồng SuperMart; không phải xếp hạng chính thức của Apache):**

| Hạng | Thay đổi | Vì sao ảnh hưởng lớn | Ví dụ SuperMart |
|---|---|---|---|
| 1 | **Real-time Mode** (4.1 stateless, 4.3 stateful) | Là thay đổi duy nhất đổi **mô hình chạy**: từ "chờ trigger rồi chạy cả lô" sang batch dài với task chạy liên tục và các stage chạy đồng thời (không phải micro-batch 100 ms). Độ trễ giảm từ cỡ giây xuống cỡ trăm mili giây (số của nhà cung cấp) | Màn hình giám đốc đổi số gần như ngay khi hóa đơn tới, thay vì sau 1 đến 3 giây |
| 2 | **`transformWithState`** (4.0) | Mở rộng loại bài toán làm được: nhiều biến state, timer, TTL, dùng được từ Python | Làm được "cảnh báo cửa hàng im lặng 30 phút, tự quên cửa hàng đóng sau 30 ngày" mà không phải nhét mọi thứ vào một ô state |
| 3 | **State Data Source** (4.0) | Lần đầu có cách chính thức để **nhìn vào state**; trước đó coi state là hộp đen | Giám đốc hỏi "Bắc đang 44, đúng không?", kỹ sư đọc thẳng checkpoint thay vì suy từ output |
| 4 | **Độ bền của state store** (4.0 đến 4.2) | State là thứ khó phục hồi nhất khi hỏng; truy vấn chạy dài hạn thì sớm muộn sẽ gặp | Sổ bị hỏng một trang thì tự sửa từ bản ghi thay đổi, thay vì phải chạy lại từ đầu |

Các thay đổi còn lại (đặt tên nguồn, AQE cho streaming không state, `transformWithState` qua Connect) là cải thiện **thuận tiện hoặc tối ưu**, không đổi cách luồng chạy.

**Bảng chi tiết theo từng bước:**

| Bước (như Phần 1) | Trong ví dụ SuperMart | 3.x | 4.x | Mức ảnh hưởng | Độ tin cậy |
|---|---|---|---|---|---|
| Phát hiện dữ liệu (N9.1) | Cửa hàng ghi `batch1.json` vào thư mục; bao lâu sau Spark biết? | Driver tự hỏi nguồn mỗi trigger (đo được) | Như 3.x ở 4.0.0 (đo được); không thấy thay đổi ở 4.1 đến 4.3 | Không đổi | 4.0.0 đã chạy |
| [A] Logical plan | Kỹ sư thêm nguồn "đơn online" vào truy vấn đang chạy | Nguồn nhận diện theo thứ tự khai báo, đổi thứ tự dễ lệch checkpoint | Đặt tên source/sink (4.2); `transformWithState` qua Connect (4.1) | Nhỏ: tiện cho sửa truy vấn | Theo release notes |
| [C] Physical plan, logic cộng thông thường | Cộng doanh thu theo region | `StateStoreRestore/Save` quanh phép cộng, state là một giá trị cho mỗi khóa | Giữ nguyên | Không đổi | Plan và 15/30/44 đã chạy |
| [C] Physical plan, logic tự viết | "Cửa hàng im lặng 30 phút thì báo, 30 ngày không có hóa đơn thì quên" | `flatMapGroupsWithState`: một ô state, một timeout cho cả khóa | `transformWithState`: nhiều biến state có kiểu, timer, TTL riêng | **Lớn**: mở rộng loại bài toán | Cộng 15/30/44 đã chạy; timer và TTL theo release notes |
| [D], [E] Stage, task | Mỗi đợt có 2 task giữ 2 phần state (Bắc/Nam nằm ở phần nào của sổ) | Task `k` giữ state phần `k` (đo được) | Giữ nguyên; thêm `state/0/_metadata` (quan sát ở 4.0.0) | Không đổi | Đã chạy |
| 1.7 Xem state | Giám đốc nghi số 44 | Không có cách chính thức (`statestore` báo không tìm thấy) | State Data Source (4.0): đọc `{Bac}→44` trực tiếp | **Lớn** với vận hành | Đã chạy |
| 1.9 Sự cố | Cluster khởi động lại giữa ngày; sổ bị hỏng một phần | RocksDB (3.2), changelog checkpoint (3.5) | Virtual column families (4.0), tự sửa snapshot (4.1), row checksum (4.2) | **Lớn** với độ tin cậy dài hạn | Theo release notes |
| [F] AQE | Stage đọc và lọc file mới của mỗi đợt | Không áp dụng cho streaming | AQE cho streaming không state (4.1) | Nhỏ | Theo release notes |
| Độ trễ (N9.9) | Hóa đơn tới, màn hình đổi số sau bao lâu | Micro-batch 0,84 đến 2,67 s ở trigger 2 s; Continuous không hỗ trợ aggregate | Real-time Mode: stateless 4.1, stateful 4.3 (cỡ 100 ms theo nhà cung cấp) | **Lớn nhất**: đổi mô hình chạy | 3.x đã chạy; Real-time Mode theo release notes |

Ngoài luồng chính (cùng nhóm cải tiến streaming trong release notes): stream-stream join dùng state format V4 (4.2), Change Data Capture `CHANGES` cho batch và streaming (4.2).

### N10. Mở rộng dữ liệu và Python: Stage 1 đọc gì, tính gì, trả ra đâu

**Context trong flow.** Ở Phần 1, Stage 1 làm một việc: **đọc** file `orders` (3 task, mỗi task một file), **tính** (lọc, join broadcast, cộng tạm) hoàn toàn trong JVM của executor, rồi ghi shuffle file. N10 gồm bốn mở rộng quanh đúng bước đó, đi theo thứ tự dữ liệu: **vào** (N10a), **tính trong Stage 1** (N10b, N10c), **ra** (N10d).

```
 [Nguồn]  ──►  Stage 1 (executor)                                   ──►  shuffle ... ──►  [Kết quả] ──► [Người dùng]
 N10a CDC      scan → filter → join → partial_sum                                          N10d metric view, JDBC, REST
               ├─ N10b: gọi hàm Python (UDF) cho từng hóa đơn
               └─ N10c: cột tọa độ cửa hàng (GEOMETRY)
```

Chú thích: các mục có nhãn *đã chạy* là thực nghiệm trong repo; *theo release notes* là chưa tái hiện.

#### N10a. Nguồn: chỉ đọc phần thay đổi (Change Data Capture, SCD2) (Mới, 4.2 và 4.3)

**Tình huống.** Bảng `orders` của SuperMart có 3 tỷ hóa đơn, mỗi đêm chỉ vài chục nghìn đơn mới, sửa hoặc xóa. Bảng doanh thu cần cập nhật theo.

- **3.x:** không có API CDC tích hợp trong Spark lõi. Mỗi đêm Stage 1 phải **quét lại toàn bộ** `orders` (hoặc tự dựng cách đánh dấu dòng thay đổi), rồi tính lại.
- **4.2:** đọc **luồng thay đổi** bằng mệnh đề SQL `CHANGES` (cả batch lẫn streaming). Stage 1 chỉ quét phần thay đổi rồi áp lên bảng doanh thu. Auto CDC (SCD Type 1) trong Declarative Pipelines (N5).
- **4.3:** thêm **SCD2**: giữ lịch sử thay đổi với `valid_from` và `valid_to`.

```
 Spark 3.x:  mỗi đêm quét 3 tỷ dòng               -> Stage 1 rất nặng
 Spark 4.2:  đọc CHANGES (vài chục nghìn dòng)     -> Stage 1 nhẹ, áp lên bảng doanh thu
 Spark 4.3:  SCD2 giữ lịch sử có valid_from/valid_to
```

> **Hình dung đời thực.** Thay vì mỗi đêm kiểm kê lại cả kho, kế toán chỉ nhận "danh sách thay đổi hôm nay: đơn mới, đơn sửa, đơn xóa". Với SCD2: cửa hàng S2 chuyển từ khu Bắc sang khu Nam từ 1/11; báo cáo tháng 10 vẫn tính S2 vào Bắc nhờ sổ lịch sử ghi `valid_from` và `valid_to`.

*Theo release notes, chưa chạy thực nghiệm.*

#### N10b. Tính trong Stage 1: Python UDF dùng Arrow mặc định (Cải thiện, 4.2)

**Tình huống.** Kế toán có một hàm Python tính phí dịch vụ cho từng hóa đơn (`amount * 0.02 + 1.0`) và muốn gọi nó trong truy vấn. Đây là việc xảy ra **bên trong Stage 1**.

**Đường đi của một dòng.** Task của Stage 1 chạy trong JVM của executor, nhưng hàm Python không chạy được trong JVM, nên mỗi task phải **chuyển dòng sang một tiến trình Python riêng, rồi nhận kết quả về**:

```
 Task 1.x (JVM executor)  ── gửi các dòng ──►  Python worker (tiến trình riêng)  ── gửi kết quả ──►  Task 1.x tiếp tục (join, partial_sum)
```

Chi phí nằm ở chỗ chuyển qua lại này. Hai cách chuyển:

| | Cách | Toán tử trong plan |
|---|---|---|
| Cũ | Mã hóa từng nhóm dòng theo kiểu pickle | `BatchEvalPython` |
| Arrow | Chuyển theo cột, theo lô Arrow | `ArrowEvalPython` |

> **Hình dung đời thực.** Tính phí dịch vụ cần hỏi chuyên gia ở phòng bên (tiến trình Python). Cách cũ: mang từng tờ hóa đơn sang hỏi. Cách Arrow: đưa cả **xấp** hóa đơn qua cửa sổ một lần, nhận lại cả xấp kết quả.

**Thực nghiệm** (lab [python_udf.py](../labs/05_supermart_flow/python_udf.py), *đã chạy*):

| | 3.5.5 | 4.0.0 | 4.2.1 |
|---|---|---|---|
| `spark.sql.execution.pythonUDF.arrow.enabled` mặc định | `false` | `false` | **`true`** |
| `udf(fee, "double")` không truyền gì thêm, toán tử trong plan | `BatchEvalPython` | `BatchEvalPython` | **`ArrowEvalPython`** |
| `udf(..., useArrow=True)` | `ArrowEvalPython` (3.5 đã có, phải xin bật) | (không chạy lại) | `ArrowEvalPython` |
| 2 triệu dòng, `useArrow=False` / `True` (một lần chạy, `local[2]`) | 1,0 s / 0,4 s | - | 0,9 s / 0,3 s |

Kết quả tính (tổng phí 4.020.000) giống nhau ở mọi cấu hình; chỉ đường chuyển dữ liệu đổi. Con số giây là **một lần chạy trên máy cục bộ**, chỉ cho thấy xu hướng, không phải benchmark.

**Lưu ý đã gặp khi chạy:** trên image chính thức `apache/spark:*-python3` **không có `pandas` và `pyarrow`**. Khi đó `useArrow=True` hoặc mặc định Arrow ở 4.2.1 **âm thầm quay về `BatchEvalPython`** (chỉ có `RuntimeWarning: Arrow optimization failed to enable because PyArrow or Pandas is not installed`). Muốn hưởng cải thiện này phải cài `pandas` và `pyarrow` trên cluster; lab dựng image qua `labs/build-image.sh`.

#### N10c. Tính trong Stage 1: kiểu dữ liệu không gian (Geospatial) (Mới, 4.2, mặc định bật)

**Tình huống.** SuperMart muốn gắn tọa độ cho từng cửa hàng và hỏi "cửa hàng nào gần khách này nhất". Trong flow, cột tọa độ nằm trong bảng `stores` (nguồn broadcast ở Stage 0) và các hàm không gian chạy trong Stage 1.

| Spark | Thực nghiệm (*đã chạy*) |
|---|---|
| 3.5.5 | `st_geomfromwkb`, `st_srid`, `st_asbinary` đều báo `UNRESOLVED_ROUTINE`: Spark lõi không có kiểu và hàm không gian; phải dùng thư viện ngoài |
| 4.1.4 | Báo `UNSUPPORTED_FEATURE.GEOSPATIAL_DISABLED`: có sẵn nhưng tắt |
| 4.2.1 | Chạy: `typeof(st_geomfromwkb(...))` ra `geometry(0)`; `st_asbinary` trả đúng chuỗi WKB đầu vào |

Kết hợp với **`NEAREST BY`** join (SPARK-56395, *theo release notes*) để ghép mỗi khách với cửa hàng gần nhất.

> **Hình dung đời thực.** Ghim một cái đinh màu lên bản đồ cho từng cửa hàng rồi hỏi "ghim nào gần chỗ khách đứng nhất" thay vì tự tính khoảng cách từng cặp.

#### N10d. Đầu ra: metric view, JDBC và REST (Mới)

**Tình huống.** Doanh thu được các báo cáo khác nhau tính theo các công thức hơi khác nhau: Tableau trừ hoàn hàng, báo cáo web thì không. Ngoài ra Tableau muốn kết nối vào Spark, còn dịch vụ web muốn gọi qua HTTP.

Trong flow, đây là phần **sau cùng**: người dùng lấy kết quả (đối xứng với N1, đường từ client đến driver).

- **Metric view** (`CREATE VIEW ... WITH METRICS`, 4.2): định nghĩa "doanh thu" **một lần** để mọi báo cáo dùng chung một cách tính.
- **JDBC** (4.1): Tableau kết nối qua JDBC driver chạy trên Spark Connect. Ở 3.x đã có JDBC qua Thrift Server; 4.1 là cổng JDBC mới nằm trên Connect (N1).
- **REST** (4.3): dịch vụ web gọi truy vấn qua HTTP.

> **Hình dung đời thực.** Định nghĩa "doanh thu" **một lần** trên bảng thông báo để mọi báo cáo dùng chung; Tableau và dịch vụ web đọc cùng định nghĩa đó qua hai cửa khác nhau.

*Theo release notes, chưa chạy thực nghiệm.*

### N11. Nền tảng: nơi mọi bước của flow chạy (Đổi mặc định)

**Context trong flow.** Các bước ở Phần 1 không nằm trong khoảng không: client chạy trên một phiên bản **Python**, driver và executor chạy trên một **JVM** (Java) cùng một dòng **Scala**, và Spark được xếp lên cluster qua một **cluster manager** (bước [E], 1.6). Từ 4.0 các tầng này đổi đồng loạt, nên đây là nơi nâng cấp từ 3.x dễ gặp lỗi mà **không liên quan** đến việc đúng sai của truy vấn.

> **Hình dung đời thực.** Văn phòng đổi ổ cắm điện: từ 4.0 chỉ còn ổ cắm kiểu mới (Java 17, Scala 2.13) và dọn bỏ kiểu cũ (Mesos). Cách làm việc không đổi, nhưng đồ cũ không cắm được nữa, nên cần kiểm kê trước khi dọn vào.

**Phiên bản thật trong image `apache/spark:*-python3`** (*đã chạy*, `spark-submit --version` và `python3 --version`):

| Image | Scala | Java | Python của image |
|---|---|---|---|
| 3.5.5 | 2.12.18 | 11.0.26 | 3.8.10 |
| 4.0.0 | 2.13.16 | 17.0.15 | 3.10.12 |
| 4.1.4 | 2.13.17 | 21.0.12.1 | 3.10.12 |
| 4.2.1 | 2.13.18 | 21.0.13 | 3.10.12 |
| 4.3.0 | 2.13.18 | 21.0.13 | 3.10.12 |

Đây là phiên bản image đóng gói sẵn, không phải mức tối thiểu. Mức tối thiểu theo release notes:

| | 3.x | 4.x |
|---|---|---|
| Scala | 2.12 (2.13 tùy chọn từ 3.2) | 2.13 duy nhất |
| Java | 8, 11 (17 dần được hỗ trợ) | 17 mặc định |
| Python tối thiểu | 3.6 đến 3.8 tùy version | 3.9 (4.0), 3.10 (4.1), 3.11 (4.3) |
| Mesos | Có | Đã gỡ |

**Mỗi thay đổi chạm vào bước nào của flow, và cần kiểm kê gì:**

| Thay đổi | Chạm vào bước | Cần kiểm kê trước khi nâng cấp |
|---|---|---|
| Scala 2.12 thành 2.13 | Driver và executor (JVM): mọi thư viện, jar UDF, connector nạp vào Stage 1 | Jar biên dịch cho Scala 2.12 phải biên dịch lại cho 2.13 (*kiến thức nền, chưa kiểm chứng*) |
| Java 17 mặc định | Driver, executor | Chạy thử các thư viện cũ trên JVM mới |
| Python 3.9 trở lên (3.10, 3.11 ở bản sau) | Client và Python worker (N10b) | Kiểm tra phiên bản Python ở **cả client và mọi executor** |
| Gỡ Mesos | Bước [E] (đặt task lên executor) | Chuyển sang YARN, Kubernetes hoặc standalone |
| ANSI bật mặc định (N3a) | Analyze và các CAST trong Stage 1 | Dữ liệu bẩn từng thành `NULL` thì nay báo lỗi (đã chạy: 3.5.5 trả 22.0, 4.0.0 ném `CAST_INVALID_INPUT`) |

*Theo release notes cho phần phiên bản tối thiểu và Mesos.* Khi nâng cấp lên 4.3 cần lưu ý thêm: `mapInPandas` phải trả iterator chặt; `GROUP BY GROUPING SETS (())` trên input rỗng trả 1 dòng; ANSI `ceil/floor` overflow báo lỗi. Chi tiết nâng cấp: [06-migration](06-migration-3x-to-4x.md).


## 3.3 Tổng hợp: tính năng 4.x, loại và vị trí trên flow

| Tính năng | Version | Loại | Gắn vào bước | Tương đương ở 3.x | Kiểm chứng |
|---|---|---|---|---|---|
| Spark Connect (client nhẹ, JDBC, REST) | 4.0, 4.1, 4.3 | Cải thiện | Client đến driver | Connect 3.4/3.5 | Đã chạy 4.1.4 (client không JVM, plan 721 B) |
| Python Data Source API | 4.0 | Mới | Scan Stage 1 | Chỉ DSv2 Scala/Java | Đã chạy 4.0.0 |
| VARIANT | 4.0, GA 4.1 | Mới | Kiểu dữ liệu, Stage 1 | JSON dạng chuỗi | Đã chạy 4.0.0 |
| ANSI mặc định | 4.0 | Đổi mặc định | Analyze, CAST ở Stage 1 | ANSI opt-in | Đã chạy 3.5.5 và 4.0.0 |
| Collation | 4.0 | Mới | Analyze, khóa shuffle | `lower()` thủ công | Đã chạy 4.0.0 |
| Pipe syntax, QUALIFY | 4.0, 4.2 | Mới | Parse | SQL lồng nhau | Đã chạy 4.0.0, 4.2.1 |
| SQL UDF, scripting GA, recursive CTE | 4.0, 4.1 | Mới | Parse, Analyze | Không có | Đã chạy 4.0.0, 4.1.4 |
| ASOF JOIN, JSON_TABLE | 4.3 | Mới | Parse, Physical | Không có | Đã chạy 4.3.0 |
| Declarative Pipelines | 4.1 | Mới | Trên nhiều job | Script hoặc công cụ ngoài | Đã chạy 4.1.4 |
| BloomFilter V2 | 4.1 | Cải thiện | Trước shuffle | Bloom filter 3.3/3.4 | Theo release notes |
| Small-data single-task | 4.3 | Mới (opt-in, hẹp) | Physical, DAG | Không có | Đã chạy 4.3.0: plan SuperMart không đổi |
| CRC32C, full stage retry, query-level retry | 4.0, 4.1, 4.2 | Cải thiện | Shuffle, chịu lỗi | Shuffle checksum 3.2 | Theo release notes |
| UI mới (so sánh plan AQE) | 4.2 | Cải thiện | Quan sát AQE | Spark UI cũ | Theo release notes |
| transformWithState | 4.0 | Cải thiện | State store, streaming (N9) | `flatMapGroupsWithState` | Đã chạy 4.0.0 (kết quả); timer, TTL theo release notes |
| State Data Source | 4.0 | Mới | Đọc checkpoint (N9) | Không có | Đã chạy: 3.5.5 báo không tìm thấy, 4.0.0 đọc được |
| Real-time Mode | 4.1, 4.3 | Mới | Scheduler, shuffle (N9) | Micro-batch (đo 0,84 đến 2,67 s ở trigger 2 s); Continuous không hỗ trợ aggregate | 3.x đã chạy; Real-time Mode theo release notes |
| Arrow Python UDF mặc định | 4.2 | Cải thiện | Stage 1 với UDF | Arrow UDF opt-in | Đã chạy 3.5.5, 4.0.0, 4.2.1: conf mặc định và toán tử trong plan |
| Geospatial | 4.2 | Mới | Kiểu dữ liệu, hàm | Không có | Đã chạy 3.5.5 (không có), 4.1.4 (tắt), 4.2.1 |
| Change Data Capture, SCD2 | 4.2, 4.3 | Mới | Nguồn dữ liệu, SDP | Không có | Theo release notes |
| Scala 2.13, JDK 17, bỏ Mesos | 4.0 | Đổi mặc định | Nền tảng | Scala 2.12, Java 8/11 | Phiên bản trong image đã đo (N11); Mesos theo release notes |

Cách đọc nhanh cho người đã hiểu Phần 1 và 2: các tính năng **Mới** chủ yếu thêm khả năng ở đầu vào (cú pháp, kiểu, nguồn) và đầu ra (streaming, hệ sinh thái), **không** thay thế các bước core flow; các tính năng **Cải thiện** nằm ở cùng bước mà 3.x đã tác động (cổng vào, shuffle, state, quan sát); **Đổi mặc định** là nơi nâng cấp từ 3.x dễ gặp lỗi nhất, quan trọng nhất là ANSI.

---

## Tóm tắt: mỗi version động vào đâu trong flow của SuperMart

```
 [Client]   3.4 Connect · 4.0 pyspark-client (client không JVM, plan 721B) · 4.1 JDBC driver · 4.3 REST
 [Source]   4.0 Python Data Source (1 partition = 1 task)
 [Analyze]  3.0 ANSI opt-in · 4.0 ANSI mặc định (lỗi "N/A") · 4.0 collation (Bac/bac) · 4.0 VARIANT
 [Optimize] 3.0 DPP · 3.3 runtime filter · 3.4 bloom mặc định · 3.5 WindowGroupLimit · 4.1 BloomFilter V2
 [Physical] 3.2 codegen SMJ · 4.2 QUALIFY (cú pháp) · 4.3 single-task (opt-in, điều kiện hẹp)
 [Stages]   3.1 stage-level scheduling · 4.1 checksum stage retry · 4.3 group scheduling (RTM)
 [Shuffle]  3.1 host-local read · 3.2 push-based · 4.0 CRC32C · 4.1 Netty native · 4.3 pipelined shuffle (RTM)
 [AQE]      3.0 ra mắt (coalesce/skew/đổi join) · 3.2 mặc định · 4.1 cho streaming stateless
 [Streaming]3.2 RocksDB · 3.5 changelog checkpoint · 4.0 transformWithState + State Data Source · 4.1 RTM, tự sửa snapshot · 4.2 đặt tên nguồn, row checksum · 4.3 RTM stateful
 [Orchestr] 4.1 Declarative Pipelines (đồ thị 4 view, nhánh song song) · 4.3 SCD2 Auto CDC
 [Compute]  4.2 Python UDF dùng Arrow mặc định · 4.2 Geospatial (GEOMETRY/GEOGRAPHY)
 [Platform] 4.0 Scala 2.13 · JDK 17 · bỏ Mesos
```

## Tự tái hiện

Muốn tự viết thay vì chạy lab có sẵn: làm [bảy bài tập](../labs/exercises/README.md).

```bash
cd labs
./run.sh 05_supermart_flow/lab.py spark4 false   # AQE tắt: thấy nguyên 3 stage
./run.sh 05_supermart_flow/lab.py spark4 true    # AQE bật: thấy coalesce, stage còn 1 task
./run.sh 05_supermart_flow/lab.py spark35 false  # so sánh 3.5.5 (plan giống 4.0)
./run.sh 05_supermart_flow/extras.py spark35     # dữ liệu bẩn trả 22.0
./run.sh 05_supermart_flow/extras.py spark4      # ANSI báo lỗi, collation, pipe syntax
./run.sh 05_supermart_flow/shuffle_files.py spark4  # liệt kê file .data/.index thật và giải mã đoạn
./run.sh 05_supermart_flow/executors.py spark4      # 2 executor thật: task nào chạy ở đâu, file shuffle ở executor nào, local/remote read
SPARK35_IMAGE=apache/spark:3.5.5-python3 ./run.sh 06_new_versions/runtime_filter.py spark35  # runtime bloom filter: 200.000 -> 20.000 dòng qua shuffle (chạy cả 4.1.4 bằng spark4)
SPARK4_IMAGE=spark-lab:4.2.1 SPARK35_IMAGE=spark-lab:3.5.5 ./run.sh 05_supermart_flow/python_udf.py spark4  # Python UDF: BatchEvalPython hay ArrowEvalPython (cần image có pandas/pyarrow: ./build-image.sh <version>)
./run.sh 05_supermart_flow/streaming_driver_loop.py spark35  # vòng lặp driver: trigger, offset, plan có StateStore, nội dung checkpoint
./run.sh 05_supermart_flow/streaming_flow.py spark35  # luồng SuperMart 3 đợt bằng groupBy: 15/30/44; thử đọc state (3.5 lỗi, 4.0 đọc được)
./run.sh 05_supermart_flow/streaming_modes.py spark35  # micro-batch: độ trễ theo trigger; continuous: map-only chạy, groupBy báo lỗi 
SPARK4_IMAGE=apache/spark:4.3.0-python3 ./run.sh 06_new_versions/single_task_simple.py spark4  # single-task: A, B bỏ Exchange; C, D và SuperMart không đổi
SPARK4_IMAGE=apache/spark:4.3.0-python3 ./run.sh 06_new_versions/asof_json_plan.py spark4  # ASOF JOIN và JSON_TABLE: plan từng bước, so với cách 3.x
SPARK4_IMAGE=apache/spark:4.1.4-python3 ./run.sh 06_new_versions/sql_programming.py spark4  # SQL UDF, biến phiên, scripting, recursive CTE (4.0.0: recursive CTE báo lỗi)
SPARK4_IMAGE=apache/spark:4.2.1-python3 ./run.sh 06_new_versions/qualify_plan.py spark4  # QUALIFY và subquery cho cùng plan
./run.sh 05_supermart_flow/join_switch.py spark4    # SortMergeJoin hay Broadcast: RDD vs Parquet, AQE tắt/bật
./run.sh 05_supermart_flow/aqe.py spark4            # AQE: gộp partition, task trước/sau; thêm tham số: aqe.py spark4 200 1b false

# Tính năng 4.0/4.1 nâng cao (VARIANT, Python Data Source, transformWithState, Pipelines, Connect): xem labs/07_spark4_on_supermart/README.md

# Tính năng 4.1 / 4.2 / 4.3 (đổi image để so sánh ranh giới version):
SPARK4_IMAGE=apache/spark:4.1.4-python3 ./run.sh 06_new_versions/lab.py spark4   # QUALIFY, JSON_TABLE, ASOF báo lỗi
SPARK4_IMAGE=apache/spark:4.2.1-python3 ./run.sh 06_new_versions/lab.py spark4   # QUALIFY chạy
SPARK4_IMAGE=apache/spark:4.3.0-python3 ./run.sh 06_new_versions/lab.py spark4   # + JSON_TABLE, ASOF JOIN
SPARK4_IMAGE=apache/spark:4.2.1-python3 ./run.sh 06_new_versions/geo.py spark4   # geospatial
SPARK4_IMAGE=apache/spark:4.3.0-python3 ./run.sh 06_new_versions/single_task.py spark4
```
