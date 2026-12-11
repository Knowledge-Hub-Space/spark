# SuperMart: dữ liệu và đáp án

Cập nhật: 12/2026. Nguồn: `docs/03-core-flow.md` mục 0 và 1.7 đến 1.11.

## Dữ liệu

`orders`: 3 file Parquet, 12 hóa đơn, cột `order_id, store_id, product_id, amount, order_date`. `stores`: 1 file, 4 dòng: S1 và S2 thuộc Bac, S3 và S4 thuộc Nam.

| Partition | order_id (store, product, amount, ngày) |
|---|---|
| P0 | 1 (S1, Sua, 10, 02/10) · 2 (S2, Banh, 5, 03/10) · **3 (S1, Sua, 20, 15/09, ngoài quý)** · 4 (S3, Sua, 7, 05/10) |
| P1 | 9 (S4, Sua, 12, 10/10) · 10 (S1, Sua, 15, 11/10) · **11 (S2, Nuoc, 3, 01/08, ngoài quý)** · 12 (S3, Banh, 11, 12/10) |
| P2 | 5 (S2, Sua, 8, 06/10) · 6 (S1, Banh, 6, 07/10) · 7 (S4, Banh, 9, 08/10) · 8 (S3, Nuoc, 4, 09/10) |

Thứ tự P0, P1, P2 là thứ tự Spark liệt kê file khi chạy lab.

## Câu hỏi và code

Quý 4/2026: doanh thu từng khu vực, top 2 sản phẩm mỗi khu vực. Chuỗi: `filter(order_date >= '2026-10-01')` → `join(stores)` → `groupBy(region, product_id).sum(amount)` → `row_number() over (partition by region order by revenue desc)` → `filter(rk <= 2)`.

## Đáp án

| region | product | revenue | rk |
|---|---|---|---|
| Bac | Sua | 33 | 1 |
| Bac | Banh | 11 | 2 |
| Nam | Banh | 20 | 1 |
| Nam | Sua | 19 | 2 |

Bac-Sua = 10 + 15 + 8 = 33 (đơn 3 bị loại). Tổng theo khu vực (dùng ở streaming): Bac 44, Nam 43.

## Số lần theo dòng (đã chạy, AQE tắt)

| Bước | Số liệu |
|---|---|
| Khối lượng dòng | 12 → 10 (filter) → 10 (join) → 10 (partial) → 5 (final sum) → 5 → 4 |
| Stage 1 | 3 task (mỗi task một file): T1.0 ghi 3 dòng partial, T1.1 3 dòng, T1.2 4 dòng, tổng 10 dòng qua Exchange #1 |
| Stage 2 | 4 reduce task (`shuffle.partitions=4` trong lab): T2.0 (Nam,Banh)=20; T2.1 (Bac,Banh)=11; T2.2 rỗng; T2.3 (Bac,Sua)=33, (Nam,Nuoc)=4, (Nam,Sua)=19 |
| Stage 3 | 4 task, chỉ T3.2 có dữ liệu (sort, rank, lọc) ra 4 dòng |
| Broadcast | `stores` qua một job riêng (Stage 0), thêm 1 task; tổng 11 task (+1 broadcast = 12) |
| Exchange #1 | 648 byte, 4 partition (172 / 172 / 0 / 304) |
| Exchange #2 | AQE tắt: 5 dòng, 285 byte, 4 file (86 / 86 / 0 / 113); AQE bật: 4 dòng, 137 byte, một file |
| AQE bật | Stage 2: 4 task thành 1; Stage 3: 4 task thành 1 (bỏ qua tách partition lệch vì join đã broadcast) |

## Quy mô lớn (ước lượng minh họa, không phải số đo)

3 tỷ hóa đơn, ~300 GB: ~2.400 input partition (128 MB), Exchange #1 tối đa 2.400 × 5.000 khóa = 12 triệu dòng, 200 shuffle partition mặc định, ~2.800 task, nghẽn ở Stage 1 (I/O) và skew ở Stage 3.
