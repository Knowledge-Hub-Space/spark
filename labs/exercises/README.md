# Bài tập

Bảy bài, đều dùng 12 hóa đơn SuperMart trong sổ. Mỗi bài là một file Python có chỗ `TODO`. Bạn điền rồi chạy; file `grader.py` so kết quả với đáp án và chỉ ra chỗ chưa đúng.

Chỉ cần Docker. Chạy từ thư mục gốc của repo:

```bash
make exercise EX=1
```

Lần đầu Docker tải image `apache/spark` nên mất vài phút.

## Cách làm một bài

1. Đọc trang tương ứng trong sổ (cột "Đọc trước").
2. Mở file trong `labs/exercises/`, đọc đề ở đầu file, điền chỗ `TODO`.
3. Chạy `make exercise EX=<số bài>`. Mỗi ý hiện `[ĐÚNG]` hoặc `[CHƯA]` kèm gợi ý.
4. Sửa tới khi thấy `Kết quả: ĐẠT.`
5. So với lời giải trong `labs/exercises/solutions/`, hoặc chạy `make solution EX=<số bài>`.

Muốn giữ bài làm riêng, tạo nhánh trước: `git switch -c bai-tap`.

## Danh sách

| Bài | Bạn làm gì | Đọc trước | Spark |
|---|---|---|---|
| [1. Top 2 mỗi khu vực](ex01_top2.py) | Viết truy vấn SuperMart bằng DataFrame | Sổ: Ví dụ xuyên suốt; [docs 0.2](../../docs/03-core-flow.md) | 3.5, 4.x |
| [2. Đoán rồi đọc plan](ex02_read_plan.py) | Đoán số shuffle, stage, task, cách join | Sổ: Từ code tới kế hoạch, Stage và task; docs 1.4 đến 1.6 | 3.5, 4.x |
| [3. Bỏ shuffle thừa](ex03_avoid_shuffle.py) | Viết lại join để không còn shuffle | Sổ: Một lần shuffle; docs 1.4, 1.7 | 3.5, 4.x |
| [4. Chỉnh mức gộp của AQE](ex04_aqe_partitions.py) | Tìm cấu hình để 4 partition gộp còn 2 hoặc 3 | Sổ: AQE; docs 1.10 | 3.5, 4.x |
| [5. Dòng hỏng](ex05_dirty_data.py) | Tính tổng khi có dòng ghi "N/A", chỉ ra dòng hỏng | Sổ: Dữ liệu vào; docs N3 | 3.5, 4.x |
| [6. Streaming chạy lại](ex06_streaming_restart.py) | Chạy 3 đợt mà không đọc lại đợt cũ | Sổ: Dữ liệu đến liên tục; docs N9 | 3.5, 4.x |
| [7. Pipe syntax](ex07_pipe_syntax.py) | Viết lại bài 1 bằng `\|>` | Sổ: SQL; docs N4 | 4.0 trở lên |

Mặc định chạy Spark 4.0.0. Thêm `TARGET=spark35` để chạy 3.5.5. Lời giải của cả bảy bài đã chạy đạt trên 4.0.0 và 4.3.0; bài 1 đến 6 đạt cả trên 3.5.5.

## Gợi ý

Thử tự làm trước. Bấm vào từng bài để mở.

<details>
<summary>Bài 1</summary>

Đi theo thứ tự: lọc ngày, join `stores`, `groupBy("region", "product_id")`, cộng `amount`. Để lấy 2 dòng đầu mỗi khu vực, dùng `F.row_number().over(Window.partitionBy(...).orderBy(...))`.
</details>

<details>
<summary>Bài 2</summary>

Một lần shuffle hiện thành `Exchange hashpartitioning` trong plan. `BroadcastExchange` không tính: đó là chép bảng nhỏ. Câu hỏi có hai lần phải gom dữ liệu về một chỗ: gom theo khu vực và sản phẩm, rồi gom theo khu vực để xếp hạng.
</details>

<details>
<summary>Bài 3</summary>

Xem hàm `F.broadcast`. Nó báo cho Spark biết bảng nào đủ nhỏ để chép, chỉ cho lần join này.
</details>

<details>
<summary>Bài 4</summary>

Ba cấu hình cùng quyết định: `spark.sql.adaptive.advisoryPartitionSizeInBytes`, và hai cấu hình bắt đầu bằng `spark.sql.adaptive.coalescePartitions.`: `minPartitionSize`, `parallelismFirst`. Chỉ đổi cái đầu thì chưa đủ.
</details>

<details>
<summary>Bài 5</summary>

`try_cast` trả NULL thay vì ném lỗi, và `sum` bỏ qua NULL. Muốn tìm dòng hỏng, tìm dòng có chữ nhưng `try_cast` ra NULL.
</details>

<details>
<summary>Bài 6</summary>

Cần bốn thứ trên `writeStream`: `outputMode("update")`, `foreachBatch`, trigger `availableNow`, và `checkpointLocation`. Thử bỏ cái cuối: số vẫn đúng, nhưng đợt 2 và 3 phải đọc lại từ đầu.
</details>

<details>
<summary>Bài 7</summary>

`AGGREGATE ... GROUP BY ...` thay cho `SELECT ... GROUP BY`. `EXTEND` thêm một cột, dùng được với `row_number() OVER (...)`. Sau đó `WHERE` trên cột vừa thêm.
</details>

## Làm xong thì sao

- Tắt AQE ở lab 05 rồi so plan: `make lab LAB=05_supermart_flow/lab.py ARGS=false`, và `ARGS=true`.
- Chạy bài 5 trên hai bản: `make exercise EX=5`, rồi thêm `TARGET=spark35`.
- Xem cả danh sách lab ở [labs/README.md](../README.md).

## Thêm một bài mới

Viết file `exNN_<tên>.py` có hàm hoặc biến để trống, thêm hàm `exN` vào [grader.py](grader.py), viết lời giải trong `solutions/`, rồi thêm một dòng vào bảng trên. Đáp án phải lấy từ lần chạy thật.
