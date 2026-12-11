# Lịch phát hành, bản vá và chính sách hỗ trợ

Nguồn: [spark.apache.org/news](https://spark.apache.org/news/), trang chủ, [versioning-policy](https://spark.apache.org/versioning-policy.html) và các trang release notes (đọc ngày 02/12/2026). Ngày là ngày ghi trong trang news.

## Dòng thời gian

| Dòng | Release | Ngày |
|---|---|---|
| **3.0 đến 3.4** | 3.0.0 | 18/06/2020 |
| | 3.1.1 / 3.2.0 | 02/03/2021 · 13/10/2021 |
| | 3.3.0 / 3.4.0 | 16/06/2022 · 13/04/2023 |
| **3.5** | 3.5.0 | 13/09/2023 |
| | 3.5.1 / 3.5.2 / 3.5.3 / 3.5.4 | 23/02/2024 · 10/08/2024 · 24/09/2024 · 20/12/2024 |
| | 3.5.5 / 3.5.6 / 3.5.7 / 3.5.8 | 27/02/2025 · 29/05/2025 · 24/09/2025 · 15/01/2026 |
| | 3.5.9 / **3.5.10** | 16/07/2026 · **22/11/2026** |
| **4.0** | preview1 / preview2 | 03/06/2024 · 26/09/2024 |
| | **4.0.0** | **23/05/2025** |
| | 4.0.1 / 4.0.2 | 06/09/2025 · 05/02/2026 |
| | 4.0.3 / 4.0.4 / **4.0.5** | 11/06/2026 · 15/07/2026 · **27/10/2026** |
| **4.1** | preview1–4 | 02/09/2025 · 28/09/2025 · 29/10/2025 · 19/11/2025 |
| | **4.1.0** | **16/12/2025** |
| | 4.1.1 / 4.1.2 / 4.1.3 / **4.1.4** | 09/01/2026 · 21/05/2026 · 15/07/2026 · **27/10/2026** |
| **4.2** | preview1–5 | 11/01/2026 · 08/02/2026 · 12/03/2026 · 09/04/2026 · 01/05/2026 |
| | **4.2.0** | **14/07/2026** |
| | **4.2.1** | **27/10/2026** |
| **4.3** | **4.3.0** (không có preview trong news) | **30/10/2026** |

Nhịp: 4.0 → 4.1 mất ~7 tháng; 4.1 → 4.2 ~7 tháng; 4.2 → 4.3 chỉ ~3,5 tháng. Từ 4.3 trở đi là nhịp quý.

## Chính sách (theo versioning-policy)

- Mã phiên bản: `MAJOR.FEATURE.MAINTENANCE`. Major mỗi 12 tháng (có thể breaking). **Feature mỗi quý** (không đổi dependency/hành vi/mặc định ngoại trừ vá bảo mật). Maintenance chỉ vá lỗi.
- Cửa sổ hỗ trợ: feature/major **6 tháng**; **LTS 18 tháng**.
- **3.5.x**: giai đoạn "extended" LTS, **chỉ bản vá bảo mật, đến 11/2027**. Không áp dụng cho các repo Connect Swift/Rust/Go và Kubernetes operator.
- **4.2.x**: nêu cửa sổ 18 tháng (không ghi ngày kết thúc cụ thể).
- **4.5.0 (dự kiến 02/2027)** là **LTS của dòng 4.x** và là bản 4.x cuối cùng theo kế hoạch; sau đó là Spark 5.0.0, và 5.3.0 là LTS của 5.x.
- Lịch dự kiến: 4.4 cắt nhánh 16/11/2026, RC đầu trước 07/12/2026; 4.5 cắt nhánh 01/02/2027.
- Trang không nêu ngày EOL cho 4.0.x, 4.1.x, 4.3.x. Theo quy tắc chung, 4.3.0 là feature release nên 6 tháng; đây là suy luận, không phải văn bản chính sách.
- Trang chính sách tự mâu thuẫn nhẹ (quy tắc chung nói bản cuối mỗi major là LTS, rồi nêu ngoại lệ 4.5.0 cho 4.x); coi câu về 4.5.0 là bản có hiệu lực.

## Gợi ý chọn bản để triển khai (suy luận, không phải khuyến nghị chính thức)

| Tình huống | Gợi ý |
|---|---|
| Đang chạy 3.5 | Ở lại 3.5.10 cho đến khi có kế hoạch, hạn chót bảo mật 11/2027 |
| Cần ổn định, chưa gấp tính năng mới | 4.0.5 / 4.1.4 / 4.2.1 (các bản vá mới nhất cùng ngày 27/10/2026) |
| Muốn tính năng mới nhất, chấp nhận nhịp quý | 4.3.0, chú ý các thay đổi hành vi ở [spark-4x.md](spark-4x.md) |
| Chờ LTS cho dòng 4 | 4.5.0 (dự kiến 2027) |

## Bản vá (maintenance) mang lại gì

Trang release notes của bản vá rất ngắn; chỉ **4.0.1** liệt kê chi tiết (~109 JIRA). Các trang **4.1.4** và **4.2.1** chỉ ghi "security and correctness fixes" và trỏ sang JIRA, nên không có danh sách để trích.

### Spark 4.0.1 (06/09/2025): các nhóm sửa lỗi đáng chú ý
| Nhóm | Ví dụ |
|---|---|
| **Correctness** | SPARK-52023 (hỏng dữ liệu/segfault khi UDAF trả `Option[Product]`), SPARK-52531 (OuterReference trong aggregate của subquery), SPARK-53094 (CUBE + HAVING), SPARK-53155 (global lower aggregation bị thay bằng project), SPARK-52873 (giới hạn khi SHJ semi/anti join bỏ qua khóa trùng), SPARK-52684 (CACHE TABLE atomic khi lỗi) |
| **Collation** | SPARK-52828 (hash chuỗi collated không phụ thuộc collation), SPARK-52398, SPARK-52313, SPARK-53130, SPARK-52976 |
| **SQL UDF / scripting** | SPARK-52146 (phát hiện UDF gọi vòng), SPARK-52147 (chặn tham chiếu đối tượng tạm trong UDF bền), SPARK-52345 (NULL trong điều kiện scripting), SPARK-52489, SPARK-52870 |
| **VARIANT** | SPARK-52153 (`from_json`/`to_json`), SPARK-52833 (`appendFloat`) |
| **Streaming** | SPARK-51920, SPARK-52553 (đọc changelog v1), SPARK-52989 (đóng iterator RocksDB), SPARK-52741 (ShuffleCleanup `RemoveFiles` với non-adaptive) |
| **Connect** | SPARK-52397 (ExecutePlan idempotent), SPARK-50748/SPARK-50889 (race khi interrupt), SPARK-53054, SPARK-52384 |
| **Khác** | SPARK-49872 (bỏ giới hạn kích thước JSON trở lại), SPARK-53348 (lưu cờ ANSI khi tạo view), Kafka 3.9.1 (SPARK-52316), ORC 2.1.3 |

Ý nghĩa thực hành: **4.0.0 → 4.0.1 sửa nhiều lỗi collation, SQL UDF và scripting là các tính năng mới của 4.0**; khi học/triển khai 4.0 hãy dùng 4.0.x mới nhất thay vì 4.0.0.
