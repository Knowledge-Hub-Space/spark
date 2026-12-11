# Spark cache: bản tóm tắt cho Claude Code

Mục đích: trả lời câu hỏi về Spark của repo này mà không phải đọc lại `docs/` (hơn 3.000 dòng). Mỗi file dưới đây là bản nén của một phần tài liệu, có trỏ về mục gốc để đào sâu khi cần.

## Cách dùng

1. Đọc file này, chọn file liên quan tới câu hỏi (bảng dưới).
2. Trả lời từ cache; nếu cần số liệu hoặc câu chữ chính xác hơn, mở **đúng mục** được trỏ tới trong `docs/` (dùng `grep -n` theo mã mục như `N9.4`, không đọc cả file).
3. Giữ nhãn độ tin cậy khi trả lời: *đã chạy* (đo thật), *theo release notes*, *minh họa*.
4. Nếu cache và docs mâu thuẫn, docs đúng; sửa cache và nói với người dùng.

| Câu hỏi về | Đọc | Nguồn gốc |
|---|---|---|
| Dữ liệu SuperMart, đáp án, con số lần theo từng dòng | [01-supermart.md](01-supermart.md) | `docs/03-core-flow.md` mục 0, 1.7 đến 1.11 |
| Spark chạy truy vấn thế nào (Catalyst, DAG, task, shuffle, AQE, chịu lỗi) | [02-core-flow.md](02-core-flow.md) | `docs/03-core-flow.md` Phần 1, `docs/02-architecture.md` |
| 3.x và 4.x khác nhau ở đâu, tính năng nào từ version nào, lịch phát hành | [03-versions.md](03-versions.md) | `docs/03-core-flow.md` Phần 2 và 3, `docs/05-versions/`, `docs/06-migration-3x-to-4x.md` |
| Streaming, state, checkpoint, transformWithState, Real-time Mode | [04-streaming.md](04-streaming.md) | `docs/03-core-flow.md` N9 |
| Số đo thật và những gì chưa kiểm chứng | [05-measured-vs-unverified.md](05-measured-vs-unverified.md) | `REFERENCE.md`, nhãn trong docs |
| Bài tập, lab nào, lệnh gì; sổ và web có trang nào | [06-labs-and-web.md](06-labs-and-web.md) | `labs/README.md`, `visual/README.md` |
| Thuật ngữ Việt và Anh | [07-glossary.md](07-glossary.md) | toàn repo |

## Bảo trì cache

- Khi sửa docs, lab hoặc web có ảnh hưởng tới một sự kiện trong cache, sửa file cache tương ứng trong cùng lần thay đổi.
- Chỉ ghi điều có trong docs hoặc lab của repo. Không thêm kiến thức ngoài mà không gắn nhãn "kiến thức nền".
- Giữ mỗi file dưới khoảng 150 dòng; bảng và gạch đầu dòng, không văn xuôi dài.
- Cập nhật ngày ở dòng "Cập nhật" của file đã đổi.
