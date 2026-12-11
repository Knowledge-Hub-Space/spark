# Tài liệu tham khảo và phạm vi kiểm chứng

## Nguồn chính thức (đã đọc khi biên soạn, 12/2026)

- Spark 3.0.0: https://spark.apache.org/releases/spark-release-3-0-0.html
- Spark 3.1.1: https://spark.apache.org/releases/spark-release-3-1-1.html
- Spark 3.2.0: https://spark.apache.org/releases/spark-release-3-2-0.html
- Spark 3.3.0: https://spark.apache.org/releases/spark-release-3-3-0.html
- Spark 3.4.0: https://spark.apache.org/releases/spark-release-3-4-0.html
- Spark 3.5.0: https://spark.apache.org/releases/spark-release-3-5-0.html
- Spark 4.0.0: https://spark.apache.org/releases/spark-release-4-0-0.html
- Spark 4.0.1: https://spark.apache.org/releases/spark-release-4-0-1.html
- Spark 4.1.0: https://spark.apache.org/releases/spark-release-4.1.0.html
- Spark 4.1.4: https://spark.apache.org/news/spark-4-1-4-released.html · https://spark.apache.org/releases/spark-release-4-1-4.html
- Spark 4.2.0: https://spark.apache.org/releases/spark-release-4-2-0.html (dùng dấu gạch ngang; dạng `4.2.0` có dấu chấm trả 404)
- Spark 4.2.1: https://spark.apache.org/news/spark-4-2-1-released.html · https://spark.apache.org/releases/spark-release-4-2-1.html
- Spark 4.3.0: https://spark.apache.org/releases/spark-release-4-3-0.html và https://spark.apache.org/news/spark-4-3-0-released.html
- Trang chủ và news archive: https://spark.apache.org/ · https://spark.apache.org/news/
- Versioning policy: https://spark.apache.org/versioning-policy.html
- Blog nhà cung cấp (chỉ tham khảo số liệu độ trễ): https://databricks.com/blog/introducing-apache-spark-43-now-available-databricks-runtime-19 · https://www.databricks.com/blog/introducing-apache-spark-40

## Phạm vi kiểm chứng bằng thực nghiệm

Quy ước dùng trong toàn repo: nội dung **không gắn nhãn** là kết quả chạy lab trên image Docker chính thức `apache/spark`; nội dung gắn nhãn *Theo release notes* hoặc *kiến thức nền* chưa được tái hiện.

| Image | Đã dùng cho |
|---|---|
| `apache/spark:3.5.5-python3` | Plan SuperMart, AQE, ANSI (22.0), `WindowGroupLimit`, runtime bloom filter, streaming `groupBy` 15/30/44, micro-batch và continuous, `statestore` báo không tìm thấy, vòng lặp driver và checkpoint, Python UDF (`BatchEvalPython`, `ArrowEvalPython`), geospatial báo `UNRESOLVED_ROUTINE`, phiên bản Scala/Java/Python |
| `apache/spark:4.0.0-python3` | Plan SuperMart, ANSI báo lỗi, collation, VARIANT, Python Data Source, `transformWithState`, State Data Source, pipe syntax, SQL UDF, streaming như trên, local-cluster 2 executor |
| `apache/spark:4.1.4-python3` | Spark Connect, Declarative Pipelines, SQL scripting, recursive CTE, runtime bloom filter, `QUALIFY` báo lỗi, geospatial báo `GEOSPATIAL_DISABLED` |
| `apache/spark:4.2.1-python3` | `QUALIFY`, geospatial chạy, Arrow Python UDF mặc định |
| `apache/spark:4.3.0-python3` | `JSON_TABLE`, `ASOF JOIN`, single-task |
| `spark-lab:<version>` (dựng từ `labs/Dockerfile`, thêm pandas, pyarrow, grpcio) | `transformWithStateInPandas`, Python UDF dùng Arrow, Connect client |

Bài tập (`labs/exercises/`): lời giải của cả 7 bài chạy đạt trên 4.0.0 và 4.3.0; bài 1 đến 6 chạy đạt trên 3.5.5 (bài 7 cần pipe syntax của 4.0).

Lab 01 đến 04 chạy lại sau khi chỉnh sửa trên 4.0.0 và 3.5.5 (lab 03 chỉ 4.0.0).

## Chưa kiểm chứng hoặc còn trống

- **Chưa chạy thực nghiệm (theo release notes):** Real-time Mode (4.1, 4.3); timer và TTL của `transformWithState`; đặt tên source/sink, AQE cho streaming không state, snapshot repair và row checksum của state store; Change Data Capture và SCD2; metric views; JDBC driver và REST của Connect; `NEAREST BY`; query-level shuffle retry; web UI mới của 4.2; BloomFilter V2.
- **Suy ra từ tên tính năng hoặc kiến thức nền:** cơ chế bên trong của SPARK-51756 (so checksum giữa hai lần chạy); cách 3.x nhận biết stage không tất định theo loại toán tử; kịch bản t1 đến t6 ở N7 chỉ là minh họa (lab không ép được executor chết giữa hai stage); jar Scala 2.12 phải biên dịch lại cho 2.13; không đổi được số partition của state sau khi có checkpoint; thứ tự nguồn trong checkpoint của 3.x.
- **Chưa kiểm chứng cho 4.1 đến 4.3:** cách driver phát hiện dữ liệu mới trong streaming (đã đo ở 3.5.5 và 4.0.0, đều là driver tự hỏi nguồn theo trigger).
- **Số đo thời gian:** các số giây (độ trễ micro-batch, Python UDF 2 triệu dòng) là một lần chạy trên `local[2]` hoặc `local[4]` (các số continuous và micro-batch đã chạy lại bằng `run.sh` ở `local[2]` trên 3.5.5 và 4.0.0), chỉ cho xu hướng, không phải benchmark.
- **4.2.0:** phần đuôi trang release notes (bảng dependency, credits, ~11.000 ký tự) chỉ đọc qua bản tóm tắt.
- **Bản vá:** 4.1.4 và 4.2.1 chỉ có một đoạn ghi "security and correctness fixes", không liệt kê JIRA. Chỉ 4.0.1 có danh sách chi tiết (~109 mục).
- **Ngày phát hành** lấy từ trang news của Apache (xem `docs/05-versions/releases.md`); trang release notes không tự ghi ngày.
- **Bảng yêu cầu phiên bản** (Python, Java, Scala) ở `docs/05-versions/comparison.md` tổng hợp từ release notes và kiến thức nền; chỉ phiên bản đóng gói trong image được đo trực tiếp (N11). Hãy đối chiếu với tài liệu chính thức của từng version trước khi dùng cho production.
