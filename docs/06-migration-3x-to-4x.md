# 06: Checklist nâng cấp 3.5 → 4.x

## Bắt buộc về nền tảng
- [ ] **Scala 2.13** (thư viện Scala 2.12 phải build lại). Bỏ 2.12.
- [ ] **JDK 17+** (JDK 8/11 không còn).
- [ ] **Python ≥ 3.9** cho 4.0; ≥ 3.10 cho 4.1; ≥ 3.11 cho 4.3. NumPy ≥ 1.21, pyarrow ≥ 11, pandas 2.
- [ ] Không dùng Mesos; SparkR đã deprecated (cần Java 17).
- [ ] Thư viện đổi major: Jetty 11, Jersey 3 (jakarta.*), Hadoop 3.4.1, Parquet 1.15, ORC 2.x, Arrow 18 → kiểm tra UDF/plugin dùng javax.*.

## Thay đổi hành vi (rủi ro cao nhất)
| Thay đổi | Cách xử lý |
|---|---|
| **ANSI mode bật mặc định**: cast sai/overflow/chia 0 ném lỗi | Chạy regression trước; tạm `spark.sql.ansi.enabled=false`; về lâu dài dùng `try_cast`, `try_divide`… |
| Timestamp→int overflow trả NULL; `null IN (empty)` sửa lại; decimal mul/div sửa | Kiểm tra số liệu đối chiếu |
| `array_insert` index âm tính từ 1 | Rà soát query |
| ORC mặc định ZSTD | Reader cũ có thể không đọc được |
| CSV column pruning tắt ở multiline | Hiệu năng đọc CSV multiline |
| Char padding luôn áp dụng trong predicate | Kiểm tra so sánh CHAR |
| Event log rolling & Prometheus endpoint mặc định bật | Kiểm tra dung lượng/quét metric |
| Pandas-on-Spark: bỏ nhiều API cũ, `numeric_only` đổi mặc định | Chạy test, đọc deprecation warnings của 3.5 |
| 4.3: `mapInPandas` phải trả iterator chặt; `GROUP BY GROUPING SETS (())` trên input rỗng trả 1 dòng; ANSI ceil/floor overflow lỗi | Đọc release notes 4.3 trước khi lên |

## Chiến lược gợi ý
1. Lên 3.5.x mới nhất, bật cảnh báo deprecation.
2. Chạy bộ test với `spark.sql.ansi.enabled=true` **trên 3.5** để thấy lỗi sớm (đây là cách an toàn nhất).
3. Dựng song song 4.x (repo này có sẵn `make lab-both`: chạy một lab trên cả 3.5 và 4.x rồi diff) và so sánh kết quả/explain.
4. Cân nhắc đi qua **Spark Connect** để tách client khỏi server → các lần nâng cấp sau ít đau hơn.
5. Dự án mới: ưu tiên 4.x; 4.5 sẽ là LTS của dòng 4.
