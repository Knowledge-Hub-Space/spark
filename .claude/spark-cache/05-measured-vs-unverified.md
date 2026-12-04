# Đã đo và chưa kiểm chứng

Cập nhật: 12/2026. Nguồn: `REFERENCE.md` (bản đầy đủ), nhãn trong `docs/`.

## Quy ước nhãn

(không nhãn) = đã chạy lab · *theo release notes* = chưa tái hiện · *minh họa* = do tài liệu dựng · *kiến thức nền* = kiến thức chung.

## Image đã dùng

| Image | Dùng cho |
|---|---|
| `apache/spark:3.5.5-python3` | Plan SuperMart, AQE, ANSI (dữ liệu bẩn trả 22.0), `WindowGroupLimit`, runtime bloom filter, streaming 15/30/44, micro-batch và continuous, `statestore` không tìm thấy |
| `apache/spark:4.0.0-python3` | Plan, ANSI báo lỗi, collation, VARIANT, Python Data Source, `transformWithState`, State Data Source, pipe syntax, SQL UDF, local-cluster 2 executor |
| `apache/spark:4.1.4-python3` | Spark Connect, Declarative Pipelines, scripting, recursive CTE, bloom filter, QUALIFY báo lỗi, geospatial báo `GEOSPATIAL_DISABLED` |
| `apache/spark:4.2.1-python3` | QUALIFY, geospatial chạy, Arrow Python UDF mặc định |
| `apache/spark:4.3.0-python3` | JSON_TABLE, ASOF JOIN, single-task |
| `spark-lab:<ver>` (Dockerfile của repo, thêm pandas, pyarrow, grpcio) | `transformWithStateInPandas`, Arrow UDF, Connect client |

## Chưa chạy lab (theo release notes)

Real-time Mode (4.1, 4.3); timer và TTL của transformWithState; đặt tên nguồn và đích; AQE cho streaming không state; snapshot repair và row checksum; CRC32C và retry ở shuffle; BloomFilter V2; UI 4.2; CDC và SCD2; NEAREST BY.

## Suy ra hoặc kiến thức nền

Cơ chế bên trong SPARK-51756 (so checksum hai lần chạy); cách 3.x nhận biết stage không tất định; bảng yêu cầu Python, Java, Scala (chỉ phiên bản trong image đo trực tiếp); độ trễ cỡ 100 ms của Real-time Mode.

## Lưu ý đo

Số giây là **một lần** chạy trên `local[2]` hoặc `local[4]`, chỉ so tương đối. Ngày phát hành lấy từ trang news của Apache, không phải từ trang release notes. 4.1.4 và 4.2.1 chỉ ghi "security and correctness fixes". 4.2.0: phần đuôi trang release notes chỉ đọc bản tóm tắt.
