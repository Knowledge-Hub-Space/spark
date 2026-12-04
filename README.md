# Apache Spark: tài liệu, lab và sơ đồ tương tác (3.x đến 4.x)

Repo học Spark xoay quanh **một ví dụ duy nhất** (SuperMart, 12 hóa đơn) và **một bộ khung ổn định** (core flow: code, plan, DAG, task, shuffle). Mỗi version hoặc tính năng mới được gắn vào đúng bước của khung, nên chỉ cần học khung một lần rồi học phần khác biệt.

Repo gồm ba phần dùng chung số liệu, có thể đối chiếu qua lại:

| Phần | Thư mục | Dùng để |
|---|---|---|
| Tài liệu | [docs/](docs/) | Đọc: giải thích, so sánh 3.x và 4.x, checklist nâng cấp |
| Lab | [labs/](labs/README.md) | Chạy: tái hiện số liệu trong tài liệu bằng image Docker chính thức |
| Web trực quan | [visual/](visual/README.md) | Xem: sơ đồ chuyển động và mô phỏng từng bước, chạy local bằng HTML thuần |

Phạm vi: Spark 3.0 đến 3.5 và 4.0 đến 4.3 (số liệu tính đến 12/2026).

## Mục lục

1. [Bắt đầu nhanh](#1-bắt-đầu-nhanh)
2. [Yêu cầu](#2-yêu-cầu)
3. [Dùng web trực quan](#3-dùng-web-trực-quan)
4. [Chạy lab](#4-chạy-lab)
5. [Đọc tài liệu](#5-đọc-tài-liệu)
6. [Quy ước nhãn độ tin cậy](#6-quy-ước-nhãn-độ-tin-cậy)
7. [Cấu trúc repo](#7-cấu-trúc-repo)
8. [Kiểm tra repo](#8-kiểm-tra-repo)
9. [Xử lý sự cố](#9-xử-lý-sự-cố)
10. [Dùng với Claude Code](#10-dùng-với-claude-code)
11. [Phạm vi version](#11-phạm-vi-version)

## 1. Bắt đầu nhanh

```bash
make web        # mở máy chủ web tại http://localhost:8765/
```

Rồi vào <http://localhost:8765/>. Muốn chạy một lab (cần Docker):

```bash
make lab LAB=01_core_flow/lab.py TARGET=spark4     # Spark 4.x
make lab LAB=01_core_flow/lab.py TARGET=spark35    # Spark 3.5, để so sánh
```

`make help` liệt kê mọi lệnh. Không có `make` thì dùng lệnh gốc ở các mục bên dưới.

## 2. Yêu cầu

| Thành phần | Dùng cho | Ghi chú |
|---|---|---|
| Python 3.8 trở lên | Web (`visual/serve.py`), `scripts/check.py` | Không cần cài thư viện nào |
| Trình duyệt hiện đại | Web | Web là HTML, CSS, JS thuần, không cần mạng |
| Docker | Lab | Kéo image `apache/spark` lần đầu mất vài phút |
| `make` (tùy chọn) | Lệnh tắt | Có sẵn trên macOS và Linux |

Lab không cần cài Spark hay Java trên máy: mọi thứ chạy trong container.

## 3. Dùng web trực quan

### Mở web

```bash
make web                       # hoặc: cd visual && python3 serve.py 8765
make web PORT=9000             # đổi cổng
```

`serve.py` tắt cache của trình duyệt nên sửa file xong chỉ cần tải lại trang. Có thể mở thẳng `visual/index.html` bằng `file://`, nhưng nên dùng máy chủ.

### Bắt đầu từ đâu

Chỉ cần mở trang chủ `index.html`: các trang còn lại được nhúng thành tab, chọn ở thanh bên trái. Trang chủ chia thành ba nhóm:

| Nhóm | Trang | Dùng khi |
|---|---|---|
| **Kiến trúc chuyển động** (sơ đồ tự chạy, tua được) | Kiến trúc tổng quan; Từ truy vấn đến plan; Lập lịch task; File shuffle; AQE; Streaming | Muốn thấy dữ liệu và thông điệp chạy giữa Client, Driver, Executor, Storage |
| **Mô phỏng từng bước và số liệu** | Từng bước: core flow; Số liệu: file shuffle; Mô phỏng: AQE; Mô phỏng: streaming | Muốn bấm từng bước trên 12 dòng dữ liệu và đối chiếu con số |
| **Tham chiếu** | So sánh Spark 3.x và 4.x | Muốn tra tính năng nào mới, tính năng nào cải thiện, lọc theo version và bước của flow |

Gợi ý lộ trình lần đầu:

1. **Kiến trúc tổng quan**, kịch bản *Batch*: xem một truy vấn đi từ Client qua Driver tới Executor.
2. Bật tùy chọn **AQE**, chạy lại, xem Exchange #2 thay đổi số task (xem thêm trang *AQE*).
3. Chuyển sang kịch bản *Streaming với file*, rồi *Streaming với Kafka*. Với Kafka, tắt **Spark 4.x** là micro-batch kiểu 3.x, bật là Real-time Mode.
4. Mở **So sánh Spark 3.x và 4.x** để tra từng thay đổi.

### Điều khiển trên mỗi sơ đồ

| Điều khiển | Tác dụng |
|---|---|
| Danh sách kịch bản | Chọn luồng: batch, streaming với file, streaming với Kafka, executor chết... |
| Ô tùy chọn (AQE, Spark 4.x...) | Bật tắt rồi sơ đồ chạy lại để so sánh; chỉ hiện với kịch bản có liên quan |
| Nút "i" cạnh ô tùy chọn | Giải thích tùy chọn đó thay đổi gì |
| Chạy (Tạm dừng), Về đầu, tốc độ | Phát tự động; chọn 0.5x, 1x hoặc 2x |
| Thanh thời gian | Kéo để tua tới lui; mọi thứ là hàm của thời gian |
| Danh sách bước ở cột phải | Bấm một bước để nhảy tới đó; mỗi bước có tiêu đề và giải thích |
| Bấm vào một nút của sơ đồ | Xem vai trò của nút (Driver, Executor, MapOutputTracker...) |
| Nút "Chế độ sáng/tối" (góc trên phải) | Đổi giao diện sáng hoặc tối; lựa chọn được nhớ, lần đầu theo cài đặt của hệ điều hành |
| Nút Overview | Mục đích, dữ liệu và câu query của kịch bản, cùng cách đọc sơ đồ |
| Huy hiệu cam (khi bật Spark 4.x) | Điểm khác của 4.x; liền nét là đã chạy lab, đứt vàng là chỉ theo release notes |

Chi tiết cách tổ chức trang và cách thêm trang mới: [visual/README.md](visual/README.md).

## 4. Chạy lab

Mỗi lab là một file PySpark chạy trong container bằng `spark-submit --master local[2]`. Bảng đầy đủ các lab, mục tài liệu tương ứng và version hỗ trợ nằm ở [labs/README.md](labs/README.md).

### Lệnh cơ bản

```bash
make lab LAB=<thư mục>/<file>.py TARGET=spark4|spark35 [ARGS="<tham số>"]
# tương đương:  cd labs && ./run.sh <thư mục>/<file>.py spark4|spark35 [tham số]
```

Ví dụ:

```bash
make lab LAB=05_supermart_flow/lab.py TARGET=spark4 ARGS=true    # AQE bật
make lab LAB=05_supermart_flow/lab.py TARGET=spark4 ARGS=false   # AQE tắt
make lab-both LAB=02_ansi_behavior/lab.py                        # chạy 3.5 và 4.x rồi diff
```

### Chọn version

Mặc định dùng `apache/spark:4.0.0-python3` (target `spark4`) và `apache/spark:3.5.5-python3` (target `spark35`). Đổi bằng biến môi trường:

```bash
SPARK4_IMAGE=apache/spark:4.3.0-python3 make lab LAB=06_new_versions/lab.py
```

Một số tính năng chỉ có từ version nào đó (`QUALIFY` từ 4.2, `JSON_TABLE` và `ASOF JOIN` từ 4.3), nên cần đổi image để thấy; mỗi lab ghi rõ trong [labs/README.md](labs/README.md).

### Lab cần pandas, pyarrow, grpcio

Image chính thức không kèm các thư viện này. Dựng image phụ rồi trỏ biến vào:

```bash
make image VERSION=4.2.1
SPARK4_IMAGE=spark-lab:4.2.1 make lab LAB=05_supermart_flow/python_udf.py
```

Thiếu `pandas` hoặc `pyarrow`, Arrow UDF **âm thầm quay về** cách cũ, kết quả plan sẽ không như tài liệu.

### Lab 07 (Spark 4.x nâng cao)

`labs/07_spark4_on_supermart/` có script riêng (VARIANT, Python Data Source, `transformWithState`, Declarative Pipelines, Spark Connect). Xem [README của lab 07](labs/07_spark4_on_supermart/README.md); phần lớn cần image `spark-lab`.

### Đọc kết quả

Mỗi lab in các đoạn `=== tiêu đề ===` kèm dòng "Quan sát" nói cần nhìn gì. Chạy trên cả hai version rồi so sánh output là cách nhanh nhất để thấy khác biệt.

## 5. Đọc tài liệu

| Bước | Tài liệu | Mục tiêu |
|---|---|---|
| 0 | [docs/00-roadmap.md](docs/00-roadmap.md) | Bản đồ học, mô hình "khung và delta", checklist tự đánh giá |
| 1 | [docs/01-overview.md](docs/01-overview.md) | Spark là gì, ví dụ SuperMart ở quy mô lớn |
| 2 | [docs/02-architecture.md](docs/02-architecture.md) | Driver, executor, cluster manager; Classic và Connect |
| 3 | [docs/03-core-flow.md](docs/03-core-flow.md) | **Tài liệu trung tâm.** Phần 1: khung từ code đến task, shuffle, AQE. Phần 2: 3.x giải quyết 9 vấn đề (V1 đến V9). Phần 3: 4.x thêm gì (N1 đến N11, N9 là streaming) |
| 4 | [docs/04-components/](docs/04-components/README.md) | Từng thành phần qua các version |
| 5 | [docs/05-versions/](docs/05-versions/) | Từng version: [spark-3x](docs/05-versions/spark-3x.md), [spark-4x](docs/05-versions/spark-4x.md), [so sánh](docs/05-versions/comparison.md), [lịch phát hành](docs/05-versions/releases.md) |
| 6 | [docs/06-migration-3x-to-4x.md](docs/06-migration-3x-to-4x.md) | Checklist nâng cấp 3.5 lên 4.x |

Theo mục đích:

| Muốn | Đọc |
|---|---|
| Hiểu Spark chạy một truy vấn thế nào | 01, 02, rồi 03 Phần 1 (kết hợp web "Kiến trúc tổng quan" và lab `05_supermart_flow`) |
| Phân biệt 3.x và 4.x | 03 Phần 2 và 3, `comparison.md`, trang web "So sánh Spark 3.x và 4.x" |
| Hiểu streaming, state, Real-time Mode | 03 mục N9, web "Streaming", lab `04_streaming_state` và `05_supermart_flow/streaming_*.py` |
| Lên kế hoạch nâng cấp | `06-migration`, `releases.md` |
| Tra một tính năng của một version | `05-versions/spark-3x.md`, `spark-4x.md` |

## 6. Quy ước nhãn độ tin cậy

Dùng thống nhất trong tài liệu, lab và web:

| Nhãn | Nghĩa |
|---|---|
| (không nhãn) | Đã chạy lab trên image `apache/spark` chính thức, số liệu là số đo thật |
| *Theo release notes* | Lấy từ ghi chú phát hành chính thức, **chưa** tái hiện bằng lab (web: huy hiệu đứt vàng) |
| *Minh họa* | Do tài liệu hoặc web dựng để giải thích (ví dụ kịch bản executor chết) |
| *Kiến thức nền* | Kiến thức chung về Spark, không lấy từ release notes cụ thể |

Danh sách nguồn, image đã dùng cho từng nhóm kết quả và các điểm chưa kiểm chứng: [REFERENCE.md](REFERENCE.md). Số thời gian (độ trễ, giây) là một lần chạy trên `local[2]` hoặc `local[4]`, chỉ dùng để so sánh tương đối.

## 7. Cấu trúc repo

```
.
├── README.md             Tài liệu này
├── REFERENCE.md          Nguồn, phạm vi kiểm chứng, điểm chưa kiểm chứng
├── CLAUDE.md             Hướng dẫn cho Claude Code (xem mục 10)
├── Makefile              Lệnh tắt: web, lab, image, check
├── .claude/spark-cache/  Bản tóm tắt kiến thức Spark cho Claude Code
├── docs/                 Tài liệu (00 đến 06)
├── labs/                 Lab PySpark + run.sh + Dockerfile
│   ├── 01_core_flow ... 07_spark4_on_supermart
│   ├── run.sh            Chạy một lab trong container
│   ├── build-image.sh    Dựng image spark-lab (pandas, pyarrow, grpcio)
│   └── Dockerfile
├── visual/               Web tĩnh
│   ├── index.html        Trang chủ: thanh bên, tab, trang tổng quan
│   ├── serve.py          Máy chủ không cache
│   ├── arch.html         Khung của các trang kiến trúc (?p=overview|catalyst|scheduler|shuffle|aqe|streaming)
│   ├── archengine.js     Engine SVG dùng chung
│   ├── arch/*.js         Mô tả (SPEC) từng trang kiến trúc
│   ├── batch-flow, shuffle-files, aqe, streaming, versions   Trang mô phỏng và tham chiếu
│   └── assets/           data.js (số đo thật), lib.js, style.css
└── scripts/check.py      Kiểm tra link, cú pháp, chính tả
```

## 8. Kiểm tra repo

```bash
make check      # hoặc: python3 scripts/check.py
```

Kiểm tra: link tương đối trong Markdown, cú pháp Python của mọi lab, tài nguyên được HTML tham chiếu, các cách viết sai chính tả đã biết, và dấu vết không mong muốn (emoji, dòng ghi công của công cụ). Chạy trước mỗi lần commit.

## 9. Xử lý sự cố

| Hiện tượng | Cách xử lý |
|---|---|
| Web không đổi sau khi sửa file | Dùng `make web` (không cache) thay cho `python3 -m http.server`; tải lại cứng (Cmd+Shift+R) |
| `Address already in use` | Cổng bận: `make web PORT=9000` |
| Lab báo `docker: command not found` hoặc không kết nối được | Cài và mở Docker Desktop |
| Lab báo không tìm thấy image | Tag không tồn tại trên Docker Hub; kiểm tra lại `SPARK4_IMAGE` |
| `DATA_SOURCE_NOT_FOUND` khi đọc state | Đúng với 3.5 (không có State Data Source); chạy với `spark4` |
| `PARSE_SYNTAX_ERROR` ở `QUALIFY`, `JSON_TABLE`, `ASOF JOIN` | Image cũ hơn version tính năng; đổi `SPARK4_IMAGE` (4.2 cho QUALIFY, 4.3 cho hai cái còn lại) |
| Kết quả Python UDF không khớp tài liệu | Thiếu pandas hoặc pyarrow; dùng image `spark-lab` (mục 4) |

## 10. Dùng với Claude Code

Repo có sẵn bộ nhớ đệm để hỏi Claude Code về Spark mà không phải đọc lại hàng nghìn dòng tài liệu:

- [CLAUDE.md](CLAUDE.md): bản đồ repo, quy ước viết, cách trả lời.
- [.claude/spark-cache/](.claude/spark-cache/README.md): các bản tóm tắt ngắn (khung core flow, số đo thật, 3.x và 4.x, streaming, lab, web, thuật ngữ), mỗi file trỏ về đoạn tài liệu gốc để đào sâu khi cần.

Sau khi pull repo, mở Claude Code ở thư mục gốc; Claude đọc `CLAUDE.md` rồi tra cache trước, chỉ mở `docs/` khi cần chi tiết. Khi sửa tài liệu hoặc lab, cập nhật cache tương ứng (quy ước nằm trong `CLAUDE.md`).

## 11. Phạm vi version

- **3.x**: 3.0 (06/2020) đến 3.5; 3.5.10 ra 22/11/2026, LTS mở rộng đến 11/2027, chỉ vá bảo mật.
- **4.x**: 4.0 (23/05/2025), 4.1 (16/12/2025), 4.2 (14/07/2026), 4.3 (30/10/2026, bắt đầu nhịp phát hành theo quý). Bản vá mới nhất cùng ngày 27/10/2026: 4.0.5, 4.1.4, 4.2.1. 4.5 dự kiến là LTS của dòng 4.
- Lịch đầy đủ và chính sách hỗ trợ: [docs/05-versions/releases.md](docs/05-versions/releases.md).
