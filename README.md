# Sổ tay Apache Spark

Repo chia sẻ kiến thức về Spark bằng tiếng Việt. Bạn **đọc** trên một cuốn sổ có tranh, sơ đồ động và flow 3D, rồi **làm** bài tập chạy trên Spark thật.

![Bìa cuốn sổ và thùng hóa đơn](docs/images/so-bia.png)

Cả repo dùng một ví dụ: chuỗi siêu thị SuperMart, **12 hóa đơn**, một câu hỏi "mỗi khu vực bán chạy nhất món gì?". Nó đủ nhỏ để bạn tự cộng lại từng con số, nhưng đi qua đúng những bước mà 3 tỷ hóa đơn phải đi.

| Bạn muốn | Dùng | Cần cài |
|---|---|---|
| Học từ đầu, dễ hiểu nhất | [Cuốn sổ trên web](https://knowledge-hub-space.github.io/spark/) | Không cần gì |
| Mở cuốn sổ trên máy mình, hoặc sửa nội dung | [`make web`](#1-bắt-đầu) | Node 22+ |
| Đọc nhanh, tìm chữ, đọc ngay trên GitHub | [File Markdown trong `docs/`](#3-đọc-bằng-file-markdown) | Không cần gì |
| Tự tay viết, có kiểm tra kết quả | [7 bài tập](#4-làm-bài-tập): `make exercise EX=1` | Docker |
| Xem Spark thật chạy ra sao | [Các lab](#5-chạy-lab): `make lab` | Docker |

## 1. Bắt đầu

Chỉ muốn đọc thì mở <https://knowledge-hub-space.github.io/spark/>. Muốn làm bài tập, chạy lab hoặc sửa nội dung thì tải repo về:

```bash
git clone git@github.com:Knowledge-Hub-Space/spark.git
cd spark
make web
```

Mở <http://localhost:4310/>. Lần đầu, `make web` tự cài các gói cần thiết nên mất vài phút; những lần sau mở ngay. Dừng bằng `Ctrl+C`.

Cuốn sổ dựng bằng [Docframes](https://github.com/luuduccanh34/docframes). Nếu chưa có, lệnh cài sẽ tải repo đó vào thư mục `docframes`

Làm thử bài tập đầu tiên (mở Docker trước):

```bash
make exercise EX=1
```

`make help` liệt kê mọi lệnh.

## 2. Đọc trên web

Mở sổ, bấm **Mở sổ** để tới mục lục. Bấm một chương để xem tóm tắt, bấm **Mở trang này** để vào.

![Mục lục: bên trái là các chương, bên phải là tóm tắt và các trang của chương](docs/images/so-muc-luc.png)

| Chương | Trả lời câu hỏi |
|---|---|
| 1. Giới thiệu | Cuốn sổ giải bài toán gì? |
| 2. Tổng quan | Spark là gì, vì sao cần nó? |
| 3. Ví dụ xuyên suốt | Hai bảng dữ liệu, câu SQL và đáp án |
| 4. Kiến trúc tổng quan | Spark gồm những gì? |
| 5. Chuyên sâu từng thành phần | Plan, stage, task, shuffle, AQE, khi có máy hỏng |
| 6. Streaming | Hóa đơn cứ đến liên tục thì sao? |
| 7. Phiên bản | Từ 3.0 đến 4.3: bản nào thêm gì, sửa gì? |
| 8. Data flow | Hai flow 3D đi theo hóa đơn số 7 |
| 9. Tra cứu | Bảng so sánh, nâng cấp, bài tập, lab |

**Nên đọc thế nào**

- **Mới học:** đọc lần lượt từ chương 1. Xong chương 3 thì làm bài tập 1.
- **Chỉ có 10 phút:** xem truyện ở chương 2, rồi chương 4.
- **Đang dùng 3.5:** vào chương 7, trang "4.x khác 3.x ở đâu", rồi trang "Nâng cấp từ 3.5 lên 4.x" ở chương 9.

**Dùng sơ đồ**

![Một flow từng bước: sơ đồ ở trên, lời giải thích ở dưới](docs/images/so-flow.png)

| Muốn | Làm |
|---|---|
| Xem dữ liệu chạy | Bấm **Tự chạy**, hoặc **Tiếp** và **Quay lại**, hoặc phím mũi tên trái phải |
| Biết một ô làm gì | Bấm vào ô đó. Ô viền đậm có thể mở sơ đồ bên trong |
| Đổi sang lời đời thường | Chuyển **Kỹ thuật** sang **Đời sống** (ở flow có ví dụ phòng kế toán) |
| Biết dòng kết quả từ đâu ra | Trỏ vào dòng đó trong bảng dưới mỗi bước |
| Đi trong flow 3D | Cuộn trang; cuộn ngược thì cảnh chạy lùi |
| Về mục lục | Nút **Mục lục** hoặc phím `Esc` |

![Flow 3D: đi theo hóa đơn số 7](docs/images/so-flow-3d.png)

Sổ nhớ bạn đã đọc tới đâu (lưu trong trình duyệt) và theo giao diện sáng hoặc tối của máy.

**Bộ mô phỏng bổ sung.** `make visual` mở <http://localhost:8765/>: các sơ đồ tua được theo thời gian (chọn kịch bản, bật tắt AQE, cho executor chết). Phần này chỉ cần Python, không cần Node. Cách dùng: [visual/README.md](visual/README.md).

## 3. Đọc bằng file Markdown

`docs/` chứa nội dung gốc, chi tiết hơn sổ và có mọi con số kèm cách đo. Đọc theo thứ tự:

| File | Nội dung |
|---|---|
| [00-roadmap](docs/00-roadmap.md) | Bản đồ học và danh sách tự đánh giá |
| [01-overview](docs/01-overview.md) | Spark là gì, kể bằng phòng kế toán |
| [02-architecture](docs/02-architecture.md) | Driver, executor, cluster manager |
| [03-core-flow](docs/03-core-flow.md) | **Tài liệu chính.** Phần 1: một truy vấn đi từ code tới task. Phần 2: 9 vấn đề 3.x giải quyết. Phần 3: 4.x thêm gì, gồm streaming (N9) |
| [04-components](docs/04-components/README.md) | Từng thành phần qua các bản |
| [05-versions](docs/05-versions/) | [3.x](docs/05-versions/spark-3x.md), [4.x](docs/05-versions/spark-4x.md), [bảng so sánh](docs/05-versions/comparison.md), [lịch phát hành](docs/05-versions/releases.md) |
| [06-migration](docs/06-migration-3x-to-4x.md) | Việc cần làm khi nâng cấp 3.5 lên 4.x |

Tài liệu dài nên dùng mã mục (`1.7`, `V3`, `N9.4`) để tìm. Trang trong sổ cũng ghi nguồn bằng các mã này.

## 4. Làm bài tập

Mỗi bài là một file có chỗ `TODO`. Bạn điền rồi chạy. Một đoạn code có sẵn (`grader.py`) so kết quả của bạn với đáp án và in ra từng ý:

```text
=== Bài 1 ===
  [ĐÚNG] có đủ cột region, product_id, revenue
  [ĐÚNG] đúng 4 dòng, 2 sản phẩm mỗi khu vực
  [CHƯA] doanh thu khớp đáp án
         Gợi ý: đơn 3 (tháng 9) và đơn 11 (tháng 8) không thuộc quý 4
```

| Bài | Bạn làm gì | Đọc trước trong sổ |
|---|---|---|
| 1 | Viết truy vấn top 2 sản phẩm mỗi khu vực | Chương 3 |
| 2 | Đoán số shuffle, stage, task rồi so với plan | Chương 5: Từ code tới kế hoạch, Stage và task |
| 3 | Viết lại join để bỏ shuffle thừa | Chương 5: Một lần shuffle |
| 4 | Chỉnh AQE để gộp partition vừa phải | Chương 5: AQE |
| 5 | Tính tổng khi dữ liệu có dòng hỏng | Chương 7: Dữ liệu vào |
| 6 | Streaming chạy lại mà không đọc lại dữ liệu cũ | Chương 6: Dữ liệu đến liên tục |
| 7 | Viết lại bài 1 bằng pipe syntax của 4.0 | Chương 7: SQL viết gọn hơn |

```bash
make exercise EX=3                   # kiểm tra bài 3 trên Spark 4.0
make exercise EX=3 TARGET=spark35    # kiểm tra trên Spark 3.5
make solution EX=3                   # chạy lời giải
```

File bài nằm ở `labs/exercises/`. Đề, gợi ý từng bài và cách thêm bài mới: [labs/exercises/README.md](labs/exercises/README.md).

## 5. Chạy lab

Lab là chương trình viết sẵn: chạy để thấy plan, stage, file shuffle và state thật. Số đo trong sổ và `docs/` lấy từ đây.

```bash
make lab LAB=05_supermart_flow/lab.py ARGS=false    # truy vấn SuperMart, AQE tắt
make lab LAB=05_supermart_flow/lab.py ARGS=true     # AQE bật: số task giảm
make lab-both LAB=02_ansi_behavior/lab.py           # chạy 3.5 và 4.x rồi in phần khác nhau
```

Mỗi lab in các đoạn `=== tiêu đề ===`; nhiều lab có thêm dòng "Quan sát" chỉ chỗ cần nhìn. Mặc định là Spark 4.0.0, thêm `TARGET=spark35` để dùng 3.5.5. Muốn bản khác thì đặt biến:

```bash
SPARK4_IMAGE=apache/spark:4.3.0-python3 make lab LAB=06_new_versions/lab.py
```

Vài lab cần `pandas` và `pyarrow`, dựng image phụ một lần bằng `make image VERSION=4.2.1`. Danh sách lab, bản Spark từng lab cần và mục tài liệu tương ứng: [labs/README.md](labs/README.md).

## 6. Tin được tới đâu

Mỗi khẳng định kỹ thuật có một nhãn:

| Trong sổ | Trong `docs/` | Nghĩa |
|---|---|---|
| Đo bằng lab | (không nhãn) | Đã chạy trên image `apache/spark` chính thức |
| Theo release notes | *Theo release notes* | Lấy từ ghi chú phát hành, repo chưa chạy thử |
| Minh họa | *Minh họa* | Ví dụ dựng để giải thích |
| Kiến thức nền | *Kiến thức nền* | Hiểu biết chung về Spark |

Số giây là một lần chạy trên máy cá nhân, không phải benchmark. Nguồn và những gì chưa kiểm chứng: [REFERENCE.md](REFERENCE.md).

Phạm vi: Spark 3.0 đến 3.5 và 4.0 đến 4.3, cập nhật 12/2026. Lịch hỗ trợ từng bản: [releases.md](docs/05-versions/releases.md).

## 7. Xử lý sự cố

| Hiện tượng | Cách xử lý |
|---|---|
| `Cần Node 22 trở lên` | Cài bản mới tại <https://nodejs.org> |
| `Thiếu corepack` | Chạy `npm install -g corepack` (Node 25 trở đi không kèm sẵn) |
| `Module not found: @docframes/...` | Chạy `make setup`. Thư mục `docframes` phải nằm cạnh repo này |
| Sổ lỗi sau khi pull bản mới | Cập nhật `docframes` (`git -C ../docframes pull`) rồi `make setup` |
| `address already in use` | Đổi cổng: `make web PORT=4400`, `make visual VISUAL_PORT=9000` |
| `Cannot connect to the Docker daemon` | Mở Docker Desktop, đợi nó sẵn sàng rồi chạy lại |
| Docker không tìm thấy image | Tag trong `SPARK4_IMAGE` không có trên Docker Hub |
| `PARSE_SYNTAX_ERROR` ở `QUALIFY`, `JSON_TABLE`, `ASOF JOIN` | Cần bản mới hơn: 4.2 cho `QUALIFY`, 4.3 cho hai cái còn lại |
| Python UDF ra plan khác tài liệu | Thiếu `pandas` hoặc `pyarrow`: dùng image phụ ở mục 5 |

Không có `make` (Windows): dùng WSL, hoặc chạy lệnh gốc ghi trong [Makefile](Makefile).

## 8. Đóng góp

```
.
├── docs/        Nội dung gốc (Markdown), ảnh trong docs/images/
├── site/        Cuốn sổ trên web: content/vi/*.mdx (trang), src/visuals/spark/*.ts (sơ đồ, flow, sổ)
├── labs/        Lab PySpark chạy bằng Docker
│   └── exercises/   Bài tập, code kiểm tra, lời giải
├── visual/      Bộ mô phỏng bổ sung (HTML thuần)
├── scripts/     check.py: kiểm tra link, cú pháp, chính tả
├── REFERENCE.md Nguồn và phạm vi kiểm chứng
└── CLAUDE.md, .claude/   Quy ước và bản tóm tắt cho Claude Code
```

| Sửa gì | Làm ở đâu |
|---|---|
| Kiến thức | `docs/` trước, rồi trang tương ứng trong `site/content/vi/` |
| Sơ đồ, flow của sổ | `site/src/visuals/spark/`. Trang mới phải khai trong `pages` của một chương ở `spark.notebook.ts`, không thì không mở được |
| Lab hoặc bài tập | `labs/`, kèm bảng trong `labs/README.md` hoặc `labs/exercises/README.md` |

Trước khi gửi thay đổi:

```bash
make check         # link, cú pháp, chính tả
make site-check    # nếu đụng tới site/
```

Khi thay đổi trong `site/` vào nhánh `main`, GitHub Actions tự dựng lại và đưa lên <https://knowledge-hub-space.github.io/spark/> ([pages.yml](.github/workflows/pages.yml)). Muốn xem trước bản tĩnh: tắt `make web`, chạy `make site-build`, kết quả ở `site/out/`.

Quy ước viết (nhãn, chính tả, việc phải cập nhật cùng nhau) nằm ở [CLAUDE.md](CLAUDE.md), áp dụng cho cả người lẫn Claude Code. Cách viết sơ đồ và flow: `ai/SKILL.md` trong repo Docframes.
