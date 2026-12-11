# visual: bộ mô phỏng bổ sung

Nơi đọc chính là cuốn sổ (`make web`, mã ở `site/`). Thư mục này giữ các sơ đồ tua được theo thời gian và trang số liệu, dùng khi muốn thử nhiều kịch bản. Mô phỏng tương tác cho luồng SuperMart trong [docs/03-core-flow.md](../docs/03-core-flow.md). HTML, CSS, JS thuần, không phụ thuộc thư viện.

## Mở

```bash
make visual                              # từ thư mục gốc, hoặc:
cd visual && python3 serve.py 8765
```

`serve.py` là máy chủ tĩnh không cache (dùng `python3 -m http.server` thì trình duyệt có thể giữ bản cũ của trang sau khi sửa; khi đó bấm tải lại cứng).

Rồi vào `http://localhost:8765/`. Mở thẳng `index.html` bằng file:// cũng chạy được. `index.html` là trang tổng quan duy nhất cần mở: các trang bên dưới được nhúng thành tab (`#arch`, `#catalyst`, `#sched`, `#shuf`, `#aqe`, `#stream`, `#batch`, `#ver`), nên không phải chuyển trang.

## Chế độ sáng và tối

Nút ở góc trên phải của `index.html` đổi giao diện. Lựa chọn lưu trong `localStorage` (khóa `spark-theme`); chưa chọn thì theo `prefers-color-scheme`. Cách hoạt động: `assets/theme.js` (nạp ở `<head>` của mọi trang) đặt `data-theme` trên `<html>`; `assets/style.css` định nghĩa bảng màu tối ở `:root` và ghi đè ở `html[data-theme="light"]`. Trang nhúng nhận theme qua `postMessage`. Khi viết CSS hoặc SVG mới, dùng biến (`var(--panel)`, `var(--ink)`, `var(--canvas)`...) thay cho mã màu cố định, nếu không trang sẽ sai màu ở một chế độ.

## Cách tổ chức các trang

Thanh bên và trang tổng quan chia các trang thành ba nhóm (định nghĩa ở `TABS`, `G`, `SUBS` trong `index.html`):

| Nhóm | Nhóm con | Trang |
|---|---|---|
| Kiến trúc chuyển động (sơ đồ tự chạy, tua được) | Toàn cảnh | Kiến trúc tổng quan |
| | Bên trong driver | Từ truy vấn đến plan, Lập lịch task, AQE |
| | Dữ liệu giữa các stage | File shuffle |
| | Chạy dài hạn | Streaming (file và Kafka) |
| Mô phỏng từng bước và số liệu (chạy từng bước trên dữ liệu SuperMart) | Đi theo từng bước | Từng bước: core flow, Số liệu: file shuffle |
| | Mô phỏng tương tác | Mô phỏng: AQE, Mô phỏng: streaming |
| Tham chiếu (không chạy, tra cứu) | So sánh phiên bản | So sánh Spark 3.x và 4.x |

Thêm một trang mới: thêm một dòng vào `TABS` với nhóm và nhóm con tương ứng; sidebar, thẻ ở trang tổng quan và breadcrumb tự cập nhật.

## Trang và nội dung tương ứng

| Trang | Nội dung | Mục trong 03-core-flow |
|---|---|---|
| arch.html?p=overview | Kiến trúc tổng quan chuyển động (Client, Driver, Executor, Storage, Checkpoint): batch (bật/tắt AQE), streaming với file và streaming với Kafka (Spark 4.x tắt = micro-batch 3.x, bật = Real-time Mode), executor chết (minh họa); tùy chọn Spark 4.x thêm nút Spark Connect / State Data Source và huy hiệu cam trên sơ đồ (liền = đã chạy, nét đứt vàng = theo release notes) | Phần 1, N7, N9 |
| arch.html?p=catalyst | Chi tiết: Parse, Analyze, Optimize, Physical, cắt stage; Classic so với Spark Connect | 1.1 đến 1.4, N1 |
| arch.html?p=scheduler | Chi tiết: DAGScheduler, TaskScheduler, executor; TID và vị trí task đo thật; mất executor (minh họa) | 1.6, 1.8, N7 |
| arch.html?p=shuffle | Chi tiết: ghi `.data`/`.index`, MapStatus, đọc local và remote (số đo thật) | 1.7, S2 |
| arch.html?p=aqe | Chi tiết: vòng phản hồi AQE: gộp partition (đo thật), đổi join, tách partition lệch (minh họa) | 1.10 |
| arch.html?p=streaming | Chi tiết: 6 pha micro-batch (ms đo thật), streaming với Kafka: tắt Spark 4.x là micro-batch (chốt offset trước), bật là Real-time Mode (batch dài, task chạy liên tục, stage đồng thời; minh họa, chưa chạy lab), checkpoint, state, chết và chạy lại, State Data Source | N9 |
| batch-flow.html | Từ dữ liệu đến kết quả: plan, 3 stage, shuffle, MapOutputTracker, kịch bản executor chết (minh họa) | Phần 1, N7 |
| shuffle-files.html | `.data`, `.index`, đoạn của từng reduce task, local và remote | 1.7, S2.c |
| aqe.html | Gộp partition, đổi join, tách partition lệch | 1.10 |
| streaming.html | Trigger, offset, state, checkpoint, chết và khởi động lại | N9 |
| versions.html | So sánh 3.x và 4.x: sáu thay đổi của luồng batch, năm thay đổi của luồng streaming (có phần tóm tắt state, transformWithState, State Data Source, độ bền state store) và bảng đầy đủ, mỗi mục xếp loại nâng cấp cải thiện (cải thiện gì) hoặc thêm tính năng (giải quyết gì) | 2.3, 3.3, N7, N9.4 đến N9.7 |

## Nguồn số liệu

`assets/data.js` giữ số đo thật (kích thước đoạn shuffle, chỗ chạy của task, byte đọc local/remote) và có `selfCheck()` đối chiếu số tính ra với số đo. Quy ước nhãn giống phần còn lại của repo: không nhãn là đã đo trên image `spark-lab`; "theo release notes" là chưa tái hiện; "minh họa" là do trang dựng để giải thích (ví dụ kịch bản executor chết, ngưỡng gộp khác 200 byte, gán khóa vào phần state).

## Thêm một trang kiến trúc chi tiết

Tạo `arch/<tên>.js` định nghĩa `const SPEC = {title, lead, W, H, groups, nodes, edges, options, scenarios}` (xem `arch/shuffle.js` làm mẫu), rồi mở `arch.html?p=<tên>`. Engine dùng chung là `archengine.js`: mọi thứ là hàm của thời gian nên tua được. Mỗi kịch bản trong `scenarios` có thêm `purpose` (mục đích) và `data` (danh sách dữ liệu đang dùng); hai trường này cùng các `title`/`text` của sự kiện tạo nên cột mô tả bên phải.

Huy hiệu 4.x: hàm `build` của kịch bản có thể trả thêm `badges: [{n: <nút>, text, at: <giây>, rn: <true nếu theo release notes>}]`, `hide: [<nút ẩn>]` và `ribbon: 'SPARK 4.x'`; engine vẽ pill phía trên nút từ thời điểm `at` và viền cam cho nút đó.

Trang chi tiết (catalyst, scheduler, shuffle, aqe, streaming) đều có tùy chọn Spark 4.x với cùng cách thể hiện; huy hiệu có thể đặt thời điểm bằng `step: '3.'` (khớp tiền tố tiêu đề bước) thay cho `at`, và `v4x(o, [...])` trả về `badges` cùng `ribbon`. Cách đọc sơ đồ có trong popup Overview của mọi trang.
