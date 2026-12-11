nav('versions.html');
/* Nguồn: docs/03-core-flow.md (N1 đến N11, bảng 2.3 và 3.3), docs/05-versions/spark-4x.md.
   kind: up = nâng cấp cải thiện (3.x đã có, 4.x làm tốt hơn), new = thêm tính năng (3.x chưa có), base = có từ 3.x (nền để so sánh).
   ev: run = đã chạy trên image, rn = theo release notes. asp: khía cạnh được cải thiện (hoặc lĩnh vực tính năng mới nằm ở). */
const STEPS = [
  ['client', 'Client đến driver'], ['parse', 'Parse, Analyze'], ['opt', 'Optimize'], ['phys', 'Physical, DAG'],
  ['scan', 'Scan (Stage 1)'], ['shuf', 'Shuffle write/read'], ['aqe', 'AQE giữa stage'], ['ft', 'Chịu lỗi'], ['stream', 'Streaming và state'], ['plat', 'Nền tảng']];
const ASP = {perf: 'Tốc độ, hiệu năng', rel: 'Độ tin cậy, đúng dữ liệu', dx: 'Hỗ trợ lập trình', ops: 'Vận hành, quan sát', plat: 'Nền tảng, tương thích', arch: 'Kiến trúc triển khai'};
const KIND = {up: 'Nâng cấp cải thiện', new: 'Thêm tính năng', base: 'Có từ 3.x'};
/* [tên, version, dòng (3|4), kind, khía cạnh[], bước, ev, 3.x làm thế nào, cải thiện gì hoặc giải quyết gì, ghi chú] */
const F = [
  ['AQE: coalesce, đổi join, skew', '3.0 (mặc định 3.2)', 3, 'base', ['perf'], 'aqe', 'run', 'Plan cố định từ lúc lập.', 'Sửa plan giữa hai stage bằng kích thước thật: gộp partition nhỏ, đổi join, tách partition lệch.', 'V1 V2 V3; skew theo release notes'],
  ['WindowGroupLimit', '3.5', 3, 'base', ['perf'], 'opt', 'run', 'Mọi dòng đi qua shuffle rồi mới xếp hạng.', 'Cắt bớt dòng trước shuffle khi chỉ giữ rank nhỏ hơn hoặc bằng k.', 'Thấy trong plan 3.5.5, trước shuffle #2'],
  ['DPP, runtime bloom filter', '3.0, 3.3/3.4', 3, 'base', ['perf'], 'opt', 'rn', 'Đọc và shuffle toàn bộ phía lớn.', 'Lọc bớt dữ liệu từ lúc chạy để đọc và shuffle ít hơn.', 'V4; bloom filter đã đo ở N6a'],
  ['Host-local read, push-based shuffle', '3.1, 3.2', 3, 'base', ['perf'], 'shuf', 'rn', 'Mọi block đọc theo đường chung.', 'Giảm chi phí đọc shuffle: đọc thẳng đĩa cùng máy, hoặc đẩy và gộp block trước.', 'V5'],
  ['Node decommissioning', '3.1', 3, 'base', ['rel'], 'ft', 'rn', 'Executor bị thu hồi thì mất file shuffle và phải chạy lại.', 'Executor sắp bị thu hồi chuyển block đi trước nên đỡ phải chạy lại.', 'V6'],
  ['ANSI (opt-in), try_cast', '3.0, 3.2', 3, 'base', ['rel'], 'parse', 'run', 'Cast sai ra NULL.', 'Bật ANSI bằng tay để lỗi cast hiện rõ; try_cast giữ hành vi trả NULL khi cố ý.', 'V7; hành vi mặc định đã chạy, ANSI theo release notes'],
  ['Structured Streaming, RocksDB', '3.x', 3, 'base', ['perf'], 'stream', 'run', 'Micro-batch với state lưu trong store.', 'RocksDB state store (3.2), changelog checkpoint chỉ ghi phần thay đổi (3.5).', 'V8; streaming groupBy 15/30/44 đã chạy, RocksDB theo release notes'],
  ['Spark Connect, SQL có tham số', '3.4, 3.5', 3, 'base', ['arch'], 'client', 'rn', 'Client cùng JVM với driver (Classic).', 'Connect qua gRPC tách client khỏi driver lần đầu; SQL có tham số.', 'V9'],

  ['Spark Connect: client không JVM, JDBC, REST', '4.0, 4.1, 4.3', 4, 'up', ['arch', 'dx'], 'client', 'run', 'Connect có từ 3.4 (gRPC); mặc định vẫn là Classic.', 'Client không cần JVM (pyspark-client, khoảng 1,5 MB); thêm JDBC driver cho Tableau (công cụ vẽ biểu đồ và báo cáo) kết nối (4.1) và REST (4.3); nhiều ngôn ngữ client hơn.', 'Chạy 4.1.4: client không JVM, plan 721 B. JDBC, REST theo release notes'],
  ['Python Data Source API', '4.0', 4, 'new', ['dx'], 'scan', 'run', 'Chỉ viết nguồn dữ liệu bằng Scala hoặc Java (DSv2).', 'Viết nguồn dữ liệu bằng Python thuần.', 'Chạy 4.0.0; 1 partition = 1 task'],
  ['VARIANT', '4.0, GA 4.1', 4, 'new', ['dx'], 'parse', 'run', 'JSON giữ dạng chuỗi rồi tự parse.', 'Kiểu dữ liệu bán cấu trúc: truy cập trường trong JSON mà không phải giữ chuỗi rồi parse lại.', 'Chạy 4.0.0'],
  ['ANSI mặc định', '4.0', 4, 'up', ['rel'], 'parse', 'run', 'ANSI tắt: CAST(\'N/A\' AS DOUBLE) ra NULL.', 'Lỗi dữ liệu hiện ngay (CAST_INVALID_INPUT) thay vì lặng lẽ thành NULL. Là đổi mặc định: job cũ dựa vào NULL sẽ lỗi.', 'Chạy 3.5.5 và 4.0.0'],
  ['Collation', '4.0', 4, 'new', ['dx'], 'parse', 'run', 'Phải biến đổi dữ liệu thủ công, ví dụ lower().', 'So sánh, sắp xếp, nhóm chuỗi theo quy tắc (ví dụ không phân biệt hoa thường) mà không đổi dữ liệu; ảnh hưởng khóa shuffle.', 'Chạy 4.0.0'],
  ['Pipe syntax, QUALIFY', '4.0, 4.2', 4, 'new', ['dx'], 'parse', 'run', 'SQL lồng nhau nhiều tầng.', 'Viết truy vấn theo thứ tự đọc từ trên xuống; QUALIFY lọc theo window function không cần subquery.', 'Chạy 4.0.0, 4.2.1'],
  ['SQL UDF, scripting GA, recursive CTE', '4.0, 4.1', 4, 'new', ['dx'], 'parse', 'run', 'Không có.', 'Viết hàm, biến, vòng lặp và truy vấn đệ quy ngay trong SQL.', 'Chạy 4.0.0, 4.1.4'],
  ['ASOF JOIN, JSON_TABLE', '4.3', 4, 'new', ['dx'], 'parse', 'run', 'Không có.', 'Join theo thời điểm gần nhất; biến JSON thành bảng bằng SQL.', 'Chạy 4.3.0'],
  ['Declarative Pipelines', '4.1', 4, 'new', ['dx', 'ops'], 'client', 'run', 'Viết script hoặc dùng công cụ ngoài để nối nhiều job.', 'Khai báo dataset và query; Spark dựng đồ thị phụ thuộc, chạy song song, checkpoint, retry.', 'Chạy 4.1.4; nằm trên nhiều job'],
  ['BloomFilter V2', '4.1', 4, 'up', ['perf'], 'opt', 'rn', 'Bloom filter phiên bản đầu (3.3, 3.4).', 'Cấu trúc bộ lọc mới. Ở lab plan và số dòng shuffle không đổi; độ chính xác và tốc độ chưa đo.', 'Trước shuffle'],
  ['Small-data single-task', '4.3', 4, 'new', ['perf'], 'phys', 'run', 'Truy vấn nhỏ vẫn có Exchange và 4 reduce task cho vài chục dòng.', 'Truy vấn đơn giản trên một scan nhỏ một partition chạy trong 1 stage, 1 task, không Exchange. Điều kiện hẹp, mặc định tắt, chưa đo thời gian.', 'Chạy 4.3.0: plan SuperMart không đổi'],
  ['CRC32C shuffle checksum', '4.0', 4, 'up', ['rel'], 'shuf', 'rn', 'Checksum block shuffle (3.2) dùng ADLER32.', 'Thêm lựa chọn thuật toán CRC32C để phát hiện block shuffle hỏng. Nhanh hơn hay không chưa đo.', 'SPARK-49459; theo release notes'],
  ['Checksum-based full stage retry, query-level retry', '4.1, 4.2', 4, 'up', ['rel'], 'ft', 'rn', 'Nghi đầu ra không tất định thì đoán theo loại toán tử; checksum 3.2 không giúp vì block không hỏng, chỉ khác bản cũ.', 'So checksum đầu ra giữa lần chạy đầu và lần chạy lại để biết có khác thật không; khác thì chạy lại cả stage (4.1), mở rộng đến cả query (4.2).', 'SPARK-51756, SPARK-55064, SPARK-54556; cơ chế suy ra từ tên tính năng'],
  ['UI mới (so sánh plan AQE)', '4.2', 4, 'up', ['ops'], 'aqe', 'rn', 'Spark UI cũ, khó so plan trước và sau AQE.', 'Web UI mới trực quan hóa plan SQL và so sánh plan đầu với plan cuối của AQE.', 'Quan sát AQE'],
  ['transformWithState', '4.0', 4, 'up', ['dx'], 'stream', 'run', 'flatMapGroupsWithState: một ô state, một timeout.', 'State API v2: nhiều biến state có kiểu, timer, TTL.', 'Kết quả đã chạy 4.0.0; timer, TTL theo release notes'],
  ['State Data Source', '4.0', 4, 'new', ['ops'], 'stream', 'run', 'Không có; format("statestore") báo DATA_SOURCE_NOT_FOUND.', 'Đọc state trong checkpoint như một bảng để kiểm tra và gỡ lỗi.', '3.5.5 báo không tìm thấy, 4.0.0 đọc được'],
  ['Real-time Mode', '4.1, 4.3', 4, 'new', ['perf'], 'stream', 'rn', 'Micro-batch: mỗi trigger là một chu trình hỏi offset, lập plan, dựng DAG, giao task; độ trễ đo 0,84 đến 2,67 giây ở trigger 2 giây.', 'Không phải micro-batch 100 ms: vẫn là Structured Streaming nhưng đổi cách thực thi. Batch dài (cỡ phút), dựng plan và DAG một lần, task chạy liên tục đọc từng dòng, các stage chạy đồng thời, shuffle đẩy qua luôn. Độ trễ cỡ 100 ms (4.1 stateless, 4.3 stateful).', 'Micro-batch đã đo; Real-time Mode chưa chạy, cơ chế là kiến thức nền'],
  ['Đặt tên nguồn/đích streaming', '4.2', 4, 'new', ['ops'], 'stream', 'rn', 'Nguồn nhận định danh theo thứ tự khai báo: thêm hoặc đổi thứ tự source có thể làm checkpoint cũ không khớp.', 'Gán tên cho source/sink (DataStreamReader.name()) để đổi cấu trúc truy vấn mà không phá checkpoint.', 'SPARK-54909; theo release notes'],
  ['Độ bền state store (join state V4, snapshot repair, row checksum)', '4.2', 4, 'up', ['rel'], 'stream', 'rn', 'State store hỏng snapshot thì phải xử lý tay; không có checksum từng dòng.', 'Stream-stream join state V4, tự sửa snapshot, checksum từng dòng state để phát hiện hỏng.', 'SPARK-55628, SPARK-54121, SPARK-54106; theo release notes'],
  ['Arrow Python UDF mặc định', '4.2', 4, 'up', ['perf'], 'scan', 'run', 'Arrow UDF phải bật tay.', 'Mặc định chuyển dữ liệu UDF Python bằng Arrow; đã thấy cấu hình và toán tử ArrowEvalPython trong plan. Tốc độ chưa đo.', 'Chạy 3.5.5, 4.0.0, 4.2.1: conf mặc định và toán tử trong plan'],
  ['Geospatial', '4.2', 4, 'new', ['dx'], 'parse', 'run', 'Không có kiểu dữ liệu không gian.', 'Kiểu GEOMETRY, GEOGRAPHY và hàm ST_* cho dữ liệu không gian.', 'Chạy 3.5.5 (không có), 4.1.4 (tắt), 4.2.1'],
  ['Change Data Capture, SCD2', '4.2, 4.3', 4, 'new', ['dx', 'ops'], 'scan', 'rn', 'Không có.', 'Đọc luồng thay đổi của bảng (CDC) và Auto CDC SCD Type 1, 2 trong Declarative Pipelines.', 'Nguồn dữ liệu, SDP'],
  ['Scala 2.13, JDK 17, bỏ Mesos', '4.0', 4, 'up', ['plat'], 'plat', 'run', 'Scala 2.12, Java 8 hoặc 11.', 'Chuyển nền tảng chạy sang bản còn được hỗ trợ. Không phải tăng tốc (chưa đo); jar Scala 2.12 phải biên dịch lại.', 'Phiên bản đã đo; Mesos theo release notes']
];

/* 6 thay đổi của luồng batch: thứ tự đi của một truy vấn */
const FLOW = [
  {n: 1, where: 'Client đến driver', title: 'Spark Connect', ver: '4.0, 4.1, 4.3', kind: 'up', asp: ['arch', 'dx'], ev: 'run',
    old: 'Classic: client chạy chung JVM với driver. Connect đã có từ 3.4 qua gRPC.',
    now: 'Client không cần JVM (pyspark-client, khoảng 1,5 MB). Thêm JDBC driver để Tableau (công cụ vẽ biểu đồ và báo cáo) kết nối (4.1) và REST (4.3, theo release notes), thêm client nhiều ngôn ngữ.',
    gain: 'Cải thiện kiến trúc triển khai: client tách khỏi driver, khác JVM và khác máy, và có nhiều đường vào cho cùng một truy vấn (gRPC, JDBC, REST). Hỗ trợ lập trình tốt hơn vì client nhẹ và nhiều ngôn ngữ. Truy vấn và kết quả không đổi; đã chạy trên 4.1.4, plan SuperMart gửi đi 721 B.',
    why: null},
  {n: 2, where: 'Catalyst (Analyze)', title: 'ANSI bật mặc định', ver: '4.0', kind: 'up', asp: ['rel'], ev: 'run',
    old: 'ANSI tắt: CAST(\'N/A\' AS DOUBLE) ra NULL, dữ liệu bẩn lẫn vào kết quả.',
    now: 'ANSI bật: cùng câu đó ném lỗi CAST_INVALID_INPUT.',
    gain: 'Cải thiện độ đúng dữ liệu: lỗi hiện ngay thay vì lặng lẽ thành NULL. Không phải cải thiện tốc độ. Cái giá: job cũ dựa vào NULL sẽ lỗi sau khi nâng cấp, cần kiểm kê; try_cast (3.2) giữ hành vi NULL khi cố ý.',
    why: null},
  {n: 3, where: 'Physical plan, DAG', title: 'Small-data single-task', ver: '4.3, opt-in', kind: 'new', asp: ['perf'], ev: 'run',
    old: 'Truy vấn nhỏ vẫn có Exchange: một stage đọc rồi 4 reduce task cho vài chục dòng. AQE chỉ gộp phía đọc, Exchange vẫn còn.',
    now: 'Cờ spark.sql.optimizer.singleTaskExecution.enabled (mặc định tắt): scan nhỏ một partition rồi group by hoặc sort chạy trong 1 stage, 1 task, không Exchange.',
    gain: 'Giải quyết chi phí lên lịch thừa (thêm stage, thêm 4 task) cho truy vấn nhỏ lặp lại, như dashboard. Điều kiện hẹp: join, window và truy vấn top-2 của SuperMart (3 Exchange) không đổi plan. Chưa đo thời gian chạy.',
    why2: ['Khác gì AQE', 'AQE chạy SAU shuffle write: Stage 1 vẫn ghi đủ file shuffle chia 4 đoạn, driver đọc kích thước thật rồi mới gộp 4 reduce task thành 1. Exchange, file .data/.index và MapStatus vẫn tồn tại; AQE chỉ bớt task phía đọc (đã đo: 12 task xuống 6). Single-task quyết định TỪ LÚC LẬP PLAN: bỏ hẳn Exchange nên không có shuffle write, shuffle read, file shuffle hay stage thứ hai, và không còn gì để AQE gộp.'],
    why: ['Hình dung', 'Tắt cờ: Stage 1 (1 task) scan + cộng tạm, qua Exchange, rồi Stage 2 (4 task) cộng cuối.\nBật cờ: Stage 1 (1 task) scan + cộng luôn, xong; không Exchange, không stage thứ hai.\nĐã đo trên 4.3.0 với file 12 dòng: scan + GROUP BY và scan + ORDER BY từ 1 Exchange xuống 0; scan + join broadcast và scan + window không đổi.']},

  {n: 4, where: 'Đĩa local (shuffle write)', title: 'CRC32C shuffle checksum', ver: '4.0', kind: 'up', asp: ['rel'], ev: 'rn',
    old: 'Mỗi block shuffle có checksum từ 3.2, thuật toán ADLER32, để phát hiện block hỏng khi đọc.',
    now: 'Thêm lựa chọn thuật toán CRC32C (SPARK-49459). Chỗ ghi và chỗ kiểm tra không đổi.',
    gain: 'Nâng cấp độ tin cậy ở mức thuật toán kiểm tra block hỏng. Có nhanh hơn ADLER32 hay không: chưa đo. Kiến thức nền, chưa kiểm chứng trong repo: CRC32C thường phát hiện lỗi tốt hơn Adler32 và được CPU hiện đại hỗ trợ bằng lệnh phần cứng.',
    why: ['Phân biệt', 'CRC32C chỉ trả lời câu "block này có bị hỏng không". Nó không liên quan tới Scala hay JDK (mục 5), và không phải thứ giúp chạy lại cho đúng dữ liệu sau khi executor chết (mục 6).']},
  {n: 5, where: 'Task slots (driver và executor)', title: 'Scala 2.13, JDK 17', ver: '4.0', kind: 'up', asp: ['plat'], ev: 'run',
    old: 'Scala 2.12, Java 8 hoặc 11 (image đo: Scala 2.12, Java 11).',
    now: 'Scala 2.13, Java 17 (4.0); image từ 4.1 trở đi dùng Java 21. Bỏ Mesos; Python tối thiểu 3.9 trở lên (theo release notes).',
    gain: 'Nâng cấp nền tảng chạy sang bản còn được hỗ trợ, ảnh hưởng mọi tiến trình JVM của Spark. Không nên coi là tăng tốc: repo chưa đo hiệu năng. Cái giá: jar biên dịch cho Scala 2.12 phải biên dịch lại cho 2.13 (kiến thức nền, chưa kiểm chứng).',
    why: ['Phân biệt', 'Đây là mục riêng, không cùng nhóm với CRC32C. CRC32C nằm ở file shuffle; Scala và JDK là môi trường chạy của driver và executor.']},
  {n: 6, where: 'MapOutputTracker, chịu lỗi', title: 'Checksum so đầu ra, chạy lại cả stage', ver: '4.1, 4.2', kind: 'up', asp: ['rel'], ev: 'rn',
    old: 'Executor chết thì chạy lại map task sinh ra file mất. Nghi đầu ra không tất định (rand(), round-robin) thì đoán theo loại toán tử; checksum 3.2 không giúp vì block không hỏng, chỉ khác bản cũ.',
    now: '4.1 (SPARK-51756): so checksum đầu ra giữa lần chạy đầu và lần chạy lại để biết có khác thật không; khác thì chạy lại cả stage. 4.2 mở rộng tới mức cả query (SPARK-55064, SPARK-54556).',
    gain: 'Cải thiện độ đúng dữ liệu khi chạy lại sau sự cố: tránh hóa đơn bị tính hai lần hoặc bỏ sót mà không có báo lỗi. Cơ chế bên trong suy ra từ tên tính năng; chưa tái hiện vì cần ép executor chết giữa hai stage.',
    why: ['Tất định là gì', 'Task tất định chạy lại cho cùng đầu ra; không tất định (rand(), now(), round-robin) có thể ra khác. Nếu một số reduce task đã đọc bản cũ còn số khác đọc bản mới thì hóa đơn có thể bị tính hai lần hoặc bỏ sót, không có lỗi nào báo ra. Chi tiết: mục N7 của docs/03-core-flow.md.']}
];

/* streaming: thay đổi của luồng Structured Streaming (N9) */
const SFLOW = [
  {n: 1, where: 'Logic state (operator)', title: 'transformWithState', ver: '4.0', kind: 'up', asp: ['dx'], ev: 'run',
    old: 'flatMapGroupsWithState (Scala, Java) hoặc applyInPandasWithState (Python, 3.4): một đối tượng state cho mỗi khóa, một timeout.',
    now: 'State API v2: nhiều biến state có kiểu, timer, TTL; dùng được từ Python (transformWithStateInPandas). Qua Spark Connect từ 4.1 (theo release notes).',
    gain: 'Cải thiện hỗ trợ lập trình và mở rộng loại bài toán: viết được "cảnh báo cửa hàng im lặng 30 phút, tự quên cửa hàng đóng" mà không phải nhồi mọi thứ vào một ô state. Đã chạy 4.0.0 qua 3 micro-batch (doanh thu 44 và 43, sổ state 2 dòng); timer và TTL theo release notes.',
    why: ['Yêu cầu môi trường', 'transformWithStateInPandas cần pyarrow, pandas, grpcio và protobuf (state server). Image apache/spark:4.0.0-python3 không kèm; lab dùng image dựng thêm.']},
  {n: 2, where: 'Checkpoint, state store', title: 'State Data Source', ver: '4.0', kind: 'new', asp: ['ops'], ev: 'run',
    old: 'Không có cách chính thức đọc state. Trên 3.5.5, format("statestore") báo DATA_SOURCE_NOT_FOUND.',
    now: 'Đọc state trong checkpoint như một bảng (format("statestore")), kèm format("state-metadata") cho toán tử, số partition, batch nhỏ nhất.',
    gain: 'Giải quyết việc kiểm tra và gỡ lỗi state: trước đây muốn biết sổ cộng dồn đang giữ gì phải suy từ kết quả. Đã chạy: 3.5.5 báo không tìm thấy, 4.0.0 đọc được; với transformWithState thêm stateVarName thì thấy {44.0, 5} và {43.0, 5}.',
    why: null},
  {n: 3, where: 'State store', title: 'Độ bền state store', ver: '4.1 đến 4.2', kind: 'up', asp: ['rel'], ev: 'rn',
    old: 'RocksDB state store (3.2), changelog checkpoint (3.5). Snapshot state hỏng thì phải xử lý tay; không có checksum từng dòng.',
    now: 'Tự sửa snapshot hỏng (4.1), stream-stream join state V4 và checksum từng dòng state (4.2).',
    gain: 'Cải thiện độ tin cậy: state hỏng được phát hiện và sửa sớm, thay vì làm truy vấn dừng hoặc ra kết quả sai. Chỉ theo release notes, chưa tái hiện.',
    why: null},
  {n: 4, where: 'Nguồn (source), offset', title: 'Đặt tên nguồn', ver: '4.2', kind: 'new', asp: ['ops'], ev: 'rn',
    old: 'Nguồn nhận định danh theo thứ tự khai báo; đổi thứ tự hoặc thêm source có thể làm checkpoint cũ không khớp.',
    now: 'Gán tên cho source và sink (DataStreamReader.name()).',
    gain: 'Giải quyết việc sửa truy vấn đang chạy (thêm hoặc đổi thứ tự source) mà không phải bỏ checkpoint và chạy lại từ đầu. Chỉ theo release notes.',
    why: null},
  {n: 5, where: 'Trigger, độ trễ', title: 'Real-time Mode', ver: '4.1 (stateless), 4.3 (stateful)', kind: 'new', asp: ['perf'], ev: 'rn',
    old: 'Micro-batch: mỗi trigger là một chu trình đầy đủ (hỏi offset, chốt offsets/N, lập plan, dựng DAG, giao task, ghi file shuffle, checkpoint), task đọc đúng khoảng đã chốt rồi kết thúc. Độ trễ bị chặn dưới bởi trigger: 0,84 đến 2,67 giây (3.5.5) và 0,62 đến 2,47 giây (4.0.0) ở trigger 2 giây.',
    now: 'Không phải micro-batch 100 ms. Vẫn cùng API và cùng khái niệm (nguồn, offset, state, checkpoint, Catalyst), nhưng batch dài (cỡ phút): dựng plan và DAG một lần, giao task cho mọi stage cùng lúc; task giữ consumer Kafka chạy liên tục, dòng nào đến xử lý ngay; pipelined shuffle đẩy dòng sang stage sau; checkpoint theo nhịp batch dài. 4.1 stateless (Scala); 4.3 thêm stateful.',
    gain: 'Giải quyết bài toán cần phản ứng cỡ 100 ms (cảnh báo gian lận, tồn kho) mà micro-batch không đạt vì chi phí chu trình và cỡ trigger. Cái giá (suy luận): task chiếm slot suốt batch dài; vị trí đọc lúc chạy chưa vào checkpoint nên chết giữa batch phải đọc lại từ điểm chốt gần nhất. Chỉ phần micro-batch đã đo; Real-time Mode chưa chạy, ~100 ms là số của nhà cung cấp.',
    why: ['Offset ở Kafka', 'Micro-batch: driver hỏi Kafka rồi chốt trước khoảng [100..109] vào offsets/N, task đọc đúng khoảng đó rồi dừng.\nReal-time Mode: không chốt offset cuối; task poll Kafka liên tục từ điểm bắt đầu lấy ở checkpoint, nhớ vị trí trong bộ nhớ, và khi hết batch dài mới ghi điểm đã tới vào checkpoint. Mô hình suy từ thiết kế chung của nguồn Kafka, chưa kiểm chứng.'],
    why2: ['Phụ thuộc nguồn', 'Real-time Mode có lợi khi task giữ consumer đọc liên tục từng dòng (Kafka). Nguồn file (thư mục có file mới, như lab của repo) không đọc kiểu đó: với nguồn file, luồng 4.x không khác micro-batch 3.x ở phần lõi (đã đo: cùng vòng trigger, offsets trước commits sau, cùng kết quả). Real-time Mode có hỗ trợ nguồn file hay không: chưa kiểm chứng.']}
];

const flt = {v: 'all', kind: 'all', asp: 'all', ev: 'all', step: null};
const opt = (sel, items) => items.forEach(([v, t]) => sel.append(h('option', {value: v}, t)));
opt($('#fv'), [['all', 'Mọi version'], ['3', 'Chỉ 3.x'], ['4', 'Chỉ 4.x']]);
opt($('#fk'), [['all', 'Mọi loại'], ['up', 'Nâng cấp cải thiện'], ['new', 'Thêm tính năng'], ['base', 'Có từ 3.x']]);
opt($('#fa'), [['all', 'Mọi khía cạnh']].concat(Object.entries(ASP)));
opt($('#fe'), [['all', 'Mọi kiểm chứng'], ['run', 'Đã chạy'], ['rn', 'Theo release notes']]);
$('#fv').onchange = e => { flt.v = e.target.value; draw(); };
$('#fk').onchange = e => { flt.kind = e.target.value; draw(); };
$('#fa').onchange = e => { flt.asp = e.target.value; draw(); };
$('#fe').onchange = e => { flt.ev = e.target.value; draw(); };
$('#clr').onclick = () => { flt.step = null; draw(); };

const chipKind = k => h('span', {class: 'kd ' + k}, KIND[k]);
const chipEv = e => h('span', {class: 'bdg ' + (e === 'rn' ? 'rn' : 'ok')}, e === 'rn' ? 'Theo release notes' : 'Đã chạy');
const chipAsp = a => h('span', {class: 'asp'}, ASP[a]);

/* phần 1: sáu thay đổi của luồng batch */
function drawFlow(sel = '#flow', list = FLOW) {
  const box = $(sel); box.innerHTML = '';
  list.forEach(c => box.append(h('article', {class: 'fc ' + c.kind},
    h('div', {class: 'fh'}, h('span', {class: 'no'}, String(c.n)), h('div', {}, h('small', {}, c.where), h('h3', {}, c.title))),
    h('div', {class: 'meta'}, chipKind(c.kind), h('span', {class: 'bdg v4'}, c.ver), chipEv(c.ev)),
    h('div', {class: 'cmp2'}, h('div', {}, h('b', {}, '3.x'), h('p', {}, c.old)), h('div', {}, h('b', {}, '4.x'), h('p', {}, c.now))),
    h('div', {class: 'gain'}, h('div', {class: 'gl'}, c.kind === 'up' ? 'Cải thiện gì' : 'Giải quyết gì', ...c.asp.map(chipAsp)), h('p', {}, c.gain)),
    c.why ? h('div', {class: 'why'}, h('b', {}, c.why[0]), h('p', {}, c.why[1])) : null,
    c.why2 ? h('div', {class: 'why'}, h('b', {}, c.why2[0]), h('p', {}, c.why2[1])) : null)));
}

/* phần 2: toàn bộ tính năng, lọc được */
const match = f => (flt.v === 'all' || String(f[2]) === flt.v) && (flt.kind === 'all' || f[3] === flt.kind) && (flt.asp === 'all' || f[4].includes(flt.asp)) && (flt.ev === 'all' || f[6] === flt.ev);
function draw() {
  const row = $('#steps'); row.innerHTML = '';
  STEPS.forEach(([id, t]) => {
    const n = F.filter(f => f[5] === id && match(f)).length;
    row.append(h('button', {class: 'sp' + (flt.step === id ? ' on' : '') + (n ? '' : ' zero'), onclick: () => { flt.step = flt.step === id ? null : id; draw(); }}, t, h('i', {}, String(n))));
  });
  const list = F.filter(f => match(f) && (!flt.step || f[5] === flt.step));
  const tb = $('#list'); tb.innerHTML = '<tr><th>Tính năng</th><th>Version</th><th>Loại</th><th>Cải thiện gì hoặc giải quyết gì</th><th>Kiểm chứng</th></tr>';
  list.forEach(f => tb.append(h('tr', {},
    h('td', {}, h('b', {}, f[0]), h('div', {class: 'sub'}, STEPS.find(s => s[0] === f[5])[1])),
    h('td', {}, h('span', {class: 'bdg v' + f[2]}, f[1])),
    h('td', {}, chipKind(f[3])),
    h('td', {}, h('div', {class: 'chips'}, ...f[4].map(chipAsp)), h('div', {class: 'g'}, f[8]), h('div', {class: 'o'}, h('b', {}, '3.x: '), f[7])),
    h('td', {}, chipEv(f[6]), h('div', {class: 'sub'}, f[9])))));
  $('#cnt').textContent = `${list.length} / ${F.length} mục` + (flt.step ? `, bước: ${STEPS.find(s => s[0] === flt.step)[1]}` : '');
}
drawFlow(); drawFlow('#sflow', SFLOW); draw();
