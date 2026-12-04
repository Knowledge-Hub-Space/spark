const SQ = `out = (spark.readStream.schema(schema).json("/tmp/sf_in")      # thư mục nguồn
       .filter("order_date >= '2026-10-01'")
       .join(stores, "store_id")
       .groupBy("region").sum("amount"))                   # sổ cộng dồn theo region
q = (out.writeStream.outputMode("update")
       .option("checkpointLocation", "/tmp/sf_ckpt")       # checkpoint
       .start())`;

const RQ = `# Spark 4.0: đọc state trong checkpoint như một bảng
spark.read.format("statestore").load("/tmp/sf_ckpt").show()
# Spark 3.5.5: [DATA_SOURCE_NOT_FOUND]`;
const KQ = `out = (spark.readStream.format("kafka")                    # nguồn Kafka
       .option("kafka.bootstrap.servers", "host:9092")       # địa chỉ Kafka
       .option("subscribe", "orders")                        # topic cần đọc
       .option("startingOffsets", "earliest")                # điểm bắt đầu khi CHƯA có checkpoint
       .load().selectExpr("CAST(value AS STRING)")           # parse, lọc, join như trước
       .groupBy("region").sum("amount"))                     # sổ cộng dồn theo region
q = (out.writeStream.outputMode("update")
       .option("checkpointLocation", "/tmp/sf_ckpt")         # nơi ghi và đọc lại checkpoint
       .start())                                             # client gửi truy vấn sang driver; micro-batch: trigger 2 giây
# Real-time Mode (4.x): đổi trigger sang chế độ real-time, phần còn lại giữ nguyên`;
/* Chi tiết: một micro-batch, checkpoint, state store, chết và chạy lại, State Data Source. */
const SPEC = {
  title: 'Chi tiết: streaming, offset, state và checkpoint',
  lead: 'Truy vấn streaming SuperMart (doanh thu theo region) chạy dài hạn. Thời gian các pha của micro-batch là <b>số đo thật</b> trên 3.5.5 (<code>03-core-flow</code> N9). Bỏ chọn "Spark 4.0" để xem sự khác biệt 3.5.5: không có <code>state/0/_metadata</code> và không đọc được state bằng State Data Source.',
  W: 1300, H: 650,
  kc: {ck: 'var(--accent)'},
  groups: [['NGUỒN', 15, 230, 190, 150], ['DRIVER', 225, 30, 340, 600], ['EXECUTOR', 585, 30, 340, 430], ['CHECKPOINT (ĐĨA BỀN)', 945, 30, 340, 600]],
  nodes: {
    client: {x: 25, y: 30, w: 170, h: 72, k: 'client', ab: 'C', t: 'Client', s: 'code của người dùng|', d: 'Nơi viết truy vấn streaming: readStream.format("kafka") cùng option (bootstrap.servers, subscribe, startingOffsets) và writeStream với checkpointLocation. start() gửi truy vấn sang driver. Chỉ hiện ở kịch bản Kafka.'},
    src: {x: 25, y: 270, w: 170, h: 72, k: 'store', ab: 'S', t: 'Thư mục nguồn', s: 'chưa có file|', d: 'File source: cửa hàng ghi file hóa đơn vào đây. Nguồn không báo ngược cho driver; ở 3.5.5 và 4.0.0 đều là driver tự hỏi theo trigger.'},
    loop: {x: 240, y: 80, w: 310, h: 72, k: 'drv', ab: 'L', t: 'Vòng trigger', s: 'MicroBatchExecution|chờ trigger', d: 'Mỗi trigger driver hỏi nguồn có offset mới không. Không có thì bỏ qua (đo ≈5 ms, không tốn batch id). Có thì chạy một micro-batch gồm 6 pha.'},
    plan: {x: 240, y: 230, w: 310, h: 72, k: 'drv', ab: 'P', t: 'Lập plan', s: 'có StateStoreRestore/Save|(đã thấy trong plan)', d: 'Plan streaming có thêm StateStoreRestore và StateStoreSave quanh phép cộng cuối.'},
    dag: {x: 240, y: 380, w: 310, h: 72, k: 'drv', ab: 'D', t: 'DAG, TaskScheduler', s: 'như batch|', d: 'Cắt stage, giao task giống hệt batch.'},
    sds: {x: 240, y: 520, w: 310, h: 72, k: 'drv', ab: 'Q', t: 'State Data Source', s: 'spark.read|.format("statestore")', d: 'Từ 4.0: đọc thư mục state trong checkpoint như một bảng (key, value, partition_id). Đã chạy: 3.5.5 báo DATA_SOURCE_NOT_FOUND, 4.0.0 đọc được.'},
    tasks: {x: 600, y: 70, w: 310, h: 62, k: 'exe', ab: 'T', t: 'Task map và reduce', s: 'chưa chạy|', d: 'Task chạy giống batch: đọc file, cộng riêng, shuffle, rồi reduce.'},
    t2: {x: 600, y: 165, w: 310, h: 62, k: 'exe', ab: 'U', t: 'Stage 2 task', s: 'chưa chạy|', d: 'Chỉ có trong kịch bản Real-time Mode: task của Stage sau chạy cùng lúc với Stage 1 và nhận dòng qua pipelined shuffle, không chờ file shuffle.'},
    state: {x: 600, y: 250, w: 310, h: 72, k: 'exe', ab: 'S', t: 'Sổ state (RAM)', s: 'Bac 0, Nam 0|', d: 'Sổ cộng dồn giữ trong bộ nhớ executor, theo khóa (region). StateStoreRestore đọc sổ cũ, StateStoreSave ghi sổ mới.'},
    sink: {x: 600, y: 360, w: 310, h: 72, k: 'client', ab: 'K', t: 'Sink: màn hình', s: 'chưa có số|', d: 'Kết quả mỗi batch đi ra sink (ở đây là màn hình giám đốc).'},
    off: {x: 960, y: 80, w: 310, h: 72, k: 'ck', ab: 'O', t: 'offsets/N', s: 'trống|', d: 'Ghi TRƯỚC khi chạy batch: batch N sẽ đọc những file nào. Nếu chết giữa chừng, lần sau chạy lại đúng các file này.'},
    com: {x: 960, y: 230, w: 310, h: 72, k: 'ck', ab: 'C', t: 'commits/N', s: 'trống|', d: 'Ghi SAU khi batch xong. Có offsets/N mà thiếu commits/N nghĩa là batch N chưa xong.'},
    delta: {x: 960, y: 380, w: 310, h: 72, k: 'ck', ab: 'D', t: 'state/0/<phần>/N.delta', s: 'trống|', d: 'Mỗi batch, mỗi phần state ghi một file .delta ra đĩa bền. Sổ trong RAM mất thì dựng lại từ đây.'},
    meta: {x: 960, y: 520, w: 310, h: 72, k: 'ck', ab: 'M', t: 'state/0/_metadata', s: 'chỉ có từ 4.0|', d: 'Metadata của state, có từ 4.0 (đã thấy trên 4.0.0). State Data Source dùng để biết cấu trúc state.'}
  },
  edges: {
    cl: {a: 'client', b: 'loop', sa: 'r', sb: 'l'},
    lp: {a: 'loop', b: 'src', sa: 'l', sb: 't', c: [[150, 116], [110, 200]]},
    lo: {a: 'loop', b: 'off', sa: 't', sb: 't', ao: -40, c: [[345, 8], [1115, 8]]},
    lk: {a: 'loop', b: 'com', sa: 't', sb: 'r', ao: 40, c: [[425, 0], [1296, 230]]},
    lpl: {a: 'loop', b: 'plan', sa: 'b', sb: 't', line: 1},
    pd: {a: 'plan', b: 'dag', sa: 'b', sb: 't', line: 1},
    dt: {a: 'dag', b: 'tasks', sa: 'r', sb: 'l', c: [[570, 416], [570, 100]]},
    st: {a: 'src', b: 'tasks', sa: 'r', sb: 'l', ao: 14, bo: 14, c: [[300, 330], [500, 100]]},
    dt2: {a: 'dag', b: 't2', sa: 'r', sb: 'l', c: [[590, 416], [590, 196]]},
    pp: {a: 'tasks', b: 't2', sa: 'b', sb: 't', line: 1},
    t2s: {a: 't2', b: 'state', sa: 'b', sb: 't', line: 1},
    ts: {a: 'tasks', b: 'state', sa: 'b', sb: 't', line: 1},
    ss: {a: 'state', b: 'sink', sa: 'b', sb: 't', line: 1},
    sd: {a: 'state', b: 'delta', sa: 'r', sb: 'l', ao: 14, bo: -14},
    r1: {a: 'sds', b: 'delta', sa: 'r', sb: 'l', ao: -14, bo: 14, c: [[760, 556], [900, 416]]},
    r2: {a: 'sds', b: 'meta', sa: 'r', sb: 'l', line: 1}
  },
  options: [{id: 'v4', label: 'Spark 4.x'}],
  scenarios: [{
    id: 'batch', label: 'Streaming với file',
    tables: ['ordersS', 'stores'],
    query: SQ,
    purpose: 'Cho thấy từng pha của một micro-batch và thành phần nào chạm vào: driver hỏi nguồn, ghi offsets trước, lập plan có StateStore, chạy task đọc và cập nhật sổ, ghi delta, rồi ghi commits sau.',
    data: ['Nguồn: batch0.json (partition P0), batch1.json (P1)', 'Thời gian pha (3.5.5): latestOffset 60, walCommit 26, queryPlanning 130, getBatch 37, addBatch 1853, commitOffsets 27 ms', 'Trigger rỗng ≈ 5 ms, không tốn batch id', 'Sổ cộng dồn: Bac 15, Nam 7 rồi 30, 30 (tới 44, 43)', 'Checkpoint: offsets, commits, state .delta; 4.0 thêm _metadata'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, 1.0, 'lp', 'latestOffset: có gì mới?', 'meta', {title: '0. Trigger rỗng', text: 'Mỗi trigger driver tự hỏi nguồn. Chưa có file nên bỏ qua: khoảng 5 ms, không tạo batch, không tốn batch id.', act: ['loop', 'src'], set: {loop: {s: 'MicroBatchExecution|trigger rỗng'}}});
      t = f(t, .9, 'lp', 'không có gì', 'meta', {rev: 1}) + .3;
      t = f(t, .1, null, '', 'meta', {title: '1. Cửa hàng ghi batch0.json', text: 'File mới xuất hiện. Nguồn không báo cho driver; driver chỉ biết ở trigger kế tiếp.', act: ['src'], set: {src: {s: 'batch0.json mới|'}}}) + 1.0;
      f(t, 1.0, 'lp', 'latestOffset (60 ms)', 'meta', {title: '2. latestOffset: 60 ms', text: 'Pha 1: driver hỏi nguồn offset mới nhất và thấy batch0.json.', set: {loop: {s: 'batch 0 bắt đầu|'}}});
      t = f(t + 1.0, .9, 'lp', 'batch0.json', 'meta', {rev: 1}) + .2;
      t = f(t, 1.2, 'lo', 'offsets/0 (walCommit 26 ms)', 'meta', {title: '3. walCommit: 26 ms', text: 'Pha 2: ghi offsets/0 vào checkpoint TRƯỚC khi chạy. Đây là điểm để chạy lại nếu chết giữa chừng.', set: {off: {s: 'offsets/0 → batch0.json|'}}}) + .2;
      t = f(t, 1.0, 'lpl', 'queryPlanning (130 ms)', 'ctl', {title: '4. queryPlanning: 130 ms', text: 'Pha 3: lập plan có StateStoreRestore và StateStoreSave.'}) + .1;
      t = f(t, .9, 'pd', 'plan', 'ctl') + .1;
      t = f(t, .1, null, '', 'ctl', {title: '5. getBatch: 37 ms', text: 'Pha 4: tạo DataFrame đọc đúng các file đã ghi trong offsets/0.', act: ['dag']}) + .6;
      f(t, 1.3, 'dt', 'task (addBatch 1853 ms)', 'ctl', {title: '6. addBatch: 1853 ms', text: 'Pha 5, pha dài nhất: chạy các stage thật như batch. Trong pha này sổ state được đọc, cộng thêm và ghi lại.', set: {tasks: {s: 'đọc, cộng, shuffle|'}}});
      t = f(t, 1.3, 'st', 'batch0.json', 'data') + .1;
      t = f(t, 1.0, 'ts', 'StateStoreRestore: sổ cũ', 'meta', {text: 'StateStoreRestore đọc sổ cũ (lúc đầu rỗng) rồi cộng với kết quả batch này.', rev: 1}) + .1;
      t = f(t, 1.0, 'ts', 'StateStoreSave: Bac 15, Nam 7', 'data', {set: {state: {s: 'Bac 15, Nam 7|(tăng dần)'}}}) + .2;
      f(t, 1.2, 'sd', '1.delta', 'meta', {text: 'Mỗi phần state ghi một file .delta (version 1 cho batch 0).', set: {delta: {s: 'state/0/0/1.delta, state/0/1/1.delta|'}}});
      if (o.v4) f(t + .4, 1.0, 'sd', '_metadata (4.0)', 'meta', {set: {meta: {s: 'đã tạo|', c: 'ok'}}});
      t += 1.6;
      t = f(t, 1.2, 'ss', 'Bac 15, Nam 7', 'res', {set: {sink: {s: 'Bac 15, Nam 7|', c: 'ok'}}}) + .3;
      t = f(t, 1.2, 'lk', 'commits/0 (commitOffsets 27 ms)', 'meta', {title: '7. commitOffsets: 27 ms', text: 'Pha 6: ghi commits/0. Từ giờ batch 0 xong hẳn.', set: {com: {s: 'commits/0|'}}}) + .8;
      f(t, 1.2, 'lp', 'batch1.json → batch 1', 'meta', {title: '8. Batch kế tiếp lặp lại', text: 'Chu trình lặp: hỏi nguồn, ghi offsets/1, chạy, đọc sổ cũ rồi cộng (15 thành 30, 7 thành 30), ghi 2.delta, ghi commits/1. Kết quả: Bac 30, Nam 30, rồi 44 và 43.', set: {state: {s: 'Bac 30, Nam 30|'}, sink: {s: 'Bac 30, Nam 30|', c: 'ok'}, off: {s: 'offsets/0, offsets/1|'}, com: {s: 'commits/0, commits/1|'}, delta: {s: '1.delta, 2.delta|'}}});
      return {E, hide: ['t2', 'client'], lab: {}, dim: ['sds'].concat(o.v4 ? [] : ['meta']), init: {}, ...v4x(o, [{n: 'plan', text: 'REQUIRED_BY_STATEFUL_OPERATOR', step: '4.'}, {n: 'tasks', text: 'transformWithState (4.0)', step: '6.', rn: 1}, {n: 'meta', text: 'state/0/_metadata (4.0)', step: '7.'}])};
    }
  }, {
    id: 'kmb', label: 'Micro-batch với Kafka (chốt offset trước)',
    tables: ['ordersS', 'stores'],
    query: KQ,
    purpose: 'Cho thấy micro-batch đọc Kafka thế nào: driver hỏi Kafka offset mới nhất rồi CHỐT TRƯỚC khoảng cần đọc vào offsets/N; task đọc đúng khoảng đó rồi kết thúc. Hóa đơn tới lúc trigger chưa tới phải chờ, đây là lý do độ trễ bị chặn dưới bởi trigger.',
    data: ['Nguồn: Kafka topic orders, partition 0 và 1 (minh họa)', 'Khoảng chốt: offset 100 đến 109, rồi 110 trở đi cho lô sau', 'Trình tự pha là số đo thật ở kịch bản nguồn file; thời gian trên sơ đồ là minh họa', 'Độ trễ đo thật ở trigger 2 giây: 0,62 đến 2,47 giây (4.0.0), 0,84 đến 2,67 giây (3.5.5)'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, 1.4, 'cl', 'start(): truy vấn Kafka + checkpointLocation', 'ctl', {title: '0. Lần đầu: client gửi truy vấn bằng start()', text: 'Client gọi writeStream.start(): gửi sang driver truy vấn có readStream.format("kafka") cùng các option (kafka.bootstrap.servers, subscribe, startingOffsets) và checkpointLocation. Các option này nằm trong plan nên Catalyst biết nguồn là Kafka. Chạy lần đầu chưa có checkpoint nên điểm bắt đầu lấy từ startingOffsets (mặc định latest, theo hiểu biết về nguồn Kafka, chưa kiểm chứng); các batch sau lấy từ checkpoint; khởi động lại sau sự cố cũng đọc checkpoint.', act: ['client', 'loop'], set: {client: {s: 'readStream kafka|start()'}, loop: {s: 'nhận truy vấn|'}, off: {s: 'chưa có checkpoint|(lần đầu)'}}}) + .3;
      t = f(t, 1.2, 'lp', 'latestOffset: Kafka tới đâu?', 'meta', {title: '1. Driver hỏi Kafka offset mới nhất', text: 'Mỗi trigger driver chủ động hỏi Kafka. Kafka trả lời "partition 0 tới 109". Từ đây khoảng cần đọc đã xác định.', act: ['loop', 'src'], set: {loop: {s: 'batch N bắt đầu|'}}});
      t = f(t, 1.0, 'lp', 'tới offset 109', 'meta', {rev: 1}) + .2;
      t = f(t, 1.3, 'lo', 'offsets/N = [100..109] (chốt trước)', 'meta', {title: '2. Chốt khoảng đọc vào checkpoint', text: 'Driver ghi offsets/N = [100..109] TRƯỚC khi chạy. Offset cuối đã cố định: task không cần tự biết có dữ liệu mới, và chạy lại sau sự cố sẽ đọc đúng khoảng này.', set: {off: {s: 'offsets/N: 100..109|'}}}) + .2;
      t = f(t, 1.0, 'lpl', 'lập plan', 'ctl', {title: '3. Lập plan, dựng DAG, giao task (mỗi lô)', text: 'Mỗi lô lặp lại: lập plan, dựng DAG, tạo job, giao task. Đây là chi phí cố định của mỗi lô, cỡ trăm mili giây trở lên.', act: ['plan', 'dag']}) + .1;
      t = f(t, .9, 'pd', 'DAG', 'ctl') + .1;
      t = f(t, 1.2, 'dt', 'giao task', 'ctl', {set: {tasks: {s: 'đọc 100..109|'}}}) + .2;
      t = f(t, 1.4, 'st', 'đọc đúng 100..109', 'data', {title: '4. Task đọc đúng khoảng đã chốt rồi kết thúc', text: 'Task đọc đúng offset 100 đến 109 của partition mình, xử lý, rồi KẾT THÚC. Stage sau chỉ bắt đầu sau khi Stage này ghi xong file shuffle.'}) + .1;
      t = f(t, 1.0, 'ts', 'cộng vào sổ', 'data', {set: {state: {s: 'Bac 17, Nam 5|', c: 'ok'}, tasks: {s: 'đã kết thúc|'}}}) + .1;
      f(t, 1.0, 'sd', 'N.delta', 'meta', {set: {delta: {s: 'N.delta|'}}});
      t = f(t + .3, 1.0, 'ss', 'Bac 17, Nam 5', 'res', {set: {sink: {s: 'Bac 17, Nam 5|', c: 'ok'}}}) + .2;
      t = f(t, 1.1, 'lk', 'commits/N', 'meta', {title: '5. Ghi commits, xong lô', text: 'commits/N ghi sau khi xong. Task đã kết thúc; không còn gì chạy cho tới trigger kế tiếp.', set: {com: {s: 'commits/N|'}, loop: {s: 'chờ trigger|'}}}) + .5;
      t = f(t, .1, null, '', 'ctl', {title: '6. Hóa đơn mới tới giữa hai trigger', text: 'Hóa đơn offset 110 vào Kafka NGAY SAU khi lô kết thúc. Không có task nào đang chạy để nhận; nó phải chờ trigger kế tiếp (tới 2 giây trong lab).', act: ['src', 'loop'], set: {src: {s: 'offset 110 mới tới|(phải chờ trigger)'}}}) + 1.8;
      f(t, 1.2, 'lp', 'trigger: Kafka tới 110', 'meta', {title: '7. Trigger kế tiếp: lặp lại từ đầu', text: 'Đến trigger mới, driver hỏi Kafka, chốt offsets/N+1 = [110..], lập plan, dựng DAG... Độ trễ của hóa đơn 110 = thời gian chờ trigger + thời gian chạy lô, ở lab 0,62 đến 2,67 giây.', set: {loop: {s: 'batch N+1 bắt đầu|'}}});
      return {E, hide: ['t2'], lab: {src: {t: 'Kafka: topic orders', s: 'partition 0, 1|offset 100..109'}}, dim: ['sds', 'meta'], init: {}, ...v4x(o, [])};
    }
  }, {
    id: 'rtm', label: 'Real-time Mode (4.x): task đọc liên tục',
    tables: ['ordersS', 'stores'],
    query: KQ,
    purpose: 'Chỉ áp dụng cho nguồn đọc liên tục như Kafka; với nguồn file thì không khác micro-batch. Cho thấy Real-time Mode KHÔNG phải micro-batch 100 ms: driver chỉ dựng plan và giao task MỘT LẦN cho cả batch dài; hai stage chạy đồng thời; task giữ consumer Kafka và xử lý từng dòng ngay khi đến, đẩy qua shuffle theo luồng; checkpoint theo nhịp batch dài. Cơ chế theo release notes và kiến thức nền, chưa chạy lab; thời gian trên sơ đồ là minh họa.',
    data: ['Nguồn: Kafka topic orders (minh họa); batch dài cỡ 5 phút (cấu hình được)', 'Hóa đơn: Bắc +7, Nam +5, Bắc +10; sổ: Bắc 17, Nam 5', 'Độ trễ cỡ 100 ms là số của nhà cung cấp (Apache: cỡ 100 ms; Databricks: P99 dưới 150 ms)', 'Kịch bản này không chạy được trên image trong repo; chưa có số đo', 'Kèm các điểm 4.x quanh state: transformWithState, timer, State Data Source, độ bền state store, đặt tên nguồn'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, 1.4, 'cl', 'start(): truy vấn Kafka + checkpointLocation', 'ctl', {title: '0. Lần đầu: client gửi truy vấn bằng start()', text: 'Client gọi writeStream.start(): gửi sang driver truy vấn có readStream.format("kafka") cùng các option (kafka.bootstrap.servers, subscribe, startingOffsets) và checkpointLocation. Các option này nằm trong plan nên Catalyst biết nguồn là Kafka. Chạy lần đầu chưa có checkpoint nên điểm bắt đầu lấy từ startingOffsets (mặc định latest, theo hiểu biết về nguồn Kafka, chưa kiểm chứng); các batch sau lấy từ checkpoint; khởi động lại sau sự cố cũng đọc checkpoint. Với Real-time Mode chỉ đổi trigger; phần còn lại của truy vấn giữ nguyên.', act: ['client', 'loop'], set: {client: {s: 'readStream kafka|start()'}, loop: {s: 'nhận truy vấn|'}, off: {s: 'chưa có checkpoint|(lần đầu)'}}}) + .3;
      t = f(t, 1.2, 'lp', 'startingOffsets = earliest', 'meta', {title: '1. Chọn điểm bắt đầu của batch dài đầu tiên', text: 'Chưa có checkpoint nên driver lấy điểm bắt đầu từ startingOffsets (earliest = offset 100 của topic), không đọc checkpoint. Khác micro-batch, không có offset cuối được chốt trước. Nguồn Kafka được đặt tên (4.2, theo release notes) nên đổi hoặc thêm source không phá checkpoint.', act: ['loop', 'src'], set: {loop: {s: 'batch dài (cỡ 5 phút)|'}}});
      t = f(t, 1.0, 'lp', 'offset 100', 'meta', {rev: 1, set: {off: {s: 'bắt đầu từ 100|'}}}) + .2;
      const S1 = t;
      t = f(t, 1.0, 'lpl', 'lập plan (một lần)', 'ctl', {title: '2. Lập plan, dựng DAG, giao task: MỘT LẦN', text: 'Việc nặng (lập plan, dựng DAG, giao task) chỉ làm ở đầu batch dài, không làm mỗi 100 ms. Task của CẢ HAI STAGE được giao cùng lúc.', act: ['plan', 'dag', 'tasks', 't2']}) + .1;
      t = f(t, .9, 'pd', 'DAG', 'ctl') + .1;
      f(t, 1.3, 'dt', 'task Stage 1', 'ctl', {set: {tasks: {s: 'chạy liên tục|(consumer Kafka)'}}});
      t = f(t, 1.3, 'dt2', 'task Stage 2', 'ctl', {set: {t2: {s: 'chạy liên tục|(chờ dòng từ Stage 1)'}}}) + .3;
      const S3 = t;
      // dòng 1
      const rec = (t0, tag, lab, st) => {
        f(t0, .8, 'st', tag + ' ' + lab, 'data');
        f(t0 + .8, .6, 'pp', tag, 'data');
        f(t0 + 1.4, .6, 't2s', tag, 'data', {set: {state: {s: st}}});
        return f(t0 + 2.0, .6, 'ss', st.split('|')[0], 'res', {set: {sink: {s: st.split('|')[0], c: 'ok'}}});
      };
      f(t, .1, null, '', 'data', {title: '3. Hóa đơn #1 tới Kafka: đi ngay, không chờ trigger', text: 'Hóa đơn #1 (Bắc +7) vào Kafka. Task Stage 1 đang poll nên đọc ngay, lọc, join, đẩy thẳng sang task Stage 2 (pipelined shuffle), cộng vào sổ và ra màn hình. Minh họa: 1,10 s tới, 1,15 s Stage 1 đọc, 1,20 s ra màn hình (cỡ 100 ms), không có chu trình lập plan nào xen vào.', act: ['src', 'tasks', 't2'], set: {src: {s: 'hóa đơn #1|(tới lúc 1,10 s)'}}});
      rec(t, '#1', 'Bắc +7', 'Bac 7|');
      const t1 = t + .9;
      f(t1, .1, null, '', 'data', {title: '4. Hóa đơn #2 vào khi #1 chưa ra hết: hai stage chạy đồng thời', text: 'Hóa đơn #2 (Nam +5) vào ngay khi #1 còn đang ở Stage 2: hai stage cùng bận, không stage nào chờ stage kia xong. Đây là khác biệt so với micro-batch, nơi Stage 2 chỉ bắt đầu sau khi Stage 1 ghi xong file shuffle.', act: ['tasks', 't2'], set: {src: {s: 'hóa đơn #2|'}}});
      rec(t1, '#2', 'Nam +5', 'Bac 7, Nam 5|');
      const S3b = t1 + 2.9;
      f(t1 + 2.9, 1.3, 't2s', 'rev, lastSeen, timer 30 phút', 'v4', {title: '4b. Stage 2 giữ state bằng transformWithState (4.0)', text: 'Logic của người dùng chạy riêng cho từng khóa (cửa hàng hoặc khu vực) với NHIỀU biến state có tên và kiểu: rev (doanh thu), lastSeen (lần cuối có hóa đơn), cùng timer 30 phút và TTL. 3.x chỉ có một đối tượng state và một timeout cho mỗi khóa (flatMapGroupsWithState). Đây là chỗ code tự viết, không phải phép gộp có sẵn. Biến state có kiểu đã chạy trên 4.0.0; timer và TTL theo release notes.', act: ['t2', 'state'], set: {t2: {s: 'transformWithState|rev, lastSeen, timer'}}});
      t = t1 + 4.4;
      t = f(t, 1.6, null, '', 'ctl', {title: '5. Không có dữ liệu: task vẫn chạy, chờ poll', text: 'Không có hóa đơn nào. Task KHÔNG kết thúc mà chờ poll Kafka. Khi có dòng mới, nó xử lý ngay, không cần trigger hay dựng lại DAG.', act: ['tasks', 't2'], set: {tasks: {s: 'chờ poll Kafka|(vẫn đang chạy)'}, t2: {s: 'chờ dòng|(vẫn đang chạy)'}, src: {s: 'trống|'}}}) + .3;
      t = f(t, 1.2, 't2s', 'timer 30 phút đến hạn', 'v4', {title: '5b. Timer đến hạn dù không có dữ liệu', text: 'Không có hóa đơn nào nhưng timer 30 phút của khóa Nam đến hạn nên logic của khóa đó chạy: đọc lastSeen từ state và phát cảnh báo. Không dữ liệu mới nào kích hoạt nó, chính timer kích hoạt. Theo release notes, chưa chạy lab.', act: ['t2', 'state']}) + .1;
      t = f(t, 1.0, 'ss', 'cảnh báo: Nam im lặng 30 phút', 'res', {set: {sink: {s: 'cảnh báo: Nam im lặng|30 phút', c: 'ok'}}}) + .4;
      const t3 = t;
      f(t3, .1, null, '', 'data', {title: '6. Hóa đơn #3 tới sau một lúc: vẫn đi ngay', text: 'Hóa đơn #3 (Bắc +10) tới sau khoảng lặng. Vì task vẫn đang chạy, độ trễ vẫn cỡ trăm mili giây thay vì phải chờ trigger.', act: ['src', 'tasks'], set: {src: {s: 'hóa đơn #3|'}}});
      t = rec(t3, '#3', 'Bắc +10', 'Bac 17, Nam 5|') + .5;
      const S7 = t;
      t = f(t, .1, null, '', 'ctl', {title: '7. Trong lúc chạy, vị trí đọc nằm trong bộ nhớ task', text: 'Vị trí đọc hiện tại (mỗi partition đã tới offset nào) nằm trong consumer của task, CHƯA vào checkpoint. Nếu truy vấn chết bây giờ, lần khởi động lại đọc lại từ điểm chốt gần nhất ở checkpoint (suy luận từ thiết kế).', act: ['tasks', 'off'], set: {off: {s: 'vẫn: bắt đầu từ 100|(chưa cập nhật)'}}}) + 1.2;
      const S8 = t;
      f(t, 1.2, 'sd', 'state delta (nhịp batch dài)', 'meta', {title: '8. Hết batch dài: chốt offset và state', text: 'Cuối batch dài mới chốt: ghi state vào checkpoint, ghi offset đã tới (ví dụ partition 0 tới 112) và commits. Checkpoint thưa theo nhịp batch dài, không theo từng dòng. State ghi kèm checksum từng dòng (4.2) và snapshot hỏng được tự dựng lại từ changelog (4.1): độ bền state store, theo release notes.', set: {delta: {s: 'state delta + checksum|(theo nhịp batch dài)'}, meta: {s: 'đã tạo|'}}});
      t = f(t + .4, 1.3, 'lo', 'ghi offset đã tới: 112', 'meta', {set: {off: {s: 'đã tới 112|'}}}) + .2;
      t = f(t, 1.2, 'lk', 'commits', 'meta', {set: {com: {s: 'commits (batch dài)|'}}}) + .5;
      const S8b = t;
      t = f(t, 1.2, 'r2', 'schema state', 'meta', {title: '8b. Đọc state bằng State Data Source (4.0)', text: 'Từ 4.0, spark.read.format("statestore") đọc state trong checkpoint như một bảng, kể cả với truy vấn transformWithState (thêm stateVarName để chọn biến). Không cần dừng truy vấn. 3.5.5 báo DATA_SOURCE_NOT_FOUND. Đã chạy trên 4.0.0 với state của luồng file.', act: ['sds', 'meta']}) + .1;
      t = f(t, 1.4, 'r1', 'đọc state như bảng', 'data', {rev: 1, set: {sds: {s: 'Bac 17, Nam 5|biến rev, lastSeen', c: 'ok'}}}) + .6;
      f(t, 1.0, 'lo', 'bắt đầu từ 112', 'meta', {rev: 1, title: '9. Batch dài kế tiếp: lần này đọc checkpoint', text: 'Từ batch dài thứ hai, driver đọc checkpoint (offset 112 đã chốt) làm điểm bắt đầu, không dùng startingOffsets nữa; khởi động lại sau sự cố cũng như vậy. Rồi lặp lại: một lần lập plan, task chạy liên tục.', set: {loop: {s: 'batch dài kế tiếp|'}}});
      return {E, hide: [], lab: {src: {t: 'Kafka: topic orders', s: 'liên tục có hóa đơn|'}, tasks: {t: 'Stage 1 task', s: 'chưa chạy|'}, t2: {t: 'Stage 2 task', s: 'chưa chạy|'}}, dim: [], init: {}, badges: [{n: 'loop', text: 'batch dài: dựng plan một lần', at: S1, rn: 1}, {n: 'tasks', text: 'task chạy liên tục', at: S3, rn: 1}, {n: 't2', text: 'transformWithState (4.0)', at: S3b, rn: 1}, {n: 'src', text: 'đặt tên nguồn (4.2)', at: S1, rn: 1}, {n: 'delta', text: 'row checksum, snapshot repair (4.1 đến 4.2)', at: S8, rn: 1}, {n: 'meta', text: 'state/0/_metadata (4.0)', at: S8}, {n: 'sds', text: 'State Data Source (4.0)', at: S8b}, {n: 'off', text: 'chỉ điểm bắt đầu; chốt cuối batch', at: S7, rn: 1}], ribbon: 'SPARK 4.x'};
    }
  }, {
    id: 'crash', label: 'Chết giữa chừng, chạy lại',
    tables: ['ordersS', 'stores'],
    query: SQ,
    purpose: 'Cho thấy vì sao checkpoint ghi offsets trước và commits sau: driver chết ở giữa thì lần khởi động lại biết batch nào chưa xong và chạy lại đúng các file đó từ phiên bản sổ đã commit.',
    data: ['Batch 0 đã commit: sổ Bac 15, Nam 7', 'Batch 1 (batch1.json): offsets/1 đã ghi, commits/1 chưa', 'Chạy lại cho ra Bac 30, Nam 30 như lần trước', 'Kịch bản chết là minh họa theo cơ chế checkpoint'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, .1, null, '', 'ctl', {title: '1. Batch 0 đã commit', text: 'Trạng thái đầu: batch 0 xong (có offsets/0 và commits/0), sổ là Bac 15, Nam 7.', act: ['com'], set: {off: {s: 'offsets/0|'}, com: {s: 'commits/0|'}, delta: {s: '1.delta|'}, state: {s: 'Bac 15, Nam 7|'}, sink: {s: 'Bac 15, Nam 7|', c: 'ok'}, src: {s: 'batch0, batch1|'}}}) + 1.0;
      t = f(t, 1.2, 'lo', 'offsets/1 (batch1.json)', 'meta', {title: '2. Ghi offsets/1 rồi chạy', text: 'Batch 1 sẽ đọc batch1.json; offsets/1 ghi trước khi chạy.', set: {off: {s: 'offsets/0, offsets/1|'}}}) + .2;
      t = f(t, 1.3, 'dt', 'task', 'ctl') + .2;
      t = f(t, 1.0, 'ts', 'cộng vào sổ: Bac 30, Nam 30', 'data', {set: {state: {s: 'Bac 30, Nam 30|(chưa commit)'}}}) + .2;
      t = f(t, 1.2, 'sd', '2.delta', 'meta', {set: {delta: {s: '1.delta, 2.delta|(2 chưa commit)'}}}) + .1;
      t = f(t, 1.2, 'ss', 'Bac 30, Nam 30', 'res', {set: {sink: {s: 'Bac 30, Nam 30|', c: 'ok'}}}) + .3;
      t = f(t, .1, null, '', 'fail', {title: '3. Driver chết trước commits/1', text: 'Driver chết đúng lúc chưa ghi commits/1. Sổ trong RAM mất. Checkpoint còn offsets/1 nhưng thiếu commits/1. Màn hình đã nhận kết quả của batch 1.', act: ['loop', 'state'], set: {loop: {s: 'ĐÃ CHẾT|', c: 'dead'}, state: {s: 'MẤT (RAM)|', c: 'dead'}, com: {s: 'commits/0 (thiếu 1)|'}}}) + 1.3;
      t = f(t, 1.2, 'lo', 'đọc checkpoint: có offsets/1, thiếu commits/1', 'meta', {rev: 1, title: '4. Khởi động lại đọc checkpoint', text: 'Truy vấn khởi động lại, thấy offsets/1 mà không có commits/1: batch 1 chưa xong, phải chạy lại với ĐÚNG những file đã ghi (không hỏi nguồn lại).', set: {loop: {s: 'chạy lại batch 1|', c: ''}}}) + .2;
      t = f(t, 1.2, 'sd', 'nạp sổ phiên bản 1', 'meta', {rev: 1, title: '5. Nạp lại sổ từ đĩa', text: 'Sổ được dựng lại từ phiên bản đã commit (1.delta): Bac 15, Nam 7, không phải bản dở dang của batch 1.', set: {state: {s: 'Bac 15, Nam 7|(nạp từ v1)'}}}) + .2;
      t = f(t, 1.3, 'dt', 'chạy lại batch 1', 'ctl') + .2;
      t = f(t, 1.0, 'ts', 'Bac 30, Nam 30', 'data', {title: '6. Chạy lại ra đúng kết quả cũ', text: 'Cùng file đầu vào và cùng sổ đầu vào nên ra cùng kết quả, đè lên delta cũ: sink không bị cộng hai lần (với sink có tính idempotent).', set: {state: {s: 'Bac 30, Nam 30|'}}}) + .2;
      t = f(t, 1.2, 'sd', '2.delta (ghi lại)', 'meta') + .2;
      f(t, 1.2, 'lk', 'commits/1', 'meta', {title: '7. Lần này commit', set: {com: {s: 'commits/0, commits/1|', c: 'ok'}, delta: {s: '1.delta, 2.delta|'}}});
      return {E, hide: ['t2', 'client'], lab: {}, dim: ['sds'].concat(o.v4 ? [] : ['meta']), init: {}, ...v4x(o, [{n: 'plan', text: 'REQUIRED_BY_STATEFUL_OPERATOR', step: '2.'}, {n: 'meta', text: 'state/0/_metadata (4.0)', step: '1.'}])};
    }
  }, {
    id: 'read', label: 'Đọc state bằng State Data Source',
    tables: ['ordersS', 'stores', 'state'],
    query: RQ,
    purpose: 'Cho thấy tính năng mới của Spark 4.0: đọc thư mục state trong checkpoint như một bảng để debug, mà không cần chạy lại truy vấn. Trên 3.5.5 nguồn dữ liệu này chưa có.',
    data: ['Checkpoint sau 3 batch: state Bac 44, Nam 43 (2 phần state)', '3.5.5: [DATA_SOURCE_NOT_FOUND] (đã chạy)', '4.0.0: đọc được, cột key, value, partition_id (đã chạy)'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, .1, null, '', 'ctl', {title: '1. Có checkpoint với state đã commit', text: 'Truy vấn streaming đã chạy xong 3 batch: sổ là Bac 44, Nam 43. Muốn xem sổ mà không chạy lại truy vấn.', act: ['delta'], set: {off: {s: 'offsets/0..2|'}, com: {s: 'commits/0..2|'}, delta: {s: '1.delta .. 3.delta|'}, state: {s: 'Bac 44, Nam 43|'}, meta: {s: o.v4 ? 'đã tạo|' : 'chỉ có từ 4.0|'}}}) + 1.0;
      if (!o.v4) {
        t = f(t, 1.4, 'r1', 'format("statestore")', 'ctl', {title: '2. Spark 3.5.5: không có nguồn statestore', text: 'Đã chạy: 3.5.5 báo [DATA_SOURCE_NOT_FOUND] vì chưa có nguồn dữ liệu này. State chỉ đọc được qua kết quả của truy vấn hoặc đọc file thủ công (kiến thức nền).', stop: .5, set: {sds: {s: 'DATA_SOURCE_NOT_FOUND|', c: 'dead'}}});
        return {E, hide: ['t2', 'client'], lab: {}, dim: ['loop', 'plan', 'dag', 'tasks', 'src', 'sink', 'off', 'com', 'state', 'meta'], init: {}};
      }
      t = f(t, 1.4, 'r2', 'schema state', 'meta', {title: '2. Đọc metadata', text: 'Trên 4.0, spark.read.format("statestore") đọc state/0/_metadata để biết cấu trúc state.'}) + .1;
      t = f(t, 1.5, 'r1', 'đọc .delta của batch 3', 'data', {title: '3. Đọc state như một bảng', text: 'Đọc các .delta và snapshot trong state/0/<phần>/ tới phiên bản yêu cầu (mặc định bản mới nhất đã commit).'}) + .2;
      f(t, 1.0, 'r1', 'key, value, partition_id', 'res', {rev: 1, title: '4. Ra bảng bình thường', text: 'Kết quả là DataFrame với cột key, value, partition_id: Bac 44 và Nam 43 (đã chạy trên 4.0.0). Dùng để debug state, kiểm tra TTL hay so sánh hai phiên bản.', set: {sds: {s: 'Bac 44, Nam 43|(partition_id 0, 1)', c: 'ok'}}});
      return {E, hide: ['t2', 'client'], lab: {}, dim: ['loop', 'plan', 'dag', 'tasks', 'src', 'sink', 'state', 'off', 'com'], init: {}, ...v4x(o, [{n: 'sds', text: 'State Data Source (4.0)', step: '3.'}, {n: 'meta', text: 'state/0/_metadata (4.0)', step: '2.'}])};
    }
  }]
};

/* Streaming với Kafka: Spark 4.x tắt = micro-batch (3.x), bật = Real-time Mode. */
(() => {
  const i = SPEC.scenarios.findIndex(x => x.id === 'kmb'), j = SPEC.scenarios.findIndex(x => x.id === 'rtm');
  const mb = SPEC.scenarios[i], rt = SPEC.scenarios[j];
  SPEC.scenarios.splice(j, 1);
  SPEC.scenarios[i] = {id: 'kafka', label: 'Streaming với Kafka', tables: mb.tables, query: mb.query,
    purpose: o => o.v4 ? rt.purpose : mb.purpose,
    data: o => o.v4 ? rt.data : mb.data,
    build: o => o.v4 ? rt.build(o) : mb.build(o)};
})();

SPEC.options[0].info = name => name === 'kafka' ? {
  intro: 'Với nguồn Kafka, Spark 4.x bật là Real-time Mode, tắt là micro-batch của 3.x. Cùng API, cùng nguồn, offset, state, checkpoint; khác cách thực thi. Mọi mục dưới đây theo release notes và kiến thức nền, chưa chạy lab.',
  offHead: 'Spark 3.x: micro-batch', onHead: 'Spark 4.x: Real-time Mode',
  rows: [
    ['Chế độ chạy', 'micro-batch: mỗi trigger là một chu trình đầy đủ', 'Real-time Mode: batch dài, task chạy liên tục', 'rn'],
    ['Hỏi offset, lập plan, dựng DAG, giao task', 'mỗi trigger (mỗi lô)', 'một lần ở đầu mỗi batch dài', 'rn'],
    ['Offset cuối', 'driver hỏi Kafka rồi chốt trước vào offsets/N', 'không chốt trước; task tự poll Kafka, checkpoint chỉ giữ điểm bắt đầu và điểm chốt cuối batch dài', 'rn'],
    ['Task', 'đọc đúng khoảng đã chốt rồi kết thúc', 'chạy liên tục suốt batch dài', 'rn'],
    ['Stage và shuffle', 'Stage sau chờ Stage trước ghi xong file shuffle', 'các stage chạy đồng thời, pipelined shuffle', 'rn'],
    ['Checkpoint', 'sau mỗi lô', 'theo nhịp batch dài', 'rn'],
    ['Độ trễ', 'bị chặn dưới bởi trigger: 0,84 đến 2,67 giây (3.5.5) ở trigger 2 giây (đo)', 'cỡ 100 ms (số của nhà cung cấp, chưa đo trong repo)', 'rn'],
    ['Nguồn file', 'không khác micro-batch ở phần lõi (đã đo)', 'Real-time Mode chỉ có ý nghĩa với nguồn đọc liên tục như Kafka; hỗ trợ nguồn file chưa kiểm chứng', 'rn']
  ],
  watch: [
    'Real-time Mode không phải micro-batch 100 ms: dựng plan và DAG một lần cho cả batch dài, task chạy liên tục.',
    'Với nguồn file, bật 4.x không đổi phần lõi; xem kịch bản nguồn file.',
    'Ô MapOutputTracker mờ ở Real-time Mode vì dòng đi thẳng qua pipelined shuffle (suy luận, chưa kiểm chứng).'
  ]
} : ({
  intro: 'Chọn Spark 4.x để xem các chỗ checkpoint và đọc state khác 3.5.5. Phần lõi của micro-batch không đổi.',
  offHead: 'Spark 3.5.5', onHead: 'Spark 4.0',
  rows: [
    ['state/0/_metadata', 'không có', 'có (siêu dữ liệu mô tả toán tử state)', 'run'],
    ['State Data Source', 'format("statestore") báo DATA_SOURCE_NOT_FOUND', 'đọc state như bảng: key, value, partition_id', 'run'],
    ['Nhãn lý do của Exchange', 'ENSURE_REQUIREMENTS', 'REQUIRED_BY_STATEFUL_OPERATOR', 'run'],
    ['Vòng trigger, offsets, commits', 'như mô tả', 'giống hệt', 'run'],
    ['Logic state tự viết', 'flatMapGroupsWithState', 'transformWithState (4.0): nhiều biến state có timer, TTL; huy hiệu nét đứt vàng', 'rn'],
    ['Độ trễ cỡ 100 ms', 'không (micro-batch: mỗi trigger là một chu trình đầy đủ)', 'Real-time Mode chỉ có ý nghĩa với nguồn Kafka: xem kịch bản "Streaming với Kafka", bật Spark 4.x', 'rn']
  ],
  watch: [
    'Trên sơ đồ, ô "state/0/_metadata" và các huy hiệu cam chỉ hiện khi bật 4.x; huy hiệu nét đứt vàng (Real-time Mode, transformWithState) là theo release notes; kịch bản "Đọc state" chuyển từ lỗi sang kết quả.',
    'Với nguồn FILE (kịch bản đo thật), 4.x không khác 3.x ở phần lõi; khác biệt chỉ ở rìa (nhãn Exchange, _metadata, State Data Source, transformWithState). Real-time Mode chỉ có ý nghĩa khi nguồn đọc liên tục như Kafka; nguồn file có hỗ trợ hay không chưa kiểm chứng.',
    'Real-time Mode không phải micro-batch 100 ms: chọn kịch bản "Streaming với Kafka" rồi bật hoặc tắt Spark 4.x để so micro-batch (3.x) với Real-time Mode (4.x).',
    'Bỏ chọn là xem 3.5.5; không có lựa chọn riêng cho 4.1 đến 4.3 vì chưa chạy các bản đó cho streaming.'
  ]
});
