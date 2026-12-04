const BQ = `q = (orders.filter("order_date >= '2026-10-01'")
     .join(stores, "store_id")
     .groupBy("region", "product_id")
     .agg(F.sum("amount").alias("revenue"))
     .withColumn("rk", F.row_number().over(
         Window.partitionBy("region").orderBy(F.desc("revenue"))))
     .filter("rk <= 2"))
q.show()   # action: lúc này mới chạy`;
const JQ = `O = [(1,"S1",10.0),(2,"S2",5.0),(3,"S3",7.0),(4,"S4",8.0)]
S = [("S1","Bac"),("S2","Bac"),("S3","Nam"),("S4","Nam")]
o = spark.createDataFrame(sc.parallelize(O, 2), "order_id INT, store_id STRING, amount DOUBLE")
s = spark.createDataFrame(sc.parallelize(S, 1), "store_id STRING, region STRING")
o.join(s, "store_id").collect()    # RDD: Spark không biết kích thước; AQE bật`;const SKQ = `# giả định: p3 của orders lệch rất nặng
orders.join(stores, "store_id").groupBy("store_id").count().show()`;
/* Chi tiết: AQE chạy ở driver giữa hai stage. Số của kịch bản "Gộp" là số đo thật. */
const SPEC = {
  title: 'Chi tiết: AQE quyết định giữa hai stage',
  lead: 'AQE (Adaptive Query Execution) là một vòng phản hồi trong driver: stage trước ghi file xong, driver có <b>kích thước thật</b> từng đoạn, rồi sửa plan của stage sau. AQE <b>không đổi file đã ghi</b>, chỉ đổi cách task phía sau đọc. Nội dung theo mục 1.10 của <code>03-core-flow</code>.',
  W: 1300, H: 640,
  options: [{id: 'v4', label: 'Spark 4.x', on: false}],
  groups: [['STAGE 1 (EXECUTOR)', 15, 60, 290, 440], ['DRIVER', 330, 30, 650, 580], ['STAGE 2 (EXECUTOR)', 1000, 60, 285, 440]],
  nodes: {
    t1: {x: 30, y: 110, w: 260, h: 72, k: 'exe', ab: 'T', t: 'Stage 1: 3 map task', s: 'ghi file shuffle|', d: 'Ba map task của Stage 1 ghi xong Exchange #1.'},
    files: {x: 30, y: 280, w: 260, h: 72, k: 'exe', ab: 'F', t: 'File shuffle', s: '3 file (7, 8, 9)|không bao giờ đổi', d: 'File đã ghi không đổi dù AQE quyết định gì: AQE chỉ đổi cách đọc chúng.'},
    mot: {x: 350, y: 80, w: 190, h: 72, k: 'drv', ab: 'M', t: 'MapOutputTracker', s: 'MapStatus: kích thước|từng đoạn của từng file', d: 'Giữ kích thước thật của mọi đoạn trong mọi file map.'},
    sq: {x: 580, y: 80, w: 220, h: 72, k: 'drv', ab: 'Q', t: 'ShuffleQueryStage', s: 'thống kê của Exchange|chưa có', d: 'Bọc Exchange đã chạy xong và công bố thống kê (kích thước từng reduce partition) cho các luật AQE.'},
    co: {x: 350, y: 250, w: 190, h: 72, k: 'drv', ab: 'G', t: 'Gộp partition', s: 'CoalesceShuffle|Partitions', d: 'Gộp các reduce partition liền kề nhỏ lại tới mục tiêu kích thước. Mặc định bật.'},
    jn: {x: 565, y: 250, w: 190, h: 72, k: 'drv', ab: 'J', t: 'Đổi join', s: 'SortMerge → Broadcast|khi một phía nhỏ', d: 'Khi thống kê thật cho thấy một phía nhỏ hơn ngưỡng broadcast, đổi SortMergeJoin thành BroadcastHashJoin.'},
    sk: {x: 780, y: 250, w: 190, h: 72, k: 'drv', ab: 'K', t: 'Tách partition lệch', s: 'OptimizeSkewedJoin|', d: 'Partition lớn bất thường (mặc định: hơn 5 lần median và hơn 256 MB) được tách thành nhiều task con.'},
    rp: {x: 565, y: 420, w: 190, h: 72, k: 'drv', ab: 'P', t: 'Tối ưu lại plan', s: 'plan stage sau|chưa đổi', d: 'Sau các luật, lập lại plan vật lý cho phần còn lại của truy vấn.'},
    dag: {x: 780, y: 420, w: 190, h: 72, k: 'drv', ab: 'D', t: 'DAGScheduler', s: 'gửi stage sau|', d: 'Nhận plan mới và gửi stage kế tiếp.'},
    rd: {x: 1015, y: 150, w: 255, h: 72, k: 'exe', ab: 'R', t: 'AQEShuffleRead', s: 'đọc khoảng liền kề|của mỗi file', d: 'Thay cho shuffle read cũ: mỗi task đọc một khoảng liền kề trong .data của mỗi file (vì các partition được gộp nằm cạnh nhau).'},
    t2: {x: 1015, y: 330, w: 255, h: 72, k: 'exe', ab: 'T', t: 'Stage 2', s: '4 task (chưa có AQE)|', d: 'Số task của stage sau do AQE quyết định.'}
  },
  edges: {
    wt: {a: 't1', b: 'files', sa: 'b', sb: 't', line: 1},
    ms: {a: 't1', b: 'mot', sa: 'r', sb: 'l', ao: -10},
    mq: {a: 'mot', b: 'sq', sa: 'r', sb: 'l', line: 1},
    qc: {a: 'sq', b: 'co', sa: 'b', sb: 't', bo: 20},
    qj: {a: 'sq', b: 'jn', sa: 'b', sb: 't'},
    qs: {a: 'sq', b: 'sk', sa: 'b', sb: 't', bo: -20},
    cr: {a: 'co', b: 'rp', sa: 'b', sb: 'l'},
    jr: {a: 'jn', b: 'rp', sa: 'b', sb: 't', line: 1},
    sr: {a: 'sk', b: 'rp', sa: 'b', sb: 'r'},
    rd2: {a: 'rp', b: 'dag', sa: 'r', sb: 'l', line: 1},
    dt: {a: 'dag', b: 't2', sa: 'r', sb: 'l', ao: 14, bo: 14},
    fr: {a: 'files', b: 'rd', sa: 'b', sb: 'l', c: [[160, 610], [900, 186]]},
    rt: {a: 'rd', b: 't2', sa: 'b', sb: 't', line: 1}
  },
  scenarios: [{
    id: 'coalesce', label: 'Gộp partition nhỏ (đo thật)',
    tables: ['orders', 'stores'],
    query: BQ,
    purpose: 'Cho thấy vòng phản hồi của AQE: kích thước thật sau Stage 1 quay về driver, luật gộp partition sửa plan, và Stage 2 chạy ít task hơn mà không đụng tới file đã ghi.',
    data: ['Exchange #1: 3 file (7, 8, 9), tổng 648 B', 'Kích thước theo reduce partition: p0=172, p1=172, p2=0, p3=304 B', 'AQE mặc định: Stage 2 còn 1 task (648 B), Stage 3 còn 1 task', 'Tổng task: 6 thay vì 12; dòng ghi qua Exchange #2: 4 thay vì 5', 'Số đo thật'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, 1.2, 'wt', 'ghi 3 file', 'data', {title: '1. Stage 1 ghi xong Exchange #1', text: 'Ba map task ghi 3 file, mỗi file chia 4 đoạn theo hash % 4.', set: {files: {s: '3 file, tổng 648 B|không bao giờ đổi'}}}) + .2;
      f(t, 1.3, 'ms', 'MapStatus ×3', 'meta', {title: '2. Driver nhận kích thước thật', text: 'Driver biết đủ kích thước từng đoạn của 3 file.'});
      t = f(t + 1.3, 1.2, 'mq', 'p0..p3 = 172, 172, 0, 304 B', 'meta', {text: 'Tổng theo reduce partition: p0=172, p1=172, p2=0, p3=304 byte (đo thật), cộng lại 648 byte.', set: {sq: {s: '172 / 172 / 0 / 304 B|tổng 648 B'}}}) + .2;
      t = f(t, 1.3, 'qc', 'quá nhỏ so với mục tiêu', 'meta', {title: '3. Luật gộp partition', text: 'Mục tiêu mặc định (advisory 64 MB, tối thiểu 1 MB) lớn hơn nhiều so với 648 byte, nên gộp cả 4 partition liền kề thành 1 nhóm.'}) + .2;
      t = f(t, 1.3, 'cr', 'p0..p3 → 1 nhóm (648 B)', 'ctl', {set: {rp: {s: 'Stage 2: 1 task|đọc cả 4 partition'}}}) + .2;
      t = f(t, 1.1, 'rd2', 'plan mới', 'ctl') + .2;
      t = f(t, 1.3, 'dt', '1 task thay vì 4', 'ctl', {title: '4. Stage 2 chỉ còn 1 task', text: 'Stage 2 có 1 task thay vì 4. Stage 3 cũng còn 1 task. Tổng task của truy vấn: 6 thay vì 12 (đo thật).', set: {t2: {s: '1 task|(thay vì 4)'}}}) + .2;
      t = f(t, 1.8, 'fr', 'đọc [offset[0], offset[4]) của 3 file', 'data', {title: '5. Task đọc một khoảng liền', text: 'Task duy nhất đọc khoảng liền từ offset[0] tới offset[4] của mỗi file: 648 byte. Vì chỉ một task thấy cả hai khóa của Nam nên WindowGroupLimit cắt được (Nam,Nuoc,4) ngay trước shuffle #2: 4 dòng ghi thay vì 5.'}) + .2;
      f(t, 1.0, 'rt', '648 B', 'res', {set: {rd: {s: 'coalesced|1 khoảng, 648 B'}, t2: {s: '1 task xong|', c: 'ok'}}});
      return {E, lab: {}, dim: ['jn', 'sk'], init: {}, ...v4x(o, [{n: 'files', text: 'cùng 186/186/276 B như 3.5.5', step: '1.'}, {n: 'co', text: 'cùng kết quả: 3 + 1 + 1 task', step: '4.'}, {n: 't2', text: 'Scala 2.13 · JDK 17', step: '4.'}])};
    }
  }, {
    id: 'join', label: 'Đổi sang Broadcast (thí nghiệm)',
    tables: ['jsO', 'stores'],
    query: JQ,
    purpose: 'Cho thấy AQE đổi cách join sau khi có kích thước thật: hai stage map đã chạy xong, nhưng stage reduce chuyển từ SortMergeJoin sang BroadcastHashJoin và bỏ được sort, merge, fetch qua mạng.',
    data: ['Thí nghiệm riêng join_switch.py (SuperMart không kích hoạt luật này vì stores đã broadcast từ đầu)', 'orders của thí nghiệm khác với orders của SuperMart: chỉ 4 dòng', 'DataFrame tạo từ RDD nên Spark không biết kích thước lúc lập plan', 'Sau khi đổi: plan cuối có BroadcastHashJoin và AQEShuffleRead local'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, 1.2, 'wt', 'ghi 2 Exchange', 'data', {title: '1. Hai stage map ghi xong', text: 'Thí nghiệm join_switch.py: orders và stores đều đi qua Exchange (DataFrame tạo từ RDD nên Spark không biết kích thước lúc lập plan). Cả hai chạy xong rồi.', set: {files: {s: 'file của cả hai bảng|không đổi'}}}) + .2;
      t = f(t, 1.3, 'mq', 'stores nhỏ hơn ngưỡng', 'meta', {title: '2. Thống kê thật cho thấy stores nhỏ', text: 'Kích thước thật của phía stores nhỏ hơn ngưỡng broadcast.', set: {sq: {s: 'stores: nhỏ|orders: lớn hơn'}}}) + .2;
      t = f(t, 1.3, 'qj', 'đổi join được không?', 'meta', {title: '3. Luật đổi join'}) + .2;
      t = f(t, 1.3, 'jr', 'SortMergeJoin → BroadcastHashJoin', 'ctl', {text: 'AQE đổi SortMergeJoin thành BroadcastHashJoin. Hai Exchange đã ghi xong và không hủy được.', set: {rp: {s: 'BroadcastHashJoin|đọc shuffle kiểu local'}}}) + .2;
      t = f(t, 1.1, 'rd2', 'plan mới', 'ctl') + .2;
      t = f(t, 1.3, 'dt', 'stage reduce mới', 'ctl', {title: '4. Stage reduce chạy kiểu khác', text: 'Cái tiết kiệm được là sort, merge và fetch qua mạng ở stage reduce; mỗi task đọc đoạn shuffle ngay trên executor của nó rồi tra bảng băm.', set: {t2: {s: 'tra bảng băm|không sort, không merge'}}}) + .2;
      t = f(t, 1.8, 'fr', 'đọc local reader', 'data') + .2;
      f(t, 1.0, 'rt', 'kết quả join', 'res', {set: {t2: {s: 'xong|', c: 'ok'}}});
      return {E, lab: {co: {s: 'không dùng|'}}, dim: ['co', 'sk'], init: {}, ...v4x(o, [{n: 'rp', text: 'luật đổi join giữ nguyên (chưa đo riêng 4.x)', step: '3.', rn: 1}, {n: 't2', text: 'Scala 2.13 · JDK 17', step: '4.'}])};
    }
  }, {
    id: 'skew', label: 'Tách partition lệch (minh họa)',
    tables: [], noTable: 'Không có bảng thật: đây là kịch bản giả định (SuperMart không có skew).',
    query: SKQ,
    purpose: 'Cho thấy AQE xử lý một partition quá lớn: tách thành nhiều task con chạy song song, và phía còn lại phải được đọc nhiều lần (nhân bản). Minh họa theo release notes, SuperMart không có skew.',
    data: ['Giả định: p3 của orders lớn hơn hẳn', 'Điều kiện mặc định: lớn hơn 5 lần median và lớn hơn 256 MB', 'Chỉ áp dụng cho SortMergeJoin; left outer join chỉ chia được phía trái'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, 1.2, 'wt', 'ghi file', 'data', {title: '1. Một partition quá lớn', text: 'Minh họa (SuperMart không có skew; theo release notes). Giả sử p3 của orders lớn hơn hẳn các partition khác.', set: {files: {s: 'p3 phình to|'}}}) + .2;
      t = f(t, 1.3, 'mq', 'p3 ≫ median', 'meta', {set: {sq: {s: 'p3 > 5 × median|và > 256 MB'}}}) + .2;
      t = f(t, 1.3, 'qs', 'p3 vượt ngưỡng skew', 'meta', {title: '2. Luật tách partition lệch', text: 'Điều kiện mặc định: lớn hơn 5 lần median và lớn hơn 256 MB. Chỉ áp dụng cho SortMergeJoin.'}) + .2;
      t = f(t, 1.3, 'sr', 'p3 → 3 task con', 'ctl', {set: {rp: {s: 'p3 tách thành 3 task con|phía kia nhân bản'}}}) + .2;
      t = f(t, 1.1, 'rd2', 'plan mới', 'ctl') + .2;
      t = f(t, 1.3, 'dt', '6 task thay vì 4', 'ctl', {title: '3. Nhiều task chạy song song', text: 'Phía lệch được chia mỗi task con một nhóm file; phía còn lại được nhân bản: mỗi task con phải đọc đoạn p3 của mọi file phía kia. Chi phí đó chỉ rẻ khi phía kia nhỏ.', set: {t2: {s: '6 task|(3 + 3 task con của p3)'}}}) + .2;
      t = f(t, 1.8, 'fr', 'mỗi task con một nhóm file', 'data') + .2;
      f(t, 1.0, 'rt', 'xong', 'res', {set: {t2: {s: 'xong|', c: 'ok'}}});
      return {E, lab: {}, dim: ['co', 'jn'], init: {}, ...v4x(o, [{n: 'rp', text: 'luật tách lệch giữ nguyên (chưa đo riêng 4.x)', step: '2.', rn: 1}, {n: 't2', text: 'Scala 2.13 · JDK 17', step: '3.'}])};
    }
  }]
};

SPEC.options[0].info = () => ({
  intro: 'Chọn Spark 4.x để xem AQE giữa hai stage khác gì so với 3.x. Điểm chính: cơ chế (đọc MapStatus, gộp, đổi join, tách lệch) KHÔNG đổi; số đo thật trên SuperMart giống hệt 3.5.5.',
  offHead: 'Spark 3.x (3.5.5)', onHead: 'Spark 4.x',
  rows: [
    ['File Exchange #1', '186 / 186 / 276 byte', 'giống hệt', 'run'],
    ['Gộp partition (AQE bật)', 'Stage 1: 3 task, Stage 2: 1, Stage 3: 1, cộng 1 task broadcast', 'giống hệt', 'run'],
    ['Kết quả', '4 dòng', 'giống hệt', 'run'],
    ['Đổi join, tách partition lệch', 'luật AQE như mô tả', 'giữ nguyên theo tài liệu; chưa chạy lại riêng trên 4.x', 'rn'],
    ['Nền tảng', 'Scala 2.12, Java 11', 'Scala 2.13, Java 17 hoặc 21', 'run']
  ],
  watch: [
    'Kịch bản "Đổi sang Broadcast" và "Tách partition lệch" vốn là thí nghiệm hoặc minh họa; huy hiệu 4.x ở đó chỉ nói là luật chưa được đo riêng trên 4.x.',
    'AQE cho streaming không state (4.1) chỉ có theo release notes và nằm ở trang Streaming, không phải ở đây.'
  ]
});
