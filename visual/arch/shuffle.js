const BQ = `q = (orders.filter("order_date >= '2026-10-01'")
     .join(stores, "store_id")
     .groupBy("region", "product_id")
     .agg(F.sum("amount").alias("revenue"))
     .withColumn("rk", F.row_number().over(
         Window.partitionBy("region").orderBy(F.desc("revenue"))))
     .filter("rk <= 2"))
q.show()   # action: lúc này mới chạy`;
/* Chi tiết: ghi và đọc file shuffle. Kích thước đoạn là số đo thật (file 7, 8, 9; reduce task 2.3). */
const SPEC = {
  title: 'Chi tiết: file shuffle ghi và đọc thế nào',
  lead: 'Phóng to vào Exchange #1: map task 1.0 trên Executor 1 ghi file 7; reduce task 2.3 cũng trên Executor 1 đọc đoạn p3 của cả ba file (7, 9 ở local, 8 ở Executor 0). Kích thước đoạn là <b>số đo thật</b> (<code>03-core-flow</code> mục 1.7 và S2). Loại writer cụ thể bên trong là kiến thức nền, chưa đo.',
  W: 1300, H: 640,
  options: [{id: 'v4', label: 'Spark 4.x', on: false}],
  groups: [['EXECUTOR 1', 20, 30, 620, 590], ['DRIVER', 660, 230, 250, 170], ['EXECUTOR 0', 930, 30, 350, 590]],
  nodes: {
    mtask: {x: 40, y: 80, w: 180, h: 72, k: 'exe', ab: 'M', t: 'Map task 1.0', s: 'Stage 1, TID 7|đọc p0, xử lý', d: 'Task cuối của Stage 1 trên Executor 1: đọc partition, lọc, join stores, cộng riêng theo (region, product_id). Kết quả trung gian: (Bac,Sua)=10, (Bac,Banh)=5, (Nam,Sua)=7.'},
    writer: {x: 240, y: 80, w: 180, h: 72, k: 'exe', ab: 'W', t: 'Shuffle writer', s: 'key → hash % 4|chia thành 4 đoạn', d: 'Với mỗi dòng tính phân vùng hash(key) % 4. Số đo: (Bac,Banh) vào p1; (Bac,Sua) và (Nam,Sua) vào p3. Cấu trúc bên trong writer (sort hay bypass) là kiến thức nền, chưa đo.'},
    data: {x: 440, y: 80, w: 180, h: 72, k: 'exe', ab: 'D', t: 'File .data', s: 'chưa có|', d: 'Một file duy nhất cho mỗi map task, các đoạn p0, p1, p2, p3 nối nhau theo thứ tự. Task 1.0: p0=0, p1=86, p2=0, p3=100 byte.'},
    commit: {x: 240, y: 220, w: 180, h: 72, k: 'exe', ab: 'C', t: 'Commit', s: 'chốt file|', d: 'Sau khi ghi xong .data thì ghi .index rồi đổi tên nguyên tử, để reduce task không đọc phải file dở.'},
    index: {x: 440, y: 220, w: 180, h: 72, k: 'exe', ab: 'I', t: 'File .index', s: 'chưa có|', d: 'N+1 offset, mỗi offset 8 byte big-endian (N=4 nên 40 byte). Đoạn pk nằm ở [offset[k], offset[k+1]) của .data.'},
    rtask: {x: 40, y: 440, w: 180, h: 72, k: 'exe', ab: 'R', t: 'Reduce task 2.3', s: 'Stage 2, TID 12|cần đoạn p3', d: 'Reduce task k không hỏi "dữ liệu của task nào" mà hỏi "đoạn pk của MỌI file map".'},
    fetcher: {x: 240, y: 440, w: 180, h: 72, k: 'exe', ab: 'F', t: 'Fetcher', s: 'local trước|remote sau', d: 'Gom các yêu cầu: block ở executor mình thì đọc đĩa, block ở executor khác thì fetch qua mạng. Đoạn rỗng (0 byte) được bỏ qua.'},
    local: {x: 440, y: 440, w: 180, h: 72, k: 'exe', ab: 'L', t: 'Đĩa Executor 1', s: 'file 7, 9|', d: 'File 7 (T1.0) và 9 (T1.2) đều nằm trên Executor 1 nên đọc local.'},
    mot: {x: 680, y: 290, w: 210, h: 72, k: 'drv', ab: 'M', t: 'MapOutputTracker', s: 'chưa có file|', d: 'Giữ vị trí và kích thước từng đoạn của mọi file; trả lời reduce task.'},
    disk0: {x: 960, y: 150, w: 290, h: 72, k: 'exe', ab: 'F', t: 'Đĩa Executor 0', s: 'file 8: .data + .index|p0=86, p1=0, p2=0, p3=100', d: 'File 8 của T1.1 nằm ở đây. Executor 1 phải lấy đoạn p3 (100 byte) qua mạng.'},
    serve: {x: 960, y: 440, w: 290, h: 72, k: 'exe', ab: 'N', t: 'Dịch vụ chuyển block', s: 'đọc đoạn theo .index|trả qua mạng', d: 'Nhận yêu cầu từ executor khác, tra .index để biết khoảng byte rồi đọc đúng khoảng đó từ .data và gửi đi.'}
  },
  edges: {
    a1: {a: 'mtask', b: 'writer', sa: 'r', sb: 'l', line: 1},
    a2: {a: 'writer', b: 'data', sa: 'r', sb: 'l', line: 1},
    a3: {a: 'writer', b: 'commit', sa: 'b', sb: 't', line: 1},
    a4: {a: 'commit', b: 'index', sa: 'r', sb: 'l', line: 1},
    ms: {a: 'commit', b: 'mot', sa: 'r', sb: 'l', ao: 14, bo: -10},
    b1: {a: 'rtask', b: 'fetcher', sa: 'r', sb: 'l', line: 1},
    b2: {a: 'fetcher', b: 'mot', sa: 'r', sb: 'l', ao: -12, bo: 12},
    b3: {a: 'fetcher', b: 'local', sa: 'r', sb: 'l', line: 1},
    b4: {a: 'fetcher', b: 'serve', sa: 'b', sb: 'l', c: [[330, 600], [900, 476]]},
    b5: {a: 'serve', b: 'disk0', sa: 't', sb: 'b', line: 1}
  },
  scenarios: [{
    id: 'write', label: 'Ghi (map task 1.0)',
    tables: ['orders', 'stores'],
    query: BQ,
    purpose: 'Phóng to một map task để thấy file shuffle được tạo ra thế nào: chia dòng theo hash(key) % 4 thành 4 đoạn, ghi nối vào một file .data, ghi .index chứa offset, rồi báo kích thước từng đoạn về driver.',
    data: ['Task 1.0 (TID 7) trên Executor 1, đọc partition p0', 'Ba cặp khóa đã cộng riêng: (Bac,Sua)=10, (Bac,Banh)=5, (Nam,Sua)=7', 'Phân vùng: Bac·Banh vào p1; Bac·Sua và Nam·Sua vào p3', 'File 7: .data 186 B (p0=0, p1=86, p2=0, p3=100), .index 40 B', 'Số đo thật'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, 1.4, 'a1', '(Bac,Sua)=10, (Bac,Banh)=5, (Nam,Sua)=7', 'data', {title: '1. Map task có kết quả trung gian', text: 'Task 1.0 đã đọc partition p0, lọc, join stores và cộng riêng theo (region, product_id): ba cặp khóa.', set: {mtask: {s: 'Stage 1, TID 7|3 cặp (khóa, tổng)'}}}) + .2;
      t = f(t, 1.4, 'a2', 'p1: 86 B, p3: 100 B', 'data', {title: '2. Chia đoạn theo hash(key) % 4 và ghi .data', text: '(Bac,Banh) rơi vào p1; (Bac,Sua) và (Nam,Sua) rơi vào p3. p0 và p2 rỗng. File .data ghi nối các đoạn theo thứ tự p0, p1, p2, p3: 0 + 86 + 0 + 100 = 186 byte.', set: {data: {s: '186 B: p1=86, p3=100|'}}}) + .2;
      t = f(t, 1.0, 'a3', 'offset đã biết', 'meta', {title: '3. Ghi .index', text: 'Writer biết độ dài từng đoạn nên ghi 5 offset (8 byte mỗi cái): 0, 0, 86, 86, 186. Tổng 40 byte.'}) + .1;
      t = f(t, 1.2, 'a4', 'offset: 0, 0, 86, 86, 186', 'meta', {set: {index: {s: '40 B (5 offset)|'}, commit: {s: 'đã chốt file|', c: 'ok'}}}) + .2;
      f(t, 1.5, 'ms', 'MapStatus: [0, 86, 0, 100]', 'meta', {title: '4. Báo kích thước về driver', text: 'Task báo cho MapOutputTracker: file này ở Executor 1, các đoạn có độ dài 0, 86, 0, 100 byte. Reduce task và AQE dùng số này.', set: {mot: {s: 'file 7 ở E1: 0,86,0,100|'}}});
      return {E, lab: {}, dim: ['rtask', 'fetcher', 'local', 'disk0', 'serve'], init: {}, ...v4x(o, [{n: 'mtask', text: 'Scala 2.13 · JDK 17', step: '1.'}, {n: 'data', text: 'cùng 186 B như 3.5.5', step: '2.'}, {n: 'data', text: 'CRC32C (4.0)', step: '2.', rn: 1}, {n: 'mot', text: 'retry cả stage (4.1)', step: '4.', rn: 1}])};
    }
  }, {
    id: 'read', label: 'Đọc (reduce task 2.3)',
    tables: ['orders', 'stores'],
    query: BQ,
    purpose: 'Phóng to một reduce task để thấy nó lấy dữ liệu thế nào: hỏi MapOutputTracker, đọc local những file cùng executor, fetch qua mạng những file ở executor khác, và chỉ lấy đúng khoảng byte theo .index.',
    data: ['Reduce task 2.3 (TID 12) trên Executor 1, phụ trách partition p3', 'Đoạn p3: file 7 = 100 B (E1), file 9 = 104 B (E1), file 8 = 100 B (E0)', 'Đọc local 204 B, đọc remote 100 B (khớp số đo thật)', 'Đoạn rỗng (0 byte) được bỏ qua'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, .1, null, '', 'ctl', {title: '1. Reduce task cần đoạn p3', text: 'Task 2.3 (TID 12, trên Executor 1) phụ trách partition p3. Nó cần đoạn p3 của cả ba file map.', act: ['rtask'], set: {mot: {s: '7, 9 ở E1; 8 ở E0|'}, local: {s: 'file 7, 9|'}}}) + 1.0;
      f(t, 1.3, 'b1', 'cần p3 của mọi file', 'ctl', {title: '2. Hỏi MapOutputTracker', text: 'Fetcher hỏi driver: file nào ở đâu, đoạn p3 của mỗi file dài bao nhiêu.'});
      t = f(t + 1.3, 1.3, 'b2', 'hỏi vị trí p3', 'meta') + .1;
      t = f(t, 1.4, 'b2', 'file 7: 100 B (E1), file 9: 104 B (E1), file 8: 100 B (E0)', 'meta', {rev: 1, text: 'Driver trả về danh sách: hai file ở chính Executor 1 (100 và 104 byte), một file ở Executor 0 (100 byte).', set: {fetcher: {s: 'local 204 B|remote 100 B'}}}) + .2;
      t = f(t, 1.5, 'b3', 'đoạn p3 của file 7, 9', 'data', {title: '3. Đọc local', text: 'File 7 và 9 ở cùng executor nên đọc từ đĩa local theo .index: 100 + 104 = 204 byte (khớp số đo local 204 B).', rev: 1}) + .2;
      t = f(t, 1.2, 'b4', 'fetch đoạn p3 của file 8', 'ctl', {title: '4. Fetch remote', text: 'File 8 ở Executor 0: gửi yêu cầu qua mạng cho dịch vụ chuyển block của Executor 0.'}) + .1;
      t = f(t, 1.0, 'b5', 'tra .index: [offset[3], offset[4])', 'meta', {rev: 1, text: 'Dịch vụ tra .index của file 8 để biết đoạn p3 nằm ở khoảng byte nào rồi đọc đúng khoảng đó, không quét cả file.', set: {disk0: {s: 'đang đọc đoạn p3|100 B'}}}) + .1;
      t = f(t, 1.5, 'b4', '100 B qua mạng', 'data', {rev: 1, text: 'Đoạn p3 của file 8 (100 byte) về Executor 1 qua mạng (khớp số đo remote 100 B).', set: {fetcher: {s: 'xong: local 204 B|remote 100 B'}}}) + .2;
      t = f(t, 1.2, 'b1', 'dữ liệu p3 đã gom', 'res', {rev: 1, title: '5. Trả dữ liệu cho reduce task', text: 'Reduce task nhận đủ dữ liệu của p3 từ ba file rồi cộng cuối: Bac Sua 33... (các khóa thuộc p3).', set: {rtask: {s: 'cộng cuối p3|', c: 'ok'}}});
      return {E, lab: {}, dim: ['mtask', 'writer', 'data', 'commit', 'index'], init: {data: {s: 'file 7, 9|'}}, ...v4x(o, [{n: 'rtask', text: 'Scala 2.13 · JDK 17', step: '1.'}, {n: 'fetcher', text: 'kiểm tra CRC32C (4.0)', step: '3.', rn: 1}, {n: 'fetcher', text: 'FetchFailed: retry cả stage (4.1)', step: '4.', rn: 1}])};
    }
  }]
};
SPEC.options[0].info = () => ({
  intro: 'Chọn Spark 4.x để xem file shuffle ghi và đọc khác gì so với 3.x. Điểm chính: cấu trúc .data và .index, kích thước đoạn và cách đọc local/remote KHÔNG đổi; khác biệt nằm ở độ tin cậy.',
  offHead: 'Spark 3.x (3.5.5)', onHead: 'Spark 4.x',
  rows: [
    ['Kích thước file Exchange #1', '186 / 186 / 276 byte', 'giống hệt (đã chạy trên cả hai)', 'run'],
    ['Cấu trúc .data và .index', 'một .data, một .index N+1 offset', 'giống hệt', 'run'],
    ['Nền tảng executor', 'Scala 2.12, Java 11', 'Scala 2.13, Java 17 (4.0) hoặc 21 (4.1 trở đi)', 'run'],
    ['Checksum', 'checksum shuffle (3.2)', 'CRC32C (4.0)', 'rn'],
    ['Đầu ra không tất định khi fetch lỗi', 'chạy lại map task sinh ra file mất', 'có thể chạy lại cả stage (4.1)', 'rn']
  ],
  watch: [
    'Gói tin trên sơ đồ đi giống nhau giữa 3.x và 4.x; 4.x chỉ thêm huy hiệu ở Map task, File .data, Fetcher và MapOutputTracker.',
    'Huy hiệu nét đứt vàng là theo release notes, chưa có lab tái hiện.'
  ]
});
