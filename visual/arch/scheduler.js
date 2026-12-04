const BQ = `q = (orders.filter("order_date >= '2026-10-01'")
     .join(stores, "store_id")
     .groupBy("region", "product_id")
     .agg(F.sum("amount").alias("revenue"))
     .withColumn("rk", F.row_number().over(
         Window.partitionBy("region").orderBy(F.desc("revenue"))))
     .filter("rk <= 2"))
q.show()   # action: lúc này mới chạy`;
/* Chi tiết: DAGScheduler, TaskScheduler, executor. TID và vị trí task là số đo thật (2 executor). */
const SPEC = {
  title: 'Chi tiết: lập lịch stage và task',
  lead: 'Cách driver biến các stage thành task và giao cho executor. Số TID và executor nhận task là <b>số đo thật</b> khi chạy SuperMart với 2 executor (<code>03-core-flow</code> mục 1.6 và 1.8). Gói tin là lệnh điều khiển và báo cáo, không phải dữ liệu.',
  W: 1300, H: 620,
  options: [{id: 'v4', label: 'Spark 4.x', on: false}],
  groups: [['DRIVER', 20, 30, 600, 570], ['EXECUTOR 0', 680, 30, 590, 250], ['EXECUTOR 1', 680, 330, 590, 250]],
  nodes: {
    dag: {x: 50, y: 90, w: 240, h: 72, k: 'drv', ab: 'D', t: 'DAGScheduler', s: 'cắt stage, theo dõi|stage nào đã xong', d: 'Chia job thành stage theo Exchange, chỉ gửi stage khi stage phụ thuộc đã xong. Khi một stage xong, nó đăng ký vị trí file shuffle vào MapOutputTracker rồi gửi stage kế.'},
    ts: {x: 340, y: 90, w: 250, h: 72, k: 'drv', ab: 'T', t: 'TaskSchedulerImpl', s: 'TaskSetManager|chọn task cho slot', d: 'Giữ TaskSet của mỗi stage. Khi có slot trống (resource offer) chọn task phù hợp (ưu tiên vị trí dữ liệu) để giao đi.'},
    be: {x: 340, y: 250, w: 250, h: 72, k: 'drv', ab: 'B', t: 'SchedulerBackend', s: 'LaunchTask, StatusUpdate|nói chuyện với executor', d: 'Kênh RPC giữa driver và executor: gửi LaunchTask, nhận StatusUpdate (kèm kết quả hoặc MapStatus).'},
    mot: {x: 50, y: 420, w: 240, h: 72, k: 'drv', ab: 'M', t: 'MapOutputTracker', s: 'chưa có file|', d: 'Ghi lại file shuffle nằm ở executor nào, kích thước từng đoạn. Reduce task hỏi ở đây.'},
    e0run: {x: 710, y: 110, w: 250, h: 72, k: 'exe', ab: 'E', t: 'Executor 0', s: 'chạy task|trống', d: 'Tiến trình chạy task trong các luồng (một luồng mỗi slot). Task nhận binary plan, partition và vị trí shuffle.'},
    e0blk: {x: 1000, y: 110, w: 240, h: 72, k: 'exe', ab: 'F', t: 'Đĩa, BlockManager', s: 'chưa có file|', d: 'Nơi giữ file shuffle và block broadcast của executor này.'},
    e1run: {x: 710, y: 410, w: 250, h: 72, k: 'exe', ab: 'E', t: 'Executor 1', s: 'chạy task|trống', d: 'Tiến trình chạy task trong các luồng (một luồng mỗi slot).'},
    e1blk: {x: 1000, y: 410, w: 240, h: 72, k: 'exe', ab: 'F', t: 'Đĩa, BlockManager', s: 'chưa có file|', d: 'Nơi giữ file shuffle và block broadcast của executor này.'}
  },
  edges: {
    dt: {a: 'dag', b: 'ts', sa: 'r', sb: 'l', line: 1},
    tb: {a: 'ts', b: 'be', sa: 'b', sb: 't', line: 1},
    b0: {a: 'be', b: 'e0run', sa: 'r', sb: 'l', ao: -14, bo: -14},
    b1: {a: 'be', b: 'e1run', sa: 'r', sb: 'l', ao: -14, bo: -14},
    u0: {a: 'e0run', b: 'be', sa: 'l', sb: 'r', ao: 12, bo: 12},
    u1: {a: 'e1run', b: 'be', sa: 'l', sb: 'r', ao: 12, bo: 12},
    td: {a: 'ts', b: 'dag', sa: 't', sb: 't', c: [[465, 30], [170, 30]]},
    dm: {a: 'dag', b: 'mot', sa: 'b', sb: 't', line: 1},
    f0: {a: 'e0run', b: 'e0blk', sa: 'r', sb: 'l', line: 1},
    f1: {a: 'e1run', b: 'e1blk', sa: 'r', sb: 'l', line: 1}
  },
  scenarios: [{
    id: 'job', label: 'Job SuperMart qua 3 stage',
    tables: ['orders', 'stores'],
    query: BQ,
    purpose: 'Cho thấy ai làm gì khi chạy một job: DAGScheduler quyết định stage nào chạy khi nào, TaskScheduler chia task cho slot trống, backend nói chuyện với executor, và kết quả hoặc MapStatus quay về driver rồi mới đăng ký vào MapOutputTracker.',
    data: ['Stage 1: 3 task, TID 7, 8, 9 (Executor 1: 7 và 9; Executor 0: 8)', 'Stage 2: 4 task, TID 10 đến 13 (Executor 1: 10, 12; Executor 0: 11, 13)', 'Stage 3: 4 task, TID 14 đến 17 (Executor 1: 14, 15; Executor 0: 16, 17)', 'Tất cả là số đo thật với 2 executor, AQE tắt'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, .1, null, '', 'ctl', {title: '1. Action tạo job', text: 'collect() tạo một job. Stage cuối (Stage 3) phụ thuộc Stage 2, Stage 2 phụ thuộc Stage 1; stores đã broadcast ở Stage 0.', act: ['dag'], set: {dag: {s: 'job: Stage 1 → 2 → 3|(Stage 0 broadcast xong)'}}}) + 1.2;
      t = f(t, 1.2, 'dt', 'TaskSet 1: 3 task', 'ctl', {title: '2. Stage 1: gửi TaskSet', text: 'Chỉ Stage 1 được gửi trước vì nó không phụ thuộc stage nào chưa xong.', set: {ts: {s: 'TaskSet 1: 3 task|chờ slot'}}}) + .2;
      t = f(t, 1.0, 'tb', 'resource offers', 'ctl', {title: '3. Chia task cho slot trống', text: 'TaskScheduler dùng slot trống của hai executor. Số đo thật: Executor 1 nhận T1.0 và T1.2 (TID 7, 9), Executor 0 nhận T1.1 (TID 8).'}) + .1;
      f(t, 1.3, 'b0', 'TID 8 (T1.1)', 'ctl', {set: {e0run: {s: 'chạy TID 8|1 task'}}});
      t = f(t, 1.3, 'b1', 'TID 7, 9 (T1.0, T1.2)', 'ctl', {set: {e1run: {s: 'chạy TID 7, 9|2 task'}}}) + .2;
      f(t, 1.2, 'f0', 'ghi file 8', 'data', {title: '4. Task chạy, ghi shuffle', text: 'Mỗi map task đọc partition, xử lý, ghi một file shuffle vào đĩa local.', set: {e0blk: {s: '1 file (8)|'}, e1blk: {s: '2 file (7, 9)|'}}});
      t = f(t, 1.2, 'f1', 'ghi file 7, 9', 'data') + .2;
      f(t, 1.3, 'u0', 'FINISHED TID 8 + MapStatus', 'meta', {title: '5. Báo hoàn thành kèm vị trí file', text: 'Task xong báo StatusUpdate; kết quả của map task chính là MapStatus (file ở đâu, mỗi đoạn bao nhiêu byte).'});
      t = f(t, 1.3, 'u1', 'FINISHED TID 7, 9 + MapStatus', 'meta') + .1;
      t = f(t, 1.2, 'td', 'Stage 1 hoàn tất', 'meta', {rev: 0, text: 'TaskScheduler báo cho DAGScheduler: 3 task của Stage 1 đều xong.'}) + .1;
      t = f(t, 1.2, 'dm', 'đăng ký file 7, 8, 9', 'meta', {title: '6. Đăng ký vị trí shuffle', text: 'DAGScheduler ghi vị trí 3 file vào MapOutputTracker; từ đây reduce task biết lấy dữ liệu ở đâu.', set: {mot: {s: '7, 9 ở E1; 8 ở E0|'}}}) + .3;
      t = f(t, 1.2, 'dt', 'TaskSet 2: 4 task', 'ctl', {title: '7. Stage 2 sẵn sàng', text: 'Stage 1 xong nên Stage 2 được gửi: 4 reduce task (4 partition shuffle). Với AQE mặc định chỉ còn 1 task.', set: {ts: {s: 'TaskSet 2: 4 task|'}}}) + .2;
      f(t, 1.3, 'b0', 'TID 11, 13 (T2.1, T2.2)', 'ctl', {title: '8. Chia 4 task', text: 'Số đo thật: Executor 1 nhận T2.0 và T2.3 (TID 10, 12), Executor 0 nhận T2.1 và T2.2 (TID 11, 13).', set: {e0run: {s: 'chạy TID 11, 13|2 task'}}});
      t = f(t, 1.3, 'b1', 'TID 10, 12 (T2.0, T2.3)', 'ctl', {set: {e1run: {s: 'chạy TID 10, 12|2 task'}}}) + .2;
      f(t, 1.3, 'f0', 'ghi shuffle #2', 'data', {text: 'Stage 2 vừa đọc shuffle #1 vừa ghi shuffle #2 (4 file, một file rỗng).', set: {e0blk: {s: '3 file|'}, e1blk: {s: '4 file|'}}});
      t = f(t, 1.3, 'f1', 'ghi shuffle #2', 'data') + .2;
      t = f(t, 1.2, 'dt', 'TaskSet 3: 4 task', 'ctl', {title: '9. Stage 3 (cuối)', text: 'Stage 3 xếp hạng và trả kết quả. Số đo thật: Executor 1 nhận T3.0, T3.2 (TID 15, 14); Executor 0 nhận T3.1, T3.3 (TID 16, 17).'}) + .2;
      f(t, 1.3, 'b0', 'TID 16, 17', 'ctl', {set: {e0run: {s: 'chạy TID 16, 17|2 task'}}});
      t = f(t, 1.3, 'b1', 'TID 15, 14', 'ctl', {set: {e1run: {s: 'chạy TID 15, 14|2 task'}}}) + .2;
      f(t, 1.3, 'u0', 'kết quả task', 'res', {title: '10. Task cuối trả kết quả về driver', text: 'Stage cuối không ghi shuffle; kết quả đi thẳng về driver qua StatusUpdate.'});
      t = f(t, 1.3, 'u1', 'kết quả task', 'res') + .1;
      f(t, 1.2, 'td', 'job hoàn tất', 'res', {set: {dag: {s: 'job xong|4 dòng kết quả', c: 'ok'}}});
      return {E, lab: {}, dim: [], init: {}, ...v4x(o, [{n: 'dag', text: 'single-task 4.3: plan không đổi', step: '1.'}, {n: 'e0run', text: 'Scala 2.13 · JDK 17', step: '3.'}, {n: 'e1run', text: 'Scala 2.13 · JDK 17', step: '3.'}, {n: 'mot', text: 'CRC32C (4.0)', step: '6.', rn: 1}, {n: 'dag', text: 'retry cả stage (4.1)', step: '6.', rn: 1}])};
    }
  }, {
    id: 'lost', label: 'Mất executor (minh họa)',
    tables: ['orders', 'stores'],
    query: BQ,
    purpose: 'Cho thấy các thành phần lập lịch phối hợp thế nào khi executor mất: backend và task báo lỗi, DAGScheduler xóa vị trí đã mất, TaskScheduler chạy lại đúng phần cần thiết. Minh họa theo cơ chế N7.',
    data: ['Executor 1 giữ file shuffle 7 và 9; Executor 0 giữ file 8', 'Cần chạy lại: T1.0 và T1.2 (T1.1 không cần)', 'Nếu đầu ra không tất định: chạy lại cả stage (N7)'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, .1, null, '', 'ctl', {title: '1. Đang chạy Stage 2', text: 'Minh họa theo cơ chế mô tả ở N7 (chưa chạy lab mô phỏng). Stage 1 xong, file 7 và 9 ở Executor 1; Stage 2 đang chạy.', act: ['dag'], set: {dag: {s: 'Stage 2 đang chạy|'}, e0run: {s: 'chạy T2.1|'}, e1run: {s: 'chạy T2.0, T2.3|'}, e1blk: {s: '2 file (7, 9)|'}, e0blk: {s: '1 file (8)|'}, mot: {s: '7, 9 ở E1; 8 ở E0|'}}}) + 1.2;
      t = f(t, .1, null, '', 'fail', {title: '2. Executor 1 chết', text: 'Executor 1 mất (hết heartbeat hoặc tiến trình bị kill), kéo theo file shuffle trên đĩa của nó.', act: ['e1run', 'e1blk'], set: {e1run: {s: 'MẤT|', c: 'dead'}, e1blk: {s: 'MẤT file 7, 9|', c: 'dead'}}}) + 1.0;
      t = f(t, 1.3, 'u1', 'ExecutorLost / FetchFailed', 'fail', {title: '3. Driver biết executor mất', text: 'Reduce task ở Executor 0 không lấy được file 7, 9 và báo FetchFailed; backend cũng ghi nhận Executor 1 mất.', stop: .6}) + .1;
      t = f(t, 1.2, 'u0', 'FetchFailed', 'fail') + .1;
      t = f(t, 1.2, 'td', 'stage 2 hỏng: mất file map', 'fail', {text: 'DAGScheduler biết dữ liệu đầu vào của Stage 2 bị mất.'}) + .2;
      t = f(t, 1.2, 'dm', 'xóa vị trí của Executor 1', 'meta', {title: '4. Xóa vị trí đã mất', text: 'Driver xóa các MapStatus ở Executor 1; file 7 và 9 không còn nơi nào để lấy.', set: {mot: {s: 'mất file 7, 9|'}}}) + .2;
      t = f(t, 1.2, 'dt', 'chạy lại T1.0, T1.2', 'ctl', {title: '5. Chạy lại phần đã mất', text: 'Chỉ chạy lại các map task sinh ra file mất (T1.0, T1.2). T1.1 không phải chạy lại. Nếu đầu ra không tất định thì phải chạy lại cả stage (N7).'}) + .2;
      t = f(t, 1.3, 'b0', 'T1.0, T1.2 (TID mới)', 'ctl', {set: {e0run: {s: 'chạy lại 2 task|'}}}) + .2;
      t = f(t, 1.2, 'f0', 'ghi lại file 7, 9', 'data', {set: {e0blk: {s: '3 file (7, 8, 9)|'}}}) + .1;
      t = f(t, 1.2, 'u0', 'MapStatus mới', 'meta') + .1;
      f(t, 1.2, 'dm', 'đăng ký lại', 'meta', {title: '6. Đăng ký lại, chạy tiếp', text: 'Vị trí mới được đăng ký; Stage 2 chạy lại và ra kết quả đúng.', set: {mot: {s: '7, 8, 9 đều ở E0|'}, dag: {s: 'chạy lại Stage 2|', c: 'ok'}}});
      return {E, lab: {}, dim: [], init: {}, ...v4x(o, [{n: 'mot', text: 'CRC32C (4.0)', step: '4.', rn: 1}, {n: 'dag', text: 'retry cả stage nếu không tất định (4.1)', step: '5.', rn: 1}, {n: 'e0run', text: 'Scala 2.13 · JDK 17', step: '1.'}])};
    }
  }]
};
SPEC.options[0].info = () => ({
  intro: 'Chọn Spark 4.x để xem lập lịch stage và task khác gì so với 3.x. Điểm chính: DAGScheduler, TaskScheduler, backend và cách chia task KHÔNG đổi; khác biệt nằm ở nền tảng và độ tin cậy của shuffle.',
  offHead: 'Spark 3.x (3.5.5)', onHead: 'Spark 4.x',
  rows: [
    ['Luồng DAG, TaskSet, resource offer', 'như sơ đồ', 'giống hệt: số stage, số task và cách chia không đổi (đã chạy cả hai với SuperMart)', 'run'],
    ['Nền tảng executor', 'Scala 2.12, Java 11', 'Scala 2.13, Java 17 (4.0), Java 21 (4.1 trở đi)', 'run'],
    ['Small-data single-task', 'không có', '4.3, opt-in, điều kiện hẹp; plan SuperMart không đổi nên số stage vẫn như cũ', 'run'],
    ['Checksum shuffle', 'checksum (3.2)', 'CRC32C (4.0)', 'rn'],
    ['Mất executor, đầu ra không tất định', 'chạy lại map task sinh ra file mất', 'có thể chạy lại cả stage (4.1)', 'rn']
  ],
  watch: [
    'Số TID và executor nhận task ghi trên sơ đồ là số đo trên 3.5.5; 4.x chưa đo riêng từng TID nên đừng so TID giữa hai bản.',
    'Huy hiệu nét đứt vàng là theo release notes, chưa có lab tái hiện.',
    'Kịch bản "Mất executor" vốn là minh họa theo N7; phần 4.1 chỉ là mô tả của release notes.'
  ]
});

