const BQ = `q = (orders.filter("order_date >= '2026-10-01'")
     .join(stores, "store_id")
     .groupBy("region", "product_id")
     .agg(F.sum("amount").alias("revenue"))
     .withColumn("rk", F.row_number().over(
         Window.partitionBy("region").orderBy(F.desc("revenue"))))
     .filter("rk <= 2"))
q.show()   # action: lúc này mới chạy`;
const SQ = `out = (spark.readStream.schema(schema).json("/tmp/sf_in")      # thư mục nguồn
       .filter("order_date >= '2026-10-01'")
       .join(stores, "store_id")
       .groupBy("region").sum("amount"))                   # sổ cộng dồn theo region
q = (out.writeStream.outputMode("update")
       .option("checkpointLocation", "/tmp/sf_ckpt")       # checkpoint
       .start())`;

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

/* Tổng quan: các thành phần cố định, gói tin chạy giữa chúng. */
const O_NODES = {
  client: {x: 10, y: 290, w: 140, h: 64, k: 'client', ab: 'C', t: 'Client', s: 'code, SQL', d: 'Nơi viết truy vấn. Lazy: chỉ dựng kế hoạch, action (show, collect) mới gửi đi. Spark 4 cho phép client chạy riêng khỏi driver (Spark Connect).'},
  catalyst: {x: 240, y: 70, w: 250, h: 60, k: 'drv', ab: 'Q', t: 'Catalyst', s: 'Parse, Analyze, Optimize, Physical', d: 'Chạy trong driver: biến truy vấn thành plan vật lý. Plan có Exchange ở những chỗ cần shuffle.'},
  dag: {x: 240, y: 170, w: 250, h: 60, k: 'drv', ab: 'D', t: 'DAGScheduler', s: 'cắt plan thành stage', d: 'Cắt plan tại mỗi Exchange thành các stage; stage chỉ chạy khi stage nó phụ thuộc đã xong.'},
  ts: {x: 240, y: 270, w: 250, h: 60, k: 'drv', ab: 'T', t: 'TaskScheduler', s: 'giao task cho slot trống', d: 'Giao task cho slot trống của executor và nhận kết quả hoặc báo lỗi trả về.'},
  mot: {x: 240, y: 370, w: 250, h: 60, k: 'drv', ab: 'M', t: 'MapOutputTracker', s: 'file shuffle nằm ở đâu', d: 'Ghi lại mỗi file shuffle nằm ở executor nào và kích thước từng đoạn (MapStatus). Reduce task hỏi ở đây để biết cần lấy gì, ở đâu.'},
  aqe: {x: 240, y: 470, w: 250, h: 60, k: 'drv', ab: 'A', t: 'AQE', s: 'tối ưu lại giữa các stage', d: 'Chạy ở driver giữa hai stage, dùng kích thước thật từ MapStatus để quyết định cách chạy stage sau (gộp partition, đổi join, tách partition lệch). Không đổi file đã ghi.'},
  loop: {x: 240, y: 560, w: 250, h: 60, k: 'drv', ab: 'L', t: 'Vòng trigger', s: 'MicroBatchExecution', d: 'Mỗi trigger driver tự hỏi nguồn có offset mới không. Không có thì bỏ qua (không tốn batch id). Có thì ghi offsets/N, chạy batch, ghi commits/N.'},
  e0t: {x: 625, y: 100, w: 160, h: 60, k: 'exe', ab: 'T', t: 'Task slots', s: 'trống', d: 'Task chạy trong executor. Task không biết gì về task khác; mọi trao đổi đi qua file shuffle.'},
  e0d: {x: 830, y: 100, w: 140, h: 60, k: 'exe', ab: 'F', t: 'Đĩa local', s: 'chưa có file', d: 'Mỗi map task ghi một file .data cùng một .index (N đoạn theo hash % N). File nằm ở executor của task đó.'},
  e1t: {x: 625, y: 370, w: 160, h: 60, k: 'exe', ab: 'T', t: 'Task slots', s: 'trống', d: 'Task chạy trong executor. Task không biết gì về task khác; mọi trao đổi đi qua file shuffle.'},
  e1d: {x: 830, y: 370, w: 140, h: 60, k: 'exe', ab: 'F', t: 'Đĩa local', s: 'chưa có file', d: 'Mỗi map task ghi một file .data cùng một .index (N đoạn theo hash % N). File nằm ở executor của task đó.'},
  store: {x: 1060, y: 215, w: 170, h: 64, k: 'store', ab: 'S', t: 'Storage', s: 'Parquet, CSV, ...', d: 'Nơi chứa dữ liệu đầu vào. Mỗi task đọc một partition.'},
  web: {x: 10, y: 24, w: 170, h: 52, k: 'client', ab: 'W', t: 'Dịch vụ web', s: 'REST (4.3)', d: 'Chỉ có từ Spark 4.3 (theo release notes, chưa chạy): một dịch vụ web gọi Spark Connect bằng REST endpoint, như gọi một API thông thường.'},
  bi: {x: 10, y: 112, w: 170, h: 52, k: 'client', ab: 'B', t: 'Tableau', s: 'JDBC driver (4.1)', d: 'Tableau là công cụ vẽ biểu đồ và báo cáo. Ở 3.x Tableau đi đường riêng qua Thrift Server. Từ Spark 4.1 (theo release notes, chưa chạy) có JDBC driver chạy trên Spark Connect, nên Tableau và client Python cùng vào một cổng.'},
  conn: {x: 10, y: 200, w: 170, h: 64, k: 'client', ab: 'X', t: 'Spark Connect', s: 'gRPC, plan protobuf', d: 'Chỉ có ở Spark 4.x (chế độ Connect): client gửi plan dạng protobuf qua gRPC, Connect server ở phía driver nhận rồi đưa vào Catalyst. Client không cần JVM.'},
  sds: {x: 1060, y: 420, w: 170, h: 64, k: 'st', ab: 'R', t: 'State Data Source', s: 'đọc state như bảng', d: 'Chỉ có từ Spark 4.0: đọc thư mục state trong checkpoint như một bảng (spark.read.format("statestore")). 3.5.5 báo DATA_SOURCE_NOT_FOUND.'},
  ckpt: {x: 1060, y: 560, w: 170, h: 64, k: 'st', ab: 'K', t: 'Checkpoint', s: 'đĩa bền', d: 'offsets/N ghi trước khi chạy batch, commits/N ghi sau khi xong, state/.../N.delta ghi sổ cộng dồn. Chết giữa chừng thì đọc lại đây để chạy tiếp.'}
};
const O_GROUPS = [['DRIVER', 215, 30, 300, 610], ['EXECUTOR 0', 600, 30, 390, 230], ['EXECUTOR 1', 600, 300, 390, 230]];
/* s: cạnh ra/vào (l r t b); ao/bo: lệch; c: điểm điều khiển tùy chọn; line: thẳng */
const O_EDGES = {
  k1: {a: 'client', b: 'conn', sa: 't', sb: 'b', line: 1},
  kb: {a: 'bi', b: 'conn', sa: 'b', sb: 't', line: 1},
  kw: {a: 'web', b: 'conn', sa: 'r', sb: 'r', c: [[210, 50], [210, 232]]},
  k2: {a: 'conn', b: 'catalyst', sa: 'r', sb: 'l', ao: 8},
  sd: {a: 'ckpt', b: 'sds', sa: 't', sb: 'b', line: 1},
  c1: {a: 'client', b: 'catalyst', sa: 'r', sb: 'l'},
  c2: {a: 'catalyst', b: 'dag', sa: 'b', sb: 't'},
  c3: {a: 'dag', b: 'ts', sa: 'b', sb: 't'},
  cr: {a: 'dag', b: 'client', sa: 'l', sb: 'r', ao: 12, bo: 14},
  c4: {a: 'ts', b: 'e0t', sa: 'r', sb: 'l', ao: -12, bo: -14},
  c5: {a: 'ts', b: 'e1t', sa: 'r', sb: 'l', ao: -12, bo: -14},
  m0: {a: 'e0t', b: 'mot', sa: 'l', sb: 'r', ao: 0, bo: -8},
  m1: {a: 'e1t', b: 'mot', sa: 'l', sb: 'r', ao: 0, bo: 8},
  r0: {a: 'e0t', b: 'ts', sa: 'l', sb: 'r', ao: 14, bo: 12},
  r1: {a: 'e1t', b: 'ts', sa: 'l', sb: 'r', ao: 14, bo: 12},
  w0: {a: 'e0t', b: 'e0d', sa: 'r', sb: 'l', ao: -10, bo: -10, line: 1},
  w1: {a: 'e1t', b: 'e1d', sa: 'r', sb: 'l', ao: -10, bo: -10, line: 1},
  l0: {a: 'e0d', b: 'e0t', sa: 'l', sb: 'r', ao: 10, bo: 10, line: 1},
  l1: {a: 'e1d', b: 'e1t', sa: 'l', sb: 'r', ao: 10, bo: 10, line: 1},
  x01: {a: 'e0d', b: 'e1t', sa: 'b', sb: 't', ao: 0, bo: 30},
  x10: {a: 'e1d', b: 'e0t', sa: 't', sb: 'b', ao: 0, bo: -30},
  s0: {a: 'store', b: 'e0t', sa: 'l', sb: 't', bo: -20},
  s1: {a: 'store', b: 'e1t', sa: 'l', sb: 'b', bo: -20},
  pp: {a: 'e0t', b: 'e1t', sa: 'b', sb: 't', line: 1},
  mq: {a: 'mot', b: 'aqe', sa: 'b', sb: 't', line: 1},
  qd: {a: 'aqe', b: 'dag', sa: 'l', sb: 'l', c: [[190, 500], [190, 200]]},
  tc: {a: 'loop', b: 'catalyst', sa: 'l', sb: 'l', c: [[150, 590], [150, 100]]},
  lp: {a: 'loop', b: 'store', sa: 'r', sb: 'b', ao: -10},
  lk: {a: 'loop', b: 'ckpt', sa: 'r', sb: 'l', ao: 10, bo: 10, line: 1},
  d0: {a: 'e0d', b: 'ckpt', sa: 'r', sb: 'r', ao: -10, bo: -12, c: [[1275, 130], [1275, 575]]},
  d1: {a: 'e1d', b: 'ckpt', sa: 'r', sb: 'r', ao: -10, bo: 12, c: [[1260, 400], [1260, 605]]}
};

/* ---------- kịch bản ---------- */
function batch(aqe, v4) {
  const [E, f] = mk(); let t = 0;
  const X = (a, b) => v4 ? a + ' ' + b : a;
  const T1 = t;
  if (v4) {
    t = f(t, 1.3, 'k1', 'plan protobuf (721 B)', 'v4', {title: '1. Client gửi truy vấn qua Spark Connect (4.x)', text: 'Code chỉ dựng kế hoạch (lazy). Spark 4.x: client có thể là pyspark-client không JVM, gửi plan protobuf qua gRPC (đã chạy trên 4.1.4: plan 721 B); Connect server ở phía driver nhận và đưa vào Catalyst. Chế độ Classic vẫn còn.', act: ['client', 'conn'], set: {client: {s: 'pyspark-client|không JVM'}}}) + .1;
    t = f(t, 1.2, 'k2', 'gRPC vào driver', 'v4', {act: ['conn', 'catalyst']}) + .2;
  } else t = f(t, 1.4, 'c1', 'DataFrame, SQL', 'ctl', {title: '1. Client gửi truy vấn', text: 'Code chỉ dựng kế hoạch (lazy). Action show hoặc collect mới đưa nó sang driver.', act: ['client', 'catalyst']}) + .2;
  const T1b = t;
  if (v4) {
    t = f(t, 1.3, 'kb', 'JDBC (4.1)', 'v4', {title: '1b. Cửa vào khác của Spark Connect (4.x)', text: 'Ngoài client Python, Spark Connect có thêm cửa: Tableau (công cụ vẽ biểu đồ và báo cáo) vào bằng JDBC driver (4.1), một dịch vụ web vào bằng REST (4.3). Cả hai theo release notes, chưa chạy. Ở 3.x Tableau đi đường riêng qua Thrift Server. Mọi cửa dồn về Connect server rồi vào Catalyst như một truy vấn thường.', act: ['bi', 'web', 'conn']});
    f(t - 1.3, 1.3, 'kw', 'REST (4.3)', 'v4');
    t = f(t + .1, 1.0, 'k2', 'vào Catalyst', 'v4') + .2;
  }
  const T2 = t;
  t = f(t, 1.4, 'c2', 'plan vật lý', 'ctl', {title: '2. Catalyst lập plan', text: 'Parse, Analyze, Optimize, Physical. Plan có 2 Exchange và 1 BroadcastExchange nên DAG cắt thành 4 stage (Stage 0 là broadcast bảng stores).' + (v4 ? ' Spark 4.x: ANSI mode bật mặc định, nên một cast sai như CAST(\'N/A\' AS DOUBLE) báo lỗi CAST_INVALID_INPUT thay vì ra NULL (đã chạy trên 4.0.0; 3.5.5 trả NULL). Với SuperMart, plan giống hệt 3.5.5 sau khi chuẩn hóa ID cột.' : ''), set: Object.assign({dag: {s: '4 stage (0 là broadcast)'}}, v4 ? {catalyst: {s: 'ANSI mặc định|plan giống 3.5.5'}} : {})}) + .2;
  const T3 = t;
  t = f(t, 1.2, 'c3', 'Stage 1: 3 task', 'ctl', {title: '3. Stage 1 (map)', text: 'DAGScheduler giao task set cho TaskScheduler.'}) + .2;
  t = f(t, 1.2, 'c4', 'T1.1', 'ctl', {text: 'TaskScheduler chia task cho slot trống: Executor 0 nhận 1 task, Executor 1 nhận 2 (số đo thật).', set: {e0t: {s: '1 task', c: 'on'}}});
  f(t - 1.2, 1.2, 'c5', 'T1.0, T1.2', 'ctl', {set: {e1t: {s: '2 task'}}}); t += .2;
  t = f(t, 1.6, 's0', 'partition p1', 'data', {title: '4. Đọc dữ liệu', text: 'Mỗi task đọc đúng một partition, rồi filter, join stores (đã broadcast) và cộng riêng theo (region, product_id).'});
  f(t - 1.6, 1.6, 's1', 'p0, p2', 'data'); t += .2;
  const T5 = t;
  t = f(t, 1.4, 'w0', 'file 8', 'data', {title: '5. Shuffle write', text: 'Mỗi map task ghi một .data và một .index, chia 4 đoạn theo hash(key) % 4. Executor 1 có file 7 và 9, Executor 0 có file 8.' + (v4 ? ' Spark 4.x cho cùng số liệu như 3.5.5: 3 file Exchange #1 là 186 / 186 / 276 byte (đã chạy trên cả hai).' : ''), set: {e0d: {s: '1 file (8)'}, e1d: {s: '2 file (7, 9)'}}});
  f(t - 1.4, 1.4, 'w1', 'file 7, 9', 'data'); t += .2;
  const T6 = t;
  t = f(t, 1.4, 'm0', 'MapStatus', 'meta', {title: '6. Báo vị trí về driver', text: 'Task báo cho driver: file nào, ở executor nào, mỗi đoạn bao nhiêu byte. Reduce task sẽ hỏi MapOutputTracker thay vì dò các executor.' + (v4 ? ' Spark 4.x (theo release notes, chưa chạy): checksum shuffle dùng CRC32C (4.0) và có thể chạy lại cả stage khi phát hiện đầu ra không tất định (4.1).' : ''), set: {mot: {s: '7,9 ở E1; 8 ở E0'}}});
  f(t - 1.4, 1.4, 'm1', 'MapStatus', 'meta'); t += .2;
  let n2;
  if (aqe) {
    t = f(t, 1.3, 'mq', 'kích thước 172/172/0/304 B', 'meta', {title: '7. AQE nhìn số liệu thật', text: 'Giữa Stage 1 và Stage 2 driver biết tổng 648 B chia 4 partition. Partition nhỏ như vậy không đáng 4 task.', act: ['mot', 'aqe']}) + .2;
    t = f(t, 1.2, 'qd', 'gộp 4 thành 1 partition', 'ctl', {text: 'AQE sửa plan stage sau: 1 task thay vì 4. File đã ghi không đổi, chỉ cách đọc đổi.', set: {dag: {s: 'Stage 2: 1 task'}}}) + .2;
    n2 = 1;
  } else n2 = 4;
  t = f(t, 1.2, 'c3', n2 === 1 ? 'Stage 2: 1 task' : 'Stage 2: 4 task', 'ctl', {title: '8. Stage 2 (reduce, cộng cuối) đọc Exchange #1', text: 'Reduce task k lấy đoạn pk của MỌI file map của Exchange #1.' + (n2 === 1 ? ' AQE chỉ gộp 4 task thành 1; các file Exchange #1 đã ghi vẫn nằm nguyên ở đĩa của hai executor, nên task duy nhất này vẫn phải fetch qua mạng file 7 và 9 từ Executor 1.' : '')}) + .2;
  if (n2 === 1) {
    f(t, 1.2, 'c4', 'T2.0 (vị trí minh họa)', 'ctl', {set: {e0t: {s: '1 task (reduce)'}}}); t += 1.4;
    f(t, 1.6, 'l0', 'Exchange #1 local: file 8', 'data', {text: 'Task hỏi MapOutputTracker rồi đọc: file trên cùng executor đọc từ đĩa local, file ở executor kia fetch qua mạng.'});
    t = f(t, 1.8, 'x10', 'Exchange #1 remote: file 7, 9 (từ Executor 1)', 'data') + .2;
  } else {
    f(t, 1.2, 'c4', 'T2.1, T2.2', 'ctl', {set: {e0t: {s: '2 task'}}});
    t = f(t, 1.2, 'c5', 'T2.0, T2.3', 'ctl', {set: {e1t: {s: '2 task'}}}) + .2;
    f(t, 1.8, 'l0', 'local', 'data', {text: 'Mỗi task đọc đoạn của nó từ cả 3 file: cùng executor thì đọc đĩa local, khác executor thì fetch qua mạng (đường chéo).'});
    f(t, 1.8, 'l1', 'local', 'data'); f(t, 1.8, 'x01', 'remote', 'data');
    t = f(t, 1.8, 'x10', 'remote', 'data') + .2;
  }
  t = f(t, 1.3, 'w0', n2 === 1 ? '1 file, 137 B' : 'shuffle #2', 'data', {title: '9. Shuffle write #2', text: n2 === 1 ? 'Stage 2 ghi Exchange #2: 1 file cho 1 reduce partition.' : 'Stage 2 ghi Exchange #2: 4 file (một file rỗng).', set: {e0d: {s: n2 === 1 ? '+ 1 file (137 B)' : '+ 2 file'}, e1d: {s: n2 === 1 ? '2 file (7, 9)' : '+ 2 file'}}});
  if (n2 !== 1) f(t - 1.3, 1.3, 'w1', 'shuffle #2', 'data');
  t += .1;
  t = f(t, 1.2, 'm0', 'MapStatus', 'meta') + .2;
  t = f(t, 1.2, 'c3', n2 === 1 ? 'Stage 3: 1 task' : 'Stage 3: 4 task', 'ctl', {title: '10. Stage 3 (rank)', text: 'Stage cuối đọc Exchange #2, xếp hạng và chỉ giữ rank nhỏ hơn hoặc bằng 2.'}) + .2;
  f(t, 1.2, 'c4', 'task', 'ctl'); if (n2 !== 1) f(t, 1.2, 'c5', 'task', 'ctl');
  t += 1.4;
  if (n2 === 1) t = f(t, 1.6, 'l0', 'Exchange #2 local: 1 file (137 B)', 'data', {text: 'Exchange #2 chỉ có 1 file và nó nằm trên Executor 0, nơi Stage 2 chạy. Stage 3 cũng chạy ở Executor 0 nên đọc đĩa local, không có file nào ở executor khác để fetch qua mạng.'}) + .2;
  else { f(t, 1.6, 'l0', 'local', 'data', {text: 'Exchange #2 có file ở cả hai executor (mỗi executor giữ file do task Stage 2 của nó ghi), nên task Stage 3 đọc local phần của executor mình và fetch qua mạng phần của executor kia.'}); f(t, 1.6, 'l1', 'local', 'data'); f(t, 1.6, 'x01', 'remote', 'data'); t = f(t, 1.6, 'x10', 'remote', 'data') + .2; }
  t = f(t, 1.3, 'r0', '4 dòng', 'res', {title: '11. Kết quả về driver', text: 'Stage cuối không ghi shuffle; task gửi kết quả về TaskScheduler.', set: {e0t: {s: 'xong'}, e1t: {s: 'xong'}}}) + .1;
  t = f(t, 1.2, 'c3', 'stage xong', 'res', {rev: 1}) + .1;
  f(t, 1.4, 'cr', '4 dòng', 'res', {title: '12. Trả về client', text: 'Bac Sua 33, Bac Banh 11, Nam Banh 20, Nam Sua 19. ' + (n2 === 1 ? 'Với AQE: 6 task thay vì 12.' : 'Không AQE: 12 task.') + (v4 ? ' Spark 4.x cho cùng số task (AQE: 3, 1, 1 và 1 task broadcast) và cùng 4 dòng như 3.5.5 (đã chạy trên cả hai): khung Parse đến Shuffle không đổi, 4.x thêm ở rìa (client, kiểu dữ liệu, ANSI, nền tảng Scala 2.13 và JDK 17, độ tin cậy shuffle). Small-data single-task (4.3, opt-in) không đổi plan SuperMart.' : ''), set: {client: {s: '4 dòng', c: 'ok'}}});
  const badges = v4 ? [
    {n: 'client', text: 'pyspark-client, không JVM', at: T1}, {n: 'conn', text: 'Spark Connect (4.x)', at: T1},
    {n: 'bi', text: 'JDBC 4.1', at: T1b, rn: 1}, {n: 'web', text: 'REST 4.3', at: T1b, rn: 1},
    {n: 'catalyst', text: 'ANSI mặc định', at: T2}, {n: 'dag', text: 'single-task 4.3: plan không đổi', at: T2},
    {n: 'e0t', text: 'Scala 2.13 · JDK 17', at: T3}, {n: 'e1t', text: 'Scala 2.13 · JDK 17', at: T3},
    {n: 'e0d', text: 'checksum CRC32C (4.0)', at: T5, rn: 1}, {n: 'e1d', text: 'checksum CRC32C (4.0)', at: T5, rn: 1},
    {n: 'mot', text: 'checksum so đầu ra, retry cả stage (4.1)', at: T6, rn: 1}
  ] : [];
  return {E, lab: {}, dim: ['loop', 'ckpt'].concat(aqe ? [] : ['aqe']), init: {}, badges, hide: v4 ? ['sds'] : ['conn', 'sds', 'bi', 'web'], ribbon: v4 ? 'SPARK 4.x' : ''};
}
function stream(v4) {
  const [E, f] = mk(); let t = 0;
  const X = (a, b) => v4 ? a + ' ' + b : a;
  t = f(t, 1.2, 'lp', 'latestOffset: có gì mới?', 'meta', {title: '1. Trigger rỗng', text: 'Mỗi trigger driver tự hỏi nguồn. Chưa có file nên bỏ qua: khoảng 5 ms, không tạo batch, không tốn batch id.' + (v4 ? ' Spark 4.x vẫn như 3.5.5: driver tự hỏi, nguồn không báo ngược (đã chạy 4.0.0; release notes 4.1 đến 4.3 không đề cập thay đổi).' : ''), act: ['loop', 'store']});
  t = f(t, 1.0, 'lp', 'không có gì', 'meta', {rev: 1}) + .6;
  t = f(t, .1, null, '', 'meta', {title: '2. Cửa hàng ghi file mới', text: 'batch0.json xuất hiện trong thư mục nguồn. Nguồn không báo ngược cho driver; driver chỉ biết ở trigger sau.', act: ['store'], set: {store: {s: 'batch0.json mới', c: 'on'}}}) + 1.4;
  t = f(t, 1.2, 'lp', 'latestOffset: có file mới', 'meta', {title: '3. Trigger thấy dữ liệu', text: 'Trigger sau, driver thấy batch0.json: tạo batch 0.'});
  t = f(t, 1.0, 'lp', 'batch0.json', 'meta', {rev: 1}) + .2;
  t = f(t, 1.3, 'lk', 'offsets/0', 'meta', {title: '4. Ghi offsets trước khi chạy', text: 'walCommit: ghi offsets/0 vào checkpoint TRƯỚC khi chạy. Nếu chết giữa chừng, lần sau chạy lại đúng các file này.', set: {ckpt: {s: 'offsets/0'}}}) + .2;
  const S5 = t;
  t = f(t, 1.3, 'tc', 'lập plan (có StateStoreRestore/Save)', 'ctl', {title: '5. Lập plan và chạy', text: 'Plan của truy vấn streaming có thêm StateStoreRestore và StateStoreSave quanh phép cộng cuối.' + (v4 ? ' Hình dạng plan giữ nguyên ở 4.0.0, chỉ nhãn lý do của Exchange rõ hơn: 3.5.5 ghi ENSURE_REQUIREMENTS, 4.0.0 ghi REQUIRED_BY_STATEFUL_OPERATOR (đã chạy).' : '')}) + .1;
  t = f(t, 1.0, 'c2', 'plan', 'ctl') + .1;
  t = f(t, 1.0, 'c3', 'Stage map', 'ctl') + .1;
  f(t, 1.0, 'c4', 'task', 'ctl'); t = f(t, 1.0, 'c5', 'task', 'ctl') + .1;
  f(t, 1.5, 's0', 'batch0.json', 'data', {title: '6. Đọc file, cộng riêng, shuffle', text: 'Giống batch: đọc, cộng riêng theo region, ghi shuffle, báo MapStatus.'}); t = f(t, 1.5, 's1', 'batch0.json', 'data') + .1;
  f(t, 1.2, 'w0', 'shuffle', 'data', {set: {e0d: {s: 'shuffle + sổ'}, e1d: {s: 'shuffle + sổ'}}}); t = f(t, 1.2, 'w1', 'shuffle', 'data') + .1;
  f(t, 1.2, 'm0', 'MapStatus', 'meta', {text: 'Mỗi map task báo MapStatus (file shuffle nằm ở executor nào, mỗi đoạn bao nhiêu byte) về MapOutputTracker. Trong streaming mỗi batch vẫn có Exchange nên MapOutputTracker vẫn làm việc như batch.'}); t = f(t, 1.2, 'm1', 'MapStatus', 'meta', {set: {mot: {s: 'file shuffle của batch này'}}}) + .2;
  f(t, 1.2, 'm0', 'MapStatus', 'meta'); t = f(t, 1.2, 'm1', 'MapStatus', 'meta') + .2;
  f(t, 1.0, 'm0', 'file shuffle ở đâu?', 'meta', {rev: 1, title: '7. Stage reduce hỏi MapOutputTracker rồi đọc sổ cũ, cộng, ghi sổ mới', text: 'Reduce task hỏi MapOutputTracker file shuffle nằm ở đâu, rồi lấy đoạn của mình; sau đó StateStoreRestore đọc sổ (khởi đầu 0), cộng, StateStoreSave ghi sổ: Bac 15, Nam 7.'}); t = f(t, 1.0, 'm1', 'file shuffle ở đâu?', 'meta', {rev: 1}) + .1;
  f(t, 1.5, 'x01', 'shuffle read', 'data', {set: {e0t: {s: 'cộng với sổ'}}});
  t = f(t, 1.5, 'x10', 'shuffle read', 'data') + .1;
  f(t, 1.3, 'l0', 'đọc sổ', 'data'); t = f(t, 1.3, 'l1', 'đọc sổ', 'data') + .1;
  const S8 = t;
  f(t, 1.3, 'd0', 'state/0/0/1.delta', 'meta', {title: '8. Sổ ghi ra checkpoint', text: 'Mỗi batch mỗi phần state ghi một file .delta ra đĩa bền.' + (v4 ? ' Spark 4.x thêm state/0/_metadata (siêu dữ liệu mô tả toán tử state, đã thấy trên 4.0.0; 3.5.5 không có). Nhờ nó State Data Source (4.0) đọc được state như một bảng: Bac 44 trực tiếp, trong khi 3.5.5 báo DATA_SOURCE_NOT_FOUND.' : ''), set: {ckpt: {s: v4 ? 'offsets/0, state 1.delta, _metadata' : 'offsets/0, state 1.delta'}}}); t = f(t, 1.3, 'd1', 'state/0/1/1.delta', 'meta') + .2;
  t = f(t, 1.3, 'r0', 'Bac 15, Nam 7', 'res', {title: '9. Kết quả ra sink', text: 'Kết quả của batch đi ra màn hình giám đốc.', set: {client: {s: 'Bac 15, Nam 7', c: 'ok'}}}) + .1;
  t = f(t, 1.2, 'cr', 'Bac 15, Nam 7', 'res') + .2;
  t = f(t, 1.3, 'lk', 'commits/0', 'meta', {title: '10. Ghi commits sau khi xong', text: 'commitOffsets: ghi commits/0. Có offsets/0 mà thiếu commits/0 nghĩa là batch 0 chưa xong và sẽ chạy lại.', set: {ckpt: {s: 'offsets/0, commits/0'}}}) + .8;
  const S11 = t;
  t = f(t, 1.2, 'lp', 'batch1.json', 'meta', {title: '11. Batch kế tiếp', text: 'Chu trình lặp lại: hỏi nguồn, ghi offsets/1, chạy, cộng vào sổ cũ (15 thành 30 và 7 thành 30), ghi delta, ghi commits/1.' + (v4 ? ' Độ trễ đo thật ở trigger 2 s: 0,62 đến 2,47 giây (4.0.0) so với 0,84 đến 2,67 giây (3.5.5) vì micro-batch bị chặn dưới bởi nhịp trigger. Theo release notes (chưa chạy): Real-time Mode (4.1 stateless, 4.3 stateful) cho độ trễ cỡ 100 ms; AQE cho streaming không state (4.1); transformWithState (4.0) cho nhiều biến state có timer và TTL.' : ''), act: ['loop', 'store'], set: {store: {s: 'batch1.json'}}}) + .1;
  t = f(t, 1.0, 'lk', 'offsets/1', 'meta') + .1;
  f(t, 1.3, 'c4', 'task', 'ctl'); t = f(t, 1.3, 'c5', 'task', 'ctl') + .1;
  f(t, 1.3, 'l0', 'sổ 15 cộng thêm', 'data'); t = f(t, 1.3, 'l1', 'sổ 7 cộng thêm', 'data') + .1;
  f(t, 1.2, 'd0', '2.delta', 'meta'); t = f(t, 1.2, 'd1', '2.delta', 'meta') + .1;
  t = f(t, 1.3, 'r0', 'Bac 30, Nam 30', 'res', {set: {client: {s: 'Bac 30, Nam 30', c: 'ok'}}}) + .1;
  t = f(t, 1.2, 'cr', 'Bac 30, Nam 30', 'res') + .1;
  t = f(t, 1.2, 'lk', 'commits/1', 'meta', {set: {ckpt: {s: 'offsets 0,1; commits 0,1'}}}) + .6;
  const S12 = t;
  if (v4) f(t, 1.6, 'sd', 'state thành bảng: Bac 30, Nam 30', 'v4', {title: '12. Đọc state như một bảng (4.x)', text: 'State Data Source (4.0, đã chạy): spark.read.format("statestore") đọc thư mục state trong checkpoint ra bảng, ở batch 1 cho Bac 30, Nam 30 khớp kết quả sink. Spark 3.5.5 báo DATA_SOURCE_NOT_FOUND; muốn xem state phải tự đọc file .delta.', act: ['ckpt', 'sds'], set: {sds: {s: 'Bac 30, Nam 30', c: 'ok'}}});
  const badges = v4 ? [
    {n: 'catalyst', text: 'REQUIRED_BY_STATEFUL_OPERATOR', at: S5},
    {n: 'ckpt', text: 'state/0/_metadata (4.0)', at: S8},
    {n: 'e0d', text: 'transformWithState (4.0)', at: S11, rn: 1},
    {n: 'sds', text: 'chỉ có từ 4.0', at: S12}
  ] : [];
  return {E, lab: {client: {t: 'Màn hình (sink)', s: 'chưa có số'}, store: {t: 'Thư mục nguồn', s: 'chưa có file'}, e0d: {t: 'Đĩa + sổ'}, e1d: {t: 'Đĩa + sổ'}}, dim: ['aqe'], init: {}, badges, hide: v4 ? ['conn', 'bi', 'web'] : ['conn', 'sds', 'bi', 'web'], ribbon: v4 ? 'SPARK 4.x' : ''};
}

const KLAB = {client: {t: 'Client, màn hình', s: 'chưa chạy'}, store: {t: 'Kafka: topic orders', s: 'partition 0, 1'}, e0d: {t: 'Đĩa + sổ'}, e1d: {t: 'Đĩa + sổ'}};
/* Micro-batch với nguồn Kafka: offset cuối được chốt trước, task đọc đúng khoảng rồi kết thúc. */
function kmb(v4) {
  const [E, f] = mk(); let t = 0;
  t = f(t, 1.4, 'c1', 'start(): truy vấn Kafka + checkpointLocation', 'ctl', {title: '0. Lần đầu: client gửi truy vấn bằng start()', text: 'Client gọi writeStream.start(): gửi sang driver truy vấn có readStream.format("kafka") cùng các option (kafka.bootstrap.servers, subscribe, startingOffsets) và checkpointLocation. Các option này nằm trong plan nên Catalyst biết nguồn là Kafka. Chạy lần đầu chưa có checkpoint nên điểm bắt đầu lấy từ startingOffsets (mặc định latest, theo hiểu biết về nguồn Kafka, chưa kiểm chứng); các batch sau lấy từ checkpoint; khởi động lại sau sự cố cũng đọc checkpoint.', act: ['client', 'catalyst'], set: {client: {s: 'readStream kafka|start()'}, ckpt: {s: 'chưa có checkpoint'}}}) + .3;
  t = f(t, 1.2, 'lp', 'latestOffset: Kafka tới đâu?', 'meta', {title: '1. Driver hỏi Kafka offset mới nhất', text: 'Mỗi trigger driver chủ động hỏi Kafka. Kafka trả lời "tới offset 109". Khoảng cần đọc xác định từ đây.', act: ['loop', 'store'], set: {loop: {s: 'batch N bắt đầu'}}});
  t = f(t, 1.0, 'lp', 'tới offset 109', 'meta', {rev: 1}) + .2;
  t = f(t, 1.3, 'lk', 'offsets/N = [100..109] (chốt trước)', 'meta', {title: '2. Chốt khoảng đọc vào checkpoint', text: 'Ghi offsets/N = [100..109] TRƯỚC khi chạy. Offset cuối cố định: task không cần tự biết có dữ liệu mới; chạy lại sau sự cố đọc đúng khoảng này.', set: {ckpt: {s: 'offsets/N: 100..109'}}}) + .2;
  t = f(t, 1.3, 'tc', 'lập plan (mỗi lô)', 'ctl', {title: '3. Lập plan, dựng DAG, giao task: mỗi lô', text: 'Mỗi lô lặp lại: lập plan, dựng DAG, tạo job, giao task. Chi phí cố định của mỗi lô, cỡ trăm mili giây trở lên.', act: ['catalyst', 'dag', 'ts']}) + .1;
  t = f(t, 1.0, 'c3', 'Stage 1, Stage 2', 'ctl') + .1;
  f(t, 1.0, 'c4', 'task', 'ctl'); t = f(t, 1.0, 'c5', 'task', 'ctl', {set: {e0t: {s: 'đọc 100..109'}, e1t: {s: 'đọc 100..109'}}}) + .2;
  f(t, 1.4, 's0', 'đọc đúng 100..109', 'data', {title: '4. Task đọc đúng khoảng đã chốt rồi kết thúc', text: 'Task đọc đúng khoảng của partition mình, cộng riêng, ghi file shuffle; Stage sau chỉ bắt đầu khi Stage này xong. Sau đó task KẾT THÚC.'}); t = f(t, 1.4, 's1', 'đọc đúng 100..109', 'data') + .1;
  f(t, 1.2, 'w0', 'shuffle', 'data', {set: {e0d: {s: 'shuffle + sổ'}, e1d: {s: 'shuffle + sổ'}}}); t = f(t, 1.2, 'w1', 'shuffle', 'data') + .1;
  f(t, 1.0, 'm0', 'MapStatus', 'meta', {text: 'Task báo MapStatus về MapOutputTracker: file shuffle của lô này ở đâu.'}); t = f(t, 1.0, 'm1', 'MapStatus', 'meta', {set: {mot: {s: 'file shuffle của lô này'}}}) + .1;
  f(t, 1.0, 'm0', 'file shuffle ở đâu?', 'meta', {rev: 1, text: 'Stage 2 hỏi MapOutputTracker rồi đọc file shuffle (chỉ sau khi Stage 1 xong).'}); t = f(t, 1.0, 'm1', 'file shuffle ở đâu?', 'meta', {rev: 1}) + .1;
  f(t, 1.3, 'x01', 'shuffle read', 'data', {text: 'Stage 2 đọc file shuffle (chỉ sau khi Stage 1 xong), cộng vào sổ.'}); t = f(t, 1.3, 'x10', 'shuffle read', 'data') + .2;
  t = f(t, 1.3, 'r0', 'Bac 17, Nam 5', 'res', {title: '5. Kết quả ra sink', text: 'Bắc 17, Nam 5 ra màn hình.', set: {client: {s: 'Bac 17, Nam 5', c: 'ok'}, e0t: {s: 'đã kết thúc'}, e1t: {s: 'đã kết thúc'}}}) + .1;
  t = f(t, 1.1, 'cr', 'Bac 17, Nam 5', 'res') + .2;
  t = f(t, 1.2, 'lk', 'commits/N', 'meta', {title: '6. Ghi commits, xong lô', text: 'commits/N ghi sau khi xong. Task đã kết thúc; không còn gì chạy cho tới trigger kế tiếp.', set: {ckpt: {s: 'offsets/N, commits/N'}, loop: {s: 'chờ trigger'}}}) + .5;
  t = f(t, .1, null, '', 'ctl', {title: '7. Hóa đơn tới giữa hai trigger phải chờ', text: 'Hóa đơn offset 110 vào Kafka ngay sau khi lô kết thúc. Không task nào đang chạy để nhận; nó chờ trigger kế tiếp (tới 2 giây trong lab).', act: ['store', 'loop'], set: {store: {s: 'offset 110 mới tới|(chờ trigger)'}}}) + 1.8;
  f(t, 1.2, 'lp', 'trigger: Kafka tới 110', 'meta', {title: '8. Trigger kế tiếp: lặp lại từ đầu', text: 'Driver hỏi Kafka, chốt offsets/N+1, lập plan, dựng DAG... Độ trễ của hóa đơn 110 = thời gian chờ trigger + thời gian chạy lô, đo ở lab 0,62 đến 2,67 giây.', set: {loop: {s: 'batch N+1 bắt đầu'}}});
  return {E, lab: KLAB, dim: ['aqe'], init: {}, hide: v4 ? ['sds', 'conn', 'bi', 'web'] : ['conn', 'sds', 'bi', 'web'], ...v4x({v4}, [])};
}
/* Real-time Mode: dựng plan một lần, task chạy liên tục, hai stage đồng thời. */
function rtm() {
  const [E, f] = mk(); let t = 0;
  t = f(t, 1.4, 'c1', 'start(): truy vấn Kafka + checkpointLocation', 'ctl', {title: '0. Lần đầu: client gửi truy vấn bằng start()', text: 'Client gọi writeStream.start(): gửi sang driver truy vấn có readStream.format("kafka") cùng các option (kafka.bootstrap.servers, subscribe, startingOffsets) và checkpointLocation. Các option này nằm trong plan nên Catalyst biết nguồn là Kafka. Chạy lần đầu chưa có checkpoint nên điểm bắt đầu lấy từ startingOffsets (mặc định latest, theo hiểu biết về nguồn Kafka, chưa kiểm chứng); các batch sau lấy từ checkpoint; khởi động lại sau sự cố cũng đọc checkpoint. Với Real-time Mode chỉ đổi trigger; phần còn lại của truy vấn giữ nguyên.', act: ['client', 'catalyst'], set: {client: {s: 'readStream kafka|start()'}, ckpt: {s: 'chưa có checkpoint'}}}) + .3;
  t = f(t, 1.2, 'lp', 'startingOffsets = earliest', 'meta', {title: '1. Chọn điểm bắt đầu của batch dài đầu tiên', text: 'Chưa có checkpoint nên driver lấy điểm bắt đầu từ startingOffsets (earliest = offset 100 của topic), không đọc checkpoint. Khác micro-batch, không có offset cuối được chốt trước.', act: ['loop', 'store'], set: {loop: {s: 'batch dài (cỡ 5 phút)'}}});
  t = f(t, 1.0, 'lp', 'offset 100', 'meta', {rev: 1, set: {ckpt: {s: 'bắt đầu từ 100'}}}) + .2;
  const S1 = t;
  t = f(t, 1.3, 'tc', 'lập plan (một lần)', 'ctl', {title: '2. Lập plan, dựng DAG, giao task: MỘT LẦN', text: 'Việc nặng chỉ làm ở đầu batch dài, không làm mỗi 100 ms. Task của CẢ HAI STAGE được giao cùng lúc.', act: ['catalyst', 'dag', 'ts', 'e0t', 'e1t']}) + .1;
  t = f(t, 1.0, 'c3', 'cả hai stage', 'ctl') + .1;
  f(t, 1.0, 'c4', 'task Stage 1', 'ctl'); t = f(t, 1.0, 'c5', 'task Stage 2', 'ctl', {set: {e0t: {s: 'chạy liên tục|(consumer Kafka)'}, e1t: {s: 'chạy liên tục|(nhận dòng từ Stage 1)'}}}) + .3;
  const S3 = t;
  const rec = (t0, tag, lab, st) => {
    f(t0, .8, 's0', tag + ' ' + lab, 'data');
    f(t0 + .8, .8, 'pp', tag, 'data');
    f(t0 + 1.6, .5, 'w1', tag, 'data', {set: {e1d: {s: st}}});
    f(t0 + 2.1, .5, 'r1', tag, 'res');
    return f(t0 + 2.6, .6, 'cr', st, 'res', {set: {client: {s: st, c: 'ok'}}});
  };
  f(t, .1, null, '', 'data', {title: '3. Hóa đơn #1 tới Kafka: đi ngay, không chờ trigger', text: 'Hóa đơn #1 (Bắc +7) vào Kafka. Task Stage 1 đang poll nên đọc ngay, đẩy thẳng sang task Stage 2 (pipelined shuffle), cộng vào sổ và ra màn hình. Minh họa: 1,10 s tới, 1,15 s Stage 1 đọc, 1,20 s ra màn hình (cỡ 100 ms), không có chu trình lập plan nào xen vào.', act: ['store', 'e0t', 'e1t'], set: {store: {s: 'hóa đơn #1'}}});
  rec(t, '#1', 'Bắc +7', 'Bac 7');
  const t1 = t + 1.0;
  f(t1, .1, null, '', 'data', {title: '4. Hóa đơn #2 vào khi #1 chưa ra hết: hai stage đồng thời', text: 'Hóa đơn #2 (Nam +5) vào ngay khi #1 còn ở Stage 2: hai stage cùng bận, không stage nào chờ stage kia xong. Micro-batch thì Stage 2 chỉ bắt đầu sau khi Stage 1 ghi xong file shuffle.', act: ['e0t', 'e1t'], set: {store: {s: 'hóa đơn #2'}}});
  rec(t1, '#2', 'Nam +5', 'Bac 7, Nam 5');
  const S3b = t1 + 2.9;
  f(t1 + 2.9, 1.3, 'w1', 'rev, lastSeen, timer 30 phút', 'v4', {title: '4b. Stage 2 giữ state bằng transformWithState (4.0)', text: 'Logic của người dùng chạy riêng cho từng khóa với NHIỀU biến state có tên và kiểu: rev (doanh thu), lastSeen (lần cuối có hóa đơn), cùng timer 30 phút và TTL. 3.x chỉ có một đối tượng state và một timeout mỗi khóa (flatMapGroupsWithState). Biến state có kiểu đã chạy trên 4.0.0; timer và TTL theo release notes.', act: ['e1t', 'e1d'], set: {e1t: {s: 'transformWithState|rev, lastSeen, timer'}}});
  t = t1 + 4.4;
  t = f(t, 1.6, null, '', 'ctl', {title: '5. Không có dữ liệu: task vẫn chạy, chờ poll', text: 'Không có hóa đơn nào. Task KHÔNG kết thúc mà chờ poll Kafka. Khi có dòng mới, nó xử lý ngay, không cần trigger hay dựng lại DAG.', act: ['e0t', 'e1t'], set: {e0t: {s: 'chờ poll Kafka|(vẫn chạy)'}, e1t: {s: 'chờ dòng|(vẫn chạy)'}, store: {s: 'trống'}}}) + .3;
  t = f(t, 1.2, 'w1', 'timer 30 phút đến hạn', 'v4', {title: '5b. Timer đến hạn dù không có dữ liệu', text: 'Không có hóa đơn nào nhưng timer 30 phút của khóa Nam đến hạn nên logic của khóa đó chạy: đọc lastSeen từ state và phát cảnh báo. Chính timer kích hoạt, không phải dữ liệu mới. Theo release notes, chưa chạy lab.', act: ['e1t', 'e1d']}) + .1;
  f(t, .6, 'r1', 'cảnh báo', 'res'); t = f(t + .6, .6, 'cr', 'cảnh báo: Nam im lặng 30 phút', 'res', {set: {client: {s: 'cảnh báo: Nam im lặng|30 phút', c: 'ok'}}}) + .4;
  f(t, .1, null, '', 'data', {title: '6. Hóa đơn #3 tới sau một lúc: vẫn đi ngay', text: 'Hóa đơn #3 (Bắc +10) tới sau khoảng lặng. Task vẫn đang chạy nên độ trễ vẫn cỡ trăm mili giây thay vì phải chờ trigger.', act: ['store', 'e0t'], set: {store: {s: 'hóa đơn #3'}}});
  t = rec(t, '#3', 'Bắc +10', 'Bac 17, Nam 5') + .5;
  const S7 = t;
  const S8 = t + 1.3;
  t = f(t, .1, null, '', 'ctl', {title: '7. Trong lúc chạy, vị trí đọc nằm trong bộ nhớ task', text: 'Vị trí đọc (mỗi partition đã tới offset nào) nằm trong consumer của task, CHƯA vào checkpoint. Nếu truy vấn chết bây giờ, khởi động lại đọc từ điểm chốt gần nhất (suy luận từ thiết kế).', act: ['e0t', 'ckpt']}) + 1.2;
  f(t, 1.2, 'd0', 'state delta (nhịp batch dài)', 'meta', {title: '8. Hết batch dài: chốt offset và state', text: 'Cuối batch dài mới chốt: ghi state vào checkpoint, ghi offset đã tới (ví dụ 112) và commits. Checkpoint thưa theo nhịp batch dài, không theo từng dòng. State ghi kèm checksum từng dòng (4.2) và snapshot hỏng được tự dựng lại từ changelog (4.1): độ bền state store, theo release notes.', set: {ckpt: {s: 'state delta + checksum; đã tới 112'}}}); t = f(t, 1.2, 'd1', 'state delta', 'meta') + .2;
  t = f(t, 1.2, 'lk', 'ghi offset 112 và commits', 'meta', {set: {ckpt: {s: 'đã tới 112; commits'}}}) + .5;
  const S8b = t;
  t = f(t, 1.6, 'sd', 'đọc state như bảng: Bac 17, Nam 5', 'v4', {title: '8b. Đọc state bằng State Data Source (4.0)', text: 'Từ 4.0, spark.read.format("statestore") đọc state trong checkpoint như một bảng, kể cả với truy vấn transformWithState (thêm stateVarName để chọn biến). Không cần dừng truy vấn. 3.5.5 báo DATA_SOURCE_NOT_FOUND. Đã chạy trên 4.0.0 với state của luồng file.', act: ['sds', 'ckpt'], set: {sds: {s: 'Bac 17, Nam 5|biến rev, lastSeen'}}}) + .5;
  f(t, 1.0, 'lk', 'bắt đầu từ 112', 'meta', {rev: 1, title: '9. Batch dài kế tiếp: lần này đọc checkpoint', text: 'Từ batch dài thứ hai, driver đọc checkpoint (offset 112 đã chốt) làm điểm bắt đầu, không dùng startingOffsets nữa; khởi động lại sau sự cố cũng như vậy. Rồi lặp lại: một lần lập plan, task chạy liên tục.', set: {loop: {s: 'batch dài kế tiếp'}}});
  return {E, lab: Object.assign({}, KLAB, {e0t: {t: 'Stage 1 task'}, e1t: {t: 'Stage 2 task'}}), dim: ['mot', 'aqe'], init: {}, hide: ['conn', 'bi', 'web'], badges: [{n: 'loop', text: 'batch dài: dựng plan một lần', at: S1, rn: 1}, {n: 'store', text: 'đặt tên nguồn (4.2)', at: S1, rn: 1}, {n: 'dag', text: 'giao task cho cả hai stage một lần', at: S1 + 1, rn: 1}, {n: 'e0t', text: 'task chạy liên tục', at: S3, rn: 1}, {n: 'e1t', text: 'transformWithState (4.0)', at: S3b, rn: 1}, {n: 'e1d', text: 'row checksum, snapshot repair (4.1 đến 4.2)', at: S8, rn: 1}, {n: 'ckpt', text: 'chốt theo nhịp batch dài', at: S7, rn: 1}, {n: 'sds', text: 'State Data Source (4.0)', at: S8b}], ribbon: 'SPARK 4.x'};
}
function fail() {
  const [E, f] = mk(); let t = 0;
  t = f(t, 1.3, 'c3', 'Stage 2', 'ctl', {title: '1. Stage 2 đang chạy bình thường', text: 'Minh họa theo cơ chế mô tả ở N7 (chưa chạy lab mô phỏng executor chết). Hai stage map đã xong, file shuffle nằm ở cả hai executor.', act: ['dag', 'ts']}) + .2;
  t = f(t, 1.2, 'c4', 'T2.1', 'ctl', {set: {e0t: {s: '1 task reduce'}}}) + .2;
  t = f(t, 1.5, 'l0', 'local', 'data');
  t = f(t, .1, null, '', 'fail', {title: '2. Executor 1 chết', text: 'Executor 1 mất, kéo theo file shuffle 7 và 9 trên đĩa của nó.', act: ['e1t', 'e1d'], set: {e1t: {s: 'MẤT', c: 'dead'}, e1d: {s: 'MẤT file 7, 9', c: 'dead'}}}) + 1.0;
  t = f(t, 1.4, 'x10', 'fetch file 7, 9', 'fail', {title: '3. Fetch thất bại', text: 'Reduce task trên Executor 0 hỏi MapOutputTracker, tới Executor 1 lấy đoạn thì không còn ai trả lời.', stop: .55}) + .2;
  t = f(t, 1.2, 'r0', 'FetchFailed', 'fail', {title: '4. Báo lỗi về driver', text: 'Task báo FetchFailed, không phải lỗi của chính task.'}) + .1;
  t = f(t, 1.2, 'c3', 'stage 2 hỏng: mất file map', 'fail', {rev: 1, text: 'DAGScheduler biết lỗi là do dữ liệu đầu vào của stage bị mất, nên phải chạy lại phần đã sinh ra nó.'}) + .2;
  t = f(t, 1.0, null, '', 'meta', {title: '5. Xóa vị trí đã mất', text: 'Driver xóa các MapStatus của Executor 1: file 7 và 9 không còn nơi nào để lấy.', act: ['mot'], set: {mot: {s: 'mất file 7, 9'}}}) + .6;
  t = f(t, 1.2, 'c3', 'chạy lại T1.0, T1.2', 'ctl', {title: '6. Chạy lại đúng phần bị mất', text: 'Chỉ chạy lại map task sinh ra file mất (T1.0, T1.2), không chạy lại T1.1. Với đầu ra không tất định thì phải chạy lại cả stage (N7).'}) + .1;
  t = f(t, 1.2, 'c4', 'T1.0, T1.2', 'ctl', {set: {e0t: {s: 'chạy lại 2 task'}}}) + .2;
  t = f(t, 1.5, 's0', 'p0, p2', 'data');
  t = f(t, 1.3, 'w0', 'file 7, 9 (mới)', 'data', {set: {e0d: {s: 'file 7, 8, 9'}}}) + .1;
  t = f(t, 1.2, 'm0', 'MapStatus mới', 'meta', {set: {mot: {s: '7, 8, 9 đều ở E0'}}}) + .2;
  t = f(t, 1.4, 'l0', 'local: cả 3 file', 'data', {title: '7. Stage 2 chạy lại, ra kết quả', text: 'Lần này mọi file đều ở Executor 0 nên đọc từ đĩa local. Kết quả vẫn là 4 dòng đúng.'}) + .2;
  t = f(t, 1.3, 'r0', '4 dòng', 'res') + .1;
  f(t, 1.3, 'cr', '4 dòng', 'res', {set: {client: {s: '4 dòng', c: 'ok'}}});
  return {E, lab: {}, dim: ['aqe', 'loop', 'ckpt'], init: {e1t: {s: '2 task đã xong'}, e1d: {s: '2 file (7, 9)'}, e0d: {s: '1 file (8)'}, mot: {s: '7,9 ở E1; 8 ở E0'}}, hide: ['conn', 'sds', 'bi', 'web']};
}


const SPEC = {
  title: 'Kiến trúc Spark: tổng quan chuyển động',
  lead: 'Các thành phần của Spark nằm cố định trên sơ đồ; gói dữ liệu và lệnh điều khiển chạy dọc các đường nối đúng như luồng SuperMart trong <code>03-core-flow</code>. Chọn kịch bản, bấm Chạy, kéo thanh thời gian để tua, bấm vào một thành phần để xem nó làm gì.',
  W: 1300, H: 690, groups: O_GROUPS, nodes: O_NODES, edges: O_EDGES,
  options: [{id: 'aqe', label: 'AQE', for: ['batch']}, {id: 'v4', label: 'Spark 4.x', on: false, for: ['batch', 'stream', 'kafka']}],
  scenarios: [
    {id: 'batch', label: 'Batch', build: o => batch(o.aqe, o.v4),
      tables: ['orders', 'stores'],
    query: BQ,
    purpose: 'Cho thấy một truy vấn đi từ client tới kết quả trên toàn bộ kiến trúc: ai lập plan, ai chia stage và task, dữ liệu đi đâu giữa hai executor, và driver biết vị trí file shuffle nhờ đâu. Bật/tắt AQE để thấy số task đổi từ 12 xuống 6.',
      data: ['orders: 12 hóa đơn, chia 3 partition đầu vào (đọc từ Storage)', 'stores: bảng nhỏ, broadcast ở Stage 0', 'Truy vấn: doanh thu theo (region, product_id), giữ rank ≤ 2 mỗi region', '4 partition shuffle; 2 executor (số đo thật)', 'Kết quả: 4 dòng (Bac Sua 33, Bac Banh 11, Nam Banh 20, Nam Sua 19)']},
    {id: 'stream', label: 'Streaming với file', build: o => stream(o.v4),
      tables: ['ordersS', 'stores'],
    query: SQ,
    purpose: 'Cùng truy vấn nhưng chạy dài hạn: driver tự hỏi nguồn theo từng trigger, ghi offsets trước và commits sau mỗi batch, sổ cộng dồn nằm trong state store và được ghi ra checkpoint. Cho thấy những thành phần chỉ có ở streaming (vòng trigger, checkpoint, state).',
      data: ['Nguồn: các file hóa đơn batch0.json, batch1.json (mỗi file là một partition P0, P1)', 'Truy vấn: doanh thu cộng dồn theo region', 'Kết quả: Bac 15, Nam 7 sau batch 0; Bac 30, Nam 30 sau batch 1 (rồi 44 và 43)', 'Checkpoint: offsets/N, commits/N, state .delta']},
    {id: 'kafka', label: 'Streaming với Kafka', build: o => o.v4 ? rtm() : kmb(false),
      tables: ['ordersS', 'stores'],
    query: KQ,
    purpose: o => o.v4 ? 'Streaming với Kafka, Spark 4.x: Real-time Mode. Không phải micro-batch 100 ms: driver dựng plan và giao task MỘT LẦN cho cả batch dài; hai stage chạy đồng thời; task giữ consumer Kafka và xử lý từng dòng ngay khi đến, đẩy qua shuffle theo luồng; checkpoint theo nhịp batch dài. Cơ chế theo release notes và kiến thức nền, chưa chạy lab; thời gian trên sơ đồ là minh họa. Chỉ có ý nghĩa với nguồn đọc liên tục như Kafka.' : 'Streaming với Kafka, Spark 3.x: micro-batch. Driver hỏi Kafka offset mới nhất rồi CHỐT TRƯỚC khoảng cần đọc vào offsets/N; mỗi lô lập plan, dựng DAG, giao task; task đọc đúng khoảng đó rồi kết thúc. Hóa đơn tới giữa hai trigger phải chờ, đó là lý do độ trễ bị chặn dưới bởi trigger.',
      data: o => o.v4
      ? ['Nguồn: Kafka topic orders (minh họa); batch dài cỡ 5 phút (cấu hình được)', 'Hóa đơn: Bắc +7, Nam +5, Bắc +10; sổ cuối: Bắc 17, Nam 5', 'Độ trễ cỡ 100 ms là số của nhà cung cấp (Apache cỡ 100 ms; Databricks P99 dưới 150 ms); repo chưa có số đo', 'Real-time Mode: 4.1 stateless, 4.3 stateful; chưa chạy lab, cơ chế theo release notes và kiến thức nền', 'Kèm các điểm 4.x quanh state: transformWithState, timer, State Data Source, độ bền state store, đặt tên nguồn']
      : ['Nguồn: Kafka topic orders, partition 0 và 1 (minh họa); khoảng chốt 100..109', 'Trình tự pha là số đo thật ở kịch bản nguồn file; thời gian trên sơ đồ là minh họa', 'Độ trễ đo thật ở trigger 2 giây: 0,62 đến 2,47 giây (4.0.0), 0,84 đến 2,67 giây (3.5.5)']},
    {id: 'fail', label: 'Executor chết', build: () => fail(),
      tables: ['orders', 'stores'],
    query: BQ,
    purpose: 'Cho thấy kiến trúc chịu lỗi thế nào khi một executor mất giữa chừng: reduce task báo FetchFailed, driver xóa vị trí đã mất rồi chỉ chạy lại map task sinh ra file mất. Minh họa theo cơ chế mô tả ở N7, chưa chạy lab mô phỏng.',
      data: ['Executor 1 giữ file shuffle 7 và 9 (từ T1.0, T1.2); Executor 0 giữ file 8', 'Stage 2 đang đọc shuffle #1', 'Sau khi chạy lại: cả 3 file ở Executor 0, kết quả vẫn 4 dòng']}
  ]
};
SPEC.scenarios.forEach(sc => {
  const base = sc.data, note = {batch: 'Đang xem theo Spark 4.x: số liệu (file shuffle, số task, kết quả) giống 3.5.5; khác ở client (Connect, không JVM), ANSI mặc định, nền tảng (Scala 2.13, JDK 17); CRC32C và retry cả stage theo release notes.', stream: 'Đang xem theo Spark 4.x: thêm state/0/_metadata và State Data Source, nhãn lý do Exchange khác; driver vẫn tự hỏi nguồn; Real-time Mode và AQE streaming theo release notes.'}[sc.id];
  if (note) sc.data = o => base.concat(o.v4 ? [note] : []);
});

/* ---------- giải thích các lựa chọn ---------- */
SPEC.options[0].hint = on => on ? 'Ô AQE đang sáng: bấm vào để xem nó quyết định gì giữa Stage 1 và Stage 2 (số task giảm từ 12 xuống 6).' : 'Ô AQE đang mờ vì không tham gia: Stage 2 và Stage 3 chạy 4 task mỗi stage. Bật để thấy bước AQE.';
SPEC.options[0].info = () => ({
  intro: 'AQE (Adaptive Query Execution) cho driver sửa plan của stage sau dựa trên kích thước thật mà stage trước vừa ghi. Mặc định bật từ 3.2. Số liệu dưới đây là số đo thật trên SuperMart (lab aqe.py).',
  rows: [
    ['Task Stage 2', '4 task', '1 task: 4 partition (172 / 172 / 0 / 304 B) gộp thành 1 nhóm 648 B', 'run'],
    ['Task Stage 3', '4 task, 3 task rỗng', '1 task', 'run'],
    ['Tổng số task', '12', '6 (Stage 1: 3, Stage 2: 1, Stage 3: 1, cộng 1 task broadcast)', 'run'],
    ['File Exchange #2', '4 file (một file rỗng)', '1 file, 137 B', 'run'],
    ['Dòng ghi qua Exchange #2', '5', '4: một task thấy đủ hai khóa của Nam nên WindowGroupLimit cắt được (Nam, Nuoc, 4)', 'run'],
    ['Cách Stage 3 đọc dữ liệu', 'file nằm ở cả hai executor: đọc local phần của mình, fetch qua mạng phần còn lại', 'chỉ 1 file, nằm cùng executor với task: đọc local, không có gì để fetch', ''],
    ['Trên sơ đồ', 'nút AQE mờ, không có bước nào cho nó', 'nút AQE sáng; có bước "AQE nhìn số liệu thật" giữa Stage 1 và Stage 2', '']
  ],
  watch: [
    'AQE không đổi file shuffle đã ghi (3 file 186 / 186 / 276 B vẫn y nguyên); nó chỉ đổi cách các task phía sau đọc chúng.',
    'Stage 1 luôn 3 task: lúc đó chưa có số liệu thật nào để AQE quyết định.',
    'Gộp hết về 1 task là vì dữ liệu mẫu chỉ 648 B so với mục tiêu mặc định 64 MB. Với dữ liệu lớn, AQE chỉ gộp các partition nhỏ liền kề, không dồn hết.',
    'Vị trí task Stage 2 và Stage 3 khi bật AQE chưa đo; sơ đồ đặt cả hai ở Executor 0 (minh họa).',
    'Với nguồn Parquet có thống kê kích thước, plan có thể đã là broadcast ngay từ đầu; khi đó AQE không có gì để đổi join.'
  ]
});
SPEC.options[1].info = name => name === 'kafka' ? {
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
} : name === 'stream' ? {
  intro: 'Chọn Spark 4.x để xem những chỗ truy vấn streaming SuperMart khác 3.x. Phần lõi (vòng trigger, offsets trước, commits sau, sổ state) không đổi; khác biệt nằm ở rìa. Mỗi dòng ghi rõ là đã chạy hay theo release notes.',
  offHead: 'Spark 3.x (3.5.5)', onHead: 'Spark 4.x',
  rows: [
    ['Phát hiện dữ liệu', 'driver tự hỏi nguồn theo trigger', 'giống hệt (4.0.0); release notes 4.1 đến 4.3 không đề cập thay đổi', 'run'],
    ['Nhãn lý do của Exchange', 'ENSURE_REQUIREMENTS', 'REQUIRED_BY_STATEFUL_OPERATOR (plan giữ nguyên hình dạng)', 'run'],
    ['Checkpoint state', 'state/0/<phần>/N.delta', 'thêm state/0/_metadata', 'run'],
    ['Xem state', 'không có; format("statestore") báo DATA_SOURCE_NOT_FOUND', 'State Data Source: đọc state như bảng (Bac 44, Nam 43)', 'run'],
    ['Độ trễ ở trigger 2 s', '0,84 đến 2,67 giây', '0,62 đến 2,47 giây', 'run'],
    ['Logic state tự viết', 'flatMapGroupsWithState (một ô state, một timeout)', 'transformWithState (nhiều biến state có kiểu); kết quả cộng đã chạy, timer và TTL theo release notes', 'rn'],
    ['Độ trễ cỡ 100 ms', 'không (micro-batch)', 'Real-time Mode chỉ có ý nghĩa với nguồn Kafka: xem kịch bản "Streaming với Kafka", bật Spark 4.x', 'rn'],
    ['AQE cho streaming', 'không áp dụng', 'AQE cho streaming không state (4.1)', 'rn']
  ],
  watch: [
    'Vòng trigger, offsets, commits, state giống nhau giữa 3.x và 4.x. Phần 4.x hiện thành nút State Data Source ở cuối kịch bản, huy hiệu cam trên Catalyst, Checkpoint, Vòng trigger (liền = đã chạy, nét đứt vàng = theo release notes).',
    'Với nguồn FILE, 4.x không khác 3.x ở phần lõi (đã đo); Real-time Mode chỉ có ý nghĩa khi nguồn đọc liên tục như Kafka (kịch bản Real-time Mode), nguồn file có hỗ trợ hay không chưa kiểm chứng.',
    'Micro-batch luôn bị chặn dưới bởi nhịp trigger, nên 4.0 nhanh hơn chỉ vài trăm mili giây là do chạy từng batch, không phải đổi cơ chế.',
    'Các mục "theo release notes" chưa được tái hiện bằng lab trong repo này.'
  ]
} : {
  intro: 'Chọn Spark 4.x để xem truy vấn SuperMart batch khác gì so với 3.x. Điểm quan trọng: khung Parse, Analyze, Optimize, Physical, DAG, Stage, Task, Shuffle KHÔNG đổi; số liệu thật giống hệt giữa 3.5.5 và 4.0.0.',
  offHead: 'Spark 3.x (3.5.5)', onHead: 'Spark 4.x',
  rows: [
    ['Client', 'Classic: client cùng JVM với driver', 'có thể là pyspark-client không JVM, gửi plan protobuf 721 B qua Spark Connect', 'run'],
    ['Cửa vào khác', 'Tableau đi đường riêng qua Thrift Server', 'Tableau vào bằng JDBC driver trên Connect (4.1) và dịch vụ web vào bằng REST (4.3): cùng cổng với client Python', 'rn'],
    ['Cast sai (ANSI)', 'ANSI tắt: CAST(\'N/A\' AS DOUBLE) ra NULL', 'ANSI bật mặc định: báo lỗi CAST_INVALID_INPUT', 'run'],
    ['File shuffle Exchange #1', '186 / 186 / 276 byte', 'giống hệt', 'run'],
    ['Số task và kết quả', '12 task (AQE tắt) hoặc 6 (AQE bật); 4 dòng', 'giống hệt', 'run'],
    ['Plan SuperMart', 'giống nhau sau khi chuẩn hóa ID cột', 'giống nhau', 'run'],
    ['Nền tảng trong image', 'Scala 2.12, Java 11', 'Scala 2.13, Java 17 (4.0), Java 21 (4.1 trở đi)', 'run'],
    ['Độ tin cậy shuffle', 'checksum shuffle (3.2)', 'CRC32C (4.0); chạy lại cả stage khi đầu ra không tất định (4.1)', 'rn'],
    ['Small-data single-task', 'không có', '4.3, opt-in, điều kiện hẹp; plan SuperMart không đổi', 'run']
  ],
  watch: [
    'Bật 4.x không đổi xương sống: gói tin Catalyst đến Shuffle chạy như cũ. Phần 4.x hiện ra thành nút Spark Connect, huy hiệu cam trên thành phần liên quan (liền = đã chạy, nét đứt vàng = theo release notes) và chữ "SPARK 4.x" góc phải.',
    '4.x thêm tính năng ở rìa (client, kiểu dữ liệu, ANSI, nền tảng, độ tin cậy) chứ không thay xương sống của flow.',
    'Cột "Spark 4.x" ghi nhãn "đã chạy" hay "theo release notes"; chỉ nhãn "đã chạy" là đã tái hiện trên image spark-lab.',
    'Kịch bản "Executor chết" không đổi theo 4.x trong sơ đồ này vì các cải tiến N7 chỉ có theo release notes.'
  ]
};
