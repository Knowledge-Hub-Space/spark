const BQ = `q = (orders.filter("order_date >= '2026-10-01'")
     .join(stores, "store_id")
     .groupBy("region", "product_id")
     .agg(F.sum("amount").alias("revenue"))
     .withColumn("rk", F.row_number().over(
         Window.partitionBy("region").orderBy(F.desc("revenue"))))
     .filter("rk <= 2"))
q.show()   # action: lúc này mới chạy`;
const CONN = `# Spark Connect (4.x): client chỉ gửi plan qua gRPC
spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
`;
/* Chi tiết: từ code đến plan (Parse, Analyze, Optimize, Physical) và client Classic so với Connect. */
const SPEC = {
  title: 'Chi tiết: từ truy vấn đến plan',
  lead: 'Bên trong driver, truy vấn đi qua bốn bước biến đổi thành plan vật lý rồi mới thành stage. Gói tin là <b>cây plan</b> ở từng dạng. Bật "Spark Connect" để thấy client tách khỏi driver như Spark 4.x (client không cần JVM). Nội dung theo mục 1.1 đến 1.4 và N1 của <code>03-core-flow</code>.',
  W: 1300, H: 600,
  groups: [['CLIENT', 15, 120, 190, 400], ['DRIVER', 230, 30, 1050, 540]],
  nodes: {
    client: {x: 30, y: 180, w: 160, h: 72, k: 'client', ab: 'C', t: 'Client', s: 'code, SQL|(Python, Scala, SQL)', d: 'Nơi viết truy vấn. Mọi transformation (filter, join, groupBy) chỉ dựng cây; chỉ action (show, collect) mới gửi đi. Với Spark Connect, client có thể là tiến trình Python không có JVM.'},
    parser: {x: 260, y: 110, w: 190, h: 72, k: 'drv', ab: 'P', t: 'Parser', s: 'SQL, DataFrame|Unresolved Logical Plan', d: 'Biến chuỗi SQL hoặc lời gọi DataFrame thành cây logic chưa giải tên. Lúc này chưa biết cột nào thuộc bảng nào, kiểu gì.'},
    analyzer: {x: 480, y: 110, w: 190, h: 72, k: 'drv', ab: 'A', t: 'Analyzer', s: 'giải tên, kiểu|Resolved Logical Plan', d: 'Hỏi Catalog để giải tên bảng, cột và kiểu dữ liệu, chèn phép cast. Từ 4.0 ANSI mode bật mặc định: cast sai báo lỗi thay vì ra NULL (đã chạy trên 3.5.5 và 4.0.0).'},
    optimizer: {x: 700, y: 110, w: 190, h: 72, k: 'drv', ab: 'O', t: 'Optimizer', s: 'đổi cây, giữ kết quả|Optimized Logical Plan', d: 'Chạy các lô luật: đẩy filter sát nguồn, cắt cột thừa, gộp phép, WindowGroupLimit (3.5) cắt dòng trước shuffle #2. Plan mới cho cùng kết quả nhưng ít việc hơn.'},
    planner: {x: 920, y: 110, w: 190, h: 72, k: 'drv', ab: 'S', t: 'SparkPlanner', s: 'chọn cách chạy|Physical Plan', d: 'Chọn thuật toán cho từng phép (broadcast hay sort-merge join, hash hay sort aggregate) và chèn Exchange ở chỗ cần phân phối lại dữ liệu. Với AQE bật, plan được bọc trong AdaptiveSparkPlan.'},
    dag: {x: 1100, y: 280, w: 160, h: 72, k: 'drv', ab: 'D', t: 'DAGScheduler', s: 'chờ plan', d: 'Nhận plan vật lý và cắt thành stage tại mỗi Exchange.'},
    catalog: {x: 480, y: 300, w: 190, h: 72, k: 'st', ab: 'K', t: 'Catalog', s: 'bảng, cột, kiểu|kích thước (nếu có)', d: 'Nơi lưu schema của bảng và view. Analyzer tra ở đây để giải tên.'},
    rules: {x: 700, y: 300, w: 190, h: 72, k: 'st', ab: 'R', t: 'Lô luật', s: 'pushdown, pruning|WindowGroupLimit (3.5)', d: 'Danh sách luật tối ưu logic. Luật chạy lặp tới khi cây không đổi nữa.'},
    strat: {x: 920, y: 300, w: 170, h: 72, k: 'st', ab: 'J', t: 'Strategies', s: 'JoinSelection,|Aggregation, ...', d: 'Các chiến lược sinh plan vật lý. JoinSelection chọn broadcast khi một phía nhỏ hơn ngưỡng.'},
    bi: {x: 30, y: 340, w: 160, h: 56, k: 'client', ab: 'B', t: 'Tableau', s: 'JDBC driver (4.1)', d: 'Công cụ báo cáo Tableau vào Spark bằng JDBC driver trên Spark Connect (4.1), cùng cổng gRPC với client Python. Chỉ theo release notes, chưa chạy lab.'},
    web: {x: 30, y: 430, w: 160, h: 56, k: 'client', ab: 'W', t: 'Dịch vụ web', s: 'REST (4.3)', d: 'Dịch vụ web gọi Spark bằng REST trên Spark Connect (4.3). Chỉ theo release notes, chưa chạy lab.'},
    conn: {x: 260, y: 300, w: 190, h: 72, k: 'drv', ab: 'G', t: 'Connect server', s: 'gRPC: nhận plan|(chỉ có với Connect)', d: 'Tầng nhận plan từ client qua gRPC rồi chuyển vào Catalyst. Client chỉ gửi plan dạng protobuf, không chạy Catalyst. Đã chạy trên 4.1.4: client không JVM, plan 721 B.'}
  },
  edges: {
    cp: {a: 'client', b: 'parser', sa: 'r', sb: 'l'},
    cc: {a: 'client', b: 'conn', sa: 'r', sb: 'l', ao: 14},
    kb: {a: 'bi', b: 'conn', sa: 'r', sb: 'l', ao: 0, bo: 10},
    kw: {a: 'web', b: 'conn', sa: 'r', sb: 'l', bo: 24},
    cn: {a: 'conn', b: 'parser', sa: 't', sb: 'b', bo: -30},
    pa: {a: 'parser', b: 'analyzer', sa: 'r', sb: 'l', line: 1},
    ak: {a: 'analyzer', b: 'catalog', sa: 'b', sb: 't', line: 1},
    ao: {a: 'analyzer', b: 'optimizer', sa: 'r', sb: 'l', line: 1},
    ro: {a: 'rules', b: 'optimizer', sa: 't', sb: 'b', line: 1},
    op: {a: 'optimizer', b: 'planner', sa: 'r', sb: 'l', line: 1},
    sp: {a: 'strat', b: 'planner', sa: 't', sb: 'b', line: 1},
    pd: {a: 'planner', b: 'dag', sa: 'r', sb: 't'}
  },
  options: [{id: 'v4', label: 'Spark 4.x', on: false}],
  scenarios: [{
    id: 'plan', label: 'Từ code đến plan',
    tables: ['orders', 'stores'],
    query: o => (o.v4 ? CONN : '') + BQ,
    purpose: 'Giải thích cách một đoạn code thành plan vật lý: mỗi bước biến đổi cây plan và dùng thông tin gì (Catalog, luật, chiến lược). Cũng cho thấy action mới kích hoạt việc chạy (lazy), và với Spark Connect thì client chỉ gửi plan chứ không chạy Catalyst.',
    data: ['Code: đọc orders và stores, filter, join, groupBy (region, product_id), tổng doanh thu, rank theo region, giữ rank ≤ 2', 'Plan đo trên SuperMart: 2 Exchange và 1 BroadcastExchange, 4 stage', 'Kích thước plan gửi qua Connect (4.1.4): 721 B', 'ANSI mặc định từ 4.0 (đã chạy trên 3.5.5 và 4.0.0)'],
    build: o => {
      const [E, f] = mk(); let t = 0;
      t = f(t, .1, null, '', 'ctl', {title: '1. Lazy: chưa có gì chạy', text: 'df.filter(...).join(...).groupBy(...) chỉ dựng cây trong client. Không có dữ liệu nào di chuyển cho tới khi gọi action.', act: ['client'], set: {client: {s: 'dựng cây|(chưa chạy)'}}}) + 1.2;
      if (o.v4) {
        t = f(t, 1.5, 'cc', 'plan protobuf (721 B)', 'ctl', {title: '2. Client gửi plan qua gRPC', text: 'Action show() gửi cây plan (đã đo 721 B trên 4.1.4) tới Connect server. Client Python không cần JVM, driver có thể ở máy khác.', act: ['client', 'conn']}) + .2;
        const T1b = t; f(t, 1.3, 'kb', 'JDBC (4.1)', 'v4', {title: '2b. Cửa vào khác của Connect (4.x)', text: 'Tableau vào bằng JDBC driver (4.1), dịch vụ web vào bằng REST (4.3): cùng Connect server với client Python, nên cùng đường vào Catalyst. Theo release notes, chưa chạy lab.', act: ['bi', 'web', 'conn']}); t = f(t, 1.3, 'kw', 'REST (4.3)', 'v4') + .2;
        t = f(t, 1.3, 'cn', 'plan vào Catalyst', 'ctl', {set: {conn: {s: 'đã nhận plan|chuyển cho Catalyst'}}}) + .2;
      } else {
        t = f(t, 1.5, 'cp', 'DataFrame, SQL', 'ctl', {title: '2. Action gửi truy vấn sang driver', text: 'Ở chế độ Classic, client và driver cùng một JVM: Catalyst chạy ngay trong tiến trình của client.', act: ['client', 'parser']}) + .2;
      }
      t = f(t, 1.4, 'pa', 'Unresolved plan', 'ctl', {title: '3. Parse', text: 'Parser dựng cây logic chưa giải tên: chưa biết cột region thuộc bảng nào, kiểu gì.', set: {parser: {s: 'xong'}}}) + .2;
      f(t, 1.0, 'ak', 'orders? stores?', 'meta', {title: '4. Analyze', text: 'Analyzer hỏi Catalog để giải tên bảng, cột và kiểu, chèn cast. Từ 4.0 ANSI mặc định: cast sai báo lỗi thay vì ra NULL.'});
      t = f(t + 1.0, 1.0, 'ak', 'schema, kiểu', 'meta', {rev: 1}) + .1;
      t = f(t, 1.3, 'ao', 'Resolved plan', 'ctl', {set: {analyzer: {s: 'đã giải tên, kiểu|cột và cast đã rõ'}}}) + .2;
      f(t, 1.0, 'ro', 'luật tối ưu', 'meta', {title: '5. Optimize', text: 'Đẩy filter xuống sát nguồn, cắt cột không dùng, và từ 3.5 thêm WindowGroupLimit để cắt dòng rank lớn hơn 2 ngay trước shuffle #2. Cây đổi nhưng kết quả không đổi.'});
      t = f(t + 1.0, 1.3, 'op', 'Optimized plan', 'ctl', {set: {optimizer: {s: 'filter sát nguồn|WindowGroupLimit'}}}) + .2;
      f(t, 1.0, 'sp', 'chiến lược', 'meta', {title: '6. Chọn plan vật lý', text: 'SparkPlanner chọn cách chạy: bảng stores nhỏ nên broadcast; groupBy cần phân phối lại nên chèn Exchange. Có 2 Exchange và 1 BroadcastExchange.'});
      t = f(t + 1.0, 1.0, 'pd', 'Physical plan', 'ctl', {set: {planner: {s: '2 Exchange|+ 1 BroadcastExchange'}}}) + .2;
      t = f(t, .1, null, '', 'res', {title: '7. DAG cắt stage tại Exchange', text: 'DAGScheduler cắt tại mỗi Exchange: Stage 0 (broadcast stores), Stage 1 (map), Stage 2, Stage 3. Với AQE bật, plan được bọc trong AdaptiveSparkPlan và có thể đổi sau mỗi stage.', act: ['dag'], set: {dag: {s: '4 stage|(0 broadcast, 1, 2, 3)', c: 'ok'}}});
      return {E, lab: {}, hide: o.v4 ? [] : ['bi', 'web'], dim: o.v4 ? [] : ['conn'], init: {}, ...v4x(o, [{n: 'client', text: 'pyspark-client, không JVM', step: '2.'}, {n: 'conn', text: 'Spark Connect (4.x)', step: '2.'}, {n: 'bi', text: 'JDBC 4.1', step: '2b.', rn: 1}, {n: 'web', text: 'REST 4.3', step: '2b.', rn: 1}, {n: 'analyzer', text: 'ANSI mặc định', step: '4.'}, {n: 'planner', text: 'plan giống 3.5.5', step: '6.'}, {n: 'dag', text: 'single-task 4.3: plan không đổi', step: '7.'}])};
    }
  }]
};

SPEC.options[0].info = () => ({
  intro: 'Tùy chọn này bật cả Spark Connect lẫn các điểm khác của 4.x trong truy vấn. Spark Connect tách client khỏi driver: client chỉ dựng và gửi plan, còn Catalyst chạy ở phía server. Connect có từ 3.4; 4.x làm client nhẹ hơn.',
  offHead: 'Classic', onHead: 'Spark Connect',
  rows: [
    ['Client và driver', 'cùng một JVM', 'tiến trình riêng; client có thể là pyspark-client không JVM (4.x)', 'run'],
    ['Cái client gửi đi', 'không gửi gì: gọi hàm trong cùng tiến trình', 'cây plan dạng protobuf qua gRPC (721 B trên 4.1.4)', 'run'],
    ['Ai chạy Catalyst', 'tiến trình của client (chính là driver)', 'Connect server ở phía driver', ''],
    ['Cast sai (ANSI)', 'ANSI tắt: CAST(\'N/A\' AS DOUBLE) ra NULL', 'ANSI bật mặc định (4.0): báo lỗi CAST_INVALID_INPUT; huy hiệu nằm ở Analyzer', 'run'],
    ['Plan SuperMart', 'như sơ đồ', 'giống nhau sau khi chuẩn hóa ID cột', 'run'],
    ['Trên sơ đồ', 'client nối thẳng vào Parser', 'có thêm nút Connect server giữa client và Parser, huy hiệu cam trên các ô khác biệt', '']
  ],
  watch: [
    'Từ Parser trở đi gói tin đi giống hệt nhau; Connect chỉ thay đoạn từ client vào driver.',
    'Giá trị 721 B là số đo cho truy vấn SuperMart, không phải con số cố định.',
    'Tableau (JDBC 4.1) và dịch vụ web (REST 4.3) là cửa vào khác của cùng Connect server; chỉ theo release notes, huy hiệu đứt vàng.'
  ]
});
