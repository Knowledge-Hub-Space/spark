import { defineDiagram } from "@docframes/diagram/validate"

export const sparkArchitecture = defineDiagram({
  schemaVersion: 1,
  id: "spark-architecture",
  title: { vi: "Kiến trúc Spark: ai làm gì", en: "Spark architecture: who does what" },
  description: {
    vi: "Driver lập kế hoạch và giao việc, cluster manager cấp máy, executor chạy task và giữ shuffle file.",
    en: "The driver plans and hands out work, the cluster manager provides machines, executors run tasks and hold shuffle files.",
  },
  layout: { mode: "grid" },
  groups: [{ id: "cluster", label: { vi: "Cụm máy (worker)", en: "Cluster (workers)" } }],
  nodes: [
    {
      id: "client",
      kind: "client",
      label: "Client",
      sublabel: "spark-submit · notebook",
      pos: { col: 0, row: 1 },
      explanation: {
        vi: "Nơi bạn viết code DataFrame/SQL. Ở chế độ Classic, client và driver chạy chung một JVM; với Spark Connect, client gửi plan qua gRPC.",
        en: "Where you write DataFrame/SQL code. In Classic mode the client and driver share one JVM; with Spark Connect the client sends the plan over gRPC.",
      },
    },
    {
      id: "driver",
      kind: "service",
      label: "Driver",
      sublabel: "SparkContext",
      emphasis: true,
      pos: { col: 1, row: 1 },
      drilldown: "spark-driver",
      explanation: {
        vi: "Bộ não của ứng dụng: biến code thành plan, cắt plan thành stage, giao task cho executor và theo dõi shuffle output nằm ở đâu.",
        en: "The brain of the application: turns code into a plan, cuts it into stages, sends tasks to executors and tracks where shuffle output lives.",
      },
    },
    {
      id: "cluster-manager",
      kind: "service",
      label: "Cluster manager",
      sublabel: "YARN · Kubernetes",
      pos: { col: 1, row: 0 },
      explanation: {
        vi: "Chỉ cấp tài nguyên: khởi động executor theo yêu cầu của driver. Không biết gì về dữ liệu hay task.",
        en: "Only provides resources: starts executors when the driver asks. Knows nothing about data or tasks.",
      },
    },
    {
      id: "executor-1",
      kind: "compute",
      label: "Executor 1",
      sublabel: "JVM · task slots",
      group: "cluster",
      pos: { col: 2.4, row: 0.6 },
      explanation: {
        vi: "Một JVM trên worker. Chạy task (mỗi task xử lý một partition), giữ cache và ghi shuffle file ra đĩa local.",
        en: "A JVM on a worker. Runs tasks (one task per partition), keeps cached blocks and writes shuffle files to local disk.",
      },
    },
    {
      id: "executor-2",
      kind: "compute",
      label: "Executor 2",
      sublabel: "JVM · task slots",
      group: "cluster",
      pos: { col: 2.4, row: 1.8 },
      explanation: {
        vi: "Giống executor 1. Reduce task ở đây đọc shuffle file của executor khác qua mạng (remote fetch).",
        en: "Same as executor 1. Reduce tasks here read other executors' shuffle files over the network (remote fetch).",
      },
    },
    {
      id: "storage",
      kind: "storage",
      label: { vi: "Kho dữ liệu", en: "Storage" },
      sublabel: "Parquet · S3 · HDFS",
      pos: { col: 3.6, row: 1.2 },
      explanation: {
        vi: "Nơi dữ liệu đầu vào nằm. Executor đọc trực tiếp từ đây, dữ liệu không đi qua driver.",
        en: "Where input data lives. Executors read it directly; data does not pass through the driver.",
      },
    },
  ],
  edges: [
    { from: "client", to: "driver", label: { vi: "code / plan", en: "code / plan" } },
    { from: "driver", to: "cluster-manager", label: { vi: "xin executor", en: "request executors" }, variant: "control" },
    { from: "cluster-manager", to: "executor-1", label: { vi: "khởi động", en: "launch" }, variant: "control" },
    { from: "driver", to: "executor-1", label: "tasks" },
    { from: "driver", to: "executor-2", label: "tasks" },
    { from: "storage", to: "executor-1", label: { vi: "đọc", en: "read" }, variant: "data", toSide: "right" },
    { from: "storage", to: "executor-2", label: { vi: "đọc", en: "read" }, variant: "data", toSide: "right" },
    { from: "executor-1", to: "executor-2", label: "shuffle fetch", variant: "data", fromSide: "bottom", toSide: "top" },
  ],
})

export const sparkDriver = defineDiagram({
  schemaVersion: 1,
  id: "spark-driver",
  title: { vi: "Bên trong driver", en: "Inside the driver" },
  layout: { mode: "auto", direction: "LR" },
  nodes: [
    { id: "session", kind: "client", label: "SparkSession", sublabel: "DataFrame · SQL" },
    {
      id: "catalyst",
      kind: "concept",
      label: "Catalyst",
      sublabel: "logical → physical",
      explanation: {
        vi: "Parse, phân tích, tối ưu (đẩy filter xuống, cắt cột) rồi chọn thuật toán vật lý: kiểu join, aggregate hai pha, Exchange.",
        en: "Parses, analyzes, optimizes (filter pushdown, column pruning) and picks physical algorithms: join type, two-phase aggregate, Exchange.",
      },
    },
    {
      id: "dag-scheduler",
      kind: "service",
      label: "DAGScheduler",
      sublabel: "stages",
      explanation: {
        vi: "Cắt physical plan thành stage tại mỗi Exchange (ranh giới shuffle). Stage con chỉ chạy khi stage cha xong.",
        en: "Cuts the physical plan into stages at every Exchange (shuffle boundary). A child stage runs only after its parents finish.",
      },
    },
    {
      id: "task-scheduler",
      kind: "service",
      label: "TaskScheduler",
      sublabel: "tasks → slots",
      explanation: {
        vi: "Biến mỗi partition của stage thành một task và giao cho slot trống trên executor, ưu tiên nơi có dữ liệu.",
        en: "Turns each partition of a stage into a task and places it on a free executor slot, preferring data locality.",
      },
    },
    {
      id: "map-output-tracker",
      kind: "storage",
      label: "MapOutputTracker",
      sublabel: { vi: "shuffle nằm đâu", en: "where shuffle lives" },
      explanation: {
        vi: "Sổ ghi: map task nào đã ghi shuffle ở executor nào, mỗi đoạn bao nhiêu byte. Reduce task hỏi ở đây trước khi fetch.",
        en: "The ledger: which map task wrote shuffle output on which executor, and how many bytes per block. Reduce tasks ask here before fetching.",
      },
    },
    {
      id: "aqe",
      kind: "concept",
      label: "AQE",
      sublabel: { vi: "tối ưu lúc chạy", en: "runtime re-plan" },
      explanation: {
        vi: "Sau mỗi stage, dùng số liệu thật (byte mỗi partition) để tối ưu phần còn lại: gộp partition nhỏ, đổi join, tách skew.",
        en: "After each stage, uses real statistics (bytes per partition) to re-plan the rest: coalesce small partitions, switch joins, split skew.",
      },
    },
  ],
  edges: [
    { from: "session", to: "catalyst", label: "plan" },
    { from: "catalyst", to: "dag-scheduler", label: "physical plan" },
    { from: "dag-scheduler", to: "task-scheduler", label: "stages" },
    { from: "map-output-tracker", to: "dag-scheduler", label: "MapStatus", variant: "control" },
    { from: "aqe", to: "catalyst", label: { vi: "thống kê", en: "stats" }, variant: "dashed" },
  ],
})
