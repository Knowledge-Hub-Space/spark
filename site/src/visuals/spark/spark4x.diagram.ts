import { defineDiagram } from "@docframes/diagram/validate"

/** Spark Connect: many clients, one gate. Source: docs/03-core-flow.md N1. */
export const sparkConnect = defineDiagram({
  schemaVersion: 1,
  id: "spark-connect",
  title: "Spark Connect: client ở ngoài, driver ở trong cụm",
  layout: { mode: "grid" },
  groups: [{ id: "cluster", label: "Cụm Spark" }],
  nodes: [
    { id: "notebook", kind: "client", label: "Notebook", sublabel: "pyspark-client, 4.0", pos: { col: 0, row: 0 }, explanation: "Dựng plan chưa phân giải rồi gửi đi. Lab 4.1.4 xác nhận phía client không có tiến trình JVM." },
    { id: "jdbc", kind: "client", label: "Công cụ báo cáo", sublabel: "JDBC, 4.1", icon: "table", pos: { col: 0, row: 1 }, explanation: "JDBC driver đi qua cùng cổng Connect. Ở 3.x, Tableau đi đường riêng qua Thrift Server." },
    { id: "rest", kind: "client", label: "Dịch vụ web", sublabel: "REST, 4.3", icon: "globe", pos: { col: 0, row: 2 }, explanation: "REST endpoints để xem và theo dõi session, operation qua HTTP." },
    { id: "server", kind: "service", label: "Connect server", sublabel: "trong driver", emphasis: true, group: "cluster", pos: { col: 1.8, row: 1 }, explanation: "Nhận plan qua gRPC, chuyển cho driver, trả kết quả về dạng Arrow." },
    { id: "driver", kind: "service", label: "Driver", sublabel: "Analyze tới DAG", group: "cluster", pos: { col: 3, row: 1 }, explanation: "Làm tiếp từ bước Analyze, giống hệt khi không có Connect." },
    { id: "executors", kind: "compute", label: "Executor", sublabel: "chạy task", group: "cluster", pos: { col: 4.2, row: 1 } },
  ],
  edges: [
    { from: "notebook", to: "server", label: "plan (gRPC)", variant: "data" },
    { from: "jdbc", to: "server", variant: "data" },
    { from: "rest", to: "server", variant: "control" },
    { from: "server", to: "driver" },
    { from: "driver", to: "executors", label: "task", variant: "control" },
  ],
})

/** The four views of lab 07. Source: docs/03-core-flow.md N5. */
export const pipelineGraph = defineDiagram({
  schemaVersion: 1,
  id: "pipeline-graph",
  title: "Đồ thị Spark tự suy ra từ bốn file SQL",
  layout: { mode: "grid" },
  nodes: [
    { id: "orders", kind: "storage", label: "File orders", sublabel: "12 hóa đơn", pos: { col: 0, row: 0.5 } },
    { id: "clean", kind: "compute", label: "orders_clean", sublabel: "10 dòng", emphasis: true, pos: { col: 1.2, row: 0.5 }, explanation: "Lọc quý 4, bỏ đơn 3 và 11. Chạy trước vì hai bảng khác đọc nó." },
    { id: "revenue", kind: "compute", label: "revenue_by_region_product", sublabel: "5 dòng", pos: { col: 2.8, row: 0 }, explanation: "Bac Sua 33, Bac Banh 11, Nam Banh 20, Nam Sua 19, Nam Nuoc 4." },
    { id: "sales", kind: "compute", label: "sales_by_product", sublabel: "3 dòng", pos: { col: 2.8, row: 1 }, explanation: "Banh 31, Nuoc 4, Sua 52. Không phụ thuộc nhánh kia nên chạy cùng lúc." },
    { id: "top2", kind: "compute", label: "top2_by_region", sublabel: "4 dòng", pos: { col: 4.5, row: 0 }, explanation: "Chỉ bắt đầu sau khi revenue_by_region_product xong." },
  ],
  edges: [
    { from: "orders", to: "clean", variant: "data" },
    { from: "clean", to: "revenue", variant: "data" },
    { from: "clean", to: "sales", variant: "data" },
    { from: "revenue", to: "top2", variant: "data" },
  ],
})

/** Where a Python UDF runs. Source: docs/03-core-flow.md N10b. */
export const pythonUdf = defineDiagram({
  schemaVersion: 1,
  id: "python-udf",
  title: "Hàm Python chạy ngoài JVM",
  layout: { mode: "grid" },
  groups: [{ id: "executor", label: "Một executor" }],
  nodes: [
    { id: "before", kind: "compute", label: "Task 1.x", sublabel: "scan, lọc (JVM)", group: "executor", pos: { col: 0, row: 0 } },
    { id: "worker", kind: "external", label: "Python worker", sublabel: "tiến trình riêng", icon: "code", emphasis: true, group: "executor", pos: { col: 1.5, row: 1 }, explanation: "Nơi hàm `fee()` của bạn thật sự chạy. Spark phải đưa dòng sang đây rồi nhận kết quả về." },
    { id: "after", kind: "compute", label: "Task 1.x", sublabel: "join, cộng tạm (JVM)", group: "executor", pos: { col: 3, row: 0 } },
  ],
  edges: [
    { from: "before", to: "worker", label: "pickle hoặc Arrow", variant: "data", fromSide: "bottom", toSide: "left" },
    { from: "worker", to: "after", label: "kết quả", variant: "data", fromSide: "right", toSide: "bottom" },
  ],
})
