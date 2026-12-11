import { defineDiagram } from "@docframes/diagram/validate"

/** The path of one query, coarse enough to pin versions on. Source: docs/03-core-flow.md 1.1. */
export const sparkPipeline = defineDiagram({
  schemaVersion: 1,
  id: "spark-pipeline",
  title: { vi: "Đường đi của một truy vấn", en: "The path of one query" },
  layout: { mode: "grid" },
  groups: [
    { id: "driver", label: "Driver" },
    { id: "executors", label: "Executors" },
  ],
  nodes: [
    { id: "client", kind: "client", label: "Client", sublabel: "SQL, DataFrame", pos: { col: 0, row: 0 } },
    { id: "analyze", kind: "service", label: "Parse, Analyze", sublabel: { vi: "tên cột, kiểu", en: "names, types" }, group: "driver", pos: { col: 1.2, row: 0 } },
    { id: "optimize", kind: "service", label: "Optimize", sublabel: "Catalyst", group: "driver", pos: { col: 2.2, row: 0 } },
    { id: "physical", kind: "service", label: "Physical plan", sublabel: { vi: "chọn cách join", en: "join strategy" }, group: "driver", pos: { col: 3.2, row: 0 } },
    { id: "aqe", kind: "service", label: "AQE", sublabel: { vi: "sửa plan lúc chạy", en: "re-plan at runtime" }, group: "driver", pos: { col: 4.2, row: 0 } },
    { id: "storage", kind: "storage", label: "Storage", sublabel: "Parquet", pos: { col: 0, row: 1.5 } },
    { id: "scan", kind: "compute", label: "Scan, Filter", sublabel: "Stage 1", group: "executors", pos: { col: 1.2, row: 1.5 } },
    { id: "shuffle", kind: "queue", label: "Shuffle", sublabel: { vi: "file trên đĩa executor", en: "files on executor disks" }, group: "executors", pos: { col: 2.7, row: 1.5 } },
    { id: "reduce", kind: "compute", label: "Aggregate, Rank", sublabel: "Stage 2, 3", group: "executors", pos: { col: 4.2, row: 1.5 } },
  ],
  edges: [
    { from: "client", to: "analyze" },
    { from: "analyze", to: "optimize" },
    { from: "optimize", to: "physical" },
    { from: "physical", to: "aqe", variant: "control" },
    { from: "physical", to: "scan", label: "tasks", variant: "control", fromSide: "bottom", toSide: "top" },
    { from: "storage", to: "scan", variant: "data" },
    { from: "scan", to: "shuffle", variant: "data" },
    { from: "shuffle", to: "reduce", variant: "data" },
    { from: "aqe", to: "reduce", variant: "control", fromSide: "bottom", toSide: "top" },
  ],
})
