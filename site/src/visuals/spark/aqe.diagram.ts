import { defineDiagram } from "@docframes/diagram/validate"

/** The AQE loop on the SuperMart query. Source: docs/03-core-flow.md 1.10. */
export const aqeLoop = defineDiagram({
  schemaVersion: 1,
  id: "aqe-loop",
  title: "AQE dừng giữa các stage để nhìn số thật",
  layout: { mode: "grid" },
  groups: [
    { id: "driver", label: "Driver" },
    { id: "executors", label: "Executor" },
  ],
  nodes: [
    { id: "decide-a", kind: "concept", label: "Quyết định A", sublabel: "sau Stage 1", emphasis: true, group: "driver", pos: { col: 1.6, row: 0 }, explanation: "Nhận kích thước thật của 4 ngăn Exchange #1: 172, 172, 0, 304 byte. Gộp thành 1 partition." },
    { id: "decide-b", kind: "concept", label: "Quyết định B", sublabel: "sau Stage 2", emphasis: true, group: "driver", pos: { col: 4, row: 0 }, explanation: "Nhận kích thước Exchange #2: 137 byte, một file. Gộp 4 partition thành 1." },
    { id: "stage-1", kind: "compute", label: "Stage 1", sublabel: "3 task", group: "executors", pos: { col: 0, row: 1.6 }, explanation: "Chạy như khi tắt AQE. Lúc này chưa có số liệu nào để dựa vào." },
    { id: "exchange-1", kind: "queue", label: "Exchange #1", sublabel: "648 B, 4 ngăn", icon: "shuffle", group: "executors", pos: { col: 1.1, row: 1.6 }, explanation: "Ba file đã ghi xong, vẫn chia 4 ngăn. AQE không đụng tới chúng." },
    { id: "stage-2", kind: "compute", label: "Stage 2", sublabel: "4 task thành 1", group: "executors", pos: { col: 2.4, row: 1.6 }, explanation: "Một task đọc cả 4 đoạn của cả 3 file: 462 byte tại chỗ, 186 byte qua mạng." },
    { id: "exchange-2", kind: "queue", label: "Exchange #2", sublabel: "137 B, 1 file", icon: "shuffle", group: "executors", pos: { col: 3.5, row: 1.6 }, explanation: "Chỉ một file, 4 dòng. Khi tắt AQE là 4 file với 5 dòng." },
    { id: "stage-3", kind: "compute", label: "Stage 3", sublabel: "4 task thành 1", group: "executors", pos: { col: 4.8, row: 1.6 }, explanation: "Đọc 137 byte, xếp hạng và trả 4 dòng đáp án." },
  ],
  edges: [
    { from: "stage-1", to: "exchange-1", variant: "data" },
    { from: "exchange-1", to: "decide-a", label: "kích thước", variant: "control", fromSide: "top", toSide: "left" },
    { from: "decide-a", to: "stage-2", label: "plan mới", variant: "control", fromSide: "right", toSide: "top" },
    { from: "exchange-1", to: "stage-2", variant: "data" },
    { from: "stage-2", to: "exchange-2", variant: "data" },
    { from: "exchange-2", to: "decide-b", label: "kích thước", variant: "control", fromSide: "top", toSide: "left" },
    { from: "decide-b", to: "stage-3", label: "plan mới", variant: "control", fromSide: "right", toSide: "top" },
    { from: "exchange-2", to: "stage-3", variant: "data" },
  ],
})
