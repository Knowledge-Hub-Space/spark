import { defineDiagram } from "@docframes/diagram/validate"

/** One micro-batch. Source: docs/03-core-flow.md N9.1 to N9.5. */
export const streamingLoop = defineDiagram({
  schemaVersion: 1,
  id: "streaming-loop",
  title: "Một micro-batch chạm vào những gì",
  layout: { mode: "grid" },
  groups: [{ id: "checkpoint", label: "Checkpoint trên đĩa bền" }],
  nodes: [
    { id: "offsets", kind: "storage", label: "offsets/", sublabel: "sẽ đọc tới đâu", icon: "file-text", group: "checkpoint", pos: { col: 1.2, row: 0 }, explanation: "Ghi TRƯỚC khi chạy đợt. Nhờ vậy khi chạy lại, Spark đọc đúng khoảng cũ." },
    { id: "commits", kind: "storage", label: "commits/", sublabel: "đợt nào đã xong", icon: "file-text", group: "checkpoint", pos: { col: 2.7, row: 0 }, explanation: "Ghi SAU khi đợt chạy xong. Có offsets mà thiếu commits nghĩa là đợt đó dang dở." },
    { id: "driver", kind: "service", label: "Driver", sublabel: "trigger mỗi 2 giây", emphasis: true, pos: { col: 1.95, row: 1.3 }, explanation: "Tự hỏi nguồn theo nhịp trigger. Nguồn không báo ngược về driver." },
    { id: "source", kind: "external", label: "Nguồn", sublabel: "thư mục file", icon: "folder", pos: { col: 0, row: 2.6 }, explanation: "Cửa hàng ghi file vào đây. Đây là nguồn dữ liệu, không phải client." },
    { id: "read", kind: "compute", label: "Đọc, lọc, join", sublabel: "partial_sum", pos: { col: 1.2, row: 2.6 }, explanation: "Giống Stage 1 của truy vấn chạy một lần, nhưng chỉ đọc file mới của đợt." },
    { id: "stateful", kind: "compute", label: "Cộng vào sổ", sublabel: "2 task cố định", pos: { col: 2.7, row: 2.6 }, explanation: "StateStoreRestore đọc tổng cũ, cộng phần mới, StateStoreSave ghi tổng mới." },
    { id: "sink", kind: "client", label: "Màn hình", sublabel: "doanh thu theo khu vực", pos: { col: 4, row: 2.6 }, explanation: "Nơi nhận kết quả của mỗi đợt." },
    { id: "state", kind: "storage", label: "State store", sublabel: "state/, 1 dòng mỗi khu vực", emphasis: true, pos: { col: 2.7, row: 3.8 }, explanation: "Sổ cộng dồn theo khóa. 12 hóa đơn nhưng chỉ 2 dòng: Bac và Nam. Mỗi đợt ghi thêm file delta xuống checkpoint." },
  ],
  edges: [
    { from: "driver", to: "offsets", label: "trước", variant: "control", fromSide: "left", toSide: "bottom" },
    { from: "driver", to: "commits", label: "sau", variant: "control", fromSide: "right", toSide: "bottom" },
    { from: "driver", to: "source", label: "có gì mới?", variant: "control", fromSide: "left", toSide: "top" },
    { from: "driver", to: "read", label: "job", variant: "control", fromSide: "bottom", toSide: "top" },
    { from: "source", to: "read", variant: "data" },
    { from: "read", to: "stateful", label: "shuffle", variant: "data" },
    { from: "stateful", to: "sink", variant: "data" },
    { from: "state", to: "stateful", label: "tổng cũ", variant: "data", fromSide: "left", toSide: "left" },
    { from: "stateful", to: "state", label: "tổng mới", variant: "data", fromSide: "right", toSide: "right" },
  ],
})
