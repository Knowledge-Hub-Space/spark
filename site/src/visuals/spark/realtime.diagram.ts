import { defineDiagram } from "@docframes/diagram/validate"

/** Real-time Mode, 4.1 to 4.3. Source: docs/03-core-flow.md N9.9. Not run in this repo. */
export const realtimeLoop = defineDiagram({
  schemaVersion: 1,
  id: "realtime-loop",
  title: "Real-time Mode: hai stage cùng chạy, không chờ đợt",
  layout: { mode: "grid" },
  groups: [{ id: "running", label: "Chạy suốt batch dài" }],
  nodes: [
    { id: "checkpoint", kind: "storage", label: "Checkpoint", sublabel: "offset và state", icon: "file-text", pos: { col: 3.4, row: 0 }, explanation: "Cho biết batch dài bắt đầu từ đâu. Chỉ được ghi tiếp khi batch dài kết thúc, không ghi theo từng hóa đơn." },
    { id: "driver", kind: "service", label: "Driver", sublabel: "một lần mỗi batch dài", emphasis: true, pos: { col: 1.95, row: 0 }, explanation: "Lập plan và giao task một lần ở đầu batch dài, cỡ phút. Trong lúc batch chạy, nó không phải giao việc cho từng hóa đơn." },
    { id: "source", kind: "queue", label: "Kafka", sublabel: "hóa đơn tới từng cái", pos: { col: 0, row: 1.5 }, explanation: "Nguồn đọc liên tục được. Thư mục file như trong lab không có kiểu đọc này." },
    { id: "read", kind: "compute", label: "Stage 1", sublabel: "đọc, lọc, join", group: "running", pos: { col: 1.2, row: 1.5 }, explanation: "Task giữ kết nối với Kafka và hỏi liên tục. Dòng nào tới thì xử lý rồi đẩy đi ngay." },
    { id: "stateful", kind: "compute", label: "Stage 2", sublabel: "cộng vào sổ", group: "running", pos: { col: 2.7, row: 1.5 }, explanation: "Chạy cùng lúc với Stage 1. Không chờ Stage 1 ghi xong file." },
    { id: "sink", kind: "client", label: "Màn hình", sublabel: "doanh thu theo khu vực", pos: { col: 4.1, row: 1.5 }, explanation: "Số đổi sau mỗi hóa đơn, không phải sau mỗi đợt." },
    { id: "state", kind: "storage", label: "State store", sublabel: "1 dòng mỗi khu vực", pos: { col: 2.7, row: 2.8 }, explanation: "Vẫn là cuốn sổ cộng dồn như micro-batch." },
  ],
  edges: [
    { from: "checkpoint", to: "driver", label: "bắt đầu từ đâu", variant: "control", fromSide: "left", toSide: "right" },
    { from: "driver", to: "read", label: "giao một lần", variant: "control", fromSide: "bottom", toSide: "top" },
    { from: "driver", to: "stateful", label: "giao một lần", variant: "control", fromSide: "bottom", toSide: "top" },
    { from: "source", to: "read", variant: "data" },
    { from: "read", to: "stateful", label: "đẩy thẳng", variant: "data" },
    { from: "stateful", to: "sink", variant: "data" },
    { from: "state", to: "stateful", label: "tổng cũ", variant: "data", fromSide: "left", toSide: "left" },
    { from: "stateful", to: "state", label: "tổng mới", variant: "data", fromSide: "right", toSide: "right" },
    { from: "state", to: "checkpoint", label: "cuối batch dài", variant: "control", fromSide: "bottom", toSide: "bottom" },
  ],
})
