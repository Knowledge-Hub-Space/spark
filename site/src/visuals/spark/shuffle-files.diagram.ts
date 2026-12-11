import { defineDiagram } from "@docframes/diagram/validate"

/** Exchange #1 on two real executors. Source: docs/03-core-flow.md 1.7, lab executors.py (Spark 4.0.0, AQE off). */
export const shuffleFiles = defineDiagram({
  schemaVersion: 1,
  id: "shuffle-files",
  title: "Exchange #1 trên hai executor",
  description: "File shuffle nằm trên đĩa của executor đã ghi nó. Số byte là số đo của lab.",
  layout: { mode: "grid" },
  groups: [
    { id: "e1", label: "Executor E1" },
    { id: "e0", label: "Executor E0" },
  ],
  nodes: [
    { id: "tracker", kind: "storage", label: "MapOutputTracker", sublabel: "ở driver", icon: "book", pos: { col: 1.3, row: 0 }, explanation: "Sổ ở driver: file của task nào nằm ở executor nào, mỗi đoạn bao nhiêu byte. Nó không giữ dữ liệu." },
    { id: "m0", kind: "storage", label: "shuffle_0_7_0", sublabel: "Task 1.0 ghi, 186 B", icon: "file-text", group: "e1", pos: { col: 0, row: 1.3 }, explanation: "Đoạn p0 đến p3: 0, 86, 0, 100 byte. File index là [0, 0, 86, 86, 186]." },
    { id: "m2", kind: "storage", label: "shuffle_0_9_0", sublabel: "Task 1.2 ghi, 276 B", icon: "file-text", group: "e1", pos: { col: 0, row: 2.4 }, explanation: "Đoạn p0 đến p3: 86, 86, 0, 104 byte. Có mặt ở cả ba ngăn có dữ liệu." },
    { id: "m1", kind: "storage", label: "shuffle_0_8_0", sublabel: "Task 1.1 ghi, 186 B", icon: "file-text", group: "e0", pos: { col: 0, row: 4 }, explanation: "Đoạn p0 đến p3: 86, 0, 0, 100 byte. File duy nhất của Stage 1 nằm ở E0." },
    { id: "r0", kind: "compute", label: "Task 2.0", sublabel: "đọc ngăn p0", group: "e1", pos: { col: 2.6, row: 1.3 }, explanation: "86 byte đọc từ đĩa E1, 86 byte lấy qua mạng từ E0. Ra (Nam, Banh) = 20." },
    { id: "r3", kind: "compute", label: "Task 2.3", sublabel: "đọc ngăn p3", group: "e1", pos: { col: 2.6, row: 2.4 }, explanation: "204 byte tại chỗ, 100 byte qua mạng. Ra ba nhóm: Bac Sua 33, Nam Sua 19, Nam Nuoc 4." },
    { id: "r1", kind: "compute", label: "Task 2.1", sublabel: "đọc ngăn p1", group: "e0", pos: { col: 2.6, row: 4 }, explanation: "Cả 172 byte đều nằm ở E1, nên phải lấy hết qua mạng. Ra (Bac, Banh) = 11." },
    { id: "r2", kind: "compute", label: "Task 2.2", sublabel: "ngăn p2 rỗng", group: "e0", pos: { col: 2.6, row: 5 }, explanation: "Không khóa nào băm vào ngăn 2. Task vẫn chạy nhưng không có gì để đọc." },
  ],
  edges: [
    { from: "m0", to: "tracker", label: "MapStatus", variant: "control", fromSide: "top", toSide: "left" },
    { from: "tracker", to: "r0", label: "vị trí file", variant: "control", fromSide: "right", toSide: "top" },
    { from: "m2", to: "r0", label: "86", variant: "data" },
    { from: "m1", to: "r0", label: "86", variant: "emphasis" },
    { from: "m0", to: "r3", label: "100", variant: "data" },
    { from: "m2", to: "r3", label: "104", variant: "data" },
    { from: "m1", to: "r3", label: "100", variant: "emphasis" },
    { from: "m0", to: "r1", label: "86", variant: "emphasis" },
    { from: "m2", to: "r1", label: "86", variant: "emphasis" },
  ],
})
