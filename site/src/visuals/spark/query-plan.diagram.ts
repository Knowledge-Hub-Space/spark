import { defineDiagram } from "@docframes/diagram/validate"

/** The physical plan of the SuperMart query, one node per operator. Source: docs/03-core-flow.md 1.2 to 1.5. */
export const queryPlan = defineDiagram({
  schemaVersion: 1,
  id: "query-plan",
  title: "Cây toán tử của truy vấn SuperMart",
  description: "Từ lúc đọc file tới bảng kết quả. Mỗi ô là một toán tử, mỗi khung là một stage.",
  layout: { mode: "grid" },
  groups: [
    { id: "stage-1", label: "Stage 1: 3 task", variant: "stage" },
    { id: "stage-2", label: "Stage 2: 4 task", variant: "stage" },
    { id: "stage-3", label: "Stage 3: 4 task", variant: "stage" },
  ],
  nodes: [
    { id: "stores", kind: "storage", label: "Scan stores", sublabel: "4 dòng, Stage 0", pos: { col: 2, row: 0 }, explanation: "Đọc 2 cột `store_id`, `region`. Kết quả được gom về driver rồi phát cho mọi executor." },
    { id: "scan", kind: "storage", label: "Scan orders", sublabel: "3 file Parquet", group: "stage-1", pos: { col: 0, row: 1.2 }, explanation: "Chỉ đọc 4 cột truy vấn cần. `order_id` không nằm trong danh sách đọc." },
    { id: "filter", kind: "compute", label: "Filter", sublabel: "quý 4, khác NULL", icon: "filter", group: "stage-1", pos: { col: 1, row: 1.2 }, explanation: "`order_date >= 2026-10-01`, kèm hai điều kiện `isnotnull` do Catalyst tự thêm." },
    { id: "join", kind: "compute", label: "BroadcastHashJoin", sublabel: "theo store_id", group: "stage-1", pos: { col: 2, row: 1.2 }, explanation: "Tra khu vực trong bản `stores` nằm sẵn trong bộ nhớ. Hóa đơn không phải đổi chỗ." },
    { id: "partial", kind: "compute", label: "partial_sum", sublabel: "cộng tạm trong task", icon: "calculator", group: "stage-1", pos: { col: 3, row: 1.2 }, explanation: "Cộng trước theo `(region, product_id)` để bớt dòng phải chuyển đi." },
    { id: "exchange-1", kind: "queue", label: "Exchange #1", sublabel: "region, product_id", icon: "shuffle", emphasis: true, pos: { col: 4.2, row: 1.2 }, explanation: "Shuffle lần một: mọi mảnh cùng khóa về cùng một reduce task." },
    { id: "final", kind: "compute", label: "sum", sublabel: "cộng lần cuối", icon: "calculator", group: "stage-2", pos: { col: 4.2, row: 2.6 }, explanation: "Cộng các mảnh cùng khóa lấy từ mọi map task." },
    { id: "limit", kind: "compute", label: "WindowGroupLimit", sublabel: "giữ 2 dòng mỗi region", icon: "list-ordered", group: "stage-2", pos: { col: 3.1, row: 2.6 }, explanation: "Chỉ cần hạng 1 và 2, nên mỗi task giữ tối đa 2 dòng mỗi khu vực trước khi shuffle." },
    { id: "exchange-2", kind: "queue", label: "Exchange #2", sublabel: "region", icon: "shuffle", emphasis: true, pos: { col: 1.9, row: 2.6 }, explanation: "Shuffle lần hai: xếp hạng cần mọi món của một khu vực ở cùng một chỗ." },
    { id: "window", kind: "compute", label: "Window, Filter", sublabel: "row_number, rk <= 2", icon: "list-ordered", group: "stage-3", pos: { col: 0.6, row: 2.6 }, explanation: "Sắp theo `region, revenue DESC`, đánh số rồi giữ hạng 1 và 2." },
  ],
  edges: [
    { from: "stores", to: "join", label: "broadcast", variant: "data", fromSide: "bottom", toSide: "top" },
    { from: "scan", to: "filter", variant: "data" },
    { from: "filter", to: "join", variant: "data" },
    { from: "join", to: "partial", variant: "data" },
    { from: "partial", to: "exchange-1", variant: "data" },
    { from: "exchange-1", to: "final", variant: "data", fromSide: "bottom", toSide: "top" },
    { from: "final", to: "limit", variant: "data", fromSide: "left", toSide: "right" },
    { from: "limit", to: "exchange-2", variant: "data", fromSide: "left", toSide: "right" },
    { from: "exchange-2", to: "window", variant: "data", fromSide: "left", toSide: "right" },
  ],
})
