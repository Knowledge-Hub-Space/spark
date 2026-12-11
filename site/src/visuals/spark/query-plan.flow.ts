import { defineFlow } from "@docframes/flow/validate"

const src = (section: string) => [{ label: `docs/03-core-flow.md ${section}` }]

export const queryPlanFlow = defineFlow({
  schemaVersion: 1,
  id: "query-plan",
  title: "Từ câu hỏi tới stage",
  summary: "Driver đổi một câu truy vấn thành việc cho máy làm qua những bước nào. Chưa có hóa đơn nào di chuyển.",
  diagram: "query-plan",
  steps: [
    {
      kind: "problem",
      label: "Code chỉ nói muốn gì",
      body: "Bạn viết `filter`, `join`, `groupBy`, rồi xếp hạng. Không dòng nào nói đọc file ra sao, join bằng cách nào, chạy mấy task.\n\nSpark ghi lại ý định đó thành một cây, gọi là **logical plan**. Đọc từ lá lên: bảng, lọc, ghép, cộng, xếp hạng.",
      state: { lit: ["scan", "stores", "filter", "join", "final", "window"], dim: "rest" },
      claim: "measured",
      sources: src("1.2"),
    },
    {
      kind: "concept",
      label: "Analyze: gắn tên với cột thật",
      body: "Driver tra Catalog để biết mỗi bảng có cột gì, kiểu gì. Mỗi cột nhận một mã riêng như `store_id#8`, `amount#10`.\n\nCó mã rồi thì các bước sau di chuyển biểu thức trong cây mà không nhầm hai cột trùng tên. Sai tên cột hoặc sai kiểu bị báo ngay ở đây.",
      state: { lit: ["scan", "stores"], dim: "rest", say: [{ target: "scan", text: "store_id#8, amount#10" }] },
      claim: "measured",
      sources: src("1.2"),
    },
    {
      kind: "optimize",
      label: "Optimize: lọc sớm hơn",
      body: "Catalyst viết lại cây mà không đổi kết quả. Trước hết nó thêm `isnotnull`: khóa NULL không bao giờ khớp trong inner join, nên bỏ luôn từ đầu.\n\nĐiều kiện ngày cũng được đẩy xuống lúc đọc file. Với Parquet, Spark xem min và max của từng row group để bỏ qua nhóm không thể khớp. Với 12 hóa đơn thì chưa bỏ được nhóm nào.",
      state: { lit: ["filter", "scan", "stores"], dim: "rest", say: [{ target: "filter", text: "isnotnull(store_id)" }] },
      claim: "measured",
      sources: src("1.3"),
    },
    {
      kind: "optimize",
      label: "Optimize: bớt cột, bớt dòng",
      body: "**Column pruning:** `order_id` không được dùng nên không đọc. Sau khi lọc ngày, chỉ còn 3 cột đi tiếp.\n\n**WindowGroupLimit:** Catalyst thấy bạn chỉ lấy hạng 1 và 2, nên chèn một bước cắt bớt **trước** khi shuffle.",
      state: { lit: ["scan", "limit"], dim: "rest", say: [{ target: "scan", text: "bỏ order_id" }, { target: "limit", text: "mới được thêm" }] },
      facts: [{ label: "Cột của orders", value: "5" }, { label: "Cột đi tiếp", value: "3" }],
      claim: "measured",
      sources: src("1.3"),
    },
    {
      kind: "mechanics",
      label: "Physical plan: chọn cách làm",
      body: "Giờ mới tới thuật toán. `stores` là file nhỏ, dưới ngưỡng `autoBroadcastJoinThreshold`, nên Spark chọn **BroadcastHashJoin**: phát cả bảng cho mỗi executor, hóa đơn không phải shuffle để join.\n\nPhép cộng tách làm hai: **partial_sum** trong từng task, rồi **sum** sau khi gom.",
      state: { lit: ["stores", "join", "partial", "final"], packets: ["stores->join"], dim: "rest" },
      claim: "measured",
      sources: src("1.4"),
    },
    {
      kind: "mechanics",
      label: "Physical plan: chèn hai Exchange",
      body: "Cộng theo `(region, product_id)` cần mọi dòng cùng khóa về một chỗ. Xếp hạng theo `region` lại cần mọi món của một khu vực về một chỗ, nên phải chia lại theo khóa khác.\n\nMỗi lần \"về một chỗ\" là một **Exchange**, tức một lần shuffle. Truy vấn này cần hai.",
      state: { lit: ["exchange-1", "exchange-2"], packets: ["partial->exchange-1", "limit->exchange-2"], dim: "rest" },
      claim: "measured",
      sources: src("1.4"),
    },
    {
      kind: "result",
      label: "Cắt thành stage",
      body: "DAGScheduler cắt plan tại mỗi Exchange. Các bước không cần shuffle được gộp chung, mỗi task làm liền một mạch.\n\nStage đọc file có số task bằng số input partition: 3 file, 3 task. Stage sau Exchange lấy theo `spark.sql.shuffle.partitions`, lab đặt 4. Thêm 1 task đọc `stores` là 12.",
      state: { lit: ["stage-1", "stage-2", "stage-3", "stores"], found: ["window"] },
      facts: [{ label: "Stage", value: "3 + 1" }, { label: "Task", value: "3 + 4 + 4 + 1" }],
      claim: "measured",
      sources: src("1.5"),
    },
  ],
})
