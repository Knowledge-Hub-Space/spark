import { defineFlow } from "@docframes/flow/validate"

const src = (section: string) => [{ label: `docs/03-core-flow.md ${section}` }]
const sizes = ["ngăn", "từ Task 1.0", "từ Task 1.1", "từ Task 1.2", "tổng (B)"]

export const aqeFlow = defineFlow({
  schemaVersion: 1,
  id: "aqe-loop",
  title: "Hai lần AQE xen vào truy vấn SuperMart",
  summary: "Spark 4.0.0, 2 executor thật, cấu hình AQE mặc định, shuffle.partitions = 4.",
  diagram: "aqe-loop",
  steps: [
    {
      kind: "problem",
      label: "Số 4 là phỏng đoán",
      body: "Trước khi chạy, Spark định Stage 2 và Stage 3 có 4 task mỗi stage, chỉ vì `spark.sql.shuffle.partitions = 4`. Nó chưa biết dữ liệu to hay nhỏ.\n\nVới 12 hóa đơn, 3 trong 4 task của Stage 3 không có gì để làm.",
      state: { lit: ["stage-2", "stage-3"], dim: "rest" },
      claim: "measured",
      sources: src("1.10"),
    },
    {
      kind: "concept",
      label: "Chạy xong một stage rồi mới nghĩ tiếp",
      body: "**AQE** chạy ở driver. Nó cắt plan tại mỗi Exchange, chạy phần đầu, chờ xong rồi xem số thật.\n\nSố thật có sẵn: mỗi map task vốn đã báo kích thước từng đoạn trong MapStatus. Không phải quét lại dữ liệu.",
      state: { lit: ["stage-1", "exchange-1", "decide-a"], packets: ["stage-1->exchange-1", "exchange-1->decide-a"], dim: "rest" },
      claim: "measured",
      sources: src("1.10.1"),
    },
    {
      kind: "mechanics",
      label: "Quyết định A: cộng kích thước từng ngăn",
      body: "Driver cộng các đoạn cùng ngăn của ba file. Tổng cả bốn ngăn là **648 byte**, trong khi mức nhỏ nhất Spark muốn cho một partition là 1 MB.\n\nVậy gộp cả bốn ngăn cho một task đọc.",
      state: { lit: ["decide-a", "exchange-1"], dim: "rest", say: [{ target: "decide-a", text: "648 B < 1 MB: gộp" }] },
      data: {
        op: "Cộng đoạn cùng ngăn của 3 file",
        at: "decide-a",
        output: { columns: sizes, rows: [{ id: "p0", cells: ["p0", 0, 86, 86, 172] }, { id: "p1", cells: ["p1", 86, 0, 86, 172] }, { id: "p2", cells: ["p2", 0, 0, 0, 0] }, { id: "p3", cells: ["p3", 100, 100, 104, 304] }] },
      },
      claim: "measured",
      sources: src("1.10.2"),
    },
    {
      kind: "mechanics",
      label: "Stage 2 còn một task",
      body: "Một task đọc cả 4 đoạn của cả 3 file. File không bị chia lại, chỉ có **người đọc** thay đổi.\n\nCó lợi thêm: task này thấy đủ mọi dòng, nên `WindowGroupLimit` bỏ được `(Nam, Nuoc, 4)` ngay tại đây. Exchange #2 chỉ ghi 4 dòng thay vì 5.",
      state: { lit: ["decide-a", "stage-2", "exchange-1"], packets: ["decide-a->stage-2", "exchange-1->stage-2"], dim: "rest" },
      facts: [{ label: "Cùng máy", value: "462 B" }, { label: "Qua mạng", value: "186 B" }],
      data: {
        op: "Cộng cuối, giữ 2 dòng mỗi region",
        at: "stage-2",
        input: { columns: ["khu vực", "sản phẩm", "doanh thu"], rows: [{ id: "bs", cells: ["Bac", "Sua", 33] }, { id: "bb", cells: ["Bac", "Banh", 11] }, { id: "nb", cells: ["Nam", "Banh", 20] }, { id: "ns", cells: ["Nam", "Sua", 19] }, { id: "nn", cells: ["Nam", "Nuoc", 4] }] },
        output: { columns: ["khu vực", "sản phẩm", "doanh thu"], rows: [{ id: "bs", cells: ["Bac", "Sua", 33] }, { id: "bb", cells: ["Bac", "Banh", 11] }, { id: "nb", cells: ["Nam", "Banh", 20] }, { id: "ns", cells: ["Nam", "Sua", 19] }] },
      },
      claim: "measured",
      sources: src("1.10.2"),
    },
    {
      kind: "mechanics",
      label: "Quyết định B: lặp lại",
      body: "Stage 2 xong, driver lại xem số thật: Exchange #2 chỉ có một file, **137 byte**. Bốn ngăn lại được gộp thành một.\n\nStage 3 còn một task. Ba task rỗng biến mất.",
      state: { lit: ["exchange-2", "decide-b", "stage-3"], packets: ["exchange-2->decide-b", "decide-b->stage-3", "exchange-2->stage-3"], dim: "rest" },
      claim: "measured",
      sources: src("1.10.3"),
    },
    {
      kind: "result",
      label: "12 task còn 6",
      body: "Cùng 4 dòng đáp án, cùng 3 file ở Exchange #1. Khác ở số task: 1 + 3 + 1 + 1, thay vì 1 + 3 + 4 + 4.\n\nAQE không tránh được lần ghi shuffle, vì lúc nó có số liệu thì file đã ghi xong.",
      state: { found: ["stage-3"], lit: ["stage-1", "stage-2", "stage-3"] },
      facts: [{ label: "AQE tắt", value: "12 task" }, { label: "AQE bật", value: "6 task" }],
      claim: "measured",
      sources: src("1.10.4"),
    },
  ],
})
