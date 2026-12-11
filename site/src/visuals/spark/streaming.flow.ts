import { defineFlow } from "@docframes/flow/validate"

const src = (section: string) => [{ label: `docs/03-core-flow.md ${section}` }]
const columns = ["từ đâu", "khu vực", "tiền"]
const result = ["khu vực", "tổng"]

export const streamingFlow = defineFlow({
  schemaVersion: 1,
  id: "streaming-loop",
  title: "Ba đợt hóa đơn qua một truy vấn không kết thúc",
  summary: "Doanh thu quý 4 theo khu vực. Đã chạy trên 3.5.5 và 4.0.0, hai bản cho cùng số.",
  diagram: "streaming-loop",
  steps: [
    {
      kind: "problem",
      label: "Hóa đơn không đến một lần",
      body: "Vẫn 3 file của SuperMart, nhưng giờ đến lần lượt. Giám đốc muốn màn hình tự đổi số mỗi khi có file mới.\n\nChạy lại từ đầu mỗi lần thì phí. Phải nhớ đã đọc tới đâu, và tổng đang là bao nhiêu.",
      state: { lit: ["source", "sink"], dim: "rest" },
      claim: "illustration",
      sources: src("N9.0"),
    },
    {
      kind: "concept",
      label: "Driver tự hỏi theo nhịp",
      body: "Cứ mỗi nhịp trigger, driver hỏi nguồn: có gì mới kể từ chỗ đã xử lý không? Không có thì thôi, mất khoảng 5 ms, không sinh job.\n\nNguồn không báo ngược về driver. Điều này đo được ở cả 3.5.5 và 4.0.0.",
      state: { lit: ["driver", "source"], packets: ["driver->source"], dim: "rest" },
      claim: "measured",
      sources: src("N9.1"),
    },
    {
      kind: "mechanics",
      label: "Ghi trước khi chạy",
      body: "Thấy file mới, driver ghi vào `offsets/0` rằng đợt này sẽ đọc tới đâu, **rồi mới** chạy job.\n\nLỡ chết giữa chừng, lúc bật lại Spark biết đợt nào đang dở và đọc lại đúng khoảng đó.",
      state: { lit: ["driver", "offsets"], packets: ["driver->offsets"], dim: "rest" },
      claim: "measured",
      sources: src("N9.1, N9.2"),
    },
    {
      kind: "mechanics",
      label: "Đợt 1: sổ còn trống",
      body: "File P0 có 4 hóa đơn, đơn 3 ngoài quý nên còn 3. Lọc, join và cộng tạm y như truy vấn chạy một lần.\n\nSau shuffle, task đọc sổ (chưa có gì), cộng vào, rồi ghi tổng mới.",
      state: { lit: ["read", "stateful", "state", "sink"], packets: ["source->read", "read->stateful", "stateful->state", "stateful->sink"], dim: "rest" },
      data: {
        op: "Cộng đơn mới vào sổ, đợt 1",
        at: "stateful",
        input: { columns, rows: [{ id: "1", cells: ["đơn 1", "Bac", 10] }, { id: "2", cells: ["đơn 2", "Bac", 5] }, { id: "4", cells: ["đơn 4", "Nam", 7] }] },
        output: { columns: result, rows: [{ id: "bac", cells: ["Bac", 15], from: ["1", "2"] }, { id: "nam", cells: ["Nam", 7], from: ["4"] }] },
      },
      claim: "measured",
      sources: src("N9.4, N9.6"),
    },
    {
      kind: "mechanics",
      label: "Ghi sau khi xong",
      body: "Job xong, driver ghi `commits/0`. Từ lúc này đợt 1 được coi là hoàn tất.\n\nCặp `offsets` trước, `commits` sau là chỗ dựa để phục hồi.",
      state: { lit: ["driver", "commits"], packets: ["driver->commits"], dim: "rest" },
      facts: [{ label: "addBatch (3.5.5)", value: "1853 ms" }, { label: "commitOffsets", value: "27 ms" }],
      claim: "measured",
      sources: src("N9.1"),
    },
    {
      kind: "mechanics",
      label: "Đợt 2: cộng tiếp vào sổ",
      body: "File P1 có 3 đơn hợp lệ. Task đọc tổng cũ từ sổ, cộng phần mới, ghi lại. Hóa đơn của đợt 1 không được đọc lại.",
      state: { lit: ["stateful", "state", "read"], packets: ["state->stateful", "read->stateful", "stateful->state"], dim: "rest" },
      data: {
        op: "Cộng đơn mới vào sổ, đợt 2",
        at: "stateful",
        input: { columns, rows: [{ id: "sb", cells: ["sổ", "Bac", 15] }, { id: "sn", cells: ["sổ", "Nam", 7] }, { id: "9", cells: ["đơn 9", "Nam", 12] }, { id: "10", cells: ["đơn 10", "Bac", 15] }, { id: "12", cells: ["đơn 12", "Nam", 11] }] },
        output: { columns: result, rows: [{ id: "bac", cells: ["Bac", 30], from: ["sb", "10"] }, { id: "nam", cells: ["Nam", 30], from: ["sn", "9", "12"] }] },
      },
      claim: "measured",
      sources: src("N9.6"),
    },
    {
      kind: "result",
      label: "Đợt 3: khớp với cách chạy một lần",
      body: "File P2 có 4 đơn. Tổng cuối là Bac **44**, Nam **43**, đúng bằng cộng cả 12 hóa đơn một lượt.\n\nSổ vẫn chỉ 2 dòng. State lớn theo số khóa, không theo số hóa đơn.",
      state: { lit: ["stateful", "state"], found: ["sink"], packets: ["stateful->sink"], dim: "rest" },
      data: {
        op: "Cộng đơn mới vào sổ, đợt 3",
        at: "stateful",
        input: { columns, rows: [{ id: "sb", cells: ["sổ", "Bac", 30] }, { id: "sn", cells: ["sổ", "Nam", 30] }, { id: "5", cells: ["đơn 5", "Bac", 8] }, { id: "6", cells: ["đơn 6", "Bac", 6] }, { id: "7", cells: ["đơn 7", "Nam", 9] }, { id: "8", cells: ["đơn 8", "Nam", 4] }] },
        output: { columns: result, rows: [{ id: "bac", cells: ["Bac", 44], from: ["sb", "5", "6"] }, { id: "nam", cells: ["Nam", 43], from: ["sn", "7", "8"] }] },
      },
      claim: "measured",
      sources: src("N9.6"),
    },
  ],
})
