import { defineFlow } from "@docframes/flow/validate"

const sources = [{ label: "docs/03-core-flow.md N9.9" }]
const columns = ["từ đâu", "khu vực", "tiền"]
const result = ["khu vực", "tổng"]
const line = ["source->read", "read->stateful", "state->stateful", "stateful->state", "stateful->sink"]
/** One receipt goes into the ledger while both stages keep running. */
const arrives = (order: string, region: "Bac" | "Nam", amount: number, before: { Bac: number; Nam: number }) => ({
  op: `Đơn ${order} vào sổ`,
  at: "stateful",
  input: { columns, rows: [{ id: "bac", cells: ["sổ", "Bac", before.Bac] }, { id: "nam", cells: ["sổ", "Nam", before.Nam] }, { id: order, cells: [`đơn ${order}`, region, amount] }] },
  output: {
    columns: result,
    rows: (["Bac", "Nam"] as const).map((r) => ({ id: `tong-${r}`, cells: [r, before[r] + (r === region ? amount : 0)], from: [r.toLowerCase(), ...(r === region ? [order] : [])] })),
  },
})

export const realtimeFlow = defineFlow({
  schemaVersion: 1,
  id: "realtime-loop",
  title: "Từng hóa đơn chạy thẳng tới màn hình",
  summary: "Real-time Mode có groupBy, từ bản 4.3. Vẽ theo release notes và tài liệu thiết kế, repo chưa chạy thử. Sổ bắt đầu từ Bac 30, Nam 30.",
  diagram: "realtime-loop",
  steps: [
    {
      kind: "problem",
      label: "Lỡ chuyến thì phải chờ",
      body: "Với micro-batch, hóa đơn tới ngay sau khi một đợt vừa mở phải chờ đợt kế. Trong lab, chờ lâu nhất là 2,67 giây với trigger 2 giây.\n\nGiám đốc muốn số đổi gần như ngay khi quầy thu tiền. Giả sử cửa hàng gửi hóa đơn vào Kafka.",
      state: { lit: ["source", "sink"], dim: "rest" },
      claim: "measured",
      sources,
    },
    {
      kind: "concept",
      label: "Mở một batch dài",
      body: "Driver đọc checkpoint để biết bắt đầu từ offset nào, rồi lập plan. Batch này dài cỡ phút, cấu hình được.\n\nKhác micro-batch: driver **không chốt trước** sẽ đọc tới đâu.",
      state: { lit: ["driver", "checkpoint"], packets: ["checkpoint->driver"], dim: "rest" },
      claim: "release-notes",
      sources,
    },
    {
      kind: "mechanics",
      label: "Giao việc cho cả hai stage",
      body: "Task của hai stage được giao **cùng một lúc** và chạy suốt batch dài. Ở micro-batch, Stage 2 phải chờ Stage 1 ghi xong file.\n\nMở batch xong, driver không phải lập plan hay giao task cho từng hóa đơn.",
      state: { lit: ["driver", "read", "stateful"], packets: ["driver->read", "driver->stateful"], dim: "rest" },
      claim: "release-notes",
      sources,
    },
    {
      kind: "mechanics",
      label: "Đơn 5 tới, đi một mạch",
      body: "Task của Stage 1 hỏi Kafka liên tục. Đơn 5 vừa tới là được đọc, lọc, tra khu vực rồi **đẩy thẳng** sang Stage 2, không đợi gom đủ lô.\n\nStage 2 cộng 8 vào dòng Bac và màn hình đổi số.",
      state: { lit: ["source", "read", "stateful", "state", "sink"], packets: line, dim: "rest" },
      data: arrives("5", "Bac", 8, { Bac: 30, Nam: 30 }),
      claim: "illustration",
      sources,
    },
    {
      kind: "mechanics",
      label: "Đơn 6 nối ngay phía sau",
      body: "Không có đợt mới nào được mở. Vẫn các task đó, vẫn đang chạy, nhận đơn kế tiếp. Nhiều hóa đơn có thể cùng ở trên đường, mỗi cái ở một đoạn.",
      state: { lit: ["source", "read", "stateful", "state", "sink"], packets: line, dim: "rest" },
      data: arrives("6", "Bac", 6, { Bac: 38, Nam: 30 }),
      claim: "illustration",
      sources,
    },
    {
      kind: "mechanics",
      label: "Đơn 7 tới, số của Nam đổi",
      body: "Đơn 7 góp 9 cho Nam: 30 thành 39. Ở micro-batch, đơn 7 đi chung đợt 3 với ba đơn khác và màn hình chỉ đổi một lần. Ở đây màn hình đổi theo từng đơn.",
      state: { lit: ["source", "read", "stateful", "state", "sink"], packets: line, dim: "rest" },
      data: arrives("7", "Nam", 9, { Bac: 44, Nam: 30 }),
      claim: "illustration",
      sources,
    },
    {
      kind: "result",
      label: "Đơn 8: cùng đáp án",
      body: "Sau đơn 8, sổ là Bac **44**, Nam **43**. Đúng bằng ba đợt micro-batch. Real-time Mode đổi lúc thấy kết quả, không đổi kết quả.",
      state: { lit: ["source", "read", "stateful", "state"], found: ["sink"], packets: line, dim: "rest" },
      data: arrives("8", "Nam", 4, { Bac: 44, Nam: 39 }),
      claim: "illustration",
      sources,
    },
    {
      kind: "mechanics",
      label: "Hết batch dài mới ghi lại",
      body: "Cuối batch dài, Spark chốt offset đã đọc tới và state vào checkpoint, rồi mở batch dài kế tiếp.\n\nChết giữa chừng thì đọc lại từ lần chốt gần nhất, nên có thể phải làm lại nhiều hơn micro-batch.",
      state: { lit: ["state", "checkpoint", "driver"], packets: ["state->checkpoint", "checkpoint->driver"], dim: "rest" },
      claim: "background",
      sources,
    },
    {
      kind: "recap",
      label: "Được gì, trả giá gì",
      body: "**Được:** độ trễ cỡ 100 ms theo nhà phát hành, thay vì cỡ giây.\n\n**Trả giá:** task của mọi stage giữ chỗ suốt, kể cả lúc không có hóa đơn nào, nên cụm phải đủ chỗ cho tất cả chạy cùng lúc.",
      state: { lit: ["read", "stateful"], packets: line },
      claim: "release-notes",
      sources,
    },
  ],
})
