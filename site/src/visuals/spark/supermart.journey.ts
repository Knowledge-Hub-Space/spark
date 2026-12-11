import type { JourneyInput } from "@docframes/journey/schema"
import { defineJourney } from "@docframes/journey/validate"

/** SuperMart on Spark, told with frame "flow 1". Numbers: docs/03-core-flow.md. */

type Parcel = JourneyInput["parcels"][number]
const COLOR = { Sữa: "blue", Bánh: "amber", Nước: "pink" } as const
type Product = keyof typeof COLOR

/** id, file, store, region, product, amount */
const ORDERS: [number, number, string, string, Product, number][] = [
  [1, 0, "S1", "Bắc", "Sữa", 10], [2, 0, "S2", "Bắc", "Bánh", 5], [3, 0, "S1", "Bắc", "Sữa", 20], [4, 0, "S3", "Nam", "Sữa", 7],
  [9, 1, "S4", "Nam", "Sữa", 12], [10, 1, "S1", "Bắc", "Sữa", 15], [11, 1, "S2", "Bắc", "Nước", 3], [12, 1, "S3", "Nam", "Bánh", 11],
  [5, 2, "S2", "Bắc", "Sữa", 8], [6, 2, "S1", "Bắc", "Bánh", 6], [7, 2, "S4", "Nam", "Bánh", 9], [8, 2, "S3", "Nam", "Nước", 4],
]
const orders = ORDERS.map(([id, file, store, , product, amount]): Parcel => ({
  id: `don-${id}`, home: `file-${file}`, color: COLOR[product], amount,
  face: { tag: product, side: `đơn ${id}`, value: String(amount), note: store },
  label: id === 7 ? { text: "Đơn số 7", note: "Bánh, 9" } : undefined,
}))
const sum = (id: string, region: string, product: Product, amount: number): Parcel => ({
  id, color: COLOR[product], amount, face: { tag: product, side: region, value: String(amount) },
  label: id === "nam-banh" ? { text: "Có đơn 7", note: "Nam, Bánh, 20" } : undefined,
})
const inFile = (file: number, skip: number[] = []) => ORDERS.filter((o) => o[1] === file && !skip.includes(o[0])).map((o) => `don-${o[0]}`)
const LANES = [0, 1, 2]
const FILTERED = [3, 11]
const regions = Object.fromEntries(ORDERS.map((o) => [`don-${o[0]}`, { note: o[3] }]))
const only = (ids: string[]) => Object.fromEntries(ids.map((id) => [id, regions[id]!]))

const CF = (section: string) => [{ label: `docs/03-core-flow.md, ${section}` }]
const LAB = "measured" as const

export const supermartJourney = defineJourney({
  schemaVersion: 1,
  kind: "journey",
  id: "supermart",
  title: "Đi theo hóa đơn số 7",
  brand: "Spark",
  summary: "12 hóa đơn đi qua một job Spark, từ câu hỏi của giám đốc tới bảng báo cáo.",
  mode: "batch",
  hero: { parcel: "don-7", card: "hoa-don" },

  world: {
    floors: [
      { id: "e0", name: "E0", rects: [[9, -7.7, 29.4, -4.3], [20.2, -28, 29.4, -7.6]], names: [[10.4, -6.9], [21.6, -10], [21.6, -27.2]], label: { text: "Executor E0" }, card: "executor" },
      { id: "e1", name: "E1", rects: [[9, -1.7, 41.8, 6.6], [32.2, -39.4, 41.8, -1.6]], names: [[18, 5.8], [40.6, -9.6], [33.6, -30.4]], label: { text: "Executor E1" }, card: "executor" },
    ],
    places: [
      // storage
      ...LANES.map((i) => ({ id: `file-${i}`, shape: "bin" as const, at: [-0.2, [0, -6, 4][i]!] as [number, number], number: String(i), keeps: true, label: { text: `Thùng ${i}`, note: "4 đơn" }, card: "partition" })),
      { id: "cua-hang", shape: "bin", at: [4, -11], grid: [1, 1], keeps: true, label: { text: "Bảng cửa hàng", note: "4 dòng" }, card: "ram-dia" },
      { id: "driver", shape: "tower", at: [11, -14.5], label: { text: "Driver", note: "giao việc" }, card: "driver" },
      // stage 1, sorted by machine
      ...LANES.map((i) => ({ id: `task-${i}`, shape: "gate" as const, at: [14, [0, -6, 4][i]!] as [number, number], on: i === 1 ? "e0" : "e1", label: { text: `Task 1.${i}`, note: `đọc thùng ${i}` }, card: "task" })),
      { id: "ngoai-quy", shape: "bin", at: [16.6, -10], grid: [2, 1], tone: "out", label: { text: "Ngoài quý 4" }, card: "task" },
      { id: "ram-0", shape: "tray", at: [22.5, -6], on: "e0", label: { text: "RAM của E0", note: "bảng cửa hàng" }, card: "ram-dia" },
      { id: "ram-1", shape: "tray", at: [22.5, 2], depth: 6.9, on: "e1", label: { text: "RAM của E1", note: "bảng cửa hàng" }, card: "ram-dia" },
      ...LANES.map((i) => ({ id: `dia-${i}`, shape: "shelf" as const, at: [[34, 28, 38][i]!, -13.4] as [number, number], on: i === 1 ? "e0" : "e1", label: { text: `Đĩa, task 1.${i}`, note: ["186 B", "186 B", "276 B"][i]! }, card: "ram-dia" })),
      // stage 2
      { id: "thung-0", shape: "bin", at: [34.6, -25], number: "0", tone: "done", on: "e1", label: { text: "Thùng 0", note: "{n} đơn" }, card: "shuffle" },
      { id: "thung-1", shape: "bin", at: [22.6, -25], number: "1", tone: "done", on: "e0", label: { text: "Thùng 1", note: "{n} đơn" }, card: "shuffle" },
      { id: "thung-2", shape: "bin", at: [27, -25], number: "2", tone: "done", on: "e0", label: { text: "Thùng 2", note: "{n} đơn" }, card: "shuffle" },
      { id: "thung-3", shape: "bin", at: [39, -25], number: "3", tone: "done", grid: [2, 3], on: "e1", label: { text: "Thùng 3", note: "{n} đơn" }, card: "shuffle" },
      // stage 3
      { id: "hang-bac", shape: "bin", flat: true, at: [37, -33.6], grid: [3, 1], number: "Bắc", on: "e1" },
      { id: "hang-nam", shape: "bin", flat: true, at: [37, -37], grid: [3, 1], number: "Nam", on: "e1" },
      { id: "hang-3", shape: "bin", at: [45, -37], grid: [1, 1], tone: "out", label: { text: "Hạng 3, bị bỏ" }, card: "task" },
      { id: "bao-cao", shape: "report", at: [37, -47], title: "Bán chạy nhất quý 4/2026", columns: ["Bắc", "Nam"] },
    ],
    belts: [
      { id: "lan-0", points: [[1.9, 0], [34, 0], [34, -11]] },
      { id: "lan-1", points: [[1.9, -6], [28, -6], [28, -11]] },
      { id: "lan-2", points: [[1.9, 4], [38, 4], [38, -11]] },
    ],
    trucks: [
      { id: "xe-e0", from: [25, -17.4], to: [37.6, -17.4], label: { text: "Qua mạng", note: "186 B" }, card: "shuffle" },
      { id: "xe-e1", from: [37, -19.9], to: [25, -19.9], label: { text: "Qua mạng", note: "172 B" }, card: "shuffle" },
      { id: "xe-hang", from: [25, -29.6], to: [32.4, -29.6], label: { text: "Qua mạng", note: "86 B" }, card: "shuffle" },
    ],
    scenery: {
      shop: { text: "SuperMart", at: [-3.5, -11] },
      pads: [[-4.8, -8.2, 3.6, 6.2]],
      trees: [[-9, -4, 1.2], [-9.5, 1, 0.9], [-8, 5, 1.1], [4.5, -7, 0.9], [7, -18, 1.2], [5, 8, 1], [7, 9, 0.8], [16, -16, 1.1], [17.5, -13.5, 0.9], [15.5, -23, 1.2], [47, -1, 1.2], [46, 3, 0.9], [44.5, -5, 1.1], [13.5, -33, 1.2], [18, -31, 0.9], [23, -33, 1.1], [26.5, -36, 1.2], [28, -42, 0.9], [30, 10, 1], [33, 11, 1.2], [49, -42, 1.1], [47, -45, 0.9]],
      houses: [[9, -27, 4.2, 5.4, 3.6], [49, 9, 4.4, 4, 4], [17, -41, 5.6, 4.6, 4], [25, -50, 4.4, 6.2, 4], [50, -52, 4, 3.6, 4]],
    },
  },

  parcels: [
    ...orders,
    { id: "stores", home: "cua-hang", scale: 1.3, counted: false, face: { tag: "Cửa hàng", lines: ["S1 Bắc", "S2 Bắc", "S3 Nam", "S4 Nam"] } },
    sum("nam-banh", "Nam", "Bánh", 20), sum("bac-banh", "Bắc", "Bánh", 11), sum("bac-sua", "Bắc", "Sữa", 33), sum("nam-sua", "Nam", "Sữa", 19), sum("nam-nuoc", "Nam", "Nước", 4),
  ],

  meter: ["Giai đoạn", "Nơi chạy", "Số dòng", "Partition", "Shuffle", "Dữ liệu nằm ở"],

  brief: [
    {
      id: "tinh-huong", name: "Tình huống", title: "Bạn phụ trách dữ liệu của SuperMart",
      when: { station: "mo-dau", t: 0 }, camera: { at: [-3, 1.4, -8], w: 27 },
      blocks: ["Chuỗi có 4 cửa hàng, chia làm hai khu vực Bắc và Nam. Sáng nay giám đốc nhắn cho bạn:", { quote: "Quý 4 vừa rồi, hai món bán chạy nhất ở mỗi khu vực là gì?" }, "Bán chạy ở đây tính theo doanh thu."],
    },
    {
      id: "du-lieu", name: "Dữ liệu", title: "Trong tay bạn có 12 hóa đơn",
      when: { station: "tram-1", t: 2 }, camera: { at: [0.2, 0.6, 0], w: 20 }, labels: ["file-0", "file-1", "file-2"],
      blocks: [
        "Chúng nằm trong 3 file. Đây là vài dòng:",
        { table: { columns: ["Đơn", "Cửa hàng", "Món", "Tiền", "Ngày"], rows: [["7", "S4", "Bánh", "9", "08/10"], ["12", "S3", "Bánh", "11", "12/10"], ["1", "S1", "Sữa", "10", "02/10"], ["3", "S1", "Sữa", "20", "15/09"]], hero: 0 } },
        "Có hai chỗ vướng: hóa đơn **không ghi khu vực**, và có đơn **nằm ngoài quý 4**.",
      ],
    },
    {
      id: "cong-cu", name: "Công cụ", title: "12 đơn thì tính tay. 3 tỷ đơn thì sao?",
      when: { station: "tram-2", t: 14 }, camera: { at: [28, 0, -13], w: 88 },
      blocks: [
        "Một máy sẽ làm rất lâu, hoặc không đủ bộ nhớ. **Spark** chia việc cho nhiều máy cùng làm rồi gom kết quả lại.",
        { table: { columns: ["So sánh", "Bài này", "Quy mô lớn"], rows: [["Hóa đơn", "12", "3 tỷ"], ["Phần dữ liệu", "3", "khoảng 2.400"]] } },
        { muted: "Cột bên phải là ước lượng. Bài này dùng 12 đơn để thấy rõ từng bước; cách Spark làm vẫn như vậy." },
      ],
    },
    {
      id: "doan-thu", name: "Đoán thử", title: "Đoán thử trước khi xem", guess: true,
      when: { station: "tram-1", t: 2 }, camera: { at: [0.2, 0.6, 1], w: 16 },
      blocks: ["Ở khu vực **Nam**, món nào có doanh thu quý 4 cao nhất?"],
    },
  ],

  guess: {
    options: ["Sữa", "Bánh", "Nước"], answer: 1,
    silent: "Bánh đứng đầu khu vực Nam với 20, chỉ hơn Sữa 1.",
    replies: ["Bạn đoán Sữa. Đáp án là Bánh với 20, chỉ hơn Sữa 1.", "Bạn đoán Bánh, và bạn đúng. Bánh được 20, chỉ hơn Sữa 1.", "Bạn đoán Nước. Đáp án là Bánh với 20, còn Nước được 4."],
  },

  tour: [
    {
      id: "hoa-don", name: "Hóa đơn", title: "Hóa đơn: thứ ta đi theo", when: { station: "tram-1", t: 2 }, camera: { at: [-0.2, 0.7, 2.4], w: 12 }, labels: ["hero"],
      what: "Một dòng trong bảng `orders`: cửa hàng nào, món gì, bao nhiêu tiền, ngày nào.",
      role: "Được lọc, đóng dấu, chia thùng rồi cộng lại. Mọi thứ khác trong cảnh đều làm việc trên nó.",
      why: "Ta theo đơn 7 vì nó đi hết chặng đường và gặp một đơn đến từ máy khác.",
      facts: ["12 dòng", "Màu trên mặt là món hàng"],
    },
    {
      id: "partition", name: "Partition", title: "Partition: một phần của dữ liệu", when: { station: "tram-1", t: 2 }, camera: { at: [0.4, 0.6, 0], w: 20 }, ring: [-0.2, 0, 6], labels: ["file-0", "file-1", "file-2"],
      what: "Một phần của bảng, giao cho đúng một người xử lý. Trong cảnh là chiếc thùng có số.",
      role: "Ở đây mỗi file thành một partition, nên có 3 thùng.",
      why: "Dữ liệu có chia phần thì nhiều người mới làm cùng lúc được.",
      facts: ["3 partition lúc đọc", "4 partition sau khi chia lại"],
    },
    {
      id: "driver", name: "Driver", title: "Driver: người lập kế hoạch", when: { station: "tram-1", t: 11 }, camera: { at: [11.6, 4.6, -13], w: 25 }, ring: [11, -14.5, 3.2], labels: ["driver"],
      what: "Chương trình điều phối cả công việc. Trong cảnh là tháp điều khiển.",
      role: "Đọc câu hỏi, chia thành việc nhỏ, giao việc và nhớ dữ liệu đang nằm ở máy nào.",
      why: "Các máy không tự biết phải làm gì và ai làm phần nào.",
      not: "Nó không xử lý hóa đơn. Hóa đơn không đi qua nó.",
      facts: ["1 driver", "Giao 3 task ở Stage 1"],
    },
    {
      id: "executor", name: "Executor", title: "Executor: nơi việc được làm", when: { station: "tram-2", t: 26 }, camera: { at: [16, 0.8, -0.6], w: 33 }, labels: ["e0", "e1"],
      what: "Một tiến trình chạy trên máy trong cụm, có CPU và bộ nhớ riêng. Trong cảnh là nền nhà E0, E1.",
      role: "Cho task chỗ chạy, và giữ kết quả tạm trên đĩa của mình. Khoảng trống giữa hai nền là mạng.",
      why: "Thêm executor thì làm được nhiều việc cùng lúc hơn.",
      facts: ["2 executor, mỗi cái 2 core", "E0 nhận thùng 1", "E1 nhận thùng 0 và 2"],
    },
    {
      id: "task", name: "Task", title: "Task: một người, một thùng", when: { station: "tram-2", t: 26 }, camera: { at: [14.4, 1.2, -1], w: 22 }, ring: [14, -1, 7], labels: ["task-0", "task-1", "task-2"],
      what: "Việc nhỏ nhất trong Spark: xử lý đúng một partition. Trong cảnh là cửa kiểm tra.",
      role: "Lọc đơn sai quý, gắn khu vực, rồi chia ngăn. Ba việc này làm liền một mạch.",
      why: "Việc nhỏ thì chia đều được, và hỏng thì chỉ làm lại đúng phần đó.",
      facts: ["Stage 1: 3 task", "Stage 2: 4 task", "Stage 3: 4 task"],
    },
    {
      id: "ram-dia", name: "RAM và đĩa", title: "RAM và đĩa: nơi dữ liệu dừng lại", when: { station: "tram-4", t: 24 }, camera: { at: [31, 1.2, -6.5], w: 39 }, labels: ["ram-0", "ram-1", "dia-0", "dia-1", "dia-2"],
      what: "Hai chỗ để của mỗi executor. RAM là khay trên cao, đĩa là tủ có 4 ngăn.",
      role: "RAM giữ bản sao bảng cửa hàng để tra nhanh. Đĩa giữ hàng đã chia ngăn, chờ task sau tới lấy.",
      why: "RAM nhanh nhưng ít. Đĩa chậm hơn nhưng chứa được nhiều, và file còn đó sau khi task xong.",
      not: "Đĩa này thuộc về từng máy. Máy chết thì mất.",
      facts: ["2 bản sao trong RAM", "3 file shuffle trên đĩa"],
    },
    {
      id: "shuffle", name: "Shuffle", title: "Shuffle: chia lại để gặp nhau", when: { station: "tram-5", t: 12 }, camera: { at: [31.5, 0.8, -19], w: 34 }, labels: ["xe-e0", "xe-e1", "thung-0", "thung-1", "thung-2", "thung-3"],
      what: "Bước chia lại dữ liệu theo khóa. Ở đây khóa là khu vực và món.",
      role: "Đưa các đơn cùng khu vực, cùng món về chung một thùng.",
      why: "Không nằm chung chỗ thì không cộng được.",
      not: "Nó tốn kém: ghi ra đĩa, rồi hàng khác máy phải đi xe tải qua mạng.",
      facts: ["648 B được chuyển", "358 B đi qua mạng"],
    },
  ],

  stations: [
    {
      id: "mo-dau", name: "Mở đầu", title: "Đi theo hóa đơn số 7", length: 10, camera: { at: [28, 0, -13], w: 90 },
      body: "12 hóa đơn của chuỗi SuperMart sắp đi qua Spark. Giám đốc chỉ hỏi một câu: **quý 4, hai món bán chạy nhất ở mỗi khu vực là gì?**",
      meter: ["Chưa chạy", "Chưa có", "12", "3", "Chưa có", "Storage"],
    },
    {
      id: "tram-1", name: "Giao việc", title: "Ba thùng thì chia cho ba người", length: 18, enter: 3, mark: [-1.2, 9.6], follow: false,
      body: "Driver đọc câu hỏi, thấy dữ liệu có 3 thùng nên tạo 3 việc. Máy E0 nhận thùng 1. Máy E1 nhận thùng 0 và 2.",
      term: "Mỗi thùng là một **partition**, mỗi việc là một **task**.",
      camera: [{ t: 5, shot: { at: [6.6, 4, -5.6], w: 43 } }],
      labels: ["file-0", "file-1", "file-2", "driver", "task-0", "task-1", "task-2"],
      acts: [{ do: "signal", from: "driver", to: ["task-0", "task-1", "task-2"], t: [1, 18] }],
      meter: ["Stage 1", "3 task, 2 executor", "12", "3", "Chưa có", "Storage"],
      more: {
        title: "Partition và task", claim: LAB, sources: CF("mục 0.1, 1.5, 1.6"),
        blocks: [
          'Spark không xử lý "một bảng". Nó xử lý từng phần, và mỗi phần là một partition. Ở đây mỗi file Parquet thành một partition, nên có 3.\n\nSố partition quyết định bao nhiêu việc chạy được cùng lúc. Ba partition thì nhiều nhất ba task, dù cụm có 100 nhân.\n\nTrước khi giao việc, driver đã đổi câu hỏi thành kế hoạch chạy và cắt nó thành 3 stage. Phần lập kế hoạch không có dữ liệu di chuyển nên bài này không vẽ.',
          { table: { caption: "12 hóa đơn, theo file", columns: ["Thùng", "Đơn", "Cửa hàng", "Món", "Tiền"], rows: ORDERS.map((o) => [String(o[1]), String(o[0]), o[2], o[4], String(o[5])]), hero: 10 } },
        ],
      },
    },
    {
      id: "tram-2", name: "Lọc", title: "Sai quý thì dừng ở đây", side: "right", length: 36, enter: 17, mark: [13, 10.6],
      body: "Ba task làm cùng lúc, mỗi task một thùng. Đơn 3 và đơn 11 không thuộc quý 4 nên bị bỏ ngay.",
      figure: { value: "{left}", text: "đơn còn đi tiếp" },
      term: "Bỏ sớm thì các trạm sau đỡ việc. Đây là **filter**.",
      camera: { at: [15.8, 1.2, -2.6], w: 30 },
      labels: ["task-0", "task-1", "task-2", "ngoai-quy"],
      acts: [
        ...LANES.map((i) => ({ do: "move" as const, who: inFile(i), to: `lan-${i}/task-${i}`, t: [0, 13] as [number, number], each: 1 })),
        ...LANES.map((i) => ({ do: "pass" as const, who: inFile(i), through: `task-${i}`, to: `lan-${i}/ram-${i === 1 ? 0 : 1}`, drop: inFile(i).filter((id) => FILTERED.some((n) => id === `don-${n}`)), out: "ngoai-quy", t: [17.5, 24] as [number, number], each: 3 })),
      ],
      meter: ["Stage 1", "E0: 1 task, E1: 2 task", "12 → 10", "3", "Chưa có", "RAM của task"],
      more: {
        title: "Lọc sớm", claim: LAB, sources: CF("mục S1.a"),
        blocks: [
          { code: `orders.filter("order_date >= '2026-10-01'")` },
          "12 dòng còn 10. Hai đơn bị bỏ ở đây nên không tốn công ghi đĩa và đi qua mạng ở các trạm sau.",
          { table: { caption: "Kết quả của từng task", columns: ["Task", "Vào", "Còn lại", "Bị bỏ"], rows: [["1.0", "1, 2, 3, 4", "1, 2, 4", "3 (15/09)"], ["1.1", "9, 10, 11, 12", "9, 10, 12", "11 (01/08)"], ["1.2", "5, 6, 7, 8", "5, 6, 7, 8", "Không"]] } },
          "**Một task làm liền ba trạm.** Lọc, gắn khu vực rồi chia ngăn là một mạch việc của cùng một task. Cảnh tách thành ba trạm để nhìn rõ từng việc. Ghi xong file shuffle ở trạm 4 thì task kết thúc.",
        ],
      },
    },
    {
      id: "tram-3", name: "Gắn khu vực", title: "Mang sổ cửa hàng tới tận nơi", length: 25, enter: 4, mark: [22.5, 10.6], follow: false,
      body: "Hóa đơn chỉ ghi mã cửa hàng. Bảng cửa hàng rất nhỏ, nên Spark chép cho mỗi máy một bản. Đơn đi qua được đóng dấu khu vực: S4 của đơn 7 là Nam.",
      term: "Cách làm này gọi là **broadcast join**.",
      camera: [{ t: 5, shot: { at: [13.6, 4, -7.4], w: 40 } }, { t: 12, shot: { at: [17, 3.2, -5.8], w: 37 } }, { t: 21, shot: { at: [22.6, 1.2, -1.6], w: 28 } }],
      labels: ["cua-hang", "ram-0", "ram-1"],
      acts: [
        { do: "move", who: ["stores"], to: "driver", t: [0, 5] },
        { do: "copy", who: "stores", to: { "stores-e0": "ram-0", "stores-e1": "ram-1" }, gone: true, t: [6.5, 11.5], each: 0.6 },
        ...LANES.map((i) => {
          const who = inFile(i, FILTERED)
          return { do: "pass" as const, who, through: `ram-${i === 1 ? 0 : 1}`, to: `lan-${i}/28`, stamp: only(who), t: [12.5, 17.5] as [number, number], each: 1.8 }
        }),
      ],
      meter: ["Stage 1", "E0: 1 task, E1: 2 task", "10 → 10", "3", "Chưa có", "RAM của task"],
      more: {
        title: "Broadcast join", claim: LAB, sources: CF("mục 1.4, 1.5, S1.b"),
        blocks: [
          { code: `.join(stores, "store_id")` },
          "Có hai cách ghép hóa đơn với cửa hàng: chuyển hóa đơn đi tìm cửa hàng, hoặc mang bảng cửa hàng tới chỗ hóa đơn. Bảng `stores` chỉ có 4 dòng nên cách thứ hai rẻ hơn nhiều.\n\nBảng nhỏ được gom về driver trước, rồi driver phát cho mỗi executor một bản giữ trong RAM. Đây là lúc driver có cầm dữ liệu; hóa đơn thì không bao giờ đi qua nó.\n\nSpark tự chọn cách này khi bảng nhỏ hơn `spark.sql.autoBroadcastJoinThreshold`. Bảng lớn quá mà vẫn phát thì driver và executor có thể hết bộ nhớ.",
        ],
      },
    },
    {
      id: "tram-4", name: "Ghi đĩa", title: "Chia ngăn rồi ghi xuống đĩa", side: "right", length: 26, enter: 8, mark: [45.6, -11.5],
      body: "Muốn cộng được, đơn cùng khu vực và cùng món phải về một chỗ. Mỗi task chia hàng của mình vào 4 ngăn, theo nơi sẽ đến. Đơn 7 vào ngăn 0.",
      term: "Đây là nửa đầu của **shuffle**: ghi ra đĩa của chính máy mình.",
      camera: [{ t: 9, shot: { at: [33.4, 1.4, -11.8], w: 27 } }],
      labels: ["dia-0", "dia-1", "dia-2"],
      acts: [
        ...LANES.map((i) => ({ do: "move" as const, who: inFile(i, FILTERED), to: `lan-${i}/end`, t: [0, 9] as [number, number] })),
        { do: "move", who: inFile(0, FILTERED), to: { "don-1": "dia-0/3", "don-2": "dia-0/1", "don-4": "dia-0/3" }, t: [10, 13], each: 2.4 },
        { do: "move", who: inFile(1, FILTERED), to: { "don-9": "dia-1/3", "don-10": "dia-1/3", "don-12": "dia-1/0" }, t: [10.5, 13.5], each: 2.4 },
        { do: "move", who: inFile(2), to: { "don-5": "dia-2/3", "don-6": "dia-2/1", "don-7": "dia-2/0", "don-8": "dia-2/3" }, t: [11, 14], each: 2.4 },
      ],
      meter: ["Cuối Stage 1", "E0: 1 task, E1: 2 task", "10 → 10", "3 → 4", "Ghi 648 B", "Đĩa executor"],
      more: {
        title: "Nửa đầu của shuffle: ghi", claim: LAB, sources: CF("mục S1.c, S1.d, AQE tắt"),
        blocks: [
          "Ngăn đích được tính từ chính nội dung: `hash(khu vực, món) % 4`. Cùng khu vực và cùng món thì luôn ra cùng một số, dù ở task nào.",
          { table: { caption: "File shuffle của mỗi task", columns: ["Task", "Máy", "Ngăn 0", "Ngăn 1", "Ngăn 2", "Ngăn 3", "Cả file"], rows: [["1.0", "E1", "0", "86", "0", "100", "186 B"], ["1.1", "E0", "86", "0", "0", "100", "186 B"], ["1.2", "E1", "86", "86", "0", "104", "276 B"]] } },
          "Mỗi task ghi một file dữ liệu và một file chỉ mục. File chỉ mục cho biết từng ngăn bắt đầu ở đâu, nhờ vậy task sau chỉ đọc đúng ngăn của mình.\n\n**Cộng tạm trước khi ghi.** Mỗi task cộng trước các dòng cùng khóa, rồi ghi **tổng tạm của từng nhóm** xuống đĩa. Ở đây mỗi nhóm trong một task chỉ có một đơn, nên 10 đơn vẫn là 10 dòng. Với dữ liệu lớn, đây là chỗ giảm khối lượng mạnh nhất.",
        ],
      },
    },
    {
      id: "tram-5", name: "Qua mạng", title: "Khác máy thì phải đi qua mạng", length: 23, enter: 4, mark: [45.6, -18.8], follow: false,
      body: "Mỗi thùng mới gom một ngăn từ cả ba file. Đơn 7 đã ở sẵn máy E1 nên đi thẳng. Đơn 12 ở máy E0 phải đi xe tải sang.",
      figure: { value: "358 B", text: "trong 648 B phải qua mạng" },
      term: "Đây là nửa sau của **shuffle**, và thường là đoạn tốn kém nhất.",
      camera: [{ t: 5, shot: { at: [31.6, 2.4, -20], w: 35 } }],
      labels: ["dia-0", "xe-e0", "xe-e1", "thung-0", "thung-1", { id: "thung-2", note: "trống" }, "thung-3"],
      acts: [
        { do: "ship", truck: "xe-e0", who: ["don-9", "don-10", "don-12"], to: { "don-9": "thung-3", "don-10": "thung-3", "don-12": "thung-0/0" }, t: [4.5, 18] },
        { do: "ship", truck: "xe-e1", who: ["don-2", "don-6"], to: { "don-2": "thung-1", "don-6": "thung-1" }, t: [4.5, 18] },
        { do: "move", who: ["don-5", "don-1", "don-7", "don-4", "don-8"], to: { "don-5": "thung-3", "don-1": "thung-3", "don-7": "thung-0/1", "don-4": "thung-3", "don-8": "thung-3" }, t: [6, 11], each: 0.9 },
      ],
      meter: ["Đầu Stage 2", "E0: 2 task, E1: 2 task", "10", "4", "Đọc 648 B, 358 B qua mạng", "Đĩa → RAM"],
      more: {
        title: "Nửa sau của shuffle: đọc", claim: LAB, sources: CF('mục S2.a và "Trạng thái trên từng executor"'),
        blocks: [
          "Task mới chủ động đi lấy. Nó hỏi driver file nằm ở máy nào, rồi đọc thẳng từ đĩa máy đó. Dữ liệu không đi qua driver.",
          { table: { caption: "Mỗi thùng lấy hàng từ đâu", columns: ["Thùng", "Task", "Cùng máy", "Qua mạng"], rows: [["0", "2.0 ở E1", "86 B", "86 B"], ["1", "2.1 ở E0", "0 B", "172 B"], ["2", "2.2 ở E0", "0 B", "0 B"], ["3", "2.3 ở E1", "204 B", "100 B"]] } },
          "**Vì sao tốn kém?** Phải ghi đĩa, đọc đĩa rồi đi qua mạng. Với 648 B thì không đáng kể. Với hàng trăm GB thì đây thường là chỗ nghẽn.\n\n**Thùng 2 rỗng, thùng 3 đông nhất.** Không nhóm nào rơi vào số 2, còn số 3 nhận tới ba nhóm. Lệch như vậy ở dữ liệu lớn gọi là data skew.\n\nFile cũ vẫn nằm trên đĩa sau khi được đọc, vì vậy bản mờ còn ở lại trong ngăn.",
        ],
      },
    },
    {
      id: "tram-6", name: "Cộng", title: "Gặp nhau rồi mới cộng được", side: "right", length: 15, enter: 4, mark: [45.6, -25.4], follow: false,
      body: "Trong mỗi thùng, các đơn cùng khu vực và cùng món nhập làm một. Đơn 7 gặp đơn 12:",
      figure: { sum: ["9", "11"], total: "20" },
      term: "10 dòng còn 5. Bước này là **aggregate**.",
      camera: [{ t: 5, shot: { at: [33.2, 1.6, -25], w: 25 } }],
      labels: ["thung-0", "thung-1", { id: "thung-2", note: "trống" }, "thung-3"].map((x) => (typeof x === "string" ? { id: x, note: "{n} nhóm" } : x)),
      acts: [
        { do: "merge", at: "thung-0", into: [{ id: "nam-banh", from: ["don-7", "don-12"] }], t: [4.5, 8] },
        { do: "merge", at: "thung-1", into: [{ id: "bac-banh", from: ["don-2", "don-6"] }], t: [5.2, 8.7] },
        { do: "merge", at: "thung-3", into: [{ id: "bac-sua", from: ["don-1", "don-5", "don-10"] }, { id: "nam-sua", from: ["don-4", "don-9"] }, { id: "nam-nuoc", from: ["don-8"] }], t: [5.2, 8.7], each: 0.7 },
      ],
      meter: ["Stage 2", "E0: 2 task, E1: 2 task", "10 → 5", "4", "Đã đọc xong", "RAM của task"],
      more: {
        title: "Cộng lần cuối", claim: LAB, sources: CF("mục S2.a"),
        blocks: [
          { table: { caption: "5 nhóm sau khi cộng", columns: ["Thùng", "Nhóm", "Phép cộng", "Tổng"], rows: [["0", "Nam, Bánh", "11 + 9", "20"], ["1", "Bắc, Bánh", "5 + 6", "11"], ["3", "Bắc, Sữa", "10 + 15 + 8", "33"], ["3", "Nam, Sữa", "7 + 12", "19"], ["3", "Nam, Nước", "4", "4"]], hero: 0 } },
          "Cộng các tổng lại được 87, đúng bằng 10 đơn hợp lệ. Không đồng nào bị mất hay đếm hai lần.",
        ],
      },
    },
    {
      id: "tram-7", name: "Xếp hạng", title: "Gom theo khu vực để xếp hạng", length: 27, enter: 8, mark: [45.6, -32.2], follow: false,
      body: "Muốn biết món nào đứng đầu, mọi món của một khu vực phải nằm cạnh nhau. Hàng lại đổi chỗ lần nữa, rồi xếp từ cao xuống thấp. Hạng 3 bị bỏ.",
      term: "Xếp hạng trong từng nhóm gọi là **window**.",
      camera: [{ t: 5, shot: { at: [33, 0.6, -30], w: 28 } }, { t: 11, shot: { at: [38.6, 0.4, -34.9], w: 21.5 } }],
      labels: ["xe-hang", "hang-3"],
      acts: [
        { do: "ship", truck: "xe-hang", who: ["bac-banh"], to: "hang-bac/0", t: [0, 9.5] },
        { do: "move", who: ["nam-banh", "bac-sua", "nam-sua", "nam-nuoc"], to: { "nam-banh": "hang-nam/2", "bac-sua": "hang-bac/1", "nam-sua": "hang-nam/0", "nam-nuoc": "hang-nam/1" }, t: [1, 6.5], each: 0.5 },
        { do: "sort", at: "hang-bac", order: ["bac-sua", "bac-banh"], t: [11, 15.5] },
        { do: "sort", at: "hang-nam", order: ["nam-banh", "nam-sua", "nam-nuoc"], t: [11, 15.5] },
        { do: "drop", who: ["nam-nuoc"], to: "hang-3", t: [17, 21.5] },
      ],
      meter: ["Stage 3", "Task 3.2 ở E1", "5 → 4", "4, trống 3", "Đọc 285 B, 86 B qua mạng", "RAM của task"],
      more: {
        title: "Vì sao phải đổi chỗ lần nữa", claim: LAB, sources: CF("mục S2.c và Stage 3"),
        blocks: [
          "Lần trước hàng được chia theo **khu vực và món**, nên Bánh và Sữa của miền Bắc nằm ở hai thùng khác nhau. Xếp hạng cần mọi món của một khu vực ở cùng một nơi, nên phải chia lại theo **khu vực**.",
          { table: { caption: "Sau khi xếp hạng", columns: ["Khu vực", "Món", "Tổng", "Hạng", "Giữ"], rows: [["Bắc", "Sữa", "33", "1", "Có"], ["Bắc", "Bánh", "11", "2", "Có"], ["Nam", "Bánh", "20", "1", "Có"], ["Nam", "Sữa", "19", "2", "Có"], ["Nam", "Nước", "4", "3", "Không"]], hero: 2 } },
          "Trong lab, cả hai khu vực đều rơi vào cùng một task, là task 3.2 ở máy E1. Nó đọc 199 B ngay trên máy và 86 B qua mạng.\n\n**Cảnh báo ở quy mô lớn:** số khu vực thường rất ít, nên vài task gánh gần hết dữ liệu.",
          "Lần đổi chỗ này cũng là một shuffle đủ hai nửa: ghi ra đĩa như trạm 4, rồi đi qua mạng như trạm 5. Cảnh chỉ vẽ nửa sau.",
        ],
      },
    },
    {
      id: "ket", name: "Báo cáo", title: "Nam: Bánh. Bắc: Sữa.", length: 20, enter: 8, follow: false,
      body: "Đứng thứ hai là Sữa ở Nam và Bánh ở Bắc. Bạn đã có câu trả lời cho giám đốc, kèm số liệu.",
      term: "Đơn 7 góp 9 trong con số 20 của Bánh. Từ 12 hóa đơn, còn lại 4 dòng.",
      camera: [{ t: 8, shot: { at: [37, 3, -46.4], w: 19 } }],
      acts: [{ do: "move", who: ["bac-sua", "nam-banh", "bac-banh", "nam-sua"], to: { "bac-sua": "bao-cao/0", "bac-banh": "bao-cao/1", "nam-banh": "bao-cao/2", "nam-sua": "bao-cao/3" }, t: [1.5, 6.5], each: 0.6 }],
      meter: ["Xong", "Driver nhận kết quả", "4", "Không còn", "Đã xong", "Driver"],
      more: {
        title: "Nếu một máy chết giữa đường?", claim: "background", sources: CF('mục 1.9 và "Trạng thái trên từng executor"'),
        blocks: ["Giả sử máy E1 chết khi các thùng mới đang lấy hàng. File shuffle nằm trên đĩa của nó mất theo.\n\nTask đang đọc báo lỗi `FetchFailed`. Driver biết file nào đã mất và chỉ cho chạy lại đúng những task đã ghi ra chúng, từ file gốc trên storage. Phần của máy còn sống vẫn dùng được.\n\nSpark không giữ bản dự phòng của kết quả trung gian. Nó nhớ **cách tính** và tính lại khi cần.\n\nTrong lab, 4 dòng kết quả được trả về driver. Trong thực tế người ta thường ghi ra storage."],
      },
    },
  ],

  profile: {
    title: "Hồ sơ flow", claim: LAB, sources: CF("mục 0, 1.5, 1.7, 1.8"),
    blocks: [
      {
        facts: [
          ["Câu hỏi", "Quý 4/2026, hai món có doanh thu cao nhất ở mỗi khu vực là gì?"],
          ["Dữ liệu vào", "`orders`: 3 file Parquet, 12 dòng. `stores`: 1 file, 4 dòng"],
          ["Kết quả", "4 dòng: hai món đứng đầu của mỗi khu vực"],
          ["Công nghệ", "Spark 4.0.0"],
          ["Kiểu chạy", "Batch: chạy một lần rồi xong"],
          ["Cụm máy", "1 driver, 2 executor, mỗi executor 2 core"],
          ["Cấu hình", "`spark.sql.shuffle.partitions = 4` (mặc định 200). AQE tắt (mặc định bật)"],
          ["Khối lượng việc", "3 stage, 11 task; thêm 1 task để phát bảng `stores`"],
        ],
      },
      { table: { caption: "Số dòng qua từng chặng", columns: ["Bước", "Vào", "Ra", "Trạm"], rows: [["Lọc quý 4", "12", "10", "2"], ["Gắn khu vực", "10", "10", "3"], ["Cộng tạm trong task", "10", "10", "4"], ["Cộng sau shuffle", "10", "5", "6"], ["Xếp hạng, lấy hai món đầu", "5", "4", "7"]] } },
      { table: { caption: "Shuffle thứ nhất: đọc từ đâu", columns: ["Thùng", "Task", "Cùng máy", "Qua mạng"], rows: [["0", "2.0 ở E1", "86 B", "86 B"], ["1", "2.1 ở E0", "0 B", "172 B"], ["2", "2.2 ở E0", "0 B", "0 B"], ["3", "2.3 ở E1", "204 B", "100 B"], ["**Tổng**", "4 task", "**290 B**", "**358 B**"]] } },
    ],
  },
})
