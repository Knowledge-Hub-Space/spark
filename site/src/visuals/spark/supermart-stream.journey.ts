import type { JourneyInput } from "@docframes/journey/schema"
import { defineJourney } from "@docframes/journey/validate"

/**
 * SuperMart streaming, told with frame "flow 1". The reader follows order 7 through the third micro-batch.
 * Numbers: docs/03-core-flow.md N9. The lab ran in one process (local[2]); two executors are drawn to show the network.
 */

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
  id: `don-${id}`, home: file === 2 ? "cho-gui" : `file-${file}`, color: COLOR[product], amount,
  face: { tag: product, side: `đơn ${id}`, value: String(amount), note: store },
  label: id === 7 ? { text: "Đơn số 7", note: "Bánh, 9" } : undefined,
}))
const sum = (id: string, region: string, amount: number, note: string, extra: Partial<Parcel> = {}): Parcel => ({
  id, color: region === "Bắc" ? "teal" : "violet", amount, counted: false, face: { tag: region, value: String(amount), note }, ...extra,
})
const NEW = ["don-5", "don-6", "don-7", "don-8"]

const CF = (section: string) => [{ label: `docs/03-core-flow.md, ${section}` }]
const LAB = "measured" as const

export const supermartStreamJourney = defineJourney({
  schemaVersion: 1,
  kind: "journey",
  id: "supermart-stream",
  title: "Hóa đơn số 7 đến trong đợt ba",
  brand: "Spark Streaming",
  summary: "Một truy vấn không kết thúc: hỏi có gì mới, đọc đúng phần mới, cộng vào sổ, ghi dấu đã xong.",
  mode: "stream",
  hero: { parcel: "don-7", card: "hoa-don" },

  world: {
    floors: [
      { id: "e0", name: "E0", rects: [[7, -6.4, 30, 6]], names: [[9, 4.6]], label: { text: "Executor E0" }, card: "task" },
      { id: "e1", name: "E1", rects: [[36, -6.4, 59, 9.6]], names: [[38, 8.2]], label: { text: "Executor E1" }, card: "task" },
    ],
    places: [
      // the folder the query watches
      { id: "cho-gui", shape: "bin", at: [-9, 2], label: { text: "Cửa hàng chuẩn bị gửi", note: "{n} đơn" }, card: "hoa-don" },
      { id: "file-0", shape: "bin", at: [0, -8], number: "P0", keeps: true, label: { text: "File P0", note: "đã đọc ở đợt 1" }, card: "offset" },
      { id: "file-1", shape: "bin", at: [0, -3], number: "P1", keeps: true, label: { text: "File P1", note: "đã đọc ở đợt 2" }, card: "offset" },
      { id: "file-2", shape: "bin", at: [0, 2], number: "P2", keeps: true, label: { text: "File P2" }, card: "offset" },
      // who decides, and what is written down
      { id: "driver", shape: "tower", at: [15, -15], label: { text: "Driver", note: "hỏi theo nhịp" }, card: "driver" },
      { id: "nhat-ky", shape: "panel", at: [24, -15], title: "Checkpoint", rows: [["offsets", "đợt 1, 2"], ["state", "đợt 1, 2"], ["commits", "đợt 1, 2"]], label: { text: "Nhật ký trên đĩa bền" }, card: "checkpoint" },
      // stage 1
      { id: "task-doc", shape: "gate", at: [11, 2], on: "e0", label: { text: "Task đọc", note: "lọc, gắn khu vực" }, card: "task" },
      { id: "cong-tam", shape: "bin", at: [22, 2], on: "e0", label: { text: "Cộng tạm", note: "{n} dòng" }, card: "task" },
      { id: "dia", shape: "shelf", at: [26.4, 2], grid: [2, 1], on: "e0", label: { text: "Đĩa của E0" }, card: "shuffle" },
      // stage 2, the one with state
      { id: "phan-0", shape: "bin", at: [43, 0], number: "0", tone: "done", on: "e1", label: { text: "Task giữ phần 0", note: "{n} dòng" }, card: "so" },
      { id: "phan-1", shape: "bin", at: [43, 6], number: "1", tone: "done", on: "e1", label: { text: "Task giữ phần 1", note: "trống" }, card: "so" },
      { id: "so", shape: "shelf", at: [53, -3.4], grid: [2, 2], name: "state", on: "e1", label: { text: "Sổ cộng dồn", note: "trên là bản cũ, dưới là bản mới" }, card: "so" },
      { id: "man-hinh", shape: "report", at: [68, -1], title: "Doanh thu quý 4/2026", columns: ["Bắc", "Nam"], rows: 1 },
    ],
    belts: [{ id: "lan", points: [[1.9, 2], [19.6, 2]] }],
    trucks: [{ id: "xe", from: [26, -3.4], to: [40.2, -3.4], label: { text: "Qua mạng", note: "2 dòng" }, card: "shuffle" }],
    scenery: {
      shop: { text: "SuperMart", at: [-10, -5] },
      pads: [[-3.4, -10.2, 3.6, 4.2]],
      trees: [[-15, 2, 1.1], [-14, -9, 1.2], [-5, 8, 0.9], [4, 10, 1.1], [17, 11, 1], [33, 12, 1.1], [33, -13, 0.9], [44, -13, 1.2], [60, -14, 1], [64, 8, 1.1], [70, 11, 0.9], [76, -8, 1.1]],
      houses: [[6, -23, 4.4, 5, 4], [35, -22, 4.2, 5.6, 4], [52, -21, 4.4, 4.4, 4], [74, -17, 4.2, 5, 4]],
    },
  },

  parcels: [
    ...orders,
    sum("so-bac", "Bắc", 30, "sau đợt 2", { home: "so/0" }), sum("so-nam", "Nam", 30, "sau đợt 2", { home: "so/1" }),
    sum("moi-bac", "Bắc", 14, "đợt 3"), sum("moi-nam", "Nam", 13, "đợt 3", { label: { text: "Có đơn 7", note: "Nam, 13" } }),
    sum("tong-bac", "Bắc", 44, "sau đợt 3"), sum("tong-nam", "Nam", 43, "sau đợt 3", { label: { text: "Có đơn 7", note: "Nam, 43" } }),
  ],

  meter: ["Spark đang", "Đợt", "Dòng của đợt", "Sổ: Bắc và Nam", "Đã ghi xong"],

  brief: [
    {
      id: "tinh-huong", name: "Tình huống", title: "Giám đốc muốn số tự nhảy",
      when: { station: "mo-dau", t: 0 }, camera: { see: ["man-hinh"], w: 24 },
      blocks: ["Báo cáo chạy một lần thì hôm sau đã cũ. Giám đốc nhắn:", { quote: "Cho tôi một màn hình doanh thu quý 4 theo khu vực, có hóa đơn mới là tự đổi." }, "Hóa đơn không đến một lượt. Cửa hàng gửi từng file."],
    },
    {
      id: "du-lieu", name: "Dữ liệu", title: "Hai file đã tới, file thứ ba sắp tới",
      when: { station: "mo-dau", t: 0 }, camera: { at: [-4, 0.6, -2], w: 34 }, labels: ["file-0", "file-1", "cho-gui"],
      blocks: [
        "Vẫn 12 hóa đơn và 3 file của SuperMart, nhưng giờ đến lần lượt. Ta vào xem lúc **đợt ba** bắt đầu.",
        { table: { columns: ["Đợt", "File", "Đơn", "Màn hình sau đợt"], rows: [["1", "P0", "1, 2, 3, 4", "Bắc 15, Nam 7"], ["2", "P1", "9, 10, 11, 12", "Bắc 30, Nam 30"], ["3", "P2", "5, 6, 7, 8", "?"]], hero: 2 } },
      ],
    },
    {
      id: "cong-cu", name: "Công cụ", title: "Cộng lại từ đầu mỗi lần thì phí",
      when: { station: "mo-dau", t: 0 }, camera: { at: [29, 0, -4], w: 96 },
      blocks: ["Đọc lại mọi file cho mỗi hóa đơn mới thì càng về sau càng chậm.", "**Structured Streaming** chỉ đọc phần mới, rồi cộng vào con số đã nhớ. Đổi lại, nó phải nhớ hai thứ: đã đọc tới đâu, và tổng đang là bao nhiêu."],
    },
    {
      id: "doan-thu", name: "Đoán thử", title: "Sổ phải nhớ bao nhiêu?", guess: true,
      when: { station: "mo-dau", t: 0 }, camera: { see: ["so"], w: 20 },
      blocks: ["Sau ba đợt, 12 hóa đơn đã đi qua. Cuốn sổ cộng dồn có mấy dòng?"],
    },
  ],
  guess: {
    options: ["12, mỗi đơn một dòng", "10, bỏ hai đơn ngoài quý", "2, mỗi khu vực một dòng"], answer: 2,
    silent: "Sổ chỉ có 2 dòng, mỗi khu vực một dòng.",
    replies: ["Bạn đoán 12. Thật ra sổ chỉ có 2 dòng: nó nhớ tổng của từng khu vực, không nhớ từng đơn.", "Bạn đoán 10. Thật ra sổ chỉ có 2 dòng: nó nhớ tổng của từng khu vực, không nhớ từng đơn.", "Bạn đoán 2, và bạn đúng. Sổ lớn theo số khu vực, không theo số hóa đơn."],
  },

  tour: [
    {
      id: "hoa-don", name: "Hóa đơn", title: "Hóa đơn: thứ ta đi theo", when: { station: "mo-dau", t: 0 }, camera: { at: [-9, 0.7, 2], w: 14 }, labels: ["hero", "cho-gui"],
      what: "Một dòng trong bảng `orders`. Đơn 7 nằm trong file P2, file tới sau cùng.",
      role: "Được đọc, gắn khu vực, rồi cộng dồn vào tổng của miền Nam.",
      why: "Đơn 7 đến khi sổ đã có số. Nhờ vậy ta thấy được phần khó nhất: cộng tiếp vào cái đã nhớ.",
      facts: ["File P2: đơn 5, 6, 7, 8", "Cả 4 đơn đều trong quý 4"],
    },
    {
      id: "offset", name: "Offset", title: "Offset: đã đọc tới đâu", when: { station: "mo-dau", t: 0 }, camera: { at: [0, 0.6, -3], w: 23 }, labels: ["file-0", "file-1"],
      what: "Dấu cho biết nguồn đã được đọc tới chỗ nào. Với thư mục file, đó là danh sách file đã nhận.",
      role: "Giúp mỗi đợt chỉ lấy phần mới. P0 và P1 còn đó nhưng không bị đọc lại.",
      why: "Không có nó thì hoặc đọc sót, hoặc cộng trùng.",
      facts: ["Nguồn file: danh sách file", "Kafka: số thứ tự của message"],
    },
    {
      id: "driver", name: "Driver", title: "Driver: người hỏi theo nhịp", when: { station: "tram-1", t: 6 }, camera: { at: [15, 4.4, -14], w: 24 }, ring: [15, -15, 3.2], labels: ["driver"],
      what: "Vẫn là người lập kế hoạch như khi chạy một lần. Trong cảnh là tháp điều khiển.",
      role: "Đến nhịp thì hỏi thư mục có gì mới. Có thì mở một đợt, không có thì thôi. Nhịp đó gọi là **trigger**.",
      why: "Truy vấn này không có lúc kết thúc, nên phải có người lặp lại.",
      not: "Cửa hàng không báo cho nó. Ghi file xong là cửa hàng xong việc.",
      facts: ["Trigger trong lab: 2 giây", "Nhịp không có gì mới: khoảng 5 ms"],
    },
    {
      id: "checkpoint", name: "Checkpoint", title: "Checkpoint: nhật ký để làm tiếp", when: { station: "tram-3", t: 14 }, camera: { at: [23.4, 2, -14.4], w: 22 }, labels: ["nhat-ky"],
      what: "Một thư mục trên đĩa bền, nằm ngoài các máy của cụm.",
      role: "`offsets` ghi trước khi chạy đợt, `commits` ghi sau khi xong. `state` là bản lưu của cuốn sổ.",
      why: "Máy chết thì bật lại vẫn biết đang dở ở đâu.",
      not: "Nó không phải cuốn sổ đang dùng. Sổ ở chỗ task, đây là bản lưu.",
      facts: ["offsets, commits, sources, state"],
    },
    {
      id: "task", name: "Task", title: "Task đọc: làm như cũ", when: { station: "tram-4", t: 14 }, camera: { at: [17, 1.2, 1], w: 28 }, labels: ["task-doc", "cong-tam"],
      what: "Việc của Stage đầu: đọc file mới, lọc quý 4, gắn khu vực, cộng tạm.",
      role: "Giống hệt khi chạy một lần, chỉ khác là đầu vào chỉ có file của đợt này.",
      why: "Nhờ dùng chung engine, bạn không phải học cách viết truy vấn mới.",
      facts: ["Đợt 3: 1 file", "4 đơn thành 2 tổng tạm"],
    },
    {
      id: "shuffle", name: "Shuffle", title: "Shuffle: về đúng người giữ sổ", when: { station: "tram-5", t: 12 }, camera: { at: [34, 1, -1], w: 34 }, labels: ["dia", "xe"],
      what: "Bước chia lại theo khu vực, ghi ra đĩa rồi đi qua mạng.",
      role: "Đưa tổng tạm của mỗi khu vực tới đúng task đang giữ dòng sổ của khu vực đó.",
      why: "Số mới phải gặp số cũ thì mới cộng được.",
      facts: ["Chia thành 2 phần trong lab"],
    },
    {
      id: "so", name: "Sổ cộng dồn", title: "State: cuốn sổ giữa các đợt", when: { station: "tram-6", t: 1 }, camera: { at: [48, 1.4, -0.6], w: 28 }, ring: [53, -3.4, 3], labels: ["so", "phan-0", "phan-1"],
      what: "Kết quả tạm được giữ lại từ đợt này sang đợt sau, mỗi khu vực một dòng.",
      role: "Task đọc tổng cũ, cộng phần mới, ghi tổng mới.",
      why: "Nhờ nó mà không phải đọc lại hóa đơn cũ.",
      not: "Nó không giữ từng hóa đơn.",
      facts: ["2 dòng sau cả ba đợt", "Cả Bắc và Nam nằm ở phần 0"],
    },
  ],

  stations: [
    {
      id: "mo-dau", name: "Mở đầu", title: "Hóa đơn số 7 đến sau cùng", length: 10, camera: { at: [29, 0, -4], w: 92 },
      body: "Hai file đầu đã được cộng: Bắc 30, Nam 30. File thứ ba, có đơn 7, sắp tới. **Màn hình sẽ tự đổi số như thế nào?**",
      meter: ["Chờ", "Xong đợt 2", "Chưa có", "30 và 30", "Đợt 1, 2"],
    },
    {
      id: "tram-1", name: "Hỏi", title: "Tới nhịp thì driver hỏi", length: 20, enter: 3, mark: [10, -11], follow: false,
      body: "Cứ 2 giây, driver hỏi thư mục: có gì mới không? Lần này chưa có. Nó chỉ mất khoảng 5 ms rồi thôi, không chạy việc nào.",
      term: "Nhịp hỏi đó gọi là **trigger**.",
      camera: [{ t: 5, shot: { at: [9, 3.4, -9.6], w: 47 } }],
      labels: ["driver", "file-0", "file-1"],
      acts: [{ do: "signal", from: "driver", to: ["file-0", "file-1", "file-2"], t: [2, 16] }],
      meter: ["Hỏi nguồn", "Chưa mở", "Không có", "30 và 30", "Đợt 1, 2"],
      more: {
        title: "Ai biết có dữ liệu mới?", claim: LAB, sources: CF("mục N9.1"),
        blocks: [
          "Driver tự hỏi nguồn mỗi nhịp. Nguồn không báo ngược lại. Điều này đo được ở cả 3.5.5 và 4.0.0; release notes 4.1 đến 4.3 không nhắc tới thay đổi nào ở chỗ này.",
          { code: `.trigger(processingTime="2 seconds")` },
          "Nhịp không có dữ liệu mới thì không sinh job và không tốn số đợt. Số đợt chỉ tăng khi thật sự có dữ liệu.",
          "**Số liệu lấy từ đâu.** Con số 2 giây và 5 ms lấy từ lab có trigger 2 giây, chạy hai đợt đầu. Kết quả cộng dồn của ba đợt lấy từ một lab khác, chạy từng đợt rồi dừng.",
        ],
      },
    },
    {
      id: "tram-2", name: "File mới", title: "Nhịp sau, có file mới", side: "right", length: 26, enter: 9, mark: [-9, 7],
      body: "Cửa hàng ghi file P2 vào thư mục rồi đi. Tới nhịp kế tiếp, driver hỏi và thấy nó. P0, P1 đã đọc rồi nên không tính.",
      term: "Chỗ đã đọc tới gọi là **offset**.",
      camera: [{ t: 9, shot: { at: [-1, 1.6, -3], w: 34 } }],
      labels: ["file-0", "file-1", "file-2"],
      acts: [
        { do: "move", who: NEW, to: "file-2", t: [1, 7], each: 0.7 },
        { do: "signal", from: "driver", to: ["file-2"], t: [11, 22] },
      ],
      meter: ["Hỏi nguồn", "Mở đợt 3", "4", "30 và 30", "Đợt 1, 2"],
      more: {
        title: "Làm sao biết file nào mới", claim: LAB, sources: CF("mục N9.1, N9.2"),
        blocks: [
          "Checkpoint có thư mục `sources/` ghi danh sách file đã nhận. Driver so danh sách đó với thư mục thật, phần chênh ra là đợt mới.",
          "Với Kafka thì dễ hơn: mỗi message có số thứ tự, offset chỉ là số cuối cùng đã đọc.",
          { muted: "Spark đánh số đợt từ 0. Đợt ba của bài này có `batchId = 2`." },
        ],
      },
    },
    {
      id: "tram-3", name: "Ghi trước", title: "Ghi sổ trước, chạy sau", length: 22, enter: 3, mark: [19, -10.6], follow: false,
      body: "Trước khi đọc hóa đơn nào, driver ghi vào nhật ký: đợt 3 sẽ đọc tới file P2. Ghi xong mới giao việc.",
      term: "Nhật ký này nằm trong thư mục **checkpoint**.",
      camera: [{ t: 5, shot: { at: [15, 3.4, -11.6], w: 38 } }],
      labels: ["driver", "nhat-ky"],
      acts: [
        { do: "signal", from: "driver", to: ["nhat-ky"], t: [1, 8] },
        { do: "note", panel: "nhat-ky", row: 0, value: "đợt 1, 2, 3", t: [7, 8] },
        { do: "signal", from: "driver", to: ["task-doc"], t: [10, 20] },
      ],
      meter: ["Ghi offsets", "Đợt 3", "4", "30 và 30", "Đợt 1, 2"],
      more: {
        title: "Vì sao phải ghi trước", claim: LAB, sources: CF("mục N9.1, N9.2"),
        blocks: [
          "Nếu chạy trước rồi mới ghi, máy chết giữa chừng sẽ không biết đợt dở dang đã định đọc những gì. Ghi trước thì lúc bật lại chỉ việc đọc đúng khoảng đó.",
          { table: { caption: "Đợt đầu tiên trên 3.5.5, một lần chạy", columns: ["Pha", "Thời gian"], rows: [["Hỏi nguồn", "60 ms"], ["Ghi offsets", "26 ms"], ["Dựng plan", "130 ms"], ["Chạy job", "1.853 ms"], ["Ghi commits", "27 ms"]] } },
          { muted: "Một lần chạy trên máy cá nhân, không phải benchmark." },
        ],
      },
    },
    {
      id: "tram-4", name: "Đọc", title: "Chỉ đọc bốn hóa đơn mới", side: "right", length: 40, enter: 15, mark: [14, 9.4],
      body: "Từ đây mọi thứ như khi chạy một lần: lọc quý 4, gắn khu vực, cộng tạm. Đơn 7 cộng với đơn 8 thành 13 của miền Nam.",
      figure: { sum: ["9", "4"], total: "13" },
      term: "Một đợt nhỏ như vậy gọi là **micro-batch**.",
      camera: { at: [16.4, 1.2, 1], w: 29 },
      labels: ["task-doc", "cong-tam"],
      acts: [
        { do: "move", who: NEW, to: "lan/task-doc", t: [0, 9], each: 1 },
        { do: "pass", who: NEW, through: "task-doc", to: "lan/end", stamp: Object.fromEntries(ORDERS.filter((o) => o[1] === 2).map((o) => [`don-${o[0]}`, { note: o[3] }])), t: [13, 19], each: 1.8 },
        { do: "move", who: NEW, to: "cong-tam", t: [25.5, 28], each: 0.6 },
        { do: "merge", at: "cong-tam", into: [{ id: "moi-bac", from: ["don-5", "don-6"] }, { id: "moi-nam", from: ["don-7", "don-8"] }], t: [31, 35], each: 0.6 },
      ],
      meter: ["Chạy job", "Đợt 3", "4 → 2", "30 và 30", "Đợt 1, 2"],
      more: {
        title: "Truy vấn gần như không đổi", claim: LAB, sources: CF("mục N9.3, N9.4, N9.6"),
        blocks: [
          { code: `(spark.readStream.schema(schema).json(folder)\n  .filter("order_date >= '2026-10-01'")\n  .join(stores, "store_id")\n  .groupBy("region").sum("amount"))` },
          "So với bản chạy một lần, chỉ `read` thành `readStream`. Plan của mỗi đợt vẫn là đọc, lọc, join, cộng tạm, shuffle.",
          { table: { caption: "Bốn đơn của đợt 3", columns: ["Đơn", "Cửa hàng", "Khu vực", "Tiền"], rows: [["5", "S2", "Bắc", "8"], ["6", "S1", "Bắc", "6"], ["7", "S4", "Nam", "9"], ["8", "S3", "Nam", "4"]], hero: 2 } },
          "Đợt này không có đơn nào ngoài quý. Hai đơn bị lọc, đơn 3 và đơn 11, nằm ở hai đợt trước.",
        ],
      },
    },
    {
      id: "tram-5", name: "Qua mạng", title: "Đi tìm người giữ sổ", length: 26, enter: 8, mark: [33, 4], follow: false,
      body: "Sổ của miền Nam do một task cố định giữ. Tổng tạm 13 phải tới đúng chỗ đó, nên lại ghi ra đĩa rồi đi qua mạng.",
      term: "Vẫn là **shuffle**, lần này chia theo khu vực.",
      camera: [{ t: 8, shot: { at: [34, 1.4, -0.6], w: 36 } }],
      labels: ["dia", "xe", "phan-0", "phan-1"],
      acts: [
        { do: "move", who: ["moi-bac", "moi-nam"], to: "dia", t: [0.5, 4.5], each: 0.8 },
        { do: "ship", truck: "xe", who: ["moi-bac", "moi-nam"], to: { "moi-bac": "phan-0/2", "moi-nam": "phan-0/3" }, t: [7, 22] },
      ],
      meter: ["Chạy job", "Đợt 3", "2", "30 và 30", "Đợt 1, 2"],
      more: {
        title: "Vì sao task giữ sổ phải cố định", claim: LAB, sources: CF("mục N9.2, N9.4, N9.5, N9.6"),
        blocks: [
          "Lab đặt `spark.sql.shuffle.partitions = 2`, nên sổ có hai phần. Task số 0 luôn mở phần 0, task số 1 luôn mở phần 1. Khóa nào về phần nào là do hàm băm quyết định.",
          "Đọc thẳng sổ trên 4.0.0 thì thấy cả Bắc và Nam đều ở phần 0, phần 1 trống. Đó là ngẫu nhiên khi chỉ có hai khóa.",
          "Lab chạy trong một tiến trình. Cảnh vẽ hai máy để thấy đoạn đi qua mạng như trên cụm thật. Cách chia theo khu vực đúng như plan của lab.",
        ],
      },
    },
    {
      id: "tram-6", name: "Cộng dồn", title: "Mở sổ, cộng vào, ghi lại", side: "right", length: 30, enter: 9, mark: [49, 8],
      body: "Task lấy tổng cũ trong sổ ra, cộng phần mới của đợt này, rồi ghi tổng mới vào sổ. Không ai đọc lại hóa đơn cũ.",
      figure: { sum: ["30", "13"], total: "43" },
      term: "Cuốn sổ giữa các đợt gọi là **state**.",
      camera: { at: [48, 1.4, -1], w: 29 },
      labels: ["so", "phan-0"],
      acts: [
        { do: "move", who: ["so-bac", "so-nam"], to: { "so-bac": "phan-0/0", "so-nam": "phan-0/1" }, t: [1, 6], each: 0.8 },
        { do: "merge", at: "phan-0", into: [{ id: "tong-bac", from: ["so-bac", "moi-bac"], slot: "0" }, { id: "tong-nam", from: ["so-nam", "moi-nam"], slot: "1" }], t: [10, 14.5], each: 0.8 },
        { do: "copy", who: "tong-bac", to: { "ghi-bac": "so/2" }, t: [18, 23] },
        { do: "copy", who: "tong-nam", to: { "ghi-nam": "so/3" }, t: [19, 24] },
        { do: "note", panel: "nhat-ky", row: 1, value: "đợt 1, 2, 3", t: [25, 26] },
      ],
      meter: ["Chạy job", "Đợt 3", "2", "44 và 43", "Đợt 1, 2"],
      more: {
        title: "Hai toán tử chỉ streaming mới có", claim: LAB, sources: CF("mục N9.2, N9.4, N9.6"),
        blocks: [
          { code: "StateStoreRestore   đọc tổng cũ\nStateStoreSave      ghi tổng mới" },
          { table: { caption: "Sổ sau mỗi đợt", columns: ["Đợt", "Bắc", "Nam", "Số dòng"], rows: [["1", "15", "7", "2"], ["2", "30", "30", "2"], ["3", "44", "43", "2"]], hero: 2 } },
          "Sổ lớn theo **số khóa**, không theo số hóa đơn. Thêm một triệu hóa đơn thì sổ vẫn hai dòng.",
          "Phần thay đổi của mỗi đợt cũng được ghi vào checkpoint, trong thư mục `state/`, để máy khác dựng lại được cuốn sổ.",
        ],
      },
    },
    {
      id: "tram-7", name: "Ghi sau", title: "Số lên màn hình, rồi mới đánh dấu xong", length: 28, enter: 8, mark: [62, 6], follow: false,
      body: "Kết quả ra màn hình. Sau đó driver mới ghi vào nhật ký rằng đợt 3 đã xong.",
      term: "Ghi trước là `offsets`, ghi sau là **commits**. Hai dấu đi thành cặp.",
      camera: [{ t: 8, shot: { at: [58, 2.4, -2], w: 34 } }, { t: 15, shot: { at: [45, 2, -7], w: 66 } }],
      labels: ["driver", "nhat-ky"],
      acts: [
        { do: "move", who: ["tong-bac", "tong-nam"], to: { "tong-bac": "man-hinh/0", "tong-nam": "man-hinh/1" }, t: [1, 8], each: 1 },
        { do: "signal", from: "driver", to: ["nhat-ky"], t: [14, 22] },
        { do: "note", panel: "nhat-ky", row: 2, value: "đợt 1, 2, 3", t: [21, 22] },
      ],
      meter: ["Ghi commits", "Xong đợt 3", "2", "44 và 43", "Đợt 1, 2, 3"],
      more: {
        title: "Đọc nhật ký thế nào", claim: LAB, sources: CF("mục N9.1, N9.2"),
        blocks: [
          { table: { columns: ["Nhật ký có", "Nghĩa là"], rows: [["offsets và commits của đợt 3", "Đợt 3 đã xong, sang đợt 4"], ["chỉ có offsets của đợt 3", "Đang dở đợt 3, phải chạy lại"]] } },
          "Trong lab, ghi `commits` mất 27 ms ở đợt đầu tiên.",
        ],
      },
    },
    {
      id: "tram-8", name: "Sự cố", title: "Nếu driver chết thì sao?", side: "right", length: 28, enter: 5, mark: [19, -10.6], follow: false,
      body: "Giả sử driver tắt rồi bật lại. Nó mở nhật ký: đợt 3 đã có đủ hai dấu nên không làm lại. Nó nạp sổ từ bản lưu và chờ file kế tiếp.",
      term: "Thiếu dấu `commits` thì nó chạy lại đúng đợt đó.",
      camera: [{ t: 5, shot: { at: [19, 4.6, -14.4], w: 40 } }],
      labels: ["driver", "nhat-ky"],
      acts: [
        { do: "fail", what: "driver", t: [3, 5], until: 12 },
        { do: "signal", from: "nhat-ky", to: ["driver"], t: [15, 23] },
      ],
      meter: ["Bật lại", "Xong đợt 3", "Chưa có", "44 và 43", "Đợt 1, 2, 3"],
      more: {
        title: "Làm tiếp, không đếm hai lần", claim: "background", sources: CF("mục N9.2, N9.7"),
        blocks: [
          "Lúc bật lại, Spark đọc `commits/` để biết đợt cuối đã xong, nạp sổ từ `state/`, rồi xem có đợt nào mới có `offsets` mà chưa có `commits` không. Có thì chạy lại đợt đó với đúng khoảng offset cũ.",
          "Chỉ một executor chết thì nhẹ hơn: Spark chạy lại các task bị mất trong đợt, như khi chạy một lần.",
          { limit: "**Chưa chạy thử:** repo không có lab làm driver chết thật. Phần này theo thiết kế của Structured Streaming và nội dung checkpoint đọc được trong lab." },
        ],
      },
    },
    {
      id: "ket", name: "Màn hình", title: "Bắc 44, Nam 43. Và chờ tiếp.", length: 20, enter: 7, follow: false,
      body: "Đúng bằng kết quả khi cộng cả 12 hóa đơn một lượt. Khác ở chỗ truy vấn chưa kết thúc: hai giây nữa driver lại hỏi.",
      term: "Đơn 7 góp 9 vào con số 43 của miền Nam.",
      camera: [{ t: 7, shot: { at: [68, 3.6, -0.6], w: 25 } }],
      meter: ["Chờ", "Xong đợt 3", "Chưa có", "44 và 43", "Đợt 1, 2, 3"],
      more: {
        title: "Chậm nhất ở đâu?", claim: LAB, sources: CF("mục N9.1, N9.9"),
        blocks: ["Một hóa đơn phải chờ tới nhịp hỏi kế tiếp, rồi chờ cả đợt chạy xong. Nhịp trigger và thời gian chạy một đợt quyết định độ trễ.\n\nReal-time Mode của Spark 4.x đổi cách một đợt chạy để rút ngắn phần này. Xem trang Độ trễ và Real-time Mode trong chương Streaming."],
      },
    },
  ],

  profile: {
    title: "Hồ sơ flow", claim: LAB, sources: CF("mục N9.0 đến N9.7"),
    blocks: [
      {
        facts: [
          ["Câu hỏi", "Doanh thu quý 4/2026 theo khu vực, tự cập nhật"],
          ["Dữ liệu vào", "3 file JSON, mỗi file 4 hóa đơn, đến lần lượt. Bảng `stores` 4 dòng"],
          ["Kết quả", "Bắc 44, Nam 43"],
          ["Công nghệ", "Spark Structured Streaming, chạy trên 3.5.5 và 4.0.0, cùng số"],
          ["Kiểu chạy", "Stream, từng micro-batch"],
          ["Cụm máy", "Lab chạy `local[2]` trong một tiến trình. Hai executor trong cảnh là minh họa"],
          ["Cấu hình", "`spark.sql.shuffle.partitions = 2`"],
        ],
      },
      { table: { caption: "Ba đợt", columns: ["Đợt", "File", "Đơn hợp lệ", "Bắc", "Nam"], rows: [["1", "P0", "3", "15", "7"], ["2", "P1", "3", "30", "30"], ["3", "P2", "4", "44", "43"]] } },
    ],
  },
})
