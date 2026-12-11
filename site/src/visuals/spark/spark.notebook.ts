import type { NotebookInput } from "@docframes/notebook/schema"
import { defineNotebook } from "@docframes/notebook/validate"

/**
 * Spark, told with the Docframes notebook (frame 2).
 * Facts: spark repo, docs/01-overview.md, 02-architecture.md, 03-core-flow.md.
 */

type Chapter = NotebookInput["chapters"][number]
type Prop = NonNullable<Chapter["story"]>[number]["scene"][number]
type At = [number, number]
type Figure = Extract<Chapter["blocks"][number], { figure: unknown }>["figure"]
type Thing = Extract<Figure, { how: "steps" }>["picture"]["things"][number]
type Put = NonNullable<Extract<Figure, { how: "steps" }>["states"][number]["put"]>

// ---- story. Everyday words only until the last page, which gives things their real names.
const heap = (cols: number[], x: number, z: number, step = 0.82): Prop[] => cols.map((high, i) => ({ is: "crate", at: [x + (i % 4) * step, z + Math.floor(i / 4) * 0.8] as At, high }))
const shops = Array.from({ length: 12 }, (_, i): Prop => ({ is: "shop", at: [-4.3 + (i % 4) * 1.05, -2.3 + Math.floor(i / 4) * 1.35], size: 0.33 }))
/** Four desks, two on each page. The same room from page 7 to the end. */
const DESKS: At[] = [[-3.5, 0.3], [-1.5, 0.3], [1.5, 0.3], [3.5, 0.3]]
const room = (skip = -1, sheets = 0): Prop[] => [
  ...DESKS.filter((_, i) => i !== skip).map(([x, z]): Prop => ({ is: "person", at: [x, z - 0.75], role: "worker" })),
  ...DESKS.map((at): Prop => ({ is: "desk", at, sheets })),
]
const each = (z: number): Prop[] => DESKS.map(([x], i) => ({ is: "crate", at: [x, z], hero: i === 1 }))

const story: Chapter["story"] = [
  { say: "Cuối ngày, cửa hàng SuperMart gửi hóa đơn về văn phòng.", alt: "Một cửa hàng và một tờ hóa đơn số 7", scene: [{ is: "shop", at: [-2.4, -0.6], size: 1.25, name: "SuperMart" }, { is: "sheet", at: [2.4, 0.2], hero: true, size: 2 }] },
  { say: "Lúc còn ít cửa hàng, một người ngồi cộng là xong.", alt: "Một người ngồi bàn, cạnh một thùng hóa đơn", size: 2, scene: [{ is: "person", at: [-2.4, -1], role: "worker" }, { is: "desk", at: [-2.4, 0.2], sheets: 2 }, { is: "crate", at: [2.4, 0.3], hero: true }] },
  { say: "Rồi SuperMart có 1.000 cửa hàng. Một năm có 3 tỷ hóa đơn.", alt: "Rất nhiều cửa hàng và một núi thùng hóa đơn", scene: [...shops, ...heap([2, 3, 3, 2, 2, 3, 2, 1], 1.2, -1.2, 0.95)] },
  { say: "Giám đốc hỏi: “Quý này mỗi khu vực thu bao nhiêu, món nào bán chạy nhất?”", alt: "Giám đốc cầm tờ câu hỏi, đứng trước người làm và thùng hóa đơn", size: 1.6, scene: [{ is: "board", at: [-2.5, -1.7], lines: ["Mỗi khu vực thu bao nhiêu?", "Món nào bán chạy nhất?"], wide: 2.6 }, { is: "person", at: [-1.2, 0.6], role: "boss", hold: "sheet" }, { is: "person", at: [1.9, -0.7], role: "worker" }, { is: "desk", at: [1.9, 0.25], sheets: 2 }, { is: "crate", at: [3.9, 0], high: 2 }] },
  { say: "Một người lật từng tờ sẽ mất hàng chục năm.", alt: "Một người ngồi giữa núi thùng hóa đơn", scene: [...heap([3, 2, 3, 2, 2, 3, 2, 1], -4.4, -1.8, 0.95), { is: "person", at: [0.6, 0.2], role: "worker" }, { is: "desk", at: [0.6, 1], sheets: 4 }, ...heap([2, 3, 3, 1, 3, 2], 1.9, -1.8, 0.95)] },
  { say: "Thay người giỏi hơn, bàn rộng hơn cũng không kịp.", alt: "Vẫn núi thùng đó, người làm có bàn to hơn", scene: [...heap([3, 2, 3, 2, 2, 3, 2, 1], -4.4, -1.8, 0.95), { is: "person", at: [0.2, 0], role: "worker" }, { is: "desk", at: [0.2, 1.1], sheets: 8, size: 1.8 }, ...heap([2, 3, 3, 1], 1.9, -1.8, 0.95)] },
  { say: "Vậy thì chia thùng cho nhiều người, ai cũng làm cùng lúc. Có thêm một người lo cấp bàn.", alt: "Bốn người ngồi bốn bàn, mỗi bàn một thùng. Một người khác đứng phía sau lo cấp bàn", scene: [...room(-1, 1), ...each(1.6), { is: "person", at: [0.75, -2.2], role: "helper", hold: "board" }] },
  { say: "Trưởng phòng viết kế hoạch trước, rồi phát phiếu việc. Mỗi phiếu ghi đủ việc phải làm với một thùng của quý này.", alt: "Trưởng phòng đứng cạnh bảng kế hoạch, nhân viên ngồi chờ", scene: [{ is: "board", at: [-2.3, -2.3], lines: ["1. Chỉ mở thùng quý này", "2. Cộng tạm", "3. Gom theo khu vực"], wide: 3 }, { is: "person", at: [0, -1.9], role: "chief", hold: "board" }, ...room(), ...each(1.6)] },
  { say: "Ai cầm phiếu nào thì cộng tạm thùng đó, xong thì nộp.", alt: "Mỗi bàn có một mẩu giấy cộng tạm", scene: [...room(-1, 3), ...each(1.6), { is: "sheet", at: [-1.5, 2.5], hero: true, size: 0.62 }, { is: "sheet", at: [-3.5, 2.5], size: 0.62 }, { is: "sheet", at: [1.5, 2.5], size: 0.62 }, { is: "sheet", at: [3.5, 2.5], size: 0.62 }] },
  { say: "Rồi gom giấy cùng khu vực về một chỗ. Chuyển giấy qua lại là việc tốn công nhất.", alt: "Các mẩu giấy bay từ bàn này sang những hộp dán nhãn Bắc, Trung, Nam", scene: [...room(), { is: "bin", at: [-2.9, 2.2], name: "Bắc" }, { is: "bin", at: [0.6, 2.2], name: "Trung" }, { is: "bin", at: [3.2, 2.2], name: "Nam" }, { is: "fly", from: [-3.5, 0.3], to: [0.6, 2.2] }, { is: "fly", from: [-1.5, 0.3], to: [3.2, 2.2], hero: true }, { is: "fly", from: [1.5, 0.3], to: [-2.9, 2.2] }, { is: "fly", from: [3.5, 0.3], to: [0.6, 2.2] }] },
  { say: "Có người nghỉ giữa chừng? Đưa đúng phiếu đó cho người khác. Ai làm cũng ra cùng kết quả.", alt: "Một bàn trống, thùng của bàn đó chuyển sang bàn bên cạnh", scene: [...room(1), { is: "crate", at: [-3.5, 1.6] }, { is: "crate", at: [1.1, 1.6] }, { is: "crate", at: [1.95, 1.6], hero: true }, { is: "crate", at: [3.5, 1.6] }, { is: "person", at: [0, -1.9], role: "chief", hold: "board" }] },
  { say: "Giám đốc có câu trả lời.", alt: "Bảng kết quả đứng trước mặt giám đốc", size: 1.6, scene: [{ is: "board", at: [-2.4, -0.6], lines: ["Bán chạy nhất", "Bắc: Sữa", "Nam: Bánh"], wide: 2.3 }, { is: "person", at: [1.6, 0.4], role: "boss", hold: "sheet" }, { is: "person", at: [3.3, -0.4], role: "chief" }] },
  {
    say: "Giờ gọi mọi thứ bằng tên thật.", alt: "Trưởng phòng, người cấp bàn, nhân viên, thùng và giấy chuyển bàn, mỗi thứ có tên thật phía trước",
    scene: [{ is: "person", at: [-3.9, -1.6], role: "chief", hold: "board", name: "driver" }, { is: "person", at: [-1.5, -1.6], role: "helper", hold: "board", name: "cluster manager" }, { is: "person", at: [1.6, -2], role: "worker" }, { is: "desk", at: [1.6, -1.2], sheets: 2 }, { is: "person", at: [3.7, -2], role: "worker" }, { is: "sheet", at: [-0.7, 1.2], size: 0.9 }, { is: "label", at: [-0.7, 2.2], name: "task" }, { is: "label", at: [2.65, -0.3], name: "executor" }, { is: "label", at: [2.6, 2.4], name: "shuffle" }, { is: "desk", at: [3.7, -1.2], sheets: 2 }, { is: "crate", at: [-2.7, 1.2], hero: true, name: "partition" }, { is: "bin", at: [1.2, 1.4], name: "Bắc" }, { is: "bin", at: [3.9, 1.4], name: "Nam" }, { is: "fly", from: [1.2, 1.4], to: [3.9, 1.4], hero: true }],
    rename: [{ old: "Trưởng phòng", real: "driver" }, { old: "Nhân viên", real: "executor" }, { old: "Người cấp bàn", real: "cluster manager" }, { old: "Thùng hóa đơn", real: "partition" }, { old: "Phiếu việc", real: "task" }, { old: "Gom giấy", real: "shuffle" }],
  },
]


// ---- architecture
const drawings: NotebookInput["drawings"] = [
  {
    id: "spark", title: "Spark, tách từng lớp", start: "driver",
    layers: [
      { name: "Nơi viết code", parts: [{ id: "client", name: "Client", look: "screen", at: [0, 0], side: "right", what: "Chương trình của bạn: script, notebook hoặc spark-submit.", does: "Gửi code DataFrame hoặc SQL.", not: "Chạy phép tính trên dữ liệu lớn. Ở chế độ Classic, client nằm chung tiến trình với driver; bản vẽ này vẽ tách rời như Spark Connect." }] },
      { name: "Nơi lập kế hoạch", parts: [{ id: "driver", name: "Driver", look: "planner", at: [0, 0], side: "right", what: "Bộ não của một ứng dụng Spark.", does: "Biến code thành plan, cắt thành stage, giao task cho executor.", not: "Đọc dữ liệu đầu vào.", inside: "driver" }] },
      { name: "Nơi cấp máy", parts: [{ id: "cm", name: "Cluster manager", look: "tower", at: [92, -20], side: "right", what: "Người quản lý máy: Kubernetes, YARN hoặc Standalone.", does: "Khởi động executor khi driver xin.", not: "Biết gì về truy vấn." }] },
      { name: "Nơi làm việc", parts: [
        { id: "e1", name: "Executor 1", look: "machine", at: [-80, 18], side: "left", what: "Một tiến trình chạy trên một máy, có nhiều chỗ để chạy task cùng lúc.", does: "Chạy task, giữ cache, ghi shuffle file.", not: "Quyết định thứ tự việc." },
        { id: "e2", name: "Executor 2", look: "machine", at: [80, 18], side: "right", what: "Giống hệt Executor 1, chạy trên máy khác.", does: "Chạy task, giữ cache, ghi shuffle file. Lấy phần dữ liệu mình cần từ Executor 1.", not: "Quyết định thứ tự việc." },
      ] },
      { name: "Nơi chứa dữ liệu", parts: [{ id: "storage", name: "Storage", look: "drums", at: [0, 10], side: "right", what: "Kho dữ liệu: S3, HDFS, với file Parquet, Delta hoặc Iceberg. Không thuộc về Spark.", does: "Giữ dữ liệu đầu vào và kết quả.", not: "Tính toán." }] },
    ],
    links: [
      { from: "client", to: "driver", text: "code" },
      { from: "driver", to: "cm", text: "xin executor" },
      { from: "driver", to: "e1", text: "task" },
      { from: "storage", to: "e1", text: "đọc thẳng" },
      { from: "e1", to: "e2", text: "shuffle" },
    ],
  },
  {
    id: "driver", title: "Bên trong driver", start: "catalyst",
    layers: [
      { name: "Nhận và lập plan", parts: [
        { id: "session", name: "SparkSession", look: "screen", at: [-80, 10], side: "left", what: "Cửa vào của ứng dụng.", does: "Nhận code DataFrame hoặc SQL.", not: "Tối ưu hay chạy việc gì." },
        { id: "catalyst", name: "Catalyst", look: "planner", at: [80, 10], side: "right", what: "Bộ tối ưu truy vấn.", does: "Đẩy filter xuống, cắt cột thừa, chọn cách join rồi ra physical plan.", not: "Biết dữ liệu thật to bao nhiêu trước khi chạy. Nó chỉ ước lượng." },
      ] },
      { name: "Cắt và giao việc", parts: [
        { id: "dag", name: "DAGScheduler", look: "plain", at: [-80, 10], side: "left", what: "Người cắt plan.", does: "Cắt plan thành stage tại mỗi chỗ cần shuffle. Stage sau chờ stage trước xong.", not: "Chọn task chạy ở máy nào." },
        { id: "task", name: "TaskScheduler", look: "machine", at: [80, 10], side: "right", what: "Người giao việc.", does: "Biến mỗi partition thành một task, giao cho chỗ trống trên executor, ưu tiên nơi gần dữ liệu.", not: "Cắt stage." },
      ] },
      { name: "Theo dõi và điều chỉnh", parts: [
        { id: "mot", name: "MapOutputTracker", look: "drums", at: [-80, 10], side: "left", what: "Cuốn sổ ghi chỗ để shuffle file.", does: "Nhớ file nào nằm ở executor nào, mỗi đoạn bao nhiêu byte.", not: "Giữ dữ liệu shuffle. Dữ liệu nằm trên đĩa của executor." },
        { id: "aqe", name: "AQE", look: "planner", at: [80, 10], side: "right", what: "Phần sửa plan trong lúc chạy.", does: "Sau mỗi stage, dùng số liệu thật để gộp partition nhỏ, đổi cách join, tách phần quá lớn.", not: "Sửa stage đã chạy xong." },
      ] },
    ],
    links: [
      { from: "session", to: "catalyst", text: "code" },
      { from: "catalyst", to: "dag", text: "physical plan" },
      { from: "dag", to: "task", text: "stage" },
      { from: "mot", to: "aqe", text: "kích thước thật" },
    ],
  },
]

// ---- figures

/** kéo: three boxes, one to four people. Who does which box, in which turn. */
const turns = (people: number, boxes: [who: number, turn: number][]): Put => ({
  ...Object.fromEntries([0, 1, 2].map((t) => [`turn-${t + 1}`, { faded: t > Math.max(...boxes.map((b) => b[1])) }])),
  ...Object.fromEntries([0, 1, 2, 3].map((i) => [`person-${i + 1}`, { show: i < people }])),
  ...Object.fromEntries(boxes.map(([who, turn], i) => [`box-${i + 1}`, { at: [209 + turn * 130, 96 + who * 70] as At }])),
  wait: { show: people > 3 },
})
const share: Figure = {
  how: "drag", asks: "Thêm người thứ tư có nhanh hơn không?", axis: "Số người làm", claim: "illustration",
  picture: {
    high: 330,
    things: [
      ...[0, 1, 2].map((t): Thing => ({ id: `turn-${t + 1}`, is: "zone", at: [150 + t * 130, 34], wide: 118, high: 286, title: `Lượt ${t + 1}` })),
      ...[0, 1, 2, 3].map((i): Thing => ({ id: `person-${i + 1}`, is: "person", at: [76, 100 + i * 70], faded: i === 3 })),
      { id: "wait", is: "text", at: [209, 290], text: "ngồi chờ", quiet: true },
      ...[0, 1, 2].map((i): Thing => ({ id: `box-${i + 1}`, is: "crate", at: [209, 96 + i * 70], size: 1.2, hero: i === 1 })),
    ],
  },
  states: [
    { name: "1", says: "Một người làm lần lượt. Ba thùng mất ba lượt.", put: turns(1, [[0, 0], [0, 1], [0, 2]]) },
    { name: "2", says: "Hai người làm cùng lúc. Còn lại một thùng nên vẫn cần lượt thứ hai.", put: turns(2, [[0, 0], [1, 0], [0, 1]]) },
    { name: "3", says: "Mỗi người một thùng. Xong trong một lượt.", put: turns(3, [[0, 0], [1, 0], [2, 0]]) },
    { name: "4", says: "Vẫn một lượt. Chỉ có ba thùng nên người thứ tư ngồi chờ.", put: turns(4, [[0, 0], [1, 0], [2, 0]]) },
  ],
}

/** bật/tắt: a heap of 24 boxes, for one person or for eight. */
const deskAt = (i: number): At => [70 + (i % 4) * 140, 128 + Math.floor(i / 4) * 142]
const ROWS = [7, 6, 5, 4, 2]
const heapAt = (i: number): At => {
  let [row, left] = [0, i]
  while (left >= ROWS[row]!) left -= ROWS[row++]!
  return [196 + left * 52 + row * 26, 292 - row * 40]
}
const many: Figure = {
  how: "toggle", asks: "Vì sao một máy mạnh hơn không đủ?", axis: "Ai làm?", claim: "illustration",
  picture: {
    high: 310, note: "Hình vẽ ít người và ít thùng hơn số thật.",
    things: [
      ...Array.from({ length: 8 }, (_, i): Thing => ({ id: `person-${i}`, is: "person", at: [deskAt(i)[0], deskAt(i)[1] - 34], show: false })),
      { id: "alone", is: "person", at: [78, 282] },
      { id: "table", is: "table", at: [82, 282], wide: 96 },
      ...Array.from({ length: 24 }, (_, i): Thing => ({ id: `box-${i}`, is: "crate", at: heapAt(i), hero: i === 23 })),
    ],
  },
  states: [
    { name: "Một người", says: "3 tỷ tờ, một người. Mỗi tờ vài giây thì cũng hàng chục năm. Người giỏi hơn vẫn chỉ mở được một thùng mỗi lúc." },
    {
      name: "Nhiều người", says: "1.000 người, mỗi người 3 triệu tờ, làm cùng lúc. Thùng nào cũng có người mở.",
      put: {
        alone: { show: false }, table: { show: false },
        ...Object.fromEntries(Array.from({ length: 8 }, (_, i) => [`person-${i}`, { show: true, after: i * 35 }])),
        ...Object.fromEntries(Array.from({ length: 24 }, (_, i) => [`box-${i}`, { at: [deskAt(i % 8)[0] - 34 + Math.floor(i / 8) * 34, deskAt(i % 8)[1]] as At, size: 0.72 }])),
      },
    },
  ],
}

/** bước: the five jobs of the SQL query, on the twelve orders. Colour = product, number = order. */
const SLIPS: [order: number, product: "blue" | "amber" | "pink", region: 0 | 1][] = [[1, "blue", 0], [2, "amber", 0], [3, "blue", 0], [4, "blue", 1], [9, "blue", 1], [10, "blue", 0], [11, "pink", 0], [12, "amber", 1], [5, "blue", 0], [6, "amber", 0], [7, "amber", 1], [8, "pink", 1]]
const OUT = [3, 11]
/** Region boxes: one column per product, the orders of one product on top of each other. */
const inRegion = (index: number): At => {
  const [order, product, region] = SLIPS[index]!
  const same = SLIPS.filter(([o, p, r]) => p === product && r === region && !OUT.includes(o)).findIndex(([o]) => o === order)
  return [72 + region * 280 + ["blue", "amber", "pink"].indexOf(product) * 72, 98 + same * 42]
}
const SUMS: [id: string, region: 0 | 1, product: 0 | 1 | 2, text: string][] = [["bac-sua", 0, 0, "33"], ["bac-banh", 0, 1, "11"], ["nam-sua", 1, 0, "19"], ["nam-banh", 1, 1, "20"], ["nam-nuoc", 1, 2, "4"]]
const regionsOn: Put = { ...Object.fromEntries([0, 1, 2].map((i) => [`file-${i}`, { show: false }])), "region-0": { show: true }, "region-1": { show: true } }
const namesOn: Put = Object.fromEntries(["Sua", "Banh", "Nuoc"].flatMap((_, p) => [0, 1].map((r) => [`name-${r}-${p}`, { show: r === 1 || p < 2 }])))
const placed = (show: boolean): Put => Object.fromEntries(SLIPS.map(([o], i) => [`don-${o}`, OUT.includes(o) ? { show: false } : { at: inRegion(i), show }]))
const sums = (faded: string[] = []): Put => Object.fromEntries(SUMS.map(([id]) => [id, { show: true, faded: faded.includes(id) }]))
const query: Figure = {
  how: "steps", asks: "Từ 12 hóa đơn tới đáp án cần mấy việc?", claim: "measured", sources: [{ label: "docs/03-core-flow.md, 0.1 đến 0.3, 1.7" }],
  picture: {
    high: 290, note: "Số trên mẩu giấy là mã hóa đơn. Xanh là Sua, vàng là Banh, hồng là Nuoc. Ở bước Cộng, số là doanh thu.",
    things: [
      ...[0, 1, 2].map((i): Thing => ({ id: `file-${i}`, is: "zone", at: [20 + i * 180, 40], wide: 160, high: 130, title: `File P${i}` })),
      ...[0, 1].map((r): Thing => ({ id: `region-${r}`, is: "zone", at: [20 + r * 280, 40], wide: 240, high: 236, title: ["Bac", "Nam"][r]!, show: false })),
      ...[0, 1].flatMap((r) => ["Sua", "Banh", "Nuoc"].map((name, p): Thing => ({ id: `name-${r}-${p}`, is: "text", at: [72 + r * 280 + p * 72, 68], text: name, quiet: true, show: false }))),
      ...SUMS.map(([id, r, p, text]): Thing => ({ id, is: "slip", at: [72 + r * 280 + p * 72, 130], size: 1.5, color: (["blue", "amber", "pink"] as const)[p], text, show: false })),
      ...SLIPS.map(([o, color], i): Thing => ({ id: `don-${o}`, is: "slip", at: [66 + Math.floor(i / 4) * 180 + (i % 2) * 68, 76 + Math.floor((i % 4) / 2) * 54], color, ...(o === 7 ? { hero: true } : { text: String(o) }) })),
    ],
  },
  states: [
    { name: "Dữ liệu", real: "orders", says: "12 hóa đơn nằm trong 3 file. Mỗi hóa đơn ghi mã cửa hàng, món, số tiền và ngày." },
    { name: "Lọc", real: "WHERE", says: "Đơn 3 là tháng 9, đơn 11 là tháng 8. Cả hai ngoài quý 4 nên bị bỏ. Còn 10 đơn.", put: { "don-3": { faded: true }, "don-11": { faded: true } } },
    { name: "Ghép và gom", real: "JOIN, GROUP BY", says: "Tra bảng cửa hàng để biết mỗi đơn thuộc khu vực nào, rồi để các đơn cùng món nằm chung một cột.", put: { ...regionsOn, ...namesOn, ...placed(true) } },
    { name: "Cộng", real: "SUM", says: "Mỗi cột thành một con số. 10 đơn còn 5 tổng. Đơn 7 góp 9 vào số 20 của Banh ở Nam.", put: { ...regionsOn, ...namesOn, ...placed(false), ...sums() } },
    { name: "Lấy hai món đầu", real: "ROW_NUMBER, rk <= 2", says: "Xếp hạng riêng trong từng khu vực. Nuoc ở Nam đứng thứ ba nên bị bỏ. Còn 4 dòng, đúng là đáp án.", put: { ...regionsOn, ...namesOn, ...placed(false), ...sums(["nam-nuoc"]) } },
  ],
}

/** bước: the accounting office. Nine slips: three desks, three regions each. */
const REGIONS = [["Bắc", "blue"], ["Trung", "amber"], ["Nam", "pink"]] as const
const slips = (put: (desk: number, region: number, i: number) => Put[string]): Put => Object.fromEntries(Array.from({ length: 9 }, (_, i) => [`slip-${i}`, put(Math.floor(i / 3), i % 3, i)]))
const only = (id: string, show: boolean): Put => Object.fromEntries([0, 1, 2].map((d) => [`${id}-${d}`, { show }]))
const gathered: Put = { plan: { show: false }, ...only("box", false), ...only("tray", true), ...only("region", true) }
const office: Figure = {
  how: "steps", asks: "Bước nào khiến mọi người phải đi lại?", claim: "illustration",
  picture: {
    high: 330,
    things: [
      { is: "person", role: "chief", at: [280, 78] },
      { id: "plan", is: "sign", at: [318, 12], wide: 178, lines: ["Thùng của quý này", "Ba cột là đủ"] },
      ...[0, 1, 2].flatMap((d): Thing[] => [
        { is: "person", at: [110 + d * 170, 168] },
        { is: "table", at: [110 + d * 170, 168] },
        { id: `tray-${d}`, is: "zone", at: [48 + d * 170, 232], wide: 124, high: 66, show: false },
        { id: `region-${d}`, is: "text", at: [110 + d * 170, 318], text: REGIONS[d]![0], show: false },
        { id: `box-${d}`, is: "crate", at: [110 + d * 170, 276], size: 1.15, hero: d === 1 },
      ]),
      ...Array.from({ length: 9 }, (_, i): Thing => ({ id: `slip-${i}`, is: "slip", at: [110 + Math.floor(i / 3) * 170, 270], color: REGIONS[i % 3]![1], text: REGIONS[i % 3]![0][0]!, show: false })),
    ],
  },
  states: [
    { name: "Lập kế hoạch", real: "Catalyst", says: "Trưởng phòng đọc hết câu hỏi rồi mới giao việc: mở thùng nào, chép cột nào. Chưa ai đụng vào giấy." },
    { name: "Cộng tạm", real: "partial aggregation", says: "Mỗi người mở thùng của mình, ghi mỗi khu vực một mẩu giấy. Không ai phải hỏi ai.", put: { plan: { show: false }, ...slips((d, r) => ({ show: true, at: [72 + d * 170 + r * 38, 206] })) } },
    { name: "Gom theo khu vực", real: "shuffle", says: "Mẩu giấy cùng khu vực về cùng một bàn. Mọi người phải đi lại, nên đây là bước tốn công nhất.", put: { ...gathered, ...slips((d, r, i) => ({ show: true, at: [72 + r * 170 + d * 38, 265], after: i * 55 })) } },
    { name: "Cộng lần cuối", real: "final aggregation", says: "Mỗi bàn cộng ba mẩu giấy thành một con số. Trưởng phòng ghép lại là có báo cáo.", put: { ...gathered, ...slips((d, r) => ({ show: d === 0, at: [110 + r * 170, 265], size: 1.35 })) } },
  ],
}

const doc = (file: string, section: string) => [{ label: `docs/${file}, ${section}` }]

/** The two 3D flows. They live in the Data flow chapter; chapters 4 to 6 open them too. */
const batchFlow = (text: string) => ({ journey: "supermart", title: "Flow 3D: Spark cơ bản", text })
const streamFlow = (text: string) => ({ journey: "supermart-stream", title: "Flow 3D: Spark Streaming", text })

export const sparkNotebook = defineNotebook({
  schemaVersion: 1,
  kind: "notebook",
  id: "spark",
  title: "Spark",
  cover: { object: "crate", color: "green" },
  hero: { mark: "7", name: "hóa đơn số 7", ticket: { tag: "Bánh", side: "đơn 7", value: "9", note: "cửa hàng S4" } },
  drawings,
  chapters: [
    {
      id: "intro", part: "intro", title: "Giới thiệu", asks: "Cuốn sổ này giải bài toán gì?", minutes: 4,
      summary: "Bài toán cả cuốn sổ đi giải, mỗi chương trả lời câu hỏi nào, đọc xong bạn trả lời được gì, và ví dụ theo bạn từ đầu tới cuối.",
      blocks: [
        { lead: "Công ty có 3 tỷ hóa đơn. Giám đốc hỏi một câu: **mỗi khu vực bán chạy nhất món gì?** Một máy đọc không xuể, cũng không chứa hết. Spark trả lời bằng cách chia việc cho nhiều máy." },
        "Chia việc nghe đơn giản, nhưng không phải cứ thêm người là nhanh hơn. Kéo thử thanh dưới đây.",
        { figure: share },
        "Có ba thùng thì nhiều nhất ba người làm cùng lúc. Từ luật nhỏ này sinh ra các câu hỏi lớn: chia thế nào, ai giao việc, gom lại ra sao, và khi dữ liệu không ngừng đến thì làm gì.",
        { h: "Mỗi chương trả lời một câu hỏi" },
        "Cuốn sổ gỡ bài toán theo từng thành phần: hiểu vấn đề, có ví dụ trong tay, nhìn toàn cảnh, rồi mới mở từng phần ra xem.",
        { table: { columns: ["Câu hỏi", "Thành phần đi qua"], rows: [
          ["2. Tổng quan", "Spark là gì, vì sao cần nó?", "Vị trí của Spark trong hệ thống dữ liệu"],
          ["3. Ví dụ xuyên suốt", "Ta dùng dữ liệu nào, hỏi câu gì?", "Hai bảng, câu SQL, đáp án"],
          ["4. Kiến trúc tổng quan", "Spark gồm những gì?", "Driver, executor, cluster manager"],
          ["5. Chuyên sâu từng thành phần", "Bên trong một truy vấn có gì?", "Plan, stage, task, shuffle, AQE"],
          ["6. Streaming", "Hóa đơn cứ đến thì sao?", "Trigger, offset, state, checkpoint"],
          ["7. Phiên bản", "Bản nào thêm gì, sửa gì?", "Từ 3.0 đến 4.3"],
          ["8. Data flow", "Tất cả chạy cùng nhau trông ra sao?", "Hai flow 3D: cơ bản và streaming"],
          ["9. Tra cứu", "Cần tra nhanh thì mở đâu?", "So sánh, nâng cấp, bài tập, lab"],
        ] } },
        { h: "Đọc xong bạn trả lời được" },
        { answers: ["Khi nào nên dùng Spark, khi nào không?", "Một câu SQL đi qua driver, stage, task và shuffle như thế nào?", "Vì sao shuffle tốn kém, và AQE sửa được gì?", "Hóa đơn đến liên tục thì Spark nhớ gì, và máy chết có đếm trùng không?", "Đang chạy 3.5 thì lên 4.x được gì, phải coi chừng gì?"] },
        { h: "Ví dụ xuyên suốt: SuperMart" },
        "3 tỷ hóa đơn thì không ai tự kiểm được, nên cả cuốn dùng bản thu nhỏ: **4 cửa hàng** ở hai khu vực Bac và Nam, **12 hóa đơn** trong 3 file. Câu hỏi: **doanh thu quý 4 của từng sản phẩm, lấy 2 sản phẩm bán chạy nhất mỗi khu vực.**",
        "Nó đủ nhỏ để bạn tự cộng lại từng con số, nhưng đi qua đúng những bước mà dữ liệu lớn phải đi. Nhân vật chính là hóa đơn số 7, luôn có **màu cam**. Bảng dữ liệu và câu SQL nằm ở chương 3.",
        { h: "Cuốn sổ xếp thế nào" },
        "Chương 2 đến 4 cho bạn nền. Chương 5 và 6 mở từng thành phần ra. Chương 7 xem chúng thay đổi qua các bản. Chương 8 cho mọi thứ chạy trong cảnh 3D, và chương 9 để tra. Mỗi chương mở bằng một trang ngắn, bên dưới là các trang **đọc kỹ**, mở lúc nào cũng được.",
        { h: "Nhãn cho biết tin được tới đâu" },
        { claims: true },
        { muted: "Các số giây trong sổ là một lần chạy trên máy cá nhân, chỉ cho thấy xu hướng, không phải benchmark. Danh sách những gì chưa kiểm chứng nằm ở trang Mức độ kiểm chứng, chương Tra cứu." },
        { h: "Chọn lối đi" },
        { ways: [{ title: "Đọc từ đầu", text: "Lần lượt từ Tổng quan tới Data flow.", to: "overview" }, { title: "Chỉ có 10 phút", text: "Xem truyện ở Tổng quan, rồi Kiến trúc tổng quan.", to: "overview/story" }, { title: "Đang chạy 3.5", text: "Xem 4.x khác 3.x ở đâu, rồi Nâng cấp trong chương Tra cứu.", to: "versions/overview-4x" }] },
      ],
      close: "Cứ thử trước, đọc sau. Không có nút nào làm hỏng cuốn sổ.",
    },
    {
      id: "overview", part: "overview", title: "Tổng quan", asks: "Spark là gì, vì sao cần nó?", minutes: 13,
      pages: ["spark/what", "spark/problem"],
      summary: "Một người không thể lật hết 3 tỷ hóa đơn. Spark chia việc cho nhiều máy rồi gom kết quả lại. Có thể đọc bằng chữ hoặc xem dạng truyện.",
      story,
      blocks: [
        { lead: "SuperMart có 1.000 cửa hàng. Một năm có 3 tỷ hóa đơn. Giám đốc muốn biết mỗi khu vực thu bao nhiêu trong quý này, và món nào bán chạy nhất." },
        { figure: many },
        "Có hai cái khó cùng lúc: một người không đọc hết, và một bàn cũng không chứa hết. Mua máy mạnh hơn chỉ đẩy lùi cái khó, còn chia việc thì giải quyết được cả hai.",
        { h: "Spark là người tổ chức việc chia đó" },
        "**Apache Spark** nhận câu hỏi của bạn, lập kế hoạch, chia dữ liệu cho nhiều máy cùng làm rồi gom kết quả. Bạn viết SQL hoặc Python như với một bảng bình thường.",
        { columns: [{ title: "Hợp với", items: ["Dữ liệu quá lớn cho một máy", "Join và tổng hợp nặng", "SQL, Python và ML ở cùng một chỗ"] }, { title: "Không hợp với", items: ["Dữ liệu vừa trong một máy", "Giao dịch từng dòng như app bán hàng", "Câu hỏi cần trả lời tức thì"] }] },
        { more: { title: "Spark có phải là nơi chứa dữ liệu không?", blocks: ["Không. Dữ liệu nằm ở S3, HDFS hoặc kho khác, dưới dạng file Parquet, Delta hay Iceberg. Spark đến đọc, tính xong thì ghi trả lại."] } },
      ],
      close: "Dữ liệu lớn thì chia việc. Spark lo phần chia và phần gom.",
    },
    {
      id: "example", part: "example", title: "Ví dụ xuyên suốt", asks: "Cuốn sổ dùng ví dụ nào?", minutes: 18, before: "overview",
      pages: ["spark/data", "spark/query", "spark/example"],
      summary: "Toàn bộ ví dụ dùng cho cả cuốn: 12 hóa đơn, bảng cửa hàng, ý nghĩa từng cột, câu SQL giải thích từng phần, đáp án tính tay, và bản kể bằng phòng kế toán.",
      blocks: [
        { lead: "SuperMart thu nhỏ có hai bảng: `orders` ghi 12 hóa đơn, `stores` ghi 4 cửa hàng thuộc khu vực nào. Giám đốc muốn biết hai sản phẩm bán chạy nhất quý 4 ở mỗi khu vực." },
        { figure: query },
        "Năm việc này là câu SQL của cả cuốn. Các chương sau chỉ hỏi thêm một điều: khi dữ liệu nằm ở nhiều máy thì **ai làm việc nào, ở đâu**.",
        { h: "Nếu do người làm" },
        "Thay máy bằng người, thay mạng bằng lối đi giữa các bàn. Hình này cộng theo khu vực cho gọn, với ba khu vực thay vì hai.",
        { figure: office },
        "Chỉ một bước bắt mọi người đứng dậy: gom theo khu vực. Trong Spark bước đó tên là **shuffle**, và cũng là bước tốn công nhất.",
        { h: "Khi có 3 tỷ hóa đơn" },
        { table: { columns: ["12 hóa đơn", "3 tỷ hóa đơn"], rows: [["Số thùng", "3", "khoảng 2.400"], ["Dòng phải chuyển bàn", "10", "tối đa 12 triệu"], ["Chỗ nghẽn", "không có", "mở thùng, tức đọc file"]], claims: ["measured", "illustration"], sources: doc("03-core-flow.md", "1.11") } },
        { more: { title: "Con số 3 tỷ tính từ đâu?", blocks: ["Từ 300 GB Parquet, mỗi partition 128 MB và 5.000 khóa (5 khu vực, 1.000 sản phẩm). Đây là phép tính, chưa phải số đo."] } },
      ],
      close: "Nhớ bốn số đáp án: 33, 11, 20, 19. Chương nào cũng quay về chúng.",
    },
    {
      id: "architecture", part: "architecture", title: "Kiến trúc tổng quan", asks: "Spark gồm những gì?", minutes: 12, before: "example",
      pages: ["spark/system-flow", "ref/architecture"],
      summary: "Tách Spark thành từng lớp: nơi bạn viết code, nơi lập kế hoạch, nơi cấp máy, nơi làm việc và kho dữ liệu. Xem mỗi phần làm gì và không làm gì.",
      blocks: [
        { lead: "Nhấc Spark ra thành từng lớp, lớp gần bạn nhất ở trên cùng. Bấm vào một phần để xem nó làm gì, và không làm gì." },
        { drawing: "spark" },
        "Chỉ ba vai là của Spark: **driver** nghĩ, **executor** làm, **cluster manager** cấp máy. Kho dữ liệu ở dưới cùng là của bạn, Spark chỉ đến đọc và ghi.",
        { figure: { how: "guess", asks: "Dữ liệu đầu vào 300 GB có đi qua driver không?", claim: "background", options: ["Có, driver đọc rồi chia cho executor", "Không, executor đọc thẳng từ kho", "Chỉ khi dùng YARN"], answer: 1, why: "Driver chỉ gửi đi task, tức là chỉ dẫn đọc phần nào. Nếu dữ liệu phải qua driver thì một máy lại thành điểm nghẽn, đúng thứ Spark sinh ra để tránh." } },
        { flows: [batchFlow("Bản vẽ trên đứng yên. Flow ví dụ 3D này cho thấy driver giao việc và hai executor làm việc thật với 12 hóa đơn.")] },
        { more: { title: "Ai làm trước, ai làm sau?", blocks: [{ ordered: true, list: ["Client gửi code. Chưa có gì chạy.", "Gặp lệnh cần kết quả như `show()`, driver tối ưu plan rồi cắt thành stage.", "Driver xin executor, cluster manager cấp máy rồi đứng ngoài việc tính.", "Mỗi task xử lý một partition. Giữa hai stage, các executor trao đổi dữ liệu với nhau.", "Kết quả nhỏ về driver. Kết quả lớn được executor ghi thẳng ra kho."] }] } },
      ],
      close: "Mỗi phần một việc. Driver không chạm vào dữ liệu, executor không quyết định thứ tự.",
    },
    {
      id: "steps", part: "deeper", title: "Chuyên sâu từng thành phần", asks: "Bên trong một truy vấn có gì?", minutes: 21, before: "architecture",
      summary: "Mở từng thành phần của kiến trúc ra xem: code thành kế hoạch, kế hoạch thành task, một lần shuffle ở mức file, AQE sửa kế hoạch, và lúc có máy hỏng.",
      pages: ["flow/query-plan", "flow/stages-tasks", "flow/shuffle", "flow/aqe", "flow/failure"],
      blocks: [{ lead: "Chương trước cho biết Spark gồm những gì. Chương này mở từng phần ra, theo đúng thứ tự Spark xử lý câu SQL của SuperMart. Nên đọc lần lượt từ trên xuống." }, { flows: [batchFlow("Muốn thấy stage, task và shuffle chạy liền một mạch thì xem flow ví dụ 3D: lọc, gắn khu vực, ghi đĩa, qua mạng, cộng, xếp hạng.")] }],
      close: "Mở UI của Spark lên, bạn sẽ gặp lại đúng những bước này.",
    },
    {
      id: "streaming", part: "deeper", title: "Streaming", asks: "Hóa đơn cứ đến liên tục thì sao?", minutes: 12, before: "steps",
      summary: "Cùng truy vấn đó nhưng hóa đơn đến từng đợt, không bao giờ hết. Xem Spark nhớ gì giữa các đợt, nhớ ở đâu, và chậm bao lâu.",
      pages: ["streaming/loop", "streaming/state", "streaming/latency"],
      blocks: [{ lead: "Từ đầu sổ tới giờ, 12 hóa đơn đã nằm sẵn trong file. Ngoài đời, hóa đơn cứ đến. Truy vấn gần như giữ nguyên, nhưng Spark phải nhớ thêm vài thứ giữa các đợt." }, { flows: [streamFlow("Đi theo hóa đơn số 7 trong đợt ba: driver hỏi, đọc phần mới, cộng vào sổ, ghi dấu đã xong, và chuyện gì xảy ra khi driver chết.")] }],
      close: "Streaming là truy vấn cũ chạy nhiều lần, cộng thêm phần phải nhớ.",
    },
    {
      id: "versions", part: "versions", title: "Phiên bản", asks: "Bản nào thêm gì, sửa gì?", minutes: 37, before: "steps",
      pages: ["spark/versions", "changes/problems-3x", "changes/overview-4x", "changes/connect", "changes/data-types", "changes/sql", "changes/pipelines", "changes/engine", "changes/data-python"],
      summary: "Từ 3.0 đến 4.3, mỗi bản đổi bước nào trên đường đi của dữ liệu. Rồi đọc kỹ 9 vấn đề 3.x đã giải quyết và từng nhóm tính năng mới của 4.x.",
      blocks: [
        { lead: "Khung chạy ở các chương trước không đổi từ 3.0 tới 4.3. Cái đổi là từng chỗ trên đường đi. Chọn một bản, những bước bị đổi sẽ sáng lên." },
        { versions: "spark-versions" },
        { h: "3.x và 4.x khác nhau ở đâu" },
        { columns: [{ title: "3.x: chạy khôn hơn", items: ["AQE tự sửa kế hoạch lúc chạy", "Bớt dữ liệu phải shuffle", "Connect tách client khỏi driver (3.4)"] }, { title: "4.x: thêm khả năng", items: ["Kiểu dữ liệu mới và cú pháp SQL mới", "Pipelines, Real-time Mode", "Đổi mặc định: ANSI, Scala 2.13, Java 17"] }] },
        "Các trang dưới đây mở từng thay đổi ra: trước đó vướng gì, cách sửa, khi nào có tác dụng, và đã chạy thử hay chưa. Đọc ba trang đầu rồi chọn phần bạn cần.",
      ],
      close: "Đa số thay đổi nhắm vào hai chỗ: plan biết tự sửa, và shuffle bớt tốn kém.",
    },
    {
      id: "data-flow", part: "data-flow", title: "Data flow", asks: "Tất cả chạy cùng nhau trông ra sao?", minutes: 20, before: "steps", journeys: ["supermart", "supermart-stream"],
      pages: ["spark/data-flow"],
      summary: "Hai flow ví dụ 3D thực tế: một truy vấn chạy một lần và một truy vấn streaming. Đi theo hóa đơn số 7 để thấy những gì ở chương 4, 5 và 6 hoạt động cùng nhau.",
      blocks: [
        { lead: "Chương 4, 5 và 6 tách Spark ra từng phần để giải thích. Chương này ráp lại: bạn đi theo hóa đơn số 7, món Banh, số tiền 9, trong hai flow ví dụ 3D." },
        { flows: [
          batchFlow("Chạy một lần. Hóa đơn rời kho, được lọc, gắn khu vực, sang máy khác, cộng, xếp hạng rồi nằm trong bảng báo cáo."),
          streamFlow("Không có lúc kết thúc. Hóa đơn đến trong đợt ba, được cộng vào cuốn sổ của các đợt trước rồi lên màn hình."),
        ] },
        "Cuộn để đi tới. Ở mỗi trạm có nút đọc sâu hơn. Khi xem, để ý ba chỗ: lúc dữ liệu **ở trong RAM**, lúc nó **nằm trên đĩa**, và lúc nó **sang máy khác**.",
        { h: "Trạm nào giải thích ở chương nào" },
        { table: { columns: ["Flow cơ bản", "Flow streaming"], rows: [
          ["Kiến trúc tổng quan", "Giao việc", "Hỏi"],
          ["Plan, stage và task", "Giao việc, Lọc, Gắn khu vực", "Đọc"],
          ["Một lần shuffle", "Ghi đĩa, Qua mạng, Cộng", "Qua mạng"],
          ["Streaming", "không có", "File mới, Ghi trước, Cộng dồn, Ghi sau"],
          ["Chịu lỗi", "phần đọc sâu ở Báo cáo", "Sự cố"],
        ] } },
        { muted: "Số dòng, số byte và các tổng trong hai flow được chạy thử bằng lab của repo Spark. Flow cơ bản tắt AQE để thấy đủ mọi task. Flow streaming vẽ hai máy để minh họa đoạn qua mạng; lab của nó chạy trong một tiến trình.", claim: "measured", sources: doc("03-core-flow.md", "1.5 đến 1.8, N9") },
      ],
      close: "Dữ liệu đổi chỗ và đổi dạng. Phần tốn kém là lúc đổi chỗ.",
    },
    {
      id: "ref", part: "deeper", title: "Tra cứu", asks: "Cần tra nhanh hoặc tự làm bài tập?", minutes: 24,
      summary: "Từng thành phần qua các bản, bảng so sánh, lịch hỗ trợ, cách nâng cấp từ 3.5 lên 4.x, bảy bài tập tự kiểm tra, cách chạy lab, và phần nào của sổ chưa kiểm chứng.",
      pages: ["ref/components", "ref/compare", "ref/releases", "ref/migration", "ref/exercises", "ref/labs", "ref/evidence"],
      blocks: [{ lead: "Chương này không cần đọc liền mạch. Mở khi bạn phải chọn phiên bản, chuẩn bị nâng cấp, hoặc muốn tự tay làm bài tập và chạy lại một con số trong sổ." }],
      close: "Con số nào cũng có chỗ để kiểm tra lại.",
    },
  ],
})
