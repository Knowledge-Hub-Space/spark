import { defineFlow } from "@docframes/flow/validate"

const src = (section: string) => [{ label: `docs/03-core-flow.md ${section}` }]
const FILES = ["m0", "m1", "m2"]

export const shuffleFilesFlow = defineFlow({
  schemaVersion: 1,
  id: "shuffle-files",
  title: "Một lần shuffle, nhìn ở mức file",
  summary: "Lab chạy 2 executor thật trên Spark 4.0.0, AQE tắt, 4 shuffle partition.",
  diagram: "shuffle-files",
  steps: [
    {
      kind: "problem",
      label: "Cùng khóa, khác chỗ",
      body: "Stage 1 xong, tổng tạm của `(Nam, Banh)` nằm ở hai nơi: 11 trong Task 1.1 ở E0, 9 trong Task 1.2 ở E1. Muốn ra 20 thì hai mảnh phải gặp nhau.\n\nTask không nói chuyện trực tiếp với task khác. Chúng trao đổi qua file.",
      state: { lit: FILES, dim: "rest" },
      claim: "measured",
      sources: src("S1.c, S1.d"),
    },
    {
      kind: "mechanics",
      label: "Ghi: một file, bốn đoạn",
      body: "Mỗi task tính `hash(region, product_id) % 4` cho từng dòng để biết dòng thuộc ngăn nào, rồi ghi **một file dữ liệu** xếp theo ngăn và **một file index** ghi vị trí từng đoạn.\n\nGhi vào đĩa của chính executor đang chạy. Bước này không dùng mạng.",
      state: { lit: FILES, dim: "rest", say: [{ target: "m0", text: "0 / 86 / 0 / 100" }, { target: "m2", text: "86 / 86 / 0 / 104" }, { target: "m1", text: "86 / 0 / 0 / 100" }] },
      facts: [{ label: "Tổng ghi", value: "648 B" }, { label: "Dòng", value: "10" }],
      claim: "measured",
      sources: src("S1.d"),
    },
    {
      kind: "mechanics",
      label: "Báo cho driver",
      body: "Task kết thúc thì gửi **MapStatus** về driver: file ở executor nào, mỗi đoạn bao nhiêu byte. Driver ghi vào MapOutputTracker.\n\nDữ liệu không đi theo. Driver chỉ biết địa chỉ và kích thước. Sơ đồ vẽ một đường, thật ra cả ba task đều báo.",
      state: { lit: ["tracker", ...FILES], packets: ["m0->tracker"], dim: "rest" },
      claim: "measured",
      sources: src("1.7"),
    },
    {
      kind: "mechanics",
      label: "Đọc: tự tới lấy",
      body: "Task 2.0 phụ trách ngăn 0. Nó hỏi driver xem đoạn p0 nằm ở đâu, rồi tự lấy: 86 byte ở ngay đĩa E1, 86 byte qua mạng từ E0.\n\nNhờ file index, nó chỉ đọc đúng đoạn của mình. Hai mảnh 11 và 9 gặp nhau, cộng thành 20.",
      state: { lit: ["tracker", "r0", "m2", "m1"], packets: ["tracker->r0", "m2->r0", "m1->r0"], dim: "rest", found: ["r0"] },
      facts: [{ label: "Cùng máy", value: "86 B" }, { label: "Qua mạng", value: "86 B" }],
      claim: "measured",
      sources: src("S2.a, trạng thái trên từng executor"),
    },
    {
      kind: "mechanics",
      label: "Mỗi ngăn một hoàn cảnh",
      body: "Task 2.1 chạy ở E0 nhưng cả hai đoạn của nó ở E1, nên 172 byte đều qua mạng. Task 2.3 nhận nhiều nhất, 304 byte. Task 2.2 không có gì để đọc.\n\nSố task bằng nhau không có nghĩa là việc chia đều.",
      state: { lit: ["r1", "r3", "r2"], packets: ["m0->r1", "m2->r1", "m0->r3", "m2->r3", "m1->r3"], say: [{ target: "r1", text: "172 B qua mạng" }, { target: "r3", text: "304 B" }, { target: "r2", text: "0 B" }] },
      facts: [{ label: "Cùng máy", value: "290 B" }, { label: "Qua mạng", value: "358 B" }],
      claim: "measured",
      sources: src("1.7, trạng thái trên từng executor"),
    },
    {
      kind: "recap",
      label: "File vẫn còn đó",
      body: "Stage 2 đọc xong, ba file của Stage 1 vẫn nằm trên đĩa E0 và E1. Chính vì vậy executor chạy xong việc vẫn phải sống để phục vụ file.\n\nE1 chết lúc này thì hai file mất theo. Task đang đọc báo `FetchFailed`, và driver cho chạy lại đúng những map task đã tạo ra chúng.",
      state: { lit: ["e1"], dim: "rest", say: [{ target: "m0", text: "mất nếu E1 chết" }, { target: "m2", text: "mất nếu E1 chết" }] },
      claim: "background",
      sources: src("1.7, 1.9"),
    },
  ],
})
