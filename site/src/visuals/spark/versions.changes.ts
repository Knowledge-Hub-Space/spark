import { defineChanges } from "@docframes/flow/validate"

/**
 * Source: docs/03-core-flow.md parts 2 and 3, checked against the release notes it cites.
 * "measured" means it was run in labs/; "release-notes" means it did not.
 */
const doc = (section: string) => ({ label: `docs/03-core-flow.md ${section}` })
const notes = (version: string) => ({
  label: `Release notes ${version}`,
  href: `https://spark.apache.org/releases/spark-release-${version.replaceAll(".", "-")}.html`,
})
const notes410 = { label: "Release notes 4.1.0", href: "https://spark.apache.org/releases/spark-release-4.1.0.html" }

export const sparkVersions = defineChanges({
  schemaVersion: 1,
  id: "spark-versions",
  title: { vi: "Spark 3.0 đến 4.3: sửa gì, ở bước nào", en: "Spark 3.0 to 4.3: what was fixed, and where" },
  diagram: "spark-pipeline",
  // Dates: https://spark.apache.org/news/
  releases: [
    { version: "3.0", date: "2020-06-18", source: notes("3.0.0"), summary: { vi: "plan biết tự sửa khi đang chạy", en: "plans that fix themselves at runtime" } },
    { version: "3.1", date: "2021-03-02", source: notes("3.1.1") },
    { version: "3.2", date: "2021-10-13", source: notes("3.2.0"), summary: { vi: "AQE thành mặc định", en: "AQE becomes the default" } },
    { version: "3.3", date: "2022-06-16", source: notes("3.3.0") },
    { version: "3.4", date: "2023-04-13", source: notes("3.4.0"), summary: { vi: "client tách khỏi driver", en: "the client leaves the driver" } },
    { version: "3.5", date: "2023-09-13", source: notes("3.5.0"), summary: { vi: "bản cuối dòng 3.x, hỗ trợ bảo mật đến 11/2027", en: "last of the 3.x line, security fixes until 2027-11" } },
    { version: "4.0", date: "2025-05-23", source: notes("4.0.0"), summary: { vi: "đổi nhiều mặc định: ANSI, Scala 2.13, Java 17", en: "new defaults: ANSI, Scala 2.13, Java 17" } },
    { version: "4.1", date: "2025-12-16", source: notes410 },
    { version: "4.2", date: "2026-07-14", source: notes("4.2.0") },
    { version: "4.3", date: "2026-10-30", source: notes("4.3.0") },
  ],
  changes: [
    {
      id: "aqe-coalesce",
      type: "new",
      title: { vi: "AQE gộp partition nhỏ", en: "AQE coalesces small partitions" },
      problem: {
        vi: "Số task sau shuffle chốt trước khi chạy, không liên quan dữ liệu thật. Với 12 hóa đơn, 3 trong 4 task của Stage 3 rỗng.",
        en: "The number of tasks after a shuffle was fixed before running, unrelated to the real data. With 12 orders, 3 of Stage 3's 4 tasks are empty.",
      },
      solution: {
        vi: "Sau mỗi stage, driver đã biết kích thước thật của từng partition nên gộp các partition nhỏ lại. Truy vấn SuperMart còn 6 task thay vì 12 (đo trên 3.5.5).",
        en: "After each stage the driver knows the real size of every partition and merges the small ones. The SuperMart query drops from 12 tasks to 6 (measured on 3.5.5).",
      },
      milestones: [{ version: "3.0", note: { vi: "phải tự bật", en: "opt-in" } }, { version: "3.2", type: "default", note: { vi: "bật mặc định", en: "on by default" } }],
      affects: ["aqe", "reduce", "aqe->reduce"],
      claim: "measured",
      sources: [doc("2.2 V1"), notes("3.2.0")],
    },
    {
      id: "aqe-join",
      type: "new",
      title: { vi: "AQE đổi cách join khi biết kích thước thật", en: "AQE switches joins once real sizes are known" },
      problem: {
        vi: "Cách join được chọn bằng kích thước **ước lượng**. Không có thống kê, Spark chọn SortMergeJoin cho cả bảng chỉ có 4 dòng.",
        en: "The join strategy was picked from **estimated** sizes. Without statistics, Spark chose SortMergeJoin even for a 4-row table.",
      },
      solution: {
        vi: "Hai stage map xong thì đã biết kích thước thật. Nếu một bên đủ nhỏ, phần còn lại chuyển sang BroadcastHashJoin, bớt được sắp xếp và đọc qua mạng.",
        en: "Once both map stages finish, real sizes are known. If one side is small enough, the rest switches to BroadcastHashJoin and skips the sort and the network fetch.",
      },
      milestones: [{ version: "3.0", note: { vi: "cùng với join hint", en: "together with join hints" } }],
      affects: ["physical", "aqe"],
      claim: "measured",
      sources: [doc("2.2 V2")],
    },
    {
      id: "dynamic-partition-pruning",
      type: "new",
      title: "Dynamic Partition Pruning",
      problem: {
        vi: "Lọc trên bảng nhỏ (chỉ khu Bắc) nhưng vẫn đọc hết bảng lớn rồi mới bỏ.",
        en: "A filter on the small table (North only) still meant reading all of the big table, then throwing rows away.",
      },
      solution: {
        vi: "Kết quả lọc bảng nhỏ được dùng ngay lúc scan để bỏ qua partition không cần. Chỉ có tác dụng khi bảng lớn chia partition theo khóa join.",
        en: "The small table's filtered keys are used during the scan to skip partitions. It only helps when the big table is partitioned by the join key.",
      },
      milestones: [{ version: "3.0" }],
      affects: ["optimize", "scan"],
      claim: "release-notes",
      sources: [doc("2.2 V4"), notes("3.0.0")],
    },
    {
      id: "host-local-read",
      type: "improved",
      title: { vi: "Đọc shuffle thẳng từ đĩa cùng máy", en: "Read shuffle blocks on the same host from disk" },
      problem: {
        vi: "Block nằm ngay trên cùng máy vẫn phải đi vòng qua dịch vụ shuffle.",
        en: "Blocks sitting on the same machine still took the detour through the shuffle service.",
      },
      solution: { vi: "Đọc thẳng từ đĩa, không đi qua mạng.", en: "They are read straight from disk, without the network." },
      milestones: [{ version: "3.1" }],
      affects: ["shuffle"],
      claim: "release-notes",
      sources: [doc("2.2 V5"), notes("3.1.1")],
    },
    {
      id: "decommissioning",
      type: "new",
      title: { vi: "Chuyển shuffle file đi trước khi máy bị thu hồi", en: "Move shuffle files before a node is taken away" },
      problem: {
        vi: "Máy spot bị thu hồi thì shuffle file trên đĩa mất theo, phải chạy lại các task đã ghi chúng.",
        en: "When a spot machine is reclaimed, the shuffle files on its disk go with it and the tasks that wrote them must run again.",
      },
      solution: {
        vi: "Khi được báo trước, executor chuyển file sang máy khác rồi mới rời đi. Nếu chết đột ngột thì vẫn phải chạy lại.",
        en: "Given notice, the executor copies its files to another machine before leaving. A sudden crash still means a re-run.",
      },
      milestones: [{ version: "3.1" }],
      affects: ["shuffle", "executors"],
      claim: "release-notes",
      sources: [doc("2.2 V6"), notes("3.1.1")],
    },
    {
      id: "push-based-shuffle",
      type: "new",
      title: "Push-based shuffle",
      problem: {
        vi: "2.400 map task × 200 partition là 480.000 block rất nhỏ; mỗi reduce task phải đi lấy từng mẩu.",
        en: "2,400 map tasks × 200 partitions make 480,000 tiny blocks, and every reduce task has to collect its scraps.",
      },
      solution: {
        vi: "Block cùng partition được đẩy sang và gộp sẵn ở máy đích, nên reduce task đọc ít block lớn.",
        en: "Blocks of the same partition are pushed and merged on the target machine, so reduce tasks read a few big blocks.",
      },
      milestones: [{ version: "3.2" }],
      affects: ["shuffle", "shuffle->reduce"],
      claim: "release-notes",
      sources: [doc("2.2 V5"), notes("3.2.0")],
    },
    {
      id: "ansi",
      type: "new",
      title: { vi: "ANSI: báo lỗi thay vì âm thầm trả NULL", en: "ANSI: an error instead of a silent NULL" },
      problem: {
        vi: "Hóa đơn 13 ghi số tiền là `N/A`. Spark đổi thành NULL, bỏ qua, và trả tổng 22.0 mà không báo gì.",
        en: "Order 13 has the amount `N/A`. Spark turned it into NULL, skipped it and returned 22.0 without a word.",
      },
      solution: {
        vi: "Phép cast sai làm job dừng với lỗi `CAST_INVALID_INPUT`. Muốn chấp nhận NULL thì ghi rõ `try_cast`. Đây là thay đổi dễ gặp nhất khi nâng lên 4.0.",
        en: "An invalid cast stops the job with `CAST_INVALID_INPUT`. To accept NULL, say so with `try_cast`. This is the change you are most likely to hit when moving to 4.0.",
      },
      milestones: [
        { version: "3.0", note: { vi: "phải tự bật", en: "opt-in" } },
        { version: "3.2", note: { vi: "ổn định, vẫn tắt", en: "stable, still off" } },
        { version: "4.0", type: "default", note: { vi: "bật mặc định", en: "on by default" } },
      ],
      affects: ["analyze", "scan"],
      claim: "measured",
      sources: [doc("2.2 V7, 3.2 N3a"), notes("4.0.0")],
    },
    {
      id: "runtime-bloom",
      type: "new",
      title: { vi: "Bloom filter dựng lúc chạy", en: "Bloom filters built at runtime" },
      problem: {
        vi: "Nhiều dòng của bảng lớn đi qua shuffle rồi mới biết là không khớp với bảng kia.",
        en: "Many rows of the big table crossed the shuffle only to match nothing on the other side.",
      },
      solution: {
        vi: "Dựng bloom filter từ khóa của phía nhỏ, loại những dòng chắc chắn không khớp trước khi shuffle. Lab: 200.000 dòng qua shuffle còn 20.000, trên cả 3.5.5 và 4.1.4. Ngưỡng kích hoạt 10 GB được hạ xuống 1 byte để dữ liệu nhỏ cũng dùng được.",
        en: "A bloom filter built from the small side's keys drops rows that cannot match before the shuffle. In the lab, 200,000 shuffled rows became 20,000 on both 3.5.5 and 4.1.4, with the 10 GB trigger threshold lowered to 1 byte.",
      },
      milestones: [
        { version: "3.3" },
        { version: "3.4", type: "default", note: { vi: "bật mặc định", en: "on by default" } },
        { version: "4.1", note: { vi: "BloomFilter V2 (theo release notes, chưa đo)", en: "BloomFilter V2 (release notes, not measured)" } },
      ],
      affects: ["optimize", "scan", "scan->shuffle"],
      claim: "measured",
      sources: [doc("2.2 V4, 3.2 N6a"), notes("3.3.0")],
    },
    {
      id: "spark-connect",
      type: "new",
      title: "Spark Connect",
      problem: {
        vi: "Code của người dùng chạy chung tiến trình với driver: client hỏng thì driver hỏng theo, và phải cùng phiên bản.",
        en: "User code ran in the driver's own process: a client crash took the driver down, and both had to be the same version.",
      },
      solution: {
        vi: "Client chỉ gửi plan qua gRPC, driver làm phần còn lại rồi trả kết quả dạng Arrow. Hai bên tách rời nhau. Lab trên 4.1.4: client không có JVM, plan gửi lên 721 byte. Các mốc phiên bản theo release notes.",
        en: "The client only sends a plan over gRPC; the driver does the rest and returns Arrow batches. The two sides are separate.",
      },
      milestones: [
        { version: "3.4", note: "Python" },
        { version: "3.5", note: { vi: "Scala ổn định", en: "Scala is GA" } },
        { version: "4.0", note: { vi: "client nhẹ, không cần JVM", en: "light client, no JVM" } },
        { version: "4.1", note: "JDBC" },
        { version: "4.3", note: "REST" },
      ],
      affects: ["client", "client->analyze"],
      claim: "release-notes",
      sources: [doc("2.2 V9, 3.2 N1"), notes("3.4.0")],
    },
    {
      id: "window-group-limit",
      type: "improved",
      title: "WindowGroupLimit",
      problem: {
        vi: "Xếp hạng theo khu vực dồn mọi dòng của một khu về một task. Khu Bắc lớn gấp 50 lần thì cả job chờ task đó.",
        en: "Ranking per region sends all of a region's rows to one task. If the North is 50 times bigger, the whole job waits for it.",
      },
      solution: {
        vi: "Chỉ cần top 2 thì mỗi task phía trước cũng chỉ giữ 2 dòng mỗi khu rồi mới shuffle. Số dòng chuyển đi không còn phụ thuộc độ lệch.",
        en: "If only the top 2 matter, each upstream task keeps just 2 rows per region before the shuffle. The rows sent no longer depend on the skew.",
      },
      milestones: [{ version: "3.5" }],
      affects: ["shuffle", "reduce"],
      claim: "measured",
      sources: [doc("2.2 V3"), notes("3.5.0")],
    },
    {
      id: "python-data-source",
      type: "new",
      title: "Python Data Source API",
      problem: {
        vi: "Muốn đọc song song từ một hệ thống nội bộ thì phải viết connector bằng Scala hoặc Java.",
        en: "Reading an in-house system in parallel meant writing a connector in Scala or Java.",
      },
      solution: {
        vi: "Viết hai hàm Python: `partitions()` nói có mấy phần, `read()` đọc một phần. Spark tự chia mỗi phần cho một task.",
        en: "Write two Python functions: `partitions()` says how many parts there are, `read()` reads one. Spark gives each part to a task.",
      },
      milestones: [{ version: "4.0" }],
      affects: ["scan", "storage->scan"],
      claim: "measured",
      sources: [doc("3.2 N2a"), notes("4.0.0")],
    },
    {
      id: "shuffle-safety",
      type: "improved",
      title: { vi: "Phát hiện shuffle hỏng và chạy lại cho đúng", en: "Catch bad shuffle data and re-run correctly" },
      problem: {
        vi: "Chạy lại một phần có thể sai: task có `rand()` lần sau ra kết quả khác, nên có dòng bị tính hai lần, có dòng bị bỏ sót.",
        en: "A partial re-run can be wrong: a task using `rand()` gives different output the second time, so some rows count twice and others are lost.",
      },
      solution: {
        vi: "Từ 4.1 Spark có thể chạy lại **cả stage** dựa trên checksum, thay vì chỉ task bị mất. Release notes không mô tả cơ chế; cách hiểu ở đây suy từ tên tính năng: so checksum của lần chạy lại với lần đầu.",
        en: "Since 4.1 Spark can re-run the **whole stage** based on checksums instead of only the lost task. The release notes do not describe the mechanism; our reading, from the feature name, is that it compares the re-run's checksum with the first run's.",
      },
      milestones: [
        { version: "3.2", note: "checksum" },
        { version: "4.0", note: "CRC32C" },
        { version: "4.1", note: { vi: "chạy lại cả stage", en: "full stage retry" } },
        { version: "4.2", note: { vi: "chạy lại cả truy vấn", en: "query-level retry" } },
      ],
      affects: ["shuffle"],
      claim: "release-notes",
      sources: [doc("3.2 N7"), notes410],
    },
    {
      id: "arrow-udf",
      type: "default",
      title: { vi: "Python UDF dùng Arrow mặc định", en: "Python UDFs use Arrow by default" },
      problem: {
        vi: "Hàm Python chạy ở tiến trình khác với task, nên mỗi nhóm dòng phải được mã hóa kiểu pickle để mang sang rồi mang về.",
        en: "A Python function runs in a different process from the task, so every group of rows was pickled to go over and come back.",
      },
      solution: {
        vi: "Chuyển theo lô dạng cột (Arrow). Trước đây phải tự bật, từ 4.2 là mặc định.",
        en: "Values move in columnar batches (Arrow). It used to be opt-in; since 4.2 it is the default.",
      },
      milestones: [{ version: "4.2" }],
      affects: ["scan"],
      claim: "measured",
      sources: [doc("3.2 N10b"), notes("4.2.0")],
    },
    {
      id: "asof-join",
      type: "new",
      title: "ASOF JOIN",
      problem: {
        vi: "Muốn áp giá gần nhất trước ngày bán thì join thường không làm được, vì không có dòng nào khớp đúng ngày.",
        en: "Applying the latest price before the sale date is not an ordinary join: no row matches the date exactly.",
      },
      solution: {
        vi: "`ASOF JOIN … MATCH_CONDITION` lấy dòng gần nhất thỏa điều kiện. Phải bật `spark.sql.join.asofJoin.enabled`.",
        en: "`ASOF JOIN … MATCH_CONDITION` picks the closest row that qualifies. Turn on `spark.sql.join.asofJoin.enabled` first.",
      },
      milestones: [{ version: "4.3", note: { vi: "phải tự bật", en: "opt-in" } }],
      affects: ["analyze", "physical"],
      claim: "measured",
      sources: [doc("3.2 N4d"), notes("4.3.0")],
    },
  ],
})
