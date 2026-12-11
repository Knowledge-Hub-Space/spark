import { defineFlow } from "@docframes/flow/validate"

/** Section of docs/03-core-flow.md these numbers come from. */
const flowDoc = (section: string) => [{ label: `docs/03-core-flow.md ${section}` }]

export const supermartJobFlow = defineFlow({
  schemaVersion: 1,
  id: "supermart-job",
  title: { vi: "Theo chân một truy vấn SuperMart", en: "Follow one SuperMart query" },
  summary: {
    vi: "12 hóa đơn, 3 file, 3 stage. Số liệu đo từ lab, AQE tắt, shuffle.partitions = 4.",
    en: "12 orders, 3 files, 3 stages. Numbers measured in the lab, AQE off, shuffle.partitions = 4.",
  },
  diagram: "supermart-job",
  code: {
    lang: "python",
    title: "supermart.py",
    source: `orders = spark.read.parquet("orders")      # 3 files, 12 rows
stores = spark.read.parquet("stores")      # 4 rows, small
q4 = orders.filter(col("order_date") >= "2026-10-01")
joined = q4.join(stores, "store_id")       # stores gets broadcast
revenue = (joined.groupBy("region", "product_id")
           .agg(sum("amount").alias("revenue")))
w = Window.partitionBy("region").orderBy(desc("revenue"))
top2 = revenue.withColumn("rk", row_number().over(w)).filter("rk <= 2")
top2.show()                                # action: the job starts here
`,
  },
  everyday: {
    labels: {
      input: { vi: "Kho hóa đơn", en: "Receipt store" },
      "stage-1": { vi: "Cộng tạm tại bàn", en: "Running totals at each desk" },
      "stage-2": { vi: "Cộng lần cuối", en: "Final totals" },
      "stage-3": { vi: "Xếp hạng", en: "Ranking" },
      p0: { vi: "Thùng 1", en: "Box 1" },
      p1: { vi: "Thùng 2", en: "Box 2" },
      p2: { vi: "Thùng 3", en: "Box 3" },
      "t1-0": { vi: "Phiếu A: thùng 1", en: "Job slip A: box 1" },
      "t1-1": { vi: "Phiếu B: thùng 2", en: "Job slip B: box 2" },
      "t1-2": { vi: "Phiếu C: thùng 3", en: "Job slip C: box 3" },
      "exchange-1": { vi: "4 hộp dán nhãn", en: "4 labeled boxes" },
      "t2-0": { vi: "Phiếu cộng hộp 0", en: "Job slip: box 0" },
      "t2-1": { vi: "Phiếu cộng hộp 1", en: "Job slip: box 1" },
      "t2-2": { vi: "Phiếu cộng hộp 2", en: "Job slip: box 2" },
      "t2-3": { vi: "Phiếu cộng hộp 3", en: "Job slip: box 3" },
      "exchange-2": { vi: "Hộp theo khu vực", en: "Boxes by region" },
      "t3-2": { vi: "Phiếu xếp hạng", en: "Job slip: ranking" },
      result: { vi: "Báo cáo", en: "The report" },
    },
    icons: {
      p0: "package",
      p1: "package",
      p2: "package",
      "t1-0": "calculator",
      "t1-1": "calculator",
      "t1-2": "calculator",
      "exchange-1": "mailbox",
      "exchange-2": "mailbox",
      "t2-0": "calculator",
      "t2-1": "calculator",
      "t2-2": "coffee",
      "t2-3": "calculator",
      "t3-2": "scale",
      result: "clipboard",
    },
  },
  steps: [
    {
      kind: "problem",
      label: {
        vi: "Câu hỏi: top 2 sản phẩm mỗi khu vực",
        en: "The question: top 2 products per region",
      },
      body: {
        vi: "SuperMart có 4 cửa hàng ở hai khu vực, Bac và Nam. Ta muốn doanh thu quý 4 của từng sản phẩm, rồi lấy 2 sản phẩm bán chạy nhất mỗi khu vực.\n\nDữ liệu: **12 hóa đơn** nằm trong **3 file**, mỗi file là một partition.",
        en: "SuperMart has 4 stores in two regions, Bac and Nam. We want Q4 revenue per product, then the top 2 products in each region.\n\nThe data: **12 orders** in **3 files**, one partition per file.",
      },
      analogy: {
        icon: "store",
        text: {
          vi: "Phòng kế toán nhận 3 thùng hóa đơn và một câu hỏi của giám đốc.",
          en: "The accounting office gets 3 boxes of receipts and one question from the director.",
        },
      },
      state: { lit: ["input"], dim: "rest" },
      lines: [1, 2],
      facts: [
        { label: { vi: "Hóa đơn", en: "Orders" }, value: "12" },
        { label: "Partition", value: "3" },
      ],
      everyday: {
        label: { vi: "Câu hỏi của giám đốc", en: "The director's question" },
        body: {
          vi: "Giám đốc hỏi: quý này, mỗi khu vực bán chạy nhất 2 món nào?\n\nPhòng kế toán có **3 thùng**, tổng cộng **12 hóa đơn**. Không ai biết trước thùng nào có gì.",
          en: "The director asks: which 2 products sold best in each region this quarter?\n\nThe accounting office has **3 boxes** holding **12 receipts**. Nobody knows in advance what is in which box.",
        },
      },
      data: {
        op: { vi: "Đọc orders", en: "Read orders" },
        at: ["p0", "p1", "p2"],
        output: {
          columns: [
            "partition",
            { vi: "đơn", en: "order" },
            { vi: "cửa hàng", en: "store" },
            { vi: "sản phẩm", en: "product" },
            { vi: "tiền", en: "amount" },
            { vi: "ngày 2026", en: "date 2026" },
          ],
          rows: [
            { id: "1", cells: ["P0", 1, "S1", "Sua", 10, "10-02"] },
            { id: "2", cells: ["P0", 2, "S2", "Banh", 5, "10-03"] },
            { id: "3", cells: ["P0", 3, "S1", "Sua", 20, "09-15"] },
            { id: "4", cells: ["P0", 4, "S3", "Sua", 7, "10-05"] },
            { id: "9", cells: ["P1", 9, "S4", "Sua", 12, "10-10"] },
            { id: "10", cells: ["P1", 10, "S1", "Sua", 15, "10-11"] },
            { id: "11", cells: ["P1", 11, "S2", "Nuoc", 3, "08-01"] },
            { id: "12", cells: ["P1", 12, "S3", "Banh", 11, "10-12"] },
            { id: "5", cells: ["P2", 5, "S2", "Sua", 8, "10-06"] },
            { id: "6", cells: ["P2", 6, "S1", "Banh", 6, "10-07"] },
            { id: "7", cells: ["P2", 7, "S4", "Banh", 9, "10-08"] },
            { id: "8", cells: ["P2", 8, "S3", "Nuoc", 4, "10-09"] },
          ],
        },
      },
      claim: "illustration",
      sources: flowDoc("0.1"),
    },
    {
      kind: "concept",
      label: { vi: "Không gì chạy cho đến show()", en: "Nothing runs until show()" },
      body: {
        vi: "`filter`, `join`, `groupBy` chỉ là **transformation**: Spark ghi lại ý định, chưa đọc dòng nào. `show()` là **action**, lúc đó driver mới lập job.\n\nDAGScheduler cắt plan thành stage tại mỗi **Exchange** (chỗ cần shuffle). Truy vấn này có 2 Exchange nên có 3 stage.",
        en: "`filter`, `join`, `groupBy` are **transformations**: Spark records intent and reads nothing yet. `show()` is an **action**; only then does the driver build a job.\n\nThe DAGScheduler cuts the plan into stages at every **Exchange** (where a shuffle is needed). This query has 2 Exchanges, so 3 stages.",
      },
      analogy: {
        icon: "clipboard",
        text: {
          vi: "Kế toán trưởng viết xong kế hoạch trên giấy rồi mới cho mở thùng.",
          en: "The chief accountant finishes the plan on paper before anyone opens a box.",
        },
      },
      state: {
        lit: ["stage-1", "stage-2", "stage-3"],
        say: [{ target: "exchange-1", text: { vi: "ranh giới stage", en: "stage boundary" } }],
      },
      lines: [9],
      claim: "background",
      everyday: {
        label: { vi: "Viết kế hoạch trước", en: "Plan first" },
        body: {
          vi: "Kế toán trưởng chưa cho ai mở thùng. Người này viết kế hoạch trước: lọc gì, cộng gì, lúc nào cần đổi giấy tờ giữa các bàn.\n\nMỗi lần phải đổi giấy tờ là một ranh giới: mọi người xong việc của mình rồi mới sang đợt sau. Câu hỏi này cần 2 lần đổi, nên có 3 đợt.\n\nMỗi đợt được chia thành các **phiếu việc**, mỗi phiếu ghi đủ phải làm gì với một thùng hay một hộp. Ai cầm phiếu cũng làm ra cùng kết quả.",
          en: "The chief accountant lets nobody open a box yet. First comes the plan: what to skip, what to add up, when papers must change desks.\n\nEvery exchange of papers is a boundary: everyone finishes before the next round starts. This question needs 2 exchanges, so 3 rounds.\n\nEach round is split into **job slips**. A slip says everything to do with one box, so anyone holding it gets the same result.",
        },
      },
    },
    {
      kind: "mechanics",
      label: { vi: "Stage 1: đọc và lọc", en: "Stage 1: scan and filter" },
      body: {
        vi: "3 task chạy song song, mỗi task đọc một file. Filter giữ hóa đơn từ 01/10, nên bỏ đơn 3 (tháng 9) và đơn 11 (tháng 8).\n\nLọc ngay ở đây, trước mọi việc khác, để những bước sau có ít dòng hơn phải xử lý.",
        en: "3 tasks run in parallel, one file each. The filter keeps orders from October 1, so it drops order 3 (September) and order 11 (August).\n\nFiltering here, before anything else, leaves fewer rows for every later step.",
      },
      analogy: {
        icon: "filter",
        text: {
          vi: "Mỗi phiếu việc mở một thùng và bỏ ngay hóa đơn ngoài quý.",
          en: "Each job slip opens one box and sets aside receipts from other quarters right away.",
        },
      },
      state: {
        lit: ["t1-0", "t1-1", "t1-2"],
        packets: ["p0->t1-0", "p1->t1-1", "p2->t1-2"],
        dim: "rest",
      },
      lines: [3],
      everyday: {
        label: { vi: "Bỏ hóa đơn ngoài quý", en: "Skip other quarters" },
        body: {
          vi: "Ba phiếu việc, mỗi phiếu một thùng, cùng làm một lúc. Một bàn có thể nhận nhiều phiếu cùng lúc. Việc đầu tiên trên phiếu: bỏ hóa đơn không thuộc quý này. Hai tờ bị bỏ, còn 10.",
          en: "Three job slips, one box each, all at once. One desk can take several slips. First line on the slip: set aside receipts from other quarters. Two go, 10 remain.",
        },
      },
      data: {
        op: { vi: "Lọc order_date >= 2026-10-01", en: "Filter order_date >= 2026-10-01" },
        at: "stage-1",
        output: {
          columns: [
            "partition",
            { vi: "đơn", en: "order" },
            { vi: "cửa hàng", en: "store" },
            { vi: "sản phẩm", en: "product" },
            { vi: "tiền", en: "amount" },
            { vi: "ngày 2026", en: "date 2026" },
          ],
          rows: [
            { id: "1", cells: ["P0", 1, "S1", "Sua", 10, "10-02"] },
            { id: "2", cells: ["P0", 2, "S2", "Banh", 5, "10-03"] },
            { id: "4", cells: ["P0", 4, "S3", "Sua", 7, "10-05"] },
            { id: "9", cells: ["P1", 9, "S4", "Sua", 12, "10-10"] },
            { id: "10", cells: ["P1", 10, "S1", "Sua", 15, "10-11"] },
            { id: "12", cells: ["P1", 12, "S3", "Banh", 11, "10-12"] },
            { id: "5", cells: ["P2", 5, "S2", "Sua", 8, "10-06"] },
            { id: "6", cells: ["P2", 6, "S1", "Banh", 6, "10-07"] },
            { id: "7", cells: ["P2", 7, "S4", "Banh", 9, "10-08"] },
            { id: "8", cells: ["P2", 8, "S3", "Nuoc", 4, "10-09"] },
          ],
        },
      },
      claim: "measured",
      sources: flowDoc("S1.a, 1.8"),
    },
    {
      kind: "mechanics",
      label: { vi: "Stage 1: join và cộng tạm", en: "Stage 1: join and pre-sum" },
      body: {
        vi: "Bảng `stores` chỉ có 4 dòng nên mỗi executor giữ sẵn một bản (**broadcast**). Mỗi dòng đổi mã cửa hàng thành khu vực ngay tại chỗ, không cần shuffle.\n\nRồi mỗi task cộng trước theo `(region, product)` (**partial_sum**). Với 12 hóa đơn thì chưa task nào gặp hai dòng cùng khóa, nên vẫn là 10 dòng. Dữ liệu càng nhiều dòng trùng khóa, bước này càng đáng giá.",
        en: "`stores` has only 4 rows, so every executor keeps a copy (**broadcast**). Each row swaps its store id for a region on the spot, with no shuffle.\n\nThen each task pre-sums by `(region, product)` (**partial_sum**). With 12 orders no task sees the same key twice, so it is still 10 rows. The more rows share a key, the more this step saves.",
      },
      analogy: {
        icon: "calculator",
        text: {
          vi: "Bàn nào cũng có tờ danh mục cửa hàng, nên phiếu nào cũng tự tra khu vực rồi cộng phần của mình trước khi nộp.",
          en: "Every desk has the store list, so each job slip looks up regions alone and totals its own part before handing it in.",
        },
      },
      state: { lit: ["t1-0", "t1-1", "t1-2"], dim: "rest" },
      lines: [4, 5, 6],
      everyday: {
        label: { vi: "Tra khu vực, cộng tạm", en: "Look up regions, subtotal" },
        body: {
          vi: "Danh mục cửa hàng chỉ có 4 dòng, nên photo cho mỗi bàn một tờ. Mỗi phiếu làm tiếp việc của nó: tra khu vực, rồi cộng các hóa đơn cùng khu vực và cùng món.\n\nKhông phiếu nào phải chờ phiếu nào. Hôm nay ít hóa đơn nên chưa có gì để gộp.",
          en: "The store list has 4 lines, so every desk gets a photocopy. Each job slip goes on: look up the region, then add up receipts for the same region and product.\n\nNo slip waits for another. With so few receipts today, there is nothing to merge yet.",
        },
      },
      data: {
        op: { vi: "Join stores, rồi partial_sum", en: "Join stores, then partial_sum" },
        at: "stage-1",
        output: {
          columns: [
            "task",
            { vi: "khu vực", en: "region" },
            { vi: "sản phẩm", en: "product" },
            { vi: "tiền", en: "amount" },
          ],
          rows: [
            { id: "1", cells: ["1.0", "Bac", "Sua", 10] },
            { id: "2", cells: ["1.0", "Bac", "Banh", 5] },
            { id: "4", cells: ["1.0", "Nam", "Sua", 7] },
            { id: "9", cells: ["1.1", "Nam", "Sua", 12] },
            { id: "10", cells: ["1.1", "Bac", "Sua", 15] },
            { id: "12", cells: ["1.1", "Nam", "Banh", 11] },
            { id: "5", cells: ["1.2", "Bac", "Sua", 8] },
            { id: "6", cells: ["1.2", "Bac", "Banh", 6] },
            { id: "7", cells: ["1.2", "Nam", "Banh", 9] },
            { id: "8", cells: ["1.2", "Nam", "Nuoc", 4] },
          ],
        },
      },
      claim: "measured",
      sources: flowDoc("S1.b, S1.c"),
    },
    {
      kind: "mechanics",
      label: { vi: "Shuffle write: chia theo khóa", en: "Shuffle write: split by key" },
      body: {
        vi: "Mỗi map task băm `(region, product)` để biết dòng thuộc reduce partition nào (4 partition), rồi ghi **một file `.data`** gồm 4 đoạn và **một file `.index`** giữ offset từng đoạn.\n\nGhi xong, task báo **MapStatus** cho MapOutputTracker ở driver: file nằm ở executor nào, mỗi đoạn bao nhiêu byte.",
        en: "Each map task hashes `(region, product)` to pick a reduce partition (4 of them), then writes **one `.data` file** with 4 blocks and **one `.index` file** with their offsets.\n\nWhen done, it reports a **MapStatus** to the driver's MapOutputTracker: which executor holds the file and how many bytes each block has.",
      },
      analogy: {
        icon: "mailbox",
        text: {
          vi: "Ghi tổng tạm ra giấy, bỏ vào hộp đúng nhãn. Cùng khu vực và cùng món luôn vào cùng một hộp.",
          en: "Write each subtotal on a slip and drop it in the right box. The same region and product always go to the same box.",
        },
      },
      state: {
        lit: ["exchange-1"],
        packets: ["t1-0->exchange-1", "t1-1->exchange-1", "t1-2->exchange-1"],
        say: [{ target: "exchange-1", text: "172 / 172 / 0 / 304 B" }],
        dim: "rest",
      },
      facts: [
        { label: { vi: "Dòng qua shuffle", en: "Rows shuffled" }, value: "10" },
        { label: { vi: "Kích thước", en: "Size" }, value: "648 B" },
        { label: "Partition", value: "4" },
      ],
      claim: "measured",
      everyday: {
        label: { vi: "Chia vào hộp dán nhãn", en: "Sort into labeled boxes" },
        body: {
          vi: "Muốn có tổng thật, các tổng tạm của cùng một món phải gặp nhau. Mỗi phiếu chia giấy vào **4 ngăn dán nhãn** rồi cất trong tủ ngay tại bàn; cùng khu vực và cùng món thì luôn vào cùng số ngăn. Đến đây phiếu xong việc.\n\nĐợt sau tới từng tủ lấy ngăn của mình. Giấy tờ phải cất vào tủ rồi đi qua lại giữa các bàn, nên đây là bước tốn công nhất.",
          en: "For the real total, subtotals of the same product have to meet. Each job slip sorts its subtotals into **4 labeled boxes** and leaves them in the cabinet of that desk; the same region and product always get the same box number. Then the slip is done.\n\nThe next round visits every cabinet to collect its box. Paper goes into a cabinet and then between desks, which makes it the most expensive step.",
        },
      },
      data: {
        op: { vi: "Chia theo hash(region, product) % 4", en: "Split by hash(region, product) % 4" },
        at: "exchange-1",
        output: {
          columns: [
            "partition",
            { vi: "khu vực", en: "region" },
            { vi: "sản phẩm", en: "product" },
            { vi: "tiền", en: "amount" },
          ],
          rows: [
            { id: "12", cells: ["p0", "Nam", "Banh", 11] },
            { id: "7", cells: ["p0", "Nam", "Banh", 9] },
            { id: "2", cells: ["p1", "Bac", "Banh", 5] },
            { id: "6", cells: ["p1", "Bac", "Banh", 6] },
            { id: "1", cells: ["p3", "Bac", "Sua", 10] },
            { id: "10", cells: ["p3", "Bac", "Sua", 15] },
            { id: "5", cells: ["p3", "Bac", "Sua", 8] },
            { id: "8", cells: ["p3", "Nam", "Nuoc", 4] },
            { id: "4", cells: ["p3", "Nam", "Sua", 7] },
            { id: "9", cells: ["p3", "Nam", "Sua", 12] },
          ],
        },
      },
      sources: flowDoc("S1.d"),
    },
    {
      kind: "mechanics",
      label: {
        vi: "Stage 2: reduce lấy phần của mình",
        en: "Stage 2: each reducer fetches its share",
      },
      body: {
        vi: "4 reduce task hỏi MapOutputTracker rồi lấy đúng đoạn của mình từ cả 3 file map: đọc local nếu cùng executor, fetch qua mạng nếu khác. Sau đó cộng nốt (**final sum**).\n\nTask 2.2 không có dòng nào: hash không rơi vào partition này. Task vẫn chạy, chỉ là rỗng.",
        en: "The 4 reduce tasks ask the MapOutputTracker, then fetch their own block from all 3 map files: a local read on the same executor, a network fetch otherwise. Then they finish the sum (**final sum**).\n\nTask 2.2 gets no rows: no key hashed into its partition. It still runs, just empty.",
      },
      analogy: {
        icon: "inbox",
        text: {
          vi: "Đợt này có phiếu mới, mỗi phiếu một hộp. Có phiếu mở hộp ra không thấy gì.",
          en: "New job slips for this round, one box each. One of them opens an empty box.",
        },
      },
      state: {
        lit: ["t2-0", "t2-1", "t2-2", "t2-3"],
        packets: ["exchange-1->t2-0", "exchange-1->t2-1", "exchange-1->t2-2", "exchange-1->t2-3"],
        say: [
          { target: "t2-2", text: { vi: "rỗng", en: "empty" } },
          { target: "t2-3", text: "(Bac, Sua) = 33" },
        ],
        dim: "rest",
      },
      lines: [5, 6],
      claim: "measured",
      everyday: {
        label: { vi: "Cộng lần cuối", en: "Final totals" },
        body: {
          vi: "Bốn phiếu việc mới, mỗi phiếu lấy đúng một hộp rồi cộng các tờ cùng món. Ví dụ Sữa ở khu Bắc có 3 tờ: 10, 15 và 8, tổng là **33**.\n\nHộp 2 rỗng. Phiếu của hộp đó vẫn phải có người cầm, mở ra rồi đóng lại.",
          en: "Four new job slips each take one box and add up the subtotals of the same product. Milk in the North has 3 of them: 10, 15 and 8, so **33**.\n\nBox 2 is empty. Its job slip still has to be picked up, opened and closed.",
        },
      },
      data: {
        op: { vi: "Cộng nốt theo (region, product)", en: "Final sum by (region, product)" },
        at: "stage-2",
        output: {
          columns: [
            "task",
            { vi: "khu vực", en: "region" },
            { vi: "sản phẩm", en: "product" },
            { vi: "doanh thu", en: "revenue" },
          ],
          rows: [
            { id: "nam-banh", cells: ["2.0", "Nam", "Banh", 20], from: ["12", "7"] },
            { id: "bac-banh", cells: ["2.1", "Bac", "Banh", 11], from: ["2", "6"] },
            { id: "bac-sua", cells: ["2.3", "Bac", "Sua", 33], from: ["1", "10", "5"] },
            { id: "nam-nuoc", cells: ["2.3", "Nam", "Nuoc", 4], from: ["8"] },
            { id: "nam-sua", cells: ["2.3", "Nam", "Sua", 19], from: ["4", "9"] },
          ],
        },
      },
      sources: flowDoc("S2"),
    },
    {
      kind: "result",
      label: { vi: "Stage 3: xếp hạng và lấy top 2", en: "Stage 3: rank and keep the top 2" },
      body: {
        vi: "Window `partitionBy(region)` cần mọi dòng cùng khu vực về một chỗ, nên có thêm Exchange #2 (5 dòng, 285 B). Cả hai khu vực rơi vào partition 2, nên chỉ Task 3.2 có dữ liệu: sắp xếp, đánh số, giữ `rk <= 2`.",
        en: "The `partitionBy(region)` window needs all rows of a region together, hence Exchange #2 (5 rows, 285 B). Both regions hash to partition 2, so only Task 3.2 has data: sort, number, keep `rk <= 2`.",
      },
      analogy: {
        icon: "scale",
        text: {
          vi: "Muốn xếp hạng một khu vực thì một phiếu phải có đủ mọi món của khu vực đó.",
          en: "To rank a region, one job slip has to hold all of its products.",
        },
      },
      state: {
        packets: [
          "t2-0->exchange-2",
          "t2-1->exchange-2",
          "t2-3->exchange-2",
          "exchange-2->t3-2",
          "t3-2->result",
        ],
        found: ["result"],
        dim: "rest",
      },
      lines: [7, 8, 9],
      claim: "measured",
      everyday: {
        label: { vi: "Xếp hạng, giữ 2 món đầu", en: "Rank, keep the top 2" },
        body: {
          vi: "Muốn biết hạng nhất hạng nhì, **mọi món** của một khu vực phải nằm trên cùng một phiếu. Nên giấy tờ đổi bàn lần nữa, lần này theo khu vực.\n\nPhiếu đó sắp theo doanh thu, giữ 2 món đầu mỗi khu, gạch món thứ 3.",
          en: "To name first and second place, **every product** of a region has to be on one job slip. So papers change desks once more, this time by region.\n\nThat slip sorts by revenue, keeps the top 2 per region and crosses out the third.",
        },
      },
      data: {
        op: { vi: "Xếp hạng theo khu vực, giữ rk <= 2", en: "Rank per region, keep rk <= 2" },
        at: "t3-2",
        output: {
          columns: [
            { vi: "khu vực", en: "region" },
            { vi: "sản phẩm", en: "product" },
            { vi: "doanh thu", en: "revenue" },
            "rk",
          ],
          rows: [
            { id: "bac-sua", cells: ["Bac", "Sua", 33, 1] },
            { id: "bac-banh", cells: ["Bac", "Banh", 11, 2] },
            { id: "nam-banh", cells: ["Nam", "Banh", 20, 1] },
            { id: "nam-sua", cells: ["Nam", "Sua", 19, 2] },
          ],
        },
      },
      sources: flowDoc("S3"),
    },
    {
      kind: "optimize",
      label: { vi: "AQE: 4 task còn 1", en: "AQE: 4 tasks become 1" },
      body: {
        vi: "Bật AQE, sau Stage 1 Spark thấy Exchange #1 chỉ có 648 B, quá nhỏ để chia 4. Nó **gộp** 4 partition thành 1: Stage 2 chạy 1 task, Stage 3 cũng 1 task.\n\nAQE chỉ đổi **số task đọc**. File mà Stage 1 đã ghi giữ nguyên.",
        en: "With AQE on, after Stage 1 Spark sees Exchange #1 holds only 648 B, too little to split 4 ways. It **coalesces** the 4 partitions into 1: Stage 2 runs 1 task, and so does Stage 3.\n\nAQE only changes **how many tasks read**. The files Stage 1 wrote stay the same.",
      },
      analogy: {
        icon: "users",
        text: {
          vi: "Thấy cả 4 hộp chỉ có vài tờ, kế toán trưởng gộp lại thành một phiếu.",
          en: "Seeing only a few slips in all 4 boxes, the chief accountant puts them all on one job slip.",
        },
      },
      state: {
        lit: ["stage-2", "stage-3"],
        packets: ["exchange-1->t2-1", "t2-1->exchange-2", "exchange-2->t3-2", "t3-2->result"],
        say: [{ target: "t2-1", text: { vi: "4 task → 1", en: "4 tasks → 1" } }],
      },
      note: {
        title: { vi: "Ở quy mô thật", en: "At real scale" },
        text: {
          vi: "Với khoảng 3 tỷ hóa đơn (~300 GB), Stage 1 có khoảng 2.400 task và nghẽn ở I/O; số này là ước lượng minh họa, không phải số đo.",
          en: "With about 3 billion orders (~300 GB), Stage 1 has around 2,400 tasks and is I/O bound; this is an illustrative estimate, not a measurement.",
        },
      },
      claim: "measured",
      everyday: {
        label: { vi: "Gộp việc khi thấy ít giấy", en: "Merge the work when there is little of it" },
        body: {
          vi: "Cộng tạm xong, kế toán trưởng nhìn vào 4 hộp: chỉ có vài tờ giấy. Viết 4 phiếu thì phí, nên gộp cả 4 hộp vào **một phiếu**.\n\nGiấy trong hộp không đổi. Chỉ đổi số phiếu đi đọc.",
          en: "With the subtotals in, the chief accountant looks into the 4 boxes: just a few slips. Four job slips would be a waste, so **one slip** takes all 4 boxes.\n\nThe slips stay where they are. Only the number of job slips changes.",
        },
      },
      sources: flowDoc("1.10, 1.11"),
    },
    {
      kind: "recap",
      label: { vi: "Tóm tắt", en: "Recap" },
      body: {
        vi: "Action tạo job, Exchange cắt stage, mỗi partition một task. Filter và partial sum chạy trước shuffle nên chỉ 10 dòng tổng tạm đi qua Exchange #1; shuffle chia theo khóa, reduce cộng nốt. AQE dùng số liệu thật để bớt task.",
        en: "An action creates a job, Exchanges cut stages, one task per partition. Filter and partial sum run before the shuffle, so only 10 partial rows cross Exchange #1; the shuffle splits by key, reducers finish the sum. AQE uses real numbers to cut tasks.",
      },
      everyday: {
        body: {
          vi: "Mỗi phiếu làm phần của nó trước, chỉ chuyển đi những con số đã gọn, rồi mới gom về một chỗ. Ba thùng hóa đơn thành một báo cáo 4 dòng.",
          en: "Every job slip does its own part first and passes on only short totals, and then the numbers meet in one place. Three boxes of receipts become a 4-line report.",
        },
      },
      state: {
        found: ["result"],
        packets: [
          "p0->t1-0",
          "p1->t1-1",
          "p2->t1-2",
          "t1-0->exchange-1",
          "t1-1->exchange-1",
          "t1-2->exchange-1",
          "exchange-1->t2-0",
          "exchange-1->t2-1",
          "exchange-1->t2-3",
          "t2-0->exchange-2",
          "t2-1->exchange-2",
          "t2-3->exchange-2",
          "exchange-2->t3-2",
          "t3-2->result",
        ],
      },
    },
  ],
})
