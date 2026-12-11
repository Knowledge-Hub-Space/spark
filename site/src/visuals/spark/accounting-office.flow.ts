import { defineFlow } from "@docframes/flow/validate"

/** docs/01-overview.md mục 2: văn phòng kế toán SuperMart, đặt lên kiến trúc Spark. */
export const accountingOfficeFlow = defineFlow({
  schemaVersion: 1,
  id: "accounting-office",
  title: { vi: "Văn phòng kế toán SuperMart", en: "The SuperMart accounting office" },
  summary: {
    vi: "Cùng một câu hỏi của giám đốc, đi qua từng vai trong Spark. Theo docs/01-overview.md mục 2.",
    en: "One question from the director, walked through every Spark role. From docs/01-overview.md section 2.",
  },
  diagram: "spark-architecture",
  steps: [
    {
      kind: "problem",
      label: { vi: "3 tỷ hóa đơn, một câu hỏi", en: "3 billion receipts, one question" },
      body: {
        vi: "SuperMart có **1.000 cửa hàng**. Sau một năm có **3 tỷ hóa đơn** cất trong hàng chục nghìn thùng ở nhiều kho.\n\nGiám đốc hỏi: doanh thu từng khu vực quý này, và 10 sản phẩm bán chạy nhất mỗi khu vực. Một kế toán làm tuần tự thì mất hàng chục năm: dữ liệu quá lớn để một người đọc và một chỗ chứa.",
        en: "SuperMart has **1,000 stores**. After a year there are **3 billion receipts** in tens of thousands of boxes across several warehouses.\n\nThe director asks: revenue per region this quarter, and the top 10 products per region. One accountant working alone would need decades: the data is too big for one reader and one place.",
      },
      analogy: {
        icon: "receipt",
        text: {
          vi: "Một người lật từng hóa đơn, tra khu vực, cộng vào sổ. Giỏi hơn hay nhanh hơn cũng không đủ.",
          en: "One person flips through every receipt, looks up the region, adds it to the ledger. Faster or smarter still isn't enough.",
        },
      },
      state: { lit: ["storage"], dim: "rest" },
      facts: [
        { label: { vi: "Cửa hàng", en: "Stores" }, value: "1.000" },
        { label: { vi: "Hóa đơn", en: "Receipts" }, value: "3 tỷ" },
      ],
      claim: "illustration",
    },
    {
      kind: "concept",
      label: { vi: "Lập kế hoạch trước khi đụng vào giấy", en: "Plan before touching paper" },
      body: {
        vi: "Câu hỏi đi từ client tới **driver** (kế toán trưởng). Driver chưa làm gì ngay: nó viết kế hoạch và tối ưu trên giấy.\n\nChỉ lấy hóa đơn quý này, chỉ lấy 3 cột, và phát tờ danh mục khu vực cho mọi người thay vì xếp hóa đơn theo khu vực. Đó là **lazy evaluation** cộng **Catalyst**: thấy toàn bộ yêu cầu rồi mới làm.",
        en: "The question travels from the client to the **driver** (the chief accountant). The driver does nothing yet: it writes a plan and optimizes it on paper.\n\nOnly this quarter's receipts, only 3 columns, and hand everyone a copy of the region list instead of sorting receipts by region. That is **lazy evaluation** plus **Catalyst**: see the whole request, then act.",
      },
      analogy: {
        icon: "clipboard",
        text: {
          vi: "Kế toán trưởng viết kế hoạch lên giấy rồi mới phát việc, không ai đụng vào thùng hóa đơn trước đó.",
          en: "The chief accountant writes the plan down before handing out work; nobody opens a box before that.",
        },
      },
      state: { lit: ["client", "driver"], packets: ["client->driver"], dim: "rest", say: [{ target: "driver", text: { vi: "lên kế hoạch", en: "plans" } }] },
      claim: "background",
    },
    {
      kind: "mechanics",
      label: { vi: "Xin người làm", en: "Ask for staff" },
      body: {
        vi: "Driver xin **cluster manager** cấp người. Cluster manager (Kubernetes, YARN, Standalone) chỉ cấp phòng và bàn: khởi động **executor**, không hiểu gì về câu hỏi.",
        en: "The driver asks the **cluster manager** for staff. The cluster manager (Kubernetes, YARN, Standalone) only provides rooms and desks: it starts **executors** and knows nothing about the question.",
      },
      analogy: {
        icon: "building",
        text: {
          vi: "Người quản lý tòa nhà cấp phòng cho văn phòng, không cần biết văn phòng đang tính gì.",
          en: "The building manager gives the office its rooms without knowing what the office computes.",
        },
      },
      state: {
        lit: ["driver", "cluster-manager", "executor-1"],
        packets: ["driver->cluster-manager", "cluster-manager->executor-1"],
        dim: "rest",
      },
      claim: "background",
    },
    {
      kind: "mechanics",
      label: { vi: "Chia thùng, mỗi người cộng tạm phần mình", en: "Split the boxes, each sums their own" },
      body: {
        vi: "Mỗi executor nhận một số thùng (**partition**) và đọc thẳng từ kho, không qua driver. Mỗi người tự tra khu vực bằng tờ danh mục của mình (**broadcast join**) và cộng tạm: \"Bắc, Sữa: 5.200 hộp\".\n\nKhông ai phải hỏi ai, nên mọi người làm cùng lúc. Bước cộng tạm này là **partial aggregation**.",
        en: "Each executor gets some boxes (**partitions**) and reads straight from storage, not through the driver. Each looks up regions on their own copy of the list (**broadcast join**) and keeps running totals: \"North, Milk: 5,200 cartons\".\n\nNobody needs to ask anyone, so everyone works at once. That local summing is **partial aggregation**.",
      },
      analogy: {
        icon: "package",
        text: {
          vi: "Mỗi nhân viên ngồi bàn riêng với vài thùng hóa đơn và một tờ A4 danh mục khu vực.",
          en: "Each clerk sits at their own desk with a few boxes of receipts and one A4 sheet of regions.",
        },
      },
      state: {
        lit: ["executor-1", "executor-2", "storage"],
        packets: ["storage->executor-1", "storage->executor-2", "driver->executor-1", "driver->executor-2"],
        dim: "rest",
      },
      claim: "illustration",
    },
    {
      kind: "mechanics",
      label: { vi: "Gom theo khu vực: shuffle", en: "Group by region: the shuffle" },
      body: {
        vi: "Muốn tổng khu Bắc, mọi con số \"Bắc\" nằm rải ở các nhân viên phải về một chỗ. Mỗi người chia kết quả tạm vào các hộp dán nhãn khu vực, rồi người phụ trách từng khu vực đi lấy hộp của mình.\n\nĐó là **shuffle**: đi qua đĩa và mạng, nên luôn là bước đắt nhất. Phần lớn việc tối ưu Spark là tránh hoặc giảm shuffle.",
        en: "To total the North, every \"North\" number scattered across the clerks must end up in one place. Each clerk sorts their running totals into boxes labeled by region, then whoever owns a region collects its boxes.\n\nThat is the **shuffle**: it goes through disk and network, so it is always the most expensive step. Most Spark tuning is about avoiding or shrinking shuffles.",
      },
      analogy: {
        icon: "inbox",
        text: {
          vi: "Mỗi bàn bỏ giấy vào đúng hộp khu vực, người phụ trách khu vực đi từng bàn lấy hộp của mình.",
          en: "Each desk drops slips into the right region box, and whoever owns a region walks from desk to desk to collect its boxes.",
        },
      },
      state: {
        lit: ["executor-1", "executor-2"],
        packets: ["executor-1->executor-2"],
        dim: "rest",
        say: [{ target: "executor-2", text: { vi: "gom khu Bắc", en: "collects North" } }],
      },
      claim: "background",
    },
    {
      kind: "result",
      label: { vi: "Cộng lần cuối và xếp hạng", en: "Final sum and ranking" },
      body: {
        vi: "Người phụ trách khu Bắc cộng mọi con số tạm, xếp hạng 10 sản phẩm đầu và gửi kết quả cho kế toán trưởng. Chỉ đến lúc có **action** (`show`, `collect`, `write`) mọi bước trên mới thực sự chạy.",
        en: "The North owner adds up all running totals, ranks the top 10 products and sends the result to the chief accountant. None of the steps above actually ran until an **action** (`show`, `collect`, `write`).",
      },
      state: { lit: ["executor-2"], found: ["driver"], dim: "rest" },
      claim: "background",
    },
    {
      kind: "optimize",
      label: { vi: "Chuyện bất ngờ và cách xử lý", en: "Surprises and how they're handled" },
      body: {
        vi: "**Một nhân viên ốm:** driver có sổ ghi ai làm xấp nào từ thùng nào, giao lại đúng phần đó cho người khác (**lineage**).\n\n**Khu Bắc gấp 50 lần khu khác:** driver chia khu Bắc cho nhiều người và gộp các hộp quá nhỏ (**AQE**: skew join, coalesce partitions).\n\n**Một người chậm bất thường:** giao bản sao cho người khác, lấy bản xong trước (**speculative execution**).",
        en: "**A clerk falls ill:** the driver's notebook says who did which stack from which box, so only that part is redone (**lineage**).\n\n**The North is 50x bigger:** the driver splits the North across several clerks and merges boxes that are too small (**AQE**: skew join, coalesce partitions).\n\n**One clerk is unusually slow:** a copy goes to someone else and the first finished wins (**speculative execution**).",
      },
      analogy: {
        icon: "clipboard",
        text: {
          vi: "Spark không lưu mọi kết quả trung gian; nó nhớ công thức để dựng lại.",
          en: "Spark doesn't keep every intermediate result; it remembers the recipe to rebuild it.",
        },
      },
      state: { lit: ["driver", "executor-1", "executor-2"], dim: "rest", say: [{ target: "driver", text: { vi: "điều chỉnh khi thấy số thật", en: "adapts to real numbers" } }] },
      claim: "background",
    },
    {
      kind: "recap",
      label: { vi: "Sáu ý để nhớ", en: "Six things to remember" },
      body: {
        vi: "Chia dữ liệu thành partition, mỗi task làm một phần. Đưa tính toán đến dữ liệu. Lên kế hoạch trước, làm khi có action. Đắt nhất là shuffle. Chịu lỗi bằng công thức (lineage), không bằng bản sao. Streaming dùng cùng tư duy, chỉ là xử lý từng đợt nhỏ liên tục.",
        en: "Split data into partitions, one task per part. Bring compute to the data. Plan first, run on an action. The shuffle is the expensive part. Recover with the recipe (lineage), not copies. Streaming uses the same model in small continuous batches.",
      },
      state: {
        packets: ["client->driver", "driver->executor-1", "driver->executor-2", "storage->executor-1", "storage->executor-2", "executor-1->executor-2"],
      },
    },
  ],
})
