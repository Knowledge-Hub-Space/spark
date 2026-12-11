import { defineDiagram } from "@docframes/diagram/validate"

/**
 * One SuperMart query as Spark executes it (lab numbers, AQE off, shuffle.partitions = 4).
 * Source: docs/03-core-flow.md 1.7-1.11.
 */
export const supermartJob = defineDiagram({
  schemaVersion: 1,
  id: "supermart-job",
  title: { vi: "Một job SuperMart: 3 stage, 2 lần shuffle", en: "One SuperMart job: 3 stages, 2 shuffles" },
  layout: { mode: "grid", direction: "TB" },
  preset: "classic",
  groups: [
    { id: "input", label: { vi: "Input: 3 file Parquet", en: "Input: 3 Parquet files" }, variant: "stage" },
    { id: "stage-1", label: "Stage 1 · map", variant: "stage" },
    { id: "stage-2", label: "Stage 2 · reduce", variant: "stage" },
    { id: "stage-3", label: "Stage 3 · rank", variant: "stage" },
  ],
  nodes: [
    { id: "p0", kind: "storage", label: "P0", sublabel: { vi: "4 hóa đơn", en: "4 orders" }, group: "input", pos: { col: 0.5, row: 0 } },
    { id: "p1", kind: "storage", label: "P1", sublabel: { vi: "4 hóa đơn", en: "4 orders" }, group: "input", pos: { col: 1.5, row: 0 } },
    { id: "p2", kind: "storage", label: "P2", sublabel: { vi: "4 hóa đơn", en: "4 orders" }, group: "input", pos: { col: 2.5, row: 0 } },

    { id: "t1-0", kind: "compute", label: "Task 1.0", sublabel: "partial_sum → 3", group: "stage-1", pos: { col: 0.5, row: 1.15 } },
    { id: "t1-1", kind: "compute", label: "Task 1.1", sublabel: "partial_sum → 3", group: "stage-1", pos: { col: 1.5, row: 1.15 } },
    { id: "t1-2", kind: "compute", label: "Task 1.2", sublabel: "partial_sum → 4", group: "stage-1", pos: { col: 2.5, row: 1.15 } },

    {
      id: "exchange-1",
      kind: "queue",
      label: "Exchange #1",
      sublabel: { vi: "10 dòng · 648 B", en: "10 rows · 648 B" },
      emphasis: true,
      pos: { col: 1.5, row: 2.25 },
      explanation: {
        vi: "Ranh giới shuffle. Mỗi map task ghi một file .data (4 đoạn, mỗi đoạn cho một reduce partition) và một file .index giữ offset.",
        en: "The shuffle boundary. Each map task writes one .data file (4 blocks, one per reduce partition) plus an .index file with offsets.",
      },
    },

    { id: "t2-0", kind: "compute", label: "Task 2.0", sublabel: "(Nam, Banh) = 20", group: "stage-2", pos: { col: 0, row: 3.35 } },
    { id: "t2-1", kind: "compute", label: "Task 2.1", sublabel: "(Bac, Banh) = 11", group: "stage-2", pos: { col: 1, row: 3.35 } },
    { id: "t2-2", kind: "compute", label: "Task 2.2", sublabel: { vi: "rỗng", en: "empty" }, group: "stage-2", pos: { col: 2, row: 3.35 } },
    { id: "t2-3", kind: "compute", label: "Task 2.3", sublabel: { vi: "3 khóa", en: "3 keys" }, group: "stage-2", pos: { col: 3, row: 3.35 } },

    { id: "exchange-2", kind: "queue", label: "Exchange #2", sublabel: { vi: "5 dòng · 285 B", en: "5 rows · 285 B" }, pos: { col: 1.5, row: 4.4 } },

    { id: "t3-2", kind: "compute", label: "Task 3.2", sublabel: "rank · rk ≤ 2", group: "stage-3", pos: { col: 1, row: 5.55 } },
    {
      id: "result",
      kind: "concept",
      label: { vi: "Kết quả", en: "Result" },
      sublabel: { vi: "4 dòng", en: "4 rows" },
      icon: "table",
      pos: { col: 2.2, row: 5.55 },
    },
  ],
  edges: [
    { from: "p0", to: "t1-0", variant: "data" },
    { from: "p1", to: "t1-1", variant: "data" },
    { from: "p2", to: "t1-2", variant: "data" },
    { from: "t1-0", to: "exchange-1", variant: "data" },
    { from: "t1-1", to: "exchange-1", variant: "data" },
    { from: "t1-2", to: "exchange-1", variant: "data" },
    { from: "exchange-1", to: "t2-0", variant: "data" },
    { from: "exchange-1", to: "t2-1", variant: "data" },
    { from: "exchange-1", to: "t2-2", variant: "data" },
    { from: "exchange-1", to: "t2-3", variant: "data" },
    { from: "t2-0", to: "exchange-2", variant: "data" },
    { from: "t2-1", to: "exchange-2", variant: "data" },
    { from: "t2-2", to: "exchange-2", variant: "dashed" },
    { from: "t2-3", to: "exchange-2", variant: "data" },
    { from: "exchange-2", to: "t3-2", variant: "data" },
    { from: "t3-2", to: "result", variant: "data" },
  ],
})
