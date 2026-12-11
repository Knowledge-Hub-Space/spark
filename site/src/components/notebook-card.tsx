"use client"

import Link from "next/link"
import { usePathname } from "next/navigation"
import { ArrowRight } from "lucide-react"
import type { Localized } from "@docframes/i18n"
import { useT } from "@docframes/i18n/react"

export function NotebookCard({
  id,
  title,
  question,
}: {
  id: string
  title: Localized
  question?: Localized
}) {
  const { tr, m, locale } = useT()
  const from = usePathname().split("/").slice(2).join("/")
  return (
    <div className="not-prose my-6">
      <Link
        href={`/${locale}/notebook/${id}${from ? `?from=${from}` : ""}`}
        className="border-border bg-surface text-foreground hover:border-accent-strong flex flex-col justify-between gap-4 rounded-lg border p-5 sm:flex-row sm:items-center"
      >
        <span>
          <strong className="block text-lg font-semibold">{m("notebookName", { title: tr(title) })}</strong>
          {question ? <span className="text-muted-foreground mt-1 block text-sm">{tr(question)}</span> : null}
        </span>
        <span className="text-accent-strong flex shrink-0 items-center gap-2 text-sm font-medium">
          {m("notebookOpen")}
          <ArrowRight aria-hidden className="size-4" />
        </span>
      </Link>
    </div>
  )
}
