import type { Metadata } from "next"
import { notFound } from "next/navigation"
import { renderMdx } from "@docframes/content"
import { message, t } from "@docframes/i18n"
import { Notebook } from "@docframes/notebook"
import { addressOf, journeyAddress, leafOf, refsOf } from "@docframes/notebook/validate"
import { OpenAtQuery } from "@/components/open-at-query"
import { mdxComponents } from "@/components/mdx"
import { content, toLocale } from "@/lib/site"
import { journeys } from "@/visuals/journeys"
import { notebooks } from "@/visuals/notebooks"
import { visuals } from "@/visuals"

type Params = {
  params: Promise<{ locale: string; id: string; path?: string[] }>
}

/** Mọi địa chỉ trong sổ. Bản tĩnh chỉ có những trang kê ở đây; địa chỉ khác là 404. */
export const dynamicParams = false
export function generateStaticParams() {
  return Object.entries(notebooks).flatMap(([id, notebook]) => {
    const refs = refsOf(notebook)
    const paths = [
      "",
      "/contents",
      ...notebook.chapters.flatMap((c) => [`/${c.id}`, ...(c.story ? [`/${c.id}/story`] : []), ...(c.journey || c.journeys?.length ? [`/${c.id}/journey`] : [])]),
      ...refs.pages.map((slug) => addressOf(notebook, slug)!),
      ...refs.journeys.map((x) => journeyAddress(notebook, x)!),
    ]
    return [...new Set(paths)].map((path) => ({ locale: "vi", id, path: path.split("/").filter(Boolean) }))
  })
}

export async function generateMetadata({ params }: Params): Promise<Metadata> {
  const { locale: raw, id, path } = await params
  const locale = toLocale(raw)
  const notebook = notebooks[id]
  if (!notebook) return {}
  const name = message(locale, "notebookName", { title: t(notebook.title, locale) })
  const chapter = notebook.chapters.find((c) => c.id === path?.[0])
  const slug = chapter?.pages?.find((x) => leafOf(x) === path?.[1])
  const page = slug ? (await content.getPage(locale, slug))?.frontmatter : undefined
  const about = chapter?.summary ?? notebook.cover.question
  return { title: { absolute: chapter ? `${page?.title ?? t(chapter.title, locale)} · ${name}` : name }, description: page?.description ?? (about && t(about, locale)) }
}

/** The notebook is the whole site, so it has no "back to the lesson" (no `home`). Every chapter has its own address; moving between them happens in the browser. */
export default async function Page({ params }: Params) {
  const { locale: raw, id, path = [] } = await params
  const locale = toLocale(raw)
  const notebook = notebooks[id]
  if (!notebook || (path[0] && path[0] !== "contents" && !notebook.chapters.some((c) => c.id === path[0]))) notFound()

  // only what this notebook opens goes to the browser
  const refs = refsOf(notebook)
  const opened = Object.fromEntries(refs.journeys.map((x) => [x, journeys[x]!]))
  const versions = Object.fromEntries(refs.changes.map((x) => [x, { changes: visuals.changes[x]!, diagram: visuals.diagrams[visuals.changes[x]!.diagram]! }]))
  const pages = Object.fromEntries(
    await Promise.all(
      refs.pages.map(async (slug) => {
        const page = await content.getPage(locale, slug)
        if (!page) throw new Error(`Notebook "${id}" holds the page "${slug}", but content/ has no such page.`)
        const { title, description } = page.frontmatter
        return [slug, { title, description, body: await renderMdx(page.body, mdxComponents) }] as const
      }),
    ),
  )
  return (
    <main id="main">
      <Notebook
        notebook={notebook}
        base={`${process.env.SITE_BASE ?? ""}/${locale}/notebook/${id}`}
        path={`/${path.join("/")}`}
        journeys={opened}
        versions={versions}
        pages={pages}
      />
      <OpenAtQuery />
    </main>
  )
}
