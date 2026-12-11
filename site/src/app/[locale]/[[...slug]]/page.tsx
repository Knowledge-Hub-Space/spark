import { notFound, redirect } from "next/navigation"
import { addressOf, journeyAddress, refsOf } from "@docframes/notebook/validate"
import { sparkNotebook } from "@/visuals/spark/spark.notebook"

export const dynamicParams = false
export function generateStaticParams() {
  const { pages, journeys } = refsOf(sparkNotebook)
  return ["", ...pages, ...journeys.map((id) => `journey/${id}`)].map((slug) => ({ locale: "vi", slug: slug.split("/").filter(Boolean) }))
}

/** Cả site là một cuốn sổ. Link cũ của một trang bài học mở đúng trang đó trong sổ. */
export default async function Page({ params }: { params: Promise<{ slug?: string[] }> }) {
  const slug = ((await params).slug ?? []).join("/")
  const to = !slug ? "" : slug.startsWith("journey/") ? journeyAddress(sparkNotebook, slug.slice(8)) : addressOf(sparkNotebook, slug)
  if (to === undefined) notFound()
  redirect(`/vi/notebook/spark${to}`)
}
