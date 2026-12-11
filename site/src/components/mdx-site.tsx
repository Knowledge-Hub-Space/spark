import type { ComponentProps } from "react"
import type { MDXComponents } from "mdx/types"
import { addressOf, journeyAddress } from "@docframes/notebook/validate"
import { sparkNotebook } from "@/visuals/spark/spark.notebook"
import { BookLink } from "./book-link"

/** Bài viết ghi link theo tên trang ("/vi/flow/aqe"). Ở đây đổi thành địa chỉ của trang đó trong sổ, kèm địa chỉ con khi deploy. */
function Link({ href = "", ...props }: ComponentProps<"a">) {
  const [path = "", hash] = href.split("#")
  const slug = path.startsWith("/vi/") ? path.slice(4) : undefined
  const to = slug && (slug.startsWith("journey/") ? journeyAddress(sparkNotebook, slug.slice(8)) : addressOf(sparkNotebook, slug))
  if (!to) return <a href={href} {...props} />
  return <BookLink href={`${process.env.SITE_BASE ?? ""}/vi/notebook/spark${to}${hash ? `#${hash}` : ""}`} {...props} />
}

/** MDX components only this site uses. Add them here; mdx.tsx is synced from the Docframes registry. */
export const siteMdxComponents: MDXComponents = { a: Link }
