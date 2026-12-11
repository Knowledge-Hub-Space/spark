import path from "node:path"
import { createContentSource } from "@docframes/content"
import { isLocale, LOCALES, type Locale } from "@docframes/i18n"

export const content = createContentSource({ root: path.join(process.cwd(), "content"), defaultLocale: "vi" })

export function toLocale(value: string): Locale {
  return isLocale(value) ? value : "vi"
}

export function href(locale: Locale, slug: string) {
  return slug ? `/${locale}/${slug}` : `/${locale}`
}

export { LOCALES }
