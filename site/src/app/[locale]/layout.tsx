import type { ReactNode } from "react"
import type { Metadata } from "next"
import { Inter, JetBrains_Mono } from "next/font/google"
import { Providers } from "@/components/providers"
import { toLocale } from "@/lib/site"
import "../globals.css"

const inter = Inter({ subsets: ["latin", "vietnamese"], variable: "--font-inter", display: "swap" })
const mono = JetBrains_Mono({ subsets: ["latin", "vietnamese"], variable: "--font-jetbrains", display: "swap" })

export const metadata: Metadata = { title: "Spark" }

/** Trước khi vẽ: giao diện sáng hoặc tối theo máy người đọc, và đổi theo khi máy đổi. */
const theme = `(function(){var m=matchMedia("(prefers-color-scheme: dark)"),f=function(){document.documentElement.classList.toggle("dark",m.matches)};f();m.addEventListener("change",f)})()`

/** Không có thanh trên hay cột trái: cả site là cuốn sổ. */
export default async function LocaleLayout({ children, params }: { children: ReactNode; params: Promise<{ locale: string }> }) {
  const locale = toLocale((await params).locale)
  return (
    <html lang={locale} className={`${inter.variable} ${mono.variable}`} suppressHydrationWarning>
      <head>
        <script dangerouslySetInnerHTML={{ __html: theme }} />
      </head>
      <body className="font-sans">
        <Providers locale={locale}>{children}</Providers>
      </body>
    </html>
  )
}
