"use client"

import type { ReactNode } from "react"
import type { Locale } from "@docframes/i18n"
import { LocaleProvider } from "@docframes/i18n/react"
import { MotionProvider } from "@docframes/motion"
import { TooltipProvider } from "@docframes/ui/components/tooltip"

export function Providers({ locale, children }: { locale: Locale; children: ReactNode }) {
  return (
    <LocaleProvider locale={locale}>
      <MotionProvider>
        <TooltipProvider>{children}</TooltipProvider>
      </MotionProvider>
    </LocaleProvider>
  )
}
