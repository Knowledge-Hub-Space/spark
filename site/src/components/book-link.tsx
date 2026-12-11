"use client"
import type { ComponentProps, MouseEvent } from "react"

/** Link tới một trang khác trong sổ. Bấm thường thì sổ lật tới trang đó; mở tab mới hay chép link thì có địa chỉ thật. */
export function BookLink(props: ComponentProps<"a">) {
  const onClick = (e: MouseEvent<HTMLAnchorElement>) => {
    if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return
    e.preventDefault()
    history.pushState(null, "", e.currentTarget.href)
    dispatchEvent(new PopStateEvent("popstate"))
  }
  return <a {...props} onClick={onClick} />
}
