"use client"
import { useEffect } from "react"

/** Trang dựng sẵn không biết "?page=3" của truyện. Khi mở thẳng địa chỉ đó, báo cho cuốn sổ đọc lại địa chỉ. */
export function OpenAtQuery() {
  useEffect(() => {
    if (new URLSearchParams(location.search).has("page")) dispatchEvent(new PopStateEvent("popstate"))
  }, [])
  return null
}
