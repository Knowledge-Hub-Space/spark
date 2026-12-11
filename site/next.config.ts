import type { NextConfig } from "next"

/** `make site-build` đặt SITE_EXPORT: xuất trang tĩnh ra site/out. SITE_BASE là địa chỉ con, ví dụ "/spark" trên GitHub Pages. */
const exported: NextConfig = { output: "export", trailingSlash: true, basePath: process.env.SITE_BASE || undefined }

/** Cả site là một cuốn sổ, chỉ có tiếng Việt. Link trang cũ do src/app/[locale]/[[...slug]] dẫn vào sổ. Trang tĩnh không có redirects: public/index.html dẫn "/" vào sổ. */
const served: NextConfig = {
  async redirects() {
    return [
      { source: "/", destination: "/vi/notebook/spark", permanent: false },
      { source: "/en/:path*", destination: "/vi/:path*", permanent: false },
    ]
  },
}

const config: NextConfig = {
  ...(process.env.SITE_EXPORT ? exported : served),
  // Docframes packages ship TypeScript source; Next compiles them.
  transpilePackages: [
    "@docframes/content",
    "@docframes/diagram",
    "@docframes/flow",
    "@docframes/i18n",
    "@docframes/icons",
    "@docframes/journey",
    "@docframes/learn",
    "@docframes/motion",
    "@docframes/notebook",
    "@docframes/tokens",
    "@docframes/ui",
  ],
  serverExternalPackages: ["shiki"],
}

export default config
