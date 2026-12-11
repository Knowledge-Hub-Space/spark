import type { ComponentProps, ReactElement } from "react"
import type { MDXComponents } from "mdx/types"
import { Analogy, Callout, Claim, Compare, Expandable, Glance, Quiz, Step, Steps, Term } from "@docframes/learn"
import { CodeBlock } from "@docframes/learn/code-block"
import { DocframesJourney } from "./journey"
import { DocframesNotebook } from "./notebook"
import { DocframesDataTrace, DocframesDiagram, DocframesFlow, DocframesVersions } from "./visuals"
import { siteMdxComponents } from "./mdx-site"

/** Fenced code in MDX (```lang) becomes a Shiki CodeBlock. To highlight lines, use <CodeBlock highlight={[3, 4]}>. */
function Pre(props: ComponentProps<"pre">) {
  const child = props.children as ReactElement<{ className?: string; children?: string }> | undefined
  const className = child?.props?.className ?? ""
  const code = typeof child?.props?.children === "string" ? child.props.children : ""
  const lang = /language-([\w-]+)/.exec(className)?.[1] ?? "text"
  return <CodeBlock code={code} lang={lang} />
}

/** Everything an MDX page can use. Keep this list in sync with ai/catalog/components.json. */
export const mdxComponents: MDXComponents = {
  pre: Pre,
  Analogy,
  Callout,
  Claim,
  CodeBlock,
  Compare,
  Expandable,
  Glance,
  Quiz,
  Step,
  Steps,
  Term,
  Diagram: DocframesDiagram,
  StepPlayer: DocframesFlow,
  DataTrace: DocframesDataTrace,
  Versions: DocframesVersions,
  Journey: DocframesJourney,
  Notebook: DocframesNotebook,
  // components only this site uses (mdx-site.tsx is yours; this file comes from the registry)
  ...siteMdxComponents,
}
