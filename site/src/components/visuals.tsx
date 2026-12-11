"use client"

import { Diagram, type DiagramInteraction } from "@docframes/diagram"
import { DataTrace, StepPlayer, VersionExplorer, type FlowView } from "@docframes/flow"
import { visuals } from "@/visuals"

/** MDX: <Diagram id="spark-architecture" interaction="none" mode="live" /> */
export function DocframesDiagram({
  id,
  height,
  interaction,
  mode,
}: {
  id: string
  height?: number
  interaction?: DiagramInteraction
  mode?: "still" | "live"
}) {
  const diagram = visuals.getDiagram(id)
  if (!diagram) return <MissingVisual kind="diagram" id={id} />
  return <Diagram diagram={diagram} resolve={visuals.getDiagram} height={height} interaction={interaction} mode={mode} />
}

/** MDX: <DocframesFlow id="supermart-job" /> */
export function DocframesFlow({
  id,
  height,
  interaction,
  view,
  nextHref,
  nextLabel,
}: {
  id: string
  height?: number
  interaction?: DiagramInteraction
  /** Opens in the everyday view. The reader can switch when the flow has both. */
  view?: FlowView
  nextHref?: string
  nextLabel?: string
}) {
  const flow = visuals.getFlow(id)
  const diagram = flow ? visuals.getDiagram(flow.diagram) : undefined
  if (!flow || !diagram) return <MissingVisual kind="flow" id={id} />
  return (
    <StepPlayer
      flow={flow}
      diagram={diagram}
      resolve={visuals.getDiagram}
      height={height}
      interaction={interaction}
      view={view}
      nextLesson={nextHref && nextLabel ? { href: nextHref, label: nextLabel } : undefined}
    />
  )
}

/** MDX: <DataTrace id="supermart-job" /> every data snapshot of a flow in one place */
export function DocframesDataTrace({ id }: { id: string }) {
  const flow = visuals.getFlow(id)
  if (!flow) return <MissingVisual kind="flow" id={id} />
  return <DataTrace flow={flow} diagram={visuals.getDiagram(flow.diagram)} />
}

/** MDX: <Versions id="spark-versions" /> */
export function DocframesVersions({ id, height, interaction }: { id: string; height?: number; interaction?: DiagramInteraction }) {
  const changes = visuals.getChanges(id)
  const diagram = changes ? visuals.getDiagram(changes.diagram) : undefined
  if (!changes || !diagram) return <MissingVisual kind="changes" id={id} />
  return <VersionExplorer changes={changes} diagram={diagram} resolve={visuals.getDiagram} height={height} interaction={interaction} />
}

export function MissingVisual({ kind, id }: { kind: string; id: string }) {
  return (
    <p role="alert" className="rounded-md border border-danger p-3 text-sm text-danger">
      Unknown {kind} &quot;{id}&quot;. Register it in src/visuals/index.ts.
    </p>
  )
}
