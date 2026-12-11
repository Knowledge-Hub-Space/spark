import { defineVisuals } from "@docframes/flow/validate"
import { accountingOfficeFlow } from "./spark/accounting-office.flow"
import { aqeLoop } from "./spark/aqe.diagram"
import { aqeFlow } from "./spark/aqe.flow"
import { sparkArchitecture, sparkDriver } from "./spark/architecture.diagram"
import { sparkPipeline } from "./spark/pipeline.diagram"
import { sparkPlace } from "./spark/place.diagram"
import { queryPlan } from "./spark/query-plan.diagram"
import { queryPlanFlow } from "./spark/query-plan.flow"
import { shuffleFiles } from "./spark/shuffle-files.diagram"
import { shuffleFilesFlow } from "./spark/shuffle-files.flow"
import { pipelineGraph, pythonUdf, sparkConnect } from "./spark/spark4x.diagram"
import { realtimeLoop } from "./spark/realtime.diagram"
import { realtimeFlow } from "./spark/realtime.flow"
import { streamingLoop } from "./spark/streaming.diagram"
import { streamingFlow } from "./spark/streaming.flow"
import { supermartJob } from "./spark/supermart-job.diagram"
import { supermartJobFlow } from "./spark/supermart-job.flow"
import { sparkVersions } from "./spark/versions.changes"

/** Every diagram, flow and version file of this site. Cross-checked at startup; MDX refers to them by id. */
export const visuals = defineVisuals({
  diagrams: [
    sparkPlace, sparkArchitecture, sparkDriver, supermartJob, sparkPipeline,
    queryPlan, shuffleFiles, aqeLoop, streamingLoop, realtimeLoop, sparkConnect, pipelineGraph, pythonUdf,
  ],
  flows: [accountingOfficeFlow, supermartJobFlow, queryPlanFlow, shuffleFilesFlow, aqeFlow, streamingFlow, realtimeFlow],
  changes: [sparkVersions],
})
