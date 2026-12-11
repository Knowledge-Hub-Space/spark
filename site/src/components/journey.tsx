import { journeys } from "@/visuals/journeys"
import { JourneyCard } from "./journey-card"

/** MDX: <Journey id="supermart" /> a card that opens the 3D journey, and comes back to this lesson. */
export function DocframesJourney({ id }: { id: string }) {
  const journey = journeys[id]
  // only the two strings go to the browser; the scene loads on its own page
  if (journey) return <JourneyCard id={id} title={journey.title} summary={journey.summary} />
  return (
    <p role="alert" className="rounded-md border border-danger p-3 text-sm text-danger">
      Unknown journey &quot;{id}&quot;. Register it in src/visuals/journeys.ts.
    </p>
  )
}
