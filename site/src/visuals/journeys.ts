import { defineJourneys } from "@docframes/journey/validate"
import { supermartStreamJourney } from "./spark/supermart-stream.journey"
import { supermartJourney } from "./spark/supermart.journey"

/** Every 3D journey of this site. Pages open them with <Journey id="..." />, the notebook with { flows }. */
export const journeys = defineJourneys([supermartJourney, supermartStreamJourney])
