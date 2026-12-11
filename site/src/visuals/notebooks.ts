import { defineNotebooks } from "@docframes/notebook/validate"
import { sparkNotebook } from "./spark/spark.notebook"

/** Every 3D notebook of this site. Pages open them with <Notebook id="..." />. */
export const notebooks = defineNotebooks([sparkNotebook])
