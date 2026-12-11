import { notebooks } from "@/visuals/notebooks"
import { NotebookCard } from "./notebook-card"

/** MDX: <Notebook id="spark" /> a card that opens the 3D notebook, and comes back to this page. */
export function DocframesNotebook({ id }: { id: string }) {
  const notebook = notebooks[id]
  // only the strings go to the browser; the book loads on its own page
  if (notebook) return <NotebookCard id={id} title={notebook.title} question={notebook.cover.question} />
  return (
    <p role="alert" className="rounded-md border border-danger p-3 text-sm text-danger">
      Unknown notebook &quot;{id}&quot;. Register it in src/visuals/notebooks.ts.
    </p>
  )
}
