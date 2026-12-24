// The citation of a series whose catalogue row has none, for metadata.json and for the head of the CSV.
//
// It is the citation that core/build_series_metadata.py writes into the rows. That program has not run for every
// series, and the service does not wait for it. First the source's own text in configs/series_metadata.yaml
// (citationsData.ts is the copy of it), else the name and the homepage of the source. A part that we do not have is
// left out: without a homepage there is no "Retrieved from", and without a name there is no citation. No year, author
// or title is added.
//
// Call it only when the row has none of citation_long, citation_short and citation: what stands in the row wins.
// api/worker/test/citation.test.ts compares the words with those of the Python program.
import { OWN_CITATIONS } from "./citationsData.ts";
import type { SourceRow } from "./types.ts";

export function sourceCitation(
  source: Pick<SourceRow, "source_id" | "name" | "homepage"> | null,
): { citation_short: string; citation_long: string } | null {
  if (!source) return null;
  if (Object.hasOwn(OWN_CITATIONS, source.source_id)) return OWN_CITATIONS[source.source_id]!;
  const name = (source.name ?? "").trim();
  if (!name) return null;
  const from = source.homepage ? `. Retrieved from ${source.homepage}` : "";
  return { citation_short: `${name}.`, citation_long: `${name}${from}. Compiled and redistributed by the Elkassabgi Data Library.` };
}
