// ---------------------------------------------------------------------------
// src/noValues.ts  --  a catalogued series whose publisher shows no number for any period.
//
// THE MARK is in the catalogue row: the key `no_values` of the JSON in series.metadata.
//     {"no_values": "withheld"}    the publisher withholds every value (BEA's "(D)")
//     {"no_values": "not_shown"}   every period has a mark in place of a number, not all of them "(D)"
//
// WHY THERE and not in a list: series.ts and bundle.ts have read this row already, by primary key, when they need
// the answer. So the check costs no statement, no object read and no memory, and there is no second thing that can
// be unreadable: without the row the request has no answer in any case. A list object like withheld.json holds at
// most 500 ids, because it goes into the search SQL; this set has tens of thousands, all of one source.
//
// WHO WRITES IT: the tool that updates the first date, last date and title of the row. It must take the mark away in
// the same step in which a CSV with a number is published, or the series stays at 404. A writer that replaces
// `metadata` whole must keep the key.
//
// WHAT A MARKED ID GETS: 404 {"error":"no_published_values"} on .csv, before the stored object is read, and an entry
// in `econdl:unresolved` of a bundle that names it. Its metadata.json and its catalogue row stay, because the series
// exists; metadata.json then has the sentence in `no_published_values`, and null for the dates and csv_url.
// ---------------------------------------------------------------------------

import type { SeriesRow } from "./types.ts";
import { json, sourceOf } from "./util.ts";

const PUBLISHER: Record<string, string> = { bea: "BEA" };

/** The sentence for a marked row, or null when the row has no mark. A mark with an unknown word still refuses, with
 *  the sentence that claims less. */
export function noValuesDetail(series: Pick<SeriesRow, "series_id" | "metadata">): string | null {
  if (!series.metadata || !series.metadata.includes('"no_values"')) return null;   // no parse for the other rows
  let mark: unknown;
  try {
    mark = (JSON.parse(series.metadata) as { no_values?: unknown } | null)?.no_values;
  } catch {
    return null;
  }
  if (mark === undefined || mark === null || mark === false) return null;
  const who = PUBLISHER[sourceOf(series.series_id)] ?? "The publisher";
  return mark === "withheld" ? `${who} withholds all values of this series` : `${who} shows no number for this series`;
}

export function noPublishedValues(seriesId: string, detail: string): Response {
  return json({ error: "no_published_values", series_id: seriesId, detail }, 404);
}
