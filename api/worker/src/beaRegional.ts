// ---------------------------------------------------------------------------
// src/beaRegional.ts  --  what an empty cell of a BEA regional series is.
//
//     bea:<table>:<line>:<area>   bea:SAINC4:7010:01000    one BEA table
//
// The older form, bea:<line>:<area>, has its rule in replacedIds.ts.
// ---------------------------------------------------------------------------
import { BEA_REGIONAL_TABLES } from "./replacedIds.ts";

/** Tables that stay as they were stored, because BEA has no newer file: a 0 there can still be a mark of BEA. */
const AS_STORED = /^(PRGDP|TASUMMARY)/;
const ID = /^bea:([A-Z][A-Za-z0-9-]*):\d+:\d{5}$/;
const known = new Set(BEA_REGIONAL_TABLES);

/** The table of a regional id, else null. */
export function beaRegionalTable(seriesId: string): string | null {
  const t = ID.exec(seriesId)?.[1];
  return t !== undefined && known.has(t) ? t : null;
}

/** The four other sets whose ids name their file (core/bea_four.py). They come from BEA's answers, with its marks as empty cells. */
const FOUR = /^bea:(InputOutput:T\d+:|ITA:(A|QSA|QNSA):|MNE:(inward|outward):|GDPbyIndustry:T\d+:)/;

/** What an empty cell of this series is; null = an id that has no such text, or a table whose zeros are not repaired. */
export function beaRegionalNote(seriesId: string): string | null {
  const t = beaRegionalTable(seriesId);
  return FOUR.test(seriesId) || t && !AS_STORED.test(t)
    ? "An empty value means that BEA shows no number there (withheld or not available). A 0 is a number of BEA."
    : null;
}
