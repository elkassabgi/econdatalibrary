// ---------------------------------------------------------------------------
// src/datesNote.ts  --  one sentence on start_date and end_date, until the switch to the workstation (T0).
//
// Before T0 the dates in D1 stand still (the catalogue sync is frozen, R542), while the data files are refreshed.
// After T0 each pass writes the dates of the files it publishes (core/coverage_dates.py), so the origin (LOCAL = "1")
// does not send the note. It is a constant: no read of D1 or R2. The same text: api/devserver.py _DATES_NOTE.
// ---------------------------------------------------------------------------
import { isLocal } from "./localMode.ts";

export const DATES_NOTE =
  "start_date and end_date come from the catalogue. The data file can hold newer data.";

export function datesNote(env: { LOCAL?: string }): { dates_note?: string } {
  return isLocal(env) ? {} : { dates_note: DATES_NOTE };
}
