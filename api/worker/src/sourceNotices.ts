// ---------------------------------------------------------------------------
// src/sourceNotices.ts  --  a warning about the DATA of one source, while a repair is not live.
//
// Copy of catalog/source_notices.json (test/sourceNotices.test.ts keeps the two equal). It is shown in
// metadata.json and each search row (`data_warning`), in the CSV comment header, and in the response header
// `x-econdl-data-warning` of a CSV, because the clients remove the comment header.
//
// TO REMOVE A NOTICE when its repair is live: delete its entry here and in the JSON file.
// ---------------------------------------------------------------------------
export interface SourceNotice { title: string; text: string; action: string }

export const SOURCE_NOTICES: Record<string, SourceNotice> = {
  "idb": {
    "title": "Data warning: many series of this source hold more than one value for the same date.",
    "text": "The publisher also gives these numbers by sex, area, age, sector or survey. Our files do not say which value belongs to which group. This affects more than half of the series, most of them in three datasets: Social Indicators of Latin America and the Caribbean; Population and Housing Censuses Indicators; Database of Priorities for Productivity and Income (PPIs). It has been so since we added this source in July 2026.",
    "action": "Do not use a series that has more than one value for a date. If a series has one value for each date, compare it with the publisher (data.iadb.org) before you use it. We are working on a repair, and this warning stays until the repair is live."
  }
};

export const DATA_WARNING_HEADER = "x-econdl-data-warning";

/** The whole notice of a source as one string, or null. */
export function dataWarning(source: string): string | null {
  const n = Object.hasOwn(SOURCE_NOTICES, source) ? SOURCE_NOTICES[source] : null;
  return n ? `${n.title} ${n.text} ${n.action}` : null;
}

/** The same answer; a 200 CSV of a source with a notice also carries it as a response header. */
export function withDataWarning(resp: Response, source: string): Response {
  const w = resp.status === 200 ? dataWarning(source) : null;
  if (w) {
    resp.headers.set(DATA_WARNING_HEADER, w);
    resp.headers.set("access-control-expose-headers", DATA_WARNING_HEADER);
  }
  return resp;
}
