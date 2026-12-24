// ---------------------------------------------------------------------------
// src/sourceNotices.ts  --  a warning about the DATA of a source, or of some of its series, while a repair is not live.
//
// The texts and the scopes are in catalog/source_notices.json; `node catalog/sync_notices.mjs` writes the copy that this
// file reads (sourceNoticesData.ts) and a test keeps the two equal. A warning is shown in metadata.json, each search row,
// /v1/sources and the bundle provenance, in the CSV comment header, and in the response header `x-econdl-data-warning`
// of a CSV, because the clients remove the comment header. All of them ask the functions below.
//
// A notice without `scope` is for the whole source. With a scope it is for these ids (compared whole) and for the ids that
// begin with one of these prefixes. A prefix must end with a colon, so that `x:T:t` can never take `x:T:tq:1`. A scope that
// says nothing, or nothing that can be read, takes NO series: it never becomes a warning for the whole source.
//
// TO REMOVE A NOTICE when its repair is live: delete it in the JSON file and run the program.
// ---------------------------------------------------------------------------
import { NOTICE_IDS, SOURCE_NOTICES } from "./sourceNoticesData.ts";

export interface SourceNotice {
  title: string; text: string; action: string;
  /** `ids` names an entry of NOTICE_IDS. */
  scope?: { ids?: string; prefixes?: string[] };
  /** With a scope: how many series it takes. */
  series?: number;
}

export const DATA_WARNING_HEADER = "x-econdl-data-warning";

const words = (n: SourceNotice) => `${n.title} ${n.text} ${n.action}`;

/** The notices of a source, those for the whole source first, otherwise in the order of the file. */
function noticesOf(source: string): SourceNotice[] {
  if (!Object.hasOwn(SOURCE_NOTICES, source)) return [];
  const all = [SOURCE_NOTICES[source]].flat();
  return [...all.filter((n) => !n.scope), ...all.filter((n) => n.scope)];
}

// A list is cut into a Set at the first question about its source in this isolate, and kept.
const sets = new Map<string, Set<string>>();
function idsOf(key: string): Set<string> {
  let s = sets.get(key);
  if (!s) sets.set(key, s = new Set(Object.hasOwn(NOTICE_IDS, key) ? NOTICE_IDS[key].split("\n") : []));
  return s;
}

/** Is this series in the scope of a notice that has one? */
function inScope(n: SourceNotice, id: string): boolean {
  const { ids, prefixes } = n.scope!;
  return (prefixes ?? []).some((p) => p.endsWith(":") && id.startsWith(p)) || (ids !== undefined && idsOf(ids).has(id));
}

/** The fields of an answer about ONE series: every notice that is for it, as one text; {} when there is none.
 *  `data_warning_scope` is there when the text is not (only) about the whole source. */
export function seriesWarning(id: string): { data_warning?: string; data_warning_scope?: "series" } {
  const mine = noticesOf(id.split(":")[0]).filter((n) => !n.scope || inScope(n, id));
  if (!mine.length) return {};
  return { data_warning: mine.map(words).join(" "), ...(mine.some((n) => n.scope) ? { data_warning_scope: "series" as const } : {}) };
}

/** The same as one string, or null. */
export const dataWarning = (id: string): string | null => seriesWarning(id).data_warning ?? null;

/** The fields of an answer about a SOURCE: the warning for all of it, and beside it those for a part, with the number of series. */
export function sourceWarning(source: string): { data_warning?: string; series_warnings?: { series: number; warning: string }[] } {
  const all = noticesOf(source), part = all.filter((n) => n.scope), whole = all.filter((n) => !n.scope);
  return {
    ...(whole.length ? { data_warning: whole.map(words).join(" ") } : {}),
    ...(part.length ? { series_warnings: part.map((n) => ({ series: n.series ?? 0, warning: words(n) })) } : {}),
  };
}

/** The same for a bundle: the notices for a part name those of the bundle's own series that they are for. */
export function bundleWarning(source: string, ids: string[]): { data_warning?: string; series_warnings?: { series: number; warning: string; series_ids: string[] }[] } {
  const { data_warning } = sourceWarning(source);
  const part = noticesOf(source).filter((n) => n.scope)
    .map((n) => ({ n, series_ids: ids.filter((id) => inScope(n, id)) })).filter((x) => x.series_ids.length)
    .map(({ n, series_ids }) => ({ series: series_ids.length, warning: words(n), series_ids }));
  return { ...(data_warning ? { data_warning } : {}), ...(part.length ? { series_warnings: part } : {}) };
}

/** The same answer; a 200 CSV of a series with a warning also carries it as a response header. */
export function withDataWarning(resp: Response, id: string): Response {
  const w = resp.status === 200 ? dataWarning(id) : null;
  if (w) {
    resp.headers.set(DATA_WARNING_HEADER, w);
    resp.headers.set("access-control-expose-headers", DATA_WARNING_HEADER);
  }
  return resp;
}
