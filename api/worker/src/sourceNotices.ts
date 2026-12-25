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
// A NOTE is another thing: a notice with `own` says which PART of the publisher's table we hold. That is no fault, so it is never
// in data_warning. metadata.json has `data_note` and `data_mark`, a search row only the short `data_mark`, /v1/sources and a bundle
// `series_notes`, a CSV the comment `Note:` and the response header `x-econdl-data-note`.
//
// The BEA series that hold numbers from more than one table have their warning from beaMixed.ts: the list is too long for the file.
//
// TO REMOVE A NOTICE when its repair is live: delete it in the JSON file and run the program.
// ---------------------------------------------------------------------------
import { beaMixedWarning } from "./beaMixed.ts";
import { beaRegionalNote } from "./beaRegional.ts";
import { NOTICE_IDS, SOURCE_NOTICES } from "./sourceNoticesData.ts";

export interface SourceNotice {
  title: string; text: string; action: string;
  /** `ids` names an entry of NOTICE_IDS. */
  scope?: { ids?: string; prefixes?: string[] };
  /** With a scope: how many series it takes. */
  series?: number;
  /** The text for one series: {words} stands for the words that NOTICE_IDS has beside its id. It makes the notice a note. */
  own?: string;
}

export const DATA_WARNING_HEADER = "x-econdl-data-warning";
export const DATA_NOTE_HEADER = "x-econdl-data-note";

const words = (n: SourceNotice) => `${n.title} ${n.text} ${n.action}`;

const allOf = (source: string): SourceNotice[] => Object.hasOwn(SOURCE_NOTICES, source) ? [SOURCE_NOTICES[source]].flat() : [];
const notesOf = (source: string) => allOf(source).filter((n) => n.own);

/** The warnings of a source, those for the whole source first, otherwise in the order of the file. */
function noticesOf(source: string): SourceNotice[] {
  const all = allOf(source).filter((n) => !n.own);
  return [...all.filter((n) => !n.scope), ...all.filter((n) => n.scope)];
}

// A list is cut into a Map (id, "" or its own words and mark) at the first question about its source in this isolate, and kept.
const sets = new Map<string, Map<string, string>>();
function idsOf(key: string): Map<string, string> {
  let s = sets.get(key);
  if (!s) sets.set(key, s = new Map((Object.hasOwn(NOTICE_IDS, key) ? NOTICE_IDS[key].split("\n") : []).map((x) => {
    const at = x.indexOf("\t");
    return at < 0 ? [x, ""] : [x.slice(0, at), x.slice(at + 1)];
  })));
  return s;
}

/** Is this series in the scope of a notice that has one? */
function inScope(n: SourceNotice, id: string): boolean {
  const { ids, prefixes } = n.scope!;
  return (prefixes ?? []).some((p) => p.endsWith(":") && id.startsWith(p)) || (ids !== undefined && idsOf(ids).has(id));
}

/** What is known about this one series and does not stand in the file. */
const ownWarning = (id: string): string | null => id.startsWith("bea:") ? beaMixedWarning(id) : null;

/** The fields of an answer about ONE series: every notice that is for it, as one text; {} when there is none.
 *  `data_warning_scope` is there when the text is not (only) about the whole source. */
export function seriesWarning(id: string): { data_warning?: string; data_warning_scope?: "series" } {
  if (beaRegionalNote(id)) return {};                          // a repaired table: the notice about zeros is not for it
  const mine = noticesOf(id.split(":")[0]).filter((n) => !n.scope || inScope(n, id));
  const own = ownWarning(id);
  if (!mine.length && !own) return {};
  return { data_warning: [...(own ? [own] : []), ...mine.map(words)].join(" "), ...(own || mine.some((n) => n.scope) ? { data_warning_scope: "series" as const } : {}) };
}

/** Which part of its table a series is: the full text and the short mark; {} when there is no note. A repaired BEA table has only a text. */
export function seriesNote(id: string): { data_note?: string; data_mark?: string } {
  const bea = beaRegionalNote(id);
  if (bea) return { data_note: bea };
  for (const n of notesOf(id.split(":")[0])) {
    const [w, mark] = (n.scope?.ids ? idsOf(n.scope.ids).get(id) ?? "" : "").split("\t");
    if (w && mark) return { data_note: `${n.title} ${n.own!.replace("{words}", () => w)} ${n.action}`, data_mark: mark };
  }
  return {};
}

/** The same as one string, or null. */
export const dataWarning = (id: string): string | null => seriesWarning(id).data_warning ?? null;

/** The fields of an answer about a SOURCE: the warning for all of it, and beside it those for a part, with the number of series. */
export function sourceWarning(source: string): { data_warning?: string; series_warnings?: { series: number; warning: string }[]; series_notes?: { series: number; note: string }[] } {
  const notes = notesOf(source), all = noticesOf(source), part = all.filter((n) => n.scope), whole = all.filter((n) => !n.scope);
  return {
    ...(whole.length ? { data_warning: whole.map(words).join(" ") } : {}),
    ...(part.length ? { series_warnings: part.map((n) => ({ series: n.series ?? 0, warning: words(n) })) } : {}),
    ...(notes.length ? { series_notes: notes.map((n) => ({ series: n.series ?? 0, note: words(n) })) } : {}),
  };
}

/** The same for a bundle: the notices for a part name those of the bundle's own series that they are for. A note gives only the mark. */
export function bundleWarning(source: string, ids: string[]): { data_warning?: string; series_warnings?: { series: number; warning: string; series_ids: string[] }[]; series_notes?: { series_id: string; mark: string }[] } {
  const { data_warning } = sourceWarning(source);
  const part = noticesOf(source).filter((n) => n.scope)
    .map((n) => ({ n, series_ids: ids.filter((id) => inScope(n, id)) })).filter((x) => x.series_ids.length)
    .map(({ n, series_ids }) => ({ series: series_ids.length, warning: words(n), series_ids }));
  const own = new Map<string, string[]>();
  for (const id of ids) { const w = ownWarning(id); if (w) own.set(w, [...(own.get(w) ?? []), id]); }
  for (const [warning, series_ids] of own) part.push({ series: series_ids.length, warning, series_ids });
  const notes = notesOf(source).length ? ids.flatMap((id) => { const m = seriesNote(id).data_mark; return m ? [{ series_id: id, mark: m }] : []; }) : [];
  return { ...(data_warning ? { data_warning } : {}), ...(part.length ? { series_warnings: part } : {}), ...(notes.length ? { series_notes: notes } : {}) };
}

/** The same answer; a 200 CSV of a series with a warning or a note also carries it as a response header. `more`: other headers
 *  that the page of another site must be able to read. */
export function withDataWarning(resp: Response, id: string, more: [string, string][] = []): Response {
  if (resp.status !== 200) return resp;
  const said = [[DATA_WARNING_HEADER, dataWarning(id)], [DATA_NOTE_HEADER, seriesNote(id).data_note], ...more].filter((x): x is [string, string] => !!x[1]);
  for (const [name, w] of said) resp.headers.set(name, w);
  if (said.length) resp.headers.set("access-control-expose-headers", said.map((x) => x[0]).join(", "));
  return resp;
}
