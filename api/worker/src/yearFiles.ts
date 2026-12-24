// ---------------------------------------------------------------------------
// src/yearFiles.ts  --  a table that is too large for one CSV: one public file for each year.
//
// THE MARK is in the catalogue row, like the one of noValues.ts: the key `year_files` (true) of the JSON in
// series.metadata. The row is read for each request in any case, so a table without the mark costs nothing.
//
// THE LIST is one object, `year_files/<id>/list.json`, and it is the only thing that says which files there are:
//     {"version": "...", "rows": n, "start_date": "...", "end_date": "...", "exception": "..." (or absent),
//      "files": [{"year": "2024" | "none", "month": "03", "piece": 1, "version": "...", "rows": n, "bytes": n,
//                 "sha256": "...", "first_date": "...", "last_date": "...", "first_key": "...", "last_key": "..."}]}
// It is written LAST, in one step, after each file was read back. A file keeps the version of the build that wrote it, so
// a year that did not change stays the same object. `sha256` is of the CSV text that `?raw=1` gives, not of the packed bytes.
//
// WHAT AN ID WITH THE MARK GETS. Without `year`: 400 "table_in_years" with the text and the address of the list, never a
// cut file and never a list that could be read as data. With `year`: the file. `v` names one version of it, so that the
// files of one list fit together also while a new build is written; without `v` the newest file is sent.
//
// THE LOCAL SERVER gives the same answers with api/year_answers.py. tests/fixtures/year_files_cases.json is checked against both.
// ---------------------------------------------------------------------------

import type { Env, SeriesRow } from "./types.ts";
import { json } from "./util.ts";

export interface YearFile {
  year: string; month?: string; piece?: number; version: string;
  rows: number; bytes: number; sha256: string;
  first_date: string | null; last_date: string | null; first_key?: string; last_key?: string;
}
export interface YearList {
  series_id: string;
  version: string; rows: number; start_date: string | null; end_date: string | null; exception?: string; files: YearFile[];
}

const YEAR_RE = /^(\d{4}|none)$/;
const MONTH_RE = /^(0[1-9]|1[0-2])$/;
const PIECE_RE = /^[1-9]\d{0,3}$/;
const DAY_RE = /^\d{4}-(0[1-9]|1[0-2])-\d{2}$/;
const VERSION_RE = /^[0-9A-Za-z]{8,40}$/;
const NO_STORE = { "cache-control": "no-store" };   // the form of a table can change; a refusal must not outlive it

/** The query fields of this module. */
export const YEAR_PARAMS = ["year", "month", "piece", "v"] as const;

export function hasYearFiles(series: Pick<SeriesRow, "metadata">): boolean {
  if (!series.metadata || !series.metadata.includes('"year_files"')) return false;   // no parse for the other rows
  try {
    return (JSON.parse(series.metadata) as { year_files?: unknown } | null)?.year_files === true;
  } catch {
    return false;
  }
}

/** The short mark of a search row. */
export const YEAR_MARK = "In several files, by year";

const quoted = (id: string) => encodeURIComponent(id).replace(/[!'()*]/g, (c) => "%" + c.charCodeAt(0).toString(16).toUpperCase());
export const listKey = (id: string) => `year_files/${quoted(id)}/list.json`;
type Name = Pick<YearFile, "year" | "month" | "piece" | "version">;
/** <year>[-<month>][_p<piece>] of one build. */
export const fileKey = (id: string, f: Name) =>
  `year_files/${quoted(id)}/${f.version}/${f.year}${f.month ? `-${f.month}` : ""}${f.piece ? `_p${f.piece}` : ""}.csv`;
export const fileUrl = (id: string, f: Name) => `/v1/series/${encodeURIComponent(id)}.csv?year=${f.year}` +
  `${f.month ? `&month=${f.month}` : ""}${f.piece ? `&piece=${f.piece}` : ""}&v=${f.version}`;
const listUrl = (id: string) => `/v1/series/${encodeURIComponent(id)}.metadata.json`;

const whole = (n: unknown): n is number => typeof n === "number" && Number.isInteger(n) && n > 0;
function goodFile(f: YearFile): boolean {
  return !!f && typeof f === "object" && typeof f.year === "string" && YEAR_RE.test(f.year) &&
    (f.month === undefined || (MONTH_RE.test(f.month) && f.year !== "none")) &&
    (f.piece === undefined || (whole(f.piece) && f.piece < 10_000)) &&
    typeof f.version === "string" && VERSION_RE.test(f.version) && whole(f.rows) && whole(f.bytes) &&
    typeof f.sha256 === "string" && /^[0-9a-f]{64}$/.test(f.sha256) &&
    (f.year === "none" ? f.first_date === null && f.last_date === null
      : [f.first_date, f.last_date].every((d) => typeof d === "string" && DAY_RE.test(d) && d.startsWith(f.year + (f.month ? `-${f.month}` : ""))) &&
        f.first_date! <= f.last_date!);
}

/** The files stand in the order of time (the rows without a date last), and none holds rows of another one: a year is one file,
 *  or its months, or pieces 1, 2, 3 and so on; a month is one file or its pieces. Readers take the order as the time. */
function fitTogether(files: YearFile[]): boolean {
  const time = (f: YearFile) => `${f.year === "none" ? "z" : f.year}-${f.month ?? ""}`;
  return files.every((f, i) => {
    const b = files[i - 1];
    if (!b || b.year !== f.year) return (!b || time(b) < time(f)) && (f.piece ?? 1) === 1;
    if (b.month === f.month) return b.piece !== undefined && f.piece === b.piece + 1;
    return b.month !== undefined && f.month !== undefined && b.month < f.month && (f.piece ?? 1) === 1;
  });
}

/** The list, or null when it is absent or does not agree with itself. A list that cannot be trusted is never shown. */
export async function readList(id: string, env: Env): Promise<YearList | null> {
  const obj = await env.SERIES_BUCKET.get(listKey(id));
  if (obj === null) return null;
  let l: YearList;
  try { l = JSON.parse(await obj.text()) as YearList; } catch { return null; }
  if (!l || !Array.isArray(l.files) || !l.files.length || !l.files.every(goodFile)) return null;
  if (l.series_id !== id || typeof l.version !== "string" || l.rows !== l.files.reduce((n, f) => n + f.rows, 0)) return null;
  if (l.exception !== undefined && (typeof l.exception !== "string" || !l.exception.trim())) return null;
  const days = l.files.flatMap((f) => f.first_date === null ? [] : [f.first_date, f.last_date!]).sort();
  if (l.start_date !== (days[0] ?? null) || l.end_date !== (days[days.length - 1] ?? null)) return null;
  return fitTogether(l.files) ? l : null;
}

const n = (x: number) => x.toLocaleString("en-US");
/** The words for the user, the same in each answer. The exception (what is not in the files) stands directly after them. */
export function yearText(l: YearList): string {
  const years = [...new Set(l.files.map((f) => f.year))].filter((y) => y !== "none").sort();
  const one = l.files.length === years.length;
  const span = years.length ? ` from ${years[0]} to ${years[years.length - 1]}` : "";
  return `This table has ${n(l.rows)} rows. That is too much for one file, so we give it as ${n(l.files.length)} files, ` +
    (one ? `one for each year${span}` : `by year${span}; a large year is in more than one file`) +
    ". Together they hold every row that we have of this table." + (l.exception ? ` ${l.exception}` : "") +
    (years.length ? ` Add ?year=${years[years.length - 1]} to the address, or see the list of files in the metadata.` : " See the list of files in the metadata.");
}

const shown = (id: string, f: YearFile) => ({ ...f, csv_url: fileUrl(id, f) });

/** The fields of metadata.json for a table in years. `error`: the list can not be read; the answer is then a 502, because an
 *  edge in front of this service keeps each metadata answer with status 200 for an hour, whatever its headers say. */
export async function yearMetadata(id: string, env: Env): Promise<Record<string, unknown>> {
  const l = await readList(id, env);
  if (l === null) {
    const detail = "The list of the files can not be read now. Please try again later.";
    return { error: "data_unavailable", detail, csv_url: null, files: null, files_note: detail };
  }
  return { csv_url: null, start_date: l.start_date, end_date: l.end_date, rows: l.rows, files_note: yearText(l),
           files_version: l.version, files: l.files.map((f) => shown(id, f)) };
}

const refuse = (id: string, detail: string, status: number, error: string, files?: YearFile[]) =>
  json({ error, series_id: id, detail, years_url: listUrl(id), ...(files ? { files: files.map((f) => shown(id, f)) } : {}) }, status, NO_STORE);

/** The stored file, its public address, the dates to keep, the words for the part that it is, the name for the saved file, and
 *  the answer when that file is not in the store. */
export interface Chosen { key: string; url: string; from: string | null; to: string | null; part: string; name: string; gone: Response }

/** One file is never the whole table, and the file itself says so: its head has the title and the id of the table. */
export const PART_HEADER = "x-econdl-part";
const partText = (f: Name, from: string | null = null, to: string | null = null): string =>
  "only " + (f.year === "none" ? "the rows without a date" : `year ${f.year}`) + (f.month ? `, month ${f.month}` : "") + (f.piece ? `, piece ${f.piece}` : "") +
  (from || to ? `, and of it only the dates${from ? ` from ${from}` : ""}${to ? ` to ${to}` : ""}` : "") +
  ". This is not the whole table: it is given in several files, by year, and the metadata has their list.";

/** The name under which a browser saves the file: a large file goes out without a head, and then its name must say the part. */
export const fileName = (id: string, f: Name, from: string | null = null, to: string | null = null): string =>
  id.replace(/[^A-Za-z0-9_.-]+/g, "_").slice(0, 150) + "_" + (from || to ? [from && `from_${from}`, to && `to_${to}`].filter(Boolean).join("_")
    : `${f.year === "none" ? "rows_without_a_date" : f.year}${f.month ? `-${f.month}` : ""}${f.piece ? `_p${f.piece}` : ""}`) + ".csv";

const chosen = (id: string, f: Name, from: string | null, to: string | null, gone: Response): Chosen =>
  ({ key: fileKey(id, f), url: fileUrl(id, f), from, to, part: partText(f, from, to), name: fileName(id, f, from, to), gone });

/** Which stored file answers this request, or the refusal. `from` and `to` have the form YYYY-MM-DD already. */
export async function chooseFile(id: string, url: URL, from: string | null, to: string | null, env: Env): Promise<Chosen | Response> {
  const q = (k: string) => url.searchParams.get(k);
  const year = q("year"), month = q("month"), piece = q("piece"), v = q("v");
  const bad = (d: string) => json({ error: "bad_request", detail: d }, 400, NO_STORE);
  if (year !== null && !YEAR_RE.test(year)) return bad("year must be four digits, or none for the rows without a date");
  if (month !== null && !MONTH_RE.test(month)) return bad("month must be two digits, 01 to 12");
  if (piece !== null && !PIECE_RE.test(piece)) return bad("piece must be a number from 1");
  if (v !== null && !VERSION_RE.test(v)) return bad("v is not a version of a file");
  if (year === null && (month ?? piece ?? v) !== null) return bad("month, piece and v need year");
  if (year !== null && (from !== null || to !== null)) return bad("use year, or from and to, not both");

  const missing = () => refuse(id, "This file of the table can not be read now. Please try again later.", 502, "data_unavailable");
  if (year !== null && v !== null) {
    // The name is enough: a file of the list before stays for some days, and an address must not change its content.
    const f = { year, month: month ?? undefined, piece: piece === null ? undefined : Number(piece), version: v };
    return chosen(id, f, null, null, refuse(id, "This version of the file is not here any more. The list of files in the metadata has the new addresses.", 410, "file_replaced"));
  }
  const l = await readList(id, env);
  if (l === null) return refuse(id, "This table is given in files by year, and their list can not be read now. Please try again later.", 502, "data_unavailable");
  if (year !== null) {
    const of = l.files.filter((f) => f.year === year);
    if (!of.length) return refuse(id, `This table has no rows for ${year === "none" ? "a period without a date" : `the year ${year}`}. The list of files in the metadata has its years.`, 404, "year_not_found");
    const hit = of.filter((f) => (month === null || f.month === month) && (piece === null || String(f.piece) === piece));
    if (hit.length === 1) return chosen(id, hit[0], null, null, missing());
    if (!hit.length) return refuse(id, `The year ${year} has no such file. Its files are in this answer.`, 404, "year_not_found", of);
    return refuse(id, `The year ${year} is in ${hit.length} files. Choose one of them.`, 400, "table_in_years", hit);
  }
  if (from === null && to === null) return refuse(id, yearText(l), 400, "table_in_years");
  const hit = l.files.filter((f) => f.first_date !== null && f.last_date !== null && (to === null || f.first_date <= to) && (from === null || f.last_date >= from));
  if (hit.length === 1) return chosen(id, hit[0], from, to, missing());
  if (!hit.length) return refuse(id, "This table has no row in the dates that you ask for. The list of files in the metadata has its years.", 502, "resolver_empty");
  return refuse(id, `The dates that you ask for are in ${n(hit.length)} files. We do not join files in one answer. Load them one by one, or ask for dates in one year.`,
                400, "table_in_years", hit.length <= 40 ? hit : undefined);
}

/** `year` for a table with ONE file: the dates of that year. A field that needs a list is refused, never ignored. */
export function yearWindow(url: URL, from: string | null, to: string | null): { from: string | null; to: string | null } | Response {
  const year = url.searchParams.get("year");
  const other = ["month", "piece", "v"].find((k) => url.searchParams.has(k));
  const bad = (detail: string) => json({ error: "bad_request", detail }, 400, NO_STORE);
  if (other) return bad(`${other} is only for a table that is given in files by year; this one is one file`);
  if (year === null) return { from, to };
  if (from !== null || to !== null) return bad("use year, or from and to, not both");
  if (!/^\d{4}$/.test(year)) return bad("year must be four digits");
  return { from: `${year}-01-01`, to: `${year}-12-31` };
}
