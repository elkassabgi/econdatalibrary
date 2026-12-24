// ---------------------------------------------------------------------------
// tools.ts - every tool, resource and prompt of the server.
//
// Kept apart from index.ts (the Worker and Durable Object shell) so that the tests
// can drive the real tools with a real MCP client and a stubbed fetch.
// ---------------------------------------------------------------------------

import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";
import { type Scan, type Scope, describeValues, scanCsv } from "./csvscan.ts";
import {
  FUTURE_NOTE, NO_RECORD, type SourceRow, type UnitRow, buildBoard, dayOf, newestDate, todayUtc,
} from "./freshness.ts";
import {
  ABOUT, ACCOUNT_URL, ECON, HF_API, HF_NOTICE, HF_SITE, HONESTY_CHARTER, IEX_ATTRIBUTION, IP_API,
  IP_PERIOD, KEY_FOR_URLS_MSG, KEY_HOWTO, VARIABLES_25,
} from "./texts.ts";
import {
  type Clock, LIMITS, MAX_CHARS, MCP_MAX_JSON_BYTES, type ToolResult, discard, errorDetail, fail, jsonCapped, readCapped, relayDetail, relayError, startClock, text,
  timeLeft, unreachable, upstream,
} from "./upstream.ts";
import { DATA_NOTE_HEADER, DATA_WARNING_HEADER, Warnings } from "./warnings.ts";

// A whole-source bundle manifest does one catalogue read per series (api bundle.ts), ~13-16 ms each:
// 1,035 series took 13.0 s and 3,822 took 59.8 s (AR-186). Above this the tool refuses before
// asking, instead of timing out after the server has done the work.
const BUNDLE_SOURCE_MAX = 1000;
// The worker refuses server-side filtering above this stored size (4 GiB / 37.5), so above it
// a date window is not a way out - it is a second refusal.
const FILTER_MAX_STORED_BYTES = 114_532_461;
// How much of one series this tool reads. The rows are counted and checked as they pass; only
// `keep` rows from each end are held (csvscan.ts), so these limits bound time, not memory.
const SCAN_MAX_TEXT_BYTES = 64 * 1024 * 1024;
const SCAN_MAX_MS = 40_000;
const LANGS = ["en", "ar", "es", "fr", "ru", "zh"] as const;
const HF_TIMEFRAMES = ["1min", "5min", "15min", "30min", "hourly", "daily", "weekly", "monthly"] as const;
// The hf API's own ticker shape. A hyphen is part of some symbols (share classes).
const HF_TICKER = z.string().regex(/^[A-Za-z0-9.-]{1,12}$/);

const num = (x: unknown) => (typeof x === "number" && Number.isFinite(x) ? x.toLocaleString("en-US") : "?");
// A new object each time: one shared by two arguments becomes a "$ref" in the tool's schema, which some clients do not resolve.
const isDay = () => z.string().regex(/^\d{4}-\d{2}-\d{2}$/);
/** One file of a table that is given in files by year (api/CONTRACT.md). */
interface FileOf { year?: string; month?: string; piece?: number }
const csvUrl = (id: string, f: FileOf = {}) => `${ECON}/v1/series/${encodeURIComponent(id)}.csv` +
  (f.year ? `?year=${f.year}${f.month ? `&month=${f.month}` : ""}${f.piece ? `&piece=${f.piece}` : ""}` : "");
const directDownload = (id: string, f: FileOf = {}) =>
  `curl --compressed -H "X-API-Key: $ELKASSABGIDATA_KEY" -o series.csv "${csvUrl(id, f)}"`;
const fileInputs = () => ({
  year: z.string().regex(/^(\d{4}|none)$/).optional()
    .describe("One year, e.g. '2024'. A very large table is given in one file for each year and needs it; 'none' = its rows without a date"),
  month: z.string().regex(/^(0[1-9]|1[0-2])$/).optional().describe("With year: one month, '01' to '12', when the year is in one file for each month"),
  piece: z.number().int().min(1).max(9999).optional().describe("With year: the number of the piece, when a year is in pieces"),
});

/** The answer for a table that is given in files by year, when no file was chosen. */
function inYears(id: string, note: string, files: Array<FileOf & { rows?: number }> | null | undefined): ToolResult {
  const list = files ?? [], shown = list.slice(-12);
  return fail(`${id}: IN SEVERAL FILES - no data was read. ${note}\n` +
    (shown.length ? `${list.length > shown.length ? `The last ${shown.length} of ${num(list.length)} files` : "The files"}: ` +
      shown.map((x) => `year=${x.year}${x.month ? ` month=${x.month}` : ""}${x.piece ? ` piece=${x.piece}` : ""} (${num(x.rows)} rows)`).join("; ") + ".\n" : "") +
    "Call again with the year that you need. get_econ_series_metadata has the whole list. One year is not the whole table: say so when you use it.");
}

/** A range from the catalogue. Many entries have no dates; "?" stands only for the one that is missing. */
const dateRange = (a: unknown, b: unknown, sep: string): string => a || b ? `${a || "?"}${sep}${b || "?"}` : "no dates in the catalogue";

/** The publisher's sentence, when it shows no number for the series (metadata.json, api/CONTRACT.md); otherwise null. */
function noPublishedValues(m: SeriesMeta | null): string | null {
  const s = m?.no_published_values;
  return typeof s === "string" && s.trim() ? s.trim().replace(/\.$/, "") : null;
}
const NO_VALUES_ADVICE = "There is nothing to download for it, and another try gives the same answer. Do not fill in values from memory.";

interface SeriesMeta {
  title?: string | null; frequency?: string | null; geography?: string | null; unit?: string | null;
  source?: string | null; start_date?: string | null; end_date?: string | null; last_updated?: string | null;
  attribution?: string | null; no_published_values?: string | null; data_warning?: string | null; data_warning_scope?: string;
  files_note?: string | null; files?: Array<FileOf & { rows?: number }> | null;
  data_note?: string | null; data_mark?: string | null;
  license?: SourceRow["license"];
}
interface HfObject {
  version: string; dataset: string; timeframe: string | null; format: string; key?: string;
  record: number | null; sha256?: string; bytes?: number; row_count?: number;
  observed_through?: string; published_utc?: string;
}
interface HfManifest { ticker: string; objects?: HfObject[] }

function licenceText(l: SourceRow["license"]): string {
  if (!l) return "licence: see the source's metadata";
  return (l.name ?? l.id ?? "licence: see the source's metadata") +
    (l.commercial_ok === false ? " [non-commercial]" : "") + (l.no_modify ? " [no modification]" : "");
}

/** The served source list, or null when it cannot be read. */
async function readSources(clock: Clock = startClock()): Promise<SourceRow[] | null> {
  try {
    const r = await upstream(`${ECON}/v1/sources`, null, true, clock);
    if (!r.ok) { await discard(r); return null; }
    // /v1/sources returns {total, sources:[...]}, not a bare array
    return (await jsonCapped<{ sources?: SourceRow[] }>(r))?.sources ?? null;
  } catch { return null; }
}

const SOURCES_UNREADABLE = "The source list could not be read just now. Nothing is concluded from that. Try again in a minute.";

/** Null when `source` is served (or when the list cannot be read); else the answer to give. */
function unknownSource(source: string, list: SourceRow[] | null): ToolResult | null {
  if (!list || list.some((s) => s.source === source)) return null;
  const c = source.toLowerCase();
  const near = list.filter((s) => s.source.includes(c) || String(s.name ?? "").toLowerCase().includes(c)).slice(0, 8);
  return new Warnings().addRows(near).on(fail(`'${source}' is not a source id in the Econ Data Library's list.` +
    (near.length ? ` Close matches: ${near.map((s) => `${s.source} (${s.name ?? ""})`).join("; ")}.` : "") +
    " Find the id with list_econ_sources(contains=...)."));
}

/** How many rows of each end fit in the answer, longest rows included. */
function fitRows(rows: string[], budget: number): number {
  let used = 0, k = 0;
  for (const r of rows) { used += r.length + 1; if (used > budget) break; k++; }
  return k;
}

type RowsFrom = "both_ends" | "latest" | "first";

function rowBlock(s: Scan, maxRows: number, from: RowsFrom): { body: string; shown: string } {
  const budget = MAX_CHARS - 8_000 - s.header.length;
  const whole = s.stopped === null;
  // of an answer that is not proved complete, only what was RECEIVED is known: never "all", never "the last rows"
  const got = s.notProved ? " received, which may not be the newest" : "";
  if (whole && s.rows <= maxRows && fitRows(s.first, budget) >= s.rows) {
    return { body: s.first.slice(0, s.rows).join("\n"), shown: s.notProved ? `the ${num(s.rows)} rows received` : `all ${num(s.rows)} rows` };
  }
  // the end of the file was not reached: its last rows are not known, so only the first ones are shown
  if (!whole || from === "first") {
    const k = Math.min(maxRows, fitRows(s.first.slice(0, maxRows), budget));
    return { body: s.first.slice(0, k).join("\n"), shown: `the first ${num(k)} rows` };
  }
  if (from === "latest") {
    const newest = s.last.slice(-maxRows).reverse();
    const k = fitRows(newest, budget);
    return { body: newest.slice(0, k).reverse().join("\n"), shown: `the last ${num(k)} rows${got}` };
  }
  const head = fitRows(s.first.slice(0, Math.ceil(maxRows * 0.6)), budget * 0.6);
  const tailRows = s.last.slice(-(maxRows - Math.ceil(maxRows * 0.6))).reverse();
  const tail = fitRows(tailRows, budget * 0.4);
  return {
    body: [...s.first.slice(0, head), `… [${num(s.rows - head - tail)} rows omitted] …`,
      ...tailRows.slice(0, tail).reverse()].join("\n"),
    shown: `the first ${num(head)} and the last ${num(tail)} rows${got}`,
  };
}

export function registerTools(s: McpServer, getKey: () => string | null): void {
  const keyNote = (many: boolean) => getKey()
    ? `A key is configured on this MCP server - the SAME key authorizes ${many ? "these URLs" : "this URL"} (send it as the X-API-Key header; never paste it into chat).`
    : `No key is configured on this MCP server. ${KEY_FOR_URLS_MSG}`;

  // ═════════════════ ECON DATA LIBRARY ═════════════════
  s.registerTool("search_econ_series", {
    title: "Search Economic Series",
    description:
      "Search the Econ Data Library catalog (billions of series from hundreds of sources: " +
      "national accounts, prices, trade, labor, energy, markets…). Free, no " +
      "key needed. Returns series ids usable with get_econ_series. Use two or more specific words; " +
      "some sources name a country by its ISO code (try 'DEU' as well as 'Germany'). A query of the form " +
      "'source:PREFIX' lists the ids that start with it. Page with offset; " +
      "lang returns source-official translated titles where the publisher provides them.",
    inputSchema: {
      query: z.string().min(2).describe("Free-text search, e.g. 'germany inflation' or 'GDP per capita'"),
      source: z.string().optional().describe("Restrict to one source id, e.g. 'ecb', 'eurostat', 'imf_weo'"),
      limit: z.number().int().min(1).max(50).default(15),
      offset: z.number().int().min(0).default(0)
        .describe("Skip this many results (paging). The API caps how deep it pages and says so if exceeded."),
      lang: z.enum(LANGS).default("en")
        .describe("Title language. Only official translations are shown; a title without one stays in English."),
    },
    annotations: { readOnlyHint: true },
  }, async ({ query, source, limit, offset, lang }) => {
    const clock = startClock();
    const warn = new Warnings();
    if (source) {
      // the check is a courtesy: at most half of the time goes to it
      const known = await readSources(startClock(LIMITS.callMs / 2));
      const bad = unknownSource(source, known);
      if (bad) return bad;
      warn.addRows(known?.filter((x) => x.source === source));
    }
    const u = new URL(`${ECON}/v1/catalog`);
    u.searchParams.set("q", query);
    u.searchParams.set("limit", String(limit));
    if (offset) u.searchParams.set("offset", String(offset));
    if (lang !== "en") u.searchParams.set("lang", lang);
    if (source) u.searchParams.set("source", source);
    const narrower = "This is a failure of the search, not an answer: it does not mean that no series exists. " +
      "Do not repeat the same query. Use more specific words (an indicator AND a country)" +
      (source ? `, or list ids by prefix with query='${source}:<first letters of the id>' and no source` : "") + ".";
    let r: Response;
    try {
      // a failed search inside one source is asked once
      r = await upstream(u.toString(), null, !source, clock);
    } catch (e) {
      const f = unreachable("search_econ_series", e);
      f.content[0].text += `\n\n${narrower}`;
      return warn.on(f);
    }
    if (!r.ok) return warn.on(await relayError(r, "search_econ_series", r.status >= 500 ? narrower : ""));
    const d = await jsonCapped<{ total?: number; total_is_lower_bound?: boolean; results?: Array<Record<string, any>> }>(r);
    // without a list of results nothing is known: that must not read as "no series"
    if (!Array.isArray(d?.results)) return warn.on(fail("search_econ_series: the answer could not be read. Ask for fewer results."));
    const today = todayUtc();
    const list = d.results;
    warn.addRows(list);
    let future = false;
    const lines = list.map((x) => {
      const what = [x.frequency, x.geography, x.unit].filter(Boolean).join(", ");
      const end = dayOf(x.end_date);
      if (end && end > today) future = true;
      return `${x.series_id}\n   ${x.title ?? "(untitled)"}${what ? ` [${what}]` : ""} ` +
        `${dateRange(x.start_date, x.end_date, "→")}${end && end > today ? " (ends after today)" : ""} · license:${x.license_id ?? "?"}${x.data_mark ? `\n   ${x.data_mark}` : ""}`;
    });
    const total = `${d.total_is_lower_bound ? "At least " : ""}${num(d.total)}`;
    return warn.on(text(
      `${total} series match "${query}"${source ? ` in ${source}` : ""}. ` +
      (lines.length === 0
        ? (offset ? `No results from result ${offset + 1}: that is past the end of the matches.`
          : "No result is not proof that the data does not exist: some sources are catalogued per table, not per series. " +
            "Try fewer or other words, an ISO country code, or list_econ_sources.")
        : `Showing ${lines.length}${offset ? ` from result ${offset + 1}` : ""}:\n\n${lines.join("\n")}\n\n` +
          (future ? `${FUTURE_NOTE}\n` : "") +
          "Some entries are whole tables with many series inside. Fetch data with get_econ_series(series_id). " +
          "Metadata + citation with get_econ_series_metadata.")));
  });

  /** `stored` = the size of the object in the store, when known. */
  type Read = { kind: "scan"; scan: Scan; stored: number | null; meta: SeriesMeta | null; note: string; warn: Warnings } | { kind: "answer"; answer: ToolResult };

  /** Metadata, then the CSV as a stream. Every way it can fail is an answer with isError. */
  async function readSeries(tool: string, id: string, keep: number,
                            f: { from?: string; to?: string; geo?: string } & FileOf): Promise<Read> {
    const warn = new Warnings(), src = id.split(":")[0];
    const answer = (a: ToolResult): Read => ({ kind: "answer", answer: warn.on(a) });
    // csvUrl leaves them out without a year: the whole table would come, without a word
    if (!f.year && (f.month || f.piece)) return answer(fail(`${tool}: month and piece need year. No data was read.`));
    if (f.year && (f.from || f.to)) return answer(fail(`${tool}: use year, or date_from and date_to, not both. No data was read.`));
    const clock = startClock();
    // metadata first (free): citation, license, coverage. Best effort: the data call decides success.
    let meta: SeriesMeta | null = null;
    let unknown = false;
    try {
      const mr = await upstream(`${ECON}/v1/series/${encodeURIComponent(id)}.metadata.json`, null, false,
        startClock(LIMITS.callMs / 6));   // it only adds the citation: it may not eat the time of the data
      if (mr.ok) meta = await jsonCapped<SeriesMeta>(mr);
      else if (mr.status === 451 || mr.status === 410) return answer(await relayError(mr, tool));   // 410: a retired id, the text has the new ones
      else { unknown = mr.status === 404; await discard(mr); }
    } catch { /* best effort */ }
    if (meta) warn.addRows([{ ...meta, series_id: id, source: src }]);
    // Before the key: no key gets data here. When the metadata was not read, the data call answers with the same sentence.
    const none = noPublishedValues(meta);
    if (none) return answer(fail(`${id}: NO PUBLISHED VALUES - ${none}.\n${meta?.title ? `Title: ${meta.title}\n` : ""}${NO_VALUES_ADVICE}`));
    if (meta?.files_note && !f.year && !f.from && !f.to) return answer(inYears(id, meta.files_note, meta.files));
    const key = getKey();
    if (!key) {
      return answer(fail(
        `API KEY NEEDED - no data was read for ${id}.\n` +
        (meta ? `The series is in the catalogue: ${meta.title ?? id}, ${dateRange(meta.start_date, meta.end_date, " to ")}.\n`
          : unknown ? "The catalogue does not know this exact id: check it with search_econ_series first.\n" : "") +
        `This tool downloads data, which requires ${KEY_HOWTO}\n` +
        "Without a key these work: search_econ_series, get_econ_series_metadata, list_econ_sources, get_data_freshness, " +
        "get_econ_bundle_manifest. Do not fill in values from memory."));
    }
    const du = new URL(csvUrl(id, f));
    du.searchParams.set("raw", "1"); // bare CSV; this server prepends its own citation block
    if (f.from) du.searchParams.set("from", f.from);
    if (f.to) du.searchParams.set("to", f.to);
    if (f.geo) du.searchParams.set("geo", f.geo);
    let r: Response;
    try { r = await upstream(du.toString(), key, true, clock); } catch (e) { return answer(unreachable(tool, e)); }
    // the header has no scope: without the metadata only this series is known to have the warning
    if (!meta?.data_warning) warn.addSeries([id], r.headers.get(DATA_WARNING_HEADER));
    const said = meta?.data_note ?? r.headers.get(DATA_NOTE_HEADER), note = said ? `${said}\n` : "";
    if (r.status === 401) {
      return answer(fail(`${tool}: the API refused the key that is configured on this MCP server (HTTP 401: ${await errorDetail(r)}). ` +
        `The key may be expired or mistyped. Check it at ${ACCOUNT_URL} and update the server's configuration.`));
    }
    if (!r.ok) {
      const d = await jsonCapped<{ error?: string; detail?: string; files?: Array<FileOf & { rows?: number }> }>(r, 64 * 1024);
      if (d?.error === "table_in_years" && d.detail) return answer(inYears(id, d.detail, d.files));
      if (d?.error === "no_published_values" && d.detail) {
        return answer(fail(`${id}: NO PUBLISHED VALUES - ${d.detail.trim().replace(/\.$/, "")}.\n${NO_VALUES_ADVICE}`));
      }
      if (d?.error === "resolver_empty" && (f.from || f.to)) {
        // The API uses one word for an empty store object and for a window without rows. With a window it is the window.
        return answer(fail(`${id}: NO ROWS IN THIS WINDOW (${f.from ?? "the start"} to ${f.to ?? "the end"}${f.geo ? `, geo ${f.geo}` : ""}). ` +
          "This does not say that the series is empty. " +
          (meta?.start_date && meta?.end_date ? `The catalogue says the series runs from ${meta.start_date} to ${meta.end_date}: ask for a window inside those dates, or without date_from and date_to.`
            : "The catalogue's dates for it are not known: ask again without date_from and date_to.")));
      }
      return answer(relayDetail(r.status, d, tool, r.status === 400 && (f.from || f.to || f.geo)
        ? "Call again without date_from, date_to and geo: this tool reads a large series as a stream and shows its first and last rows." : ""));
    }
    // What the headers promise decides how completeness is proved (CONTRACT.md 2026-09-02, R607).
    const len = r.headers.get("content-length");
    const passthrough = r.headers.get("x-econdl-citation-omitted") !== null;
    const coded = r.headers.get("content-encoding") !== null;
    let scan: Scan;
    try {
      scan = await scanCsv(r.body, { maxBytes: SCAN_MAX_TEXT_BYTES, maxMs: Math.min(SCAN_MAX_MS, timeLeft(clock)), keep, id, today: todayUtc(),
        unproved: (bytes) => len === null || (!coded && bytes !== Number(len)) });
    } catch (e) {
      return answer(fail(`${id}: the transfer broke off (${e instanceof Error ? e.message : String(e)}). Nothing is shown, because the rows may be incomplete. Try again.`));
    }
    // A large object goes out as the stored gzip bytes with their length. Cloudflare may drop that length when it codes
    // the body again on the way ("Content-Length header handling" in its compression documentation), and measured with
    // two local workers (2026-12-23) a cut that was coded again reads as a whole body. So a passthrough without a length
    // is neither refused (every large series would fail) nor called whole: its rows are shown as "received, not proved".
    // With the length, the runtime itself fails a short transfer, and gzip fails a stream that ends early.
    if (scan.stopped === null) {
      // CONTRACT.md: with a content-length, compare the bytes received. A coded body has another size once decoded. A
      // passthrough with MORE bytes than announced was decoded on the way: its length proves nothing (`unproved` above).
      if (len !== null && !coded && scan.bytes !== Number(len) && (scan.bytes < Number(len) || !passthrough)) {
        return answer(fail(`${id}: ${num(scan.bytes)} bytes were received but the server announced ${len} - the transfer was cut off; retry.`));
      }
      // On a response with no content-length that is not a passthrough, `# econdl-complete rows=N` is the
      // only proof the transfer was whole: a server-side abort reaches us as a clean end of body.
      if (len === null && !passthrough && scan.declaredRows === null) {
        return answer(fail(`${id}: the response declared no content-length and does not end with the '# econdl-complete rows=N' line the contract requires - the transfer was cut off; retry.`));
      }
      if (scan.declaredRows !== null && scan.declaredRows !== scan.rows) {
        return answer(fail(`${id}: the completeness line says ${num(scan.declaredRows)} rows but ${num(scan.rows)} were received - the transfer was cut off; retry.`));
      }
    }
    if (scan.rows === 0 && (scan.stopped !== null || scan.notProved)) {
      return answer(fail(`${id}: ${scan.notProved ? "no whole data row arrived, and nothing shows that the transfer was complete" : "no data row arrived within the time or size this tool reads"}. This says nothing about the series. Try again, or download the whole file: ${directDownload(id)}`));
    }
    if (scan.rows === 0) {
      // An empty 200 is forbidden by the contract (R620).
      return answer(fail(`${id}: the server returned no data rows at all. The contract forbids an empty 200, so this is a fault, not an empty series: retry, and if it persists the series is not being served correctly.`));
    }
    return { kind: "scan", scan, stored: passthrough && len !== null ? Number(len) : null, meta, note, warn };
  }

  function metaBlock(id: string, m: SeriesMeta | null): string {
    if (!m) return `${id}\nLicence: the metadata could not be read just now - get it with get_econ_series_metadata before you publish.\n`;
    const what = [m.frequency, m.geography, m.unit].filter(Boolean).join(", ");
    return `${m.title ?? id}${what ? ` [${what}]` : ""}\n` +
      `License: ${m.license?.name ?? m.license?.id ?? "see metadata"}` +
      `${m.license?.commercial_ok === false ? " (NON-COMMERCIAL — honor it)" : ""}${m.license?.no_modify ? " (NO MODIFICATION — honor it)" : ""}\n` +
      `${m.attribution ? "Attribution: " + m.attribution + "\n" : ""}`;
  }

  /** What a verdict on the rows that were read is about. */
  const scopeOf = (s2: Scan, filtered: boolean): Scope => s2.notProved || s2.stopped !== null ? "part" : filtered ? "window" : "series";

  /** How many rows, for the first line: what is not proved is said there too, not only in the note under it. */
  const rowCount = (s2: Scan) => s2.notProved ? `at least ${num(s2.rows)} rows received (NOT PROVED COMPLETE)` : `${s2.stopped === null ? "" : "more than "}${num(s2.rows)} rows`;
  const seriesCount = (s2: Scan) => `${s2.seriesCapped ? "more than " : s2.notProved ? "at least " : ""}${num(s2.series)} series`;

  function stoppedNote(id: string, s2: Scan, stored: number | null, filtered: boolean, file: FileOf = {}): string {
    if (s2.notProved) {
      return "NOT PROVED COMPLETE: the length of this answer was lost on the way, so this tool cannot show that every row arrived. " +
        "There may be more rows, and the last rows received may not be the newest. " +
        (s2.cutLine ? "The last line had no line end, so it may be cut in the middle of a number: it is left out of the table and of all counts. " : "") +
        (s2.layout === "long" ? "An answer with date_from/date_to ends with a row count that proves it. " : "") +
        `The whole file: ${directDownload(id, file)}\n`;
    }
    if (s2.stopped === null) return "";
    const why = s2.stopped === "size" ? `after ${(s2.bytes / (1024 * 1024)).toFixed(0)} MB of text`
      : s2.stopped === "time" ? "at its time limit" : "at a line that is too long to be a data row";
    const canFilter = s2.layout === "long" && (stored === null || stored <= FILTER_MAX_STORED_BYTES);
    return `INCOMPLETE: this series is larger than this tool reads in one call. The read stopped ${why}, at row ${num(s2.rows)}` +
      (s2.lastDate ? ` (dates read so far: ${s2.firstDate} to ${s2.lastDate})` : "") +
      ". The rows after that are NOT in the counts or in the table below. " +
      (canFilter && !file.year ? `For a later period ask again with ${filtered ? "a narrower " : ""}date_from/date_to. ` : "") +
      `The whole file: ${directDownload(id, file)}\n`;
  }

  /** Said when the last rows are shown and may not be the newest. */
  function orderNote(s2: Scan, shown: string): string {
    if (s2.inDateOrder === true || !shown.includes("last") || s2.rule.kind === "entity") return "";
    const how = s2.layout === "long" ? " Use date_from for the newest period." : ` Download the whole file and sort it${s2.dateColumn ? ` by ${s2.dateColumn}` : ""} for the newest period.`;
    return (s2.inDateOrder === false ? "NOTE: this file is not in date order, so its last rows are not its newest dates."
      : "NOTE: no date column was found, so the order of the rows was not checked: the last rows may not be the newest.") + how + "\n";
  }

  s.registerTool("get_econ_series", {
    title: "Download Economic Series",
    description:
      "Download an economic time series as rows (long format: date, value) " +
      "with its citation and license, and a check that the values are real (numbers, empty cells, zeros). A few sources " +
      "(census, fhfa, treasury, wikidata) keep their own columns; date_from and date_to do not work there. " +
      "REQUIRES the free ElkassabgiData API key. A long series is read as a stream: the answer shows its first and " +
      "last rows and counts all of them. Use date_from/date_to for a window, rows_from='latest' for the newest rows.",
    inputSchema: {
      series_id: z.string().min(3).describe("Exact catalog id from search_econ_series, e.g. 'worldbank:NY.GDP.MKTP.CD:DEU'"),
      date_from: isDay().optional().describe("First date, YYYY-MM-DD"),
      date_to: isDay().optional().describe("Last date, YYYY-MM-DD; today's date leaves out projections"),
      geo: z.string().regex(/^[A-Za-z0-9]{2,3}$/).optional()
        .describe("World Bank economy code for a grouped 'worldbank_wdi:' series, e.g. POL. Other sources refuse it."),
      ...fileInputs(),
      max_rows: z.number().int().min(10).max(2000).default(400),
      rows_from: z.enum(["both_ends", "latest", "first"]).default("both_ends")
        .describe("Which rows to show when there are more than max_rows"),
    },
    annotations: { readOnlyHint: true },
  }, async ({ series_id, date_from, date_to, geo, year, month, piece, max_rows, rows_from }) => {
    const got = await readSeries("get_econ_series", series_id, max_rows, { from: date_from, to: date_to, geo, year, month, piece });
    if (got.kind === "answer") return got.answer;
    const { scan, stored, meta, note, warn } = got;
    const filtered = !!(date_from || date_to || geo || year);
    const check = describeValues(scan, todayUtc(), scopeOf(scan, filtered));
    const { body, shown } = rowBlock(scan, max_rows, rows_from);
    const series = scan.series > 1 ? ` in ${seriesCount(scan)} (this id is a table: the ${scan.layout === "long" ? "series_id" : "series_key"} column says which row belongs to which)` : "";
    const res = text(
      `${metaBlock(series_id, meta)}${note}${series_id}${year ? ` (only year ${year}${month ? `, month ${month}` : ""}${piece ? `, piece ${piece}` : ""})` : ""} — ${rowCount(scan)}${series}; showing ${shown}\n` +
      stoppedNote(series_id, scan, stored, filtered, { year, month, piece }) + orderNote(scan, shown) +
      `${check.lines.join("\n")}\n\n${scan.header}\n${body}\n\n` +
      `Source: Econ Data Library (econdatalibrary.com). Honor the license above; see the data-honesty resource for standing caveats.`);
    if (check.isError) res.isError = true;
    return warn.on(res);
  });

  s.registerTool("check_econ_series_values", {
    title: "Check That a Series Holds Real Values",
    description:
      "Reads a whole econ series and reports whether it holds real values: how many cells are numbers, empty or zero, " +
      "the smallest and largest number, the date range, and the newest number dated today or before. Returns counts and a few " +
      "sample rows, not the data. In a table it counts the series that hold no number. Where the value column of a table is not known, it says so. Use it before you rely on a series. REQUIRES the free ElkassabgiData API key.",
    inputSchema: { series_id: z.string().min(3).describe("Exact catalog id from search_econ_series"), ...fileInputs() },
    annotations: { readOnlyHint: true },
  }, async ({ series_id, year, month, piece }) => {
    const got = await readSeries("check_econ_series_values", series_id, 3, { year, month, piece });
    if (got.kind === "answer") return got.answer;
    const { scan, stored, meta, note, warn } = got;
    const check = describeValues(scan, todayUtc(), scopeOf(scan, !!year));
    const res = text(
      `${series_id}${year ? ` (only year ${year}${month ? `, month ${month}` : ""}${piece ? `, piece ${piece}` : ""})` : ""}: ${scan.notProved ? rowCount(scan) + " - " : ""}${check.head}\n${meta?.title ? meta.title + "\n" : ""}${note}` +
      `Rows: ${rowCount(scan)}${scan.series ? ` in ${seriesCount(scan)}` : ""}.\n` +
      stoppedNote(series_id, scan, stored, !!year, { year, month, piece }) +
      `${check.lines.join("\n")}\n` +
      (meta?.last_updated ? `Last successful update recorded for it: ${String(meta.last_updated).slice(0, 10)}.\n` : "") +
      `\nFirst rows:\n${scan.header}\n${scan.first.join("\n")}` +
      (scan.stopped === null && scan.rows > 3 ? `\nLast rows${scan.notProved ? " received, which may not be the newest" : ""}:\n${scan.last.slice(-Math.min(3, scan.rows - 3)).join("\n")}` : "") +
      `\n\nThis check looks for numbers. It does not compare them with the publisher's.`);
    if (check.isError) res.isError = true;
    return warn.on(res);
  });

  s.registerTool("get_econ_series_metadata", {
    title: "Economic Series Metadata",
    description:
      "Full metadata for one econ series: title, frequency, geography, unit, " +
      "license (incl. commercial-use flag), attribution/citation, coverage " +
      "dates. Free, no key needed.",
    inputSchema: {
      series_id: z.string().min(3),
      lang: z.enum(LANGS).default("en")
        .describe("Title language. Only official translations are shown; a title without one stays in English."),
    },
    annotations: { readOnlyHint: true },
  }, async ({ series_id, lang }) => {
    const u = new URL(`${ECON}/v1/series/${encodeURIComponent(series_id)}.metadata.json`);
    if (lang !== "en") u.searchParams.set("lang", lang);
    let r: Response;
    try { r = await upstream(u.toString()); } catch (e) { return unreachable("get_econ_series_metadata", e); }
    if (!r.ok) return relayError(r, "get_econ_series_metadata", r.status === 404 ? "Find the exact id with search_econ_series." : "");
    const all = await jsonCapped<SeriesMeta>(r);
    if (!all) return fail("get_econ_series_metadata: the answer could not be read. Try again.");
    const { data_warning, data_warning_scope, ...m } = all;
    const end = dayOf(m.end_date);
    const none = noPublishedValues(m);
    return new Warnings().addRows([{ series_id, source: series_id.split(":")[0], data_warning, data_warning_scope }]).on(text((none ? `NO PUBLISHED VALUES - ${none}. ${NO_VALUES_ADVICE}\n\n` : "") + JSON.stringify(m, null, 1) +
      (end && end > todayUtc() ? `\n\nNOTE on end_date ${end}: ${FUTURE_NOTE}` : "") +
      (m.last_updated ? "" : "\n\nNOTE on last_updated: no successful update is recorded for this series, so its freshness is not known.")));
  });

  s.registerTool("list_econ_sources", {
    title: "List Economic Data Sources",
    description:
      "List the Econ Data Library's sources (statistical offices, monetary authorities, " +
      "IGOs, research datasets) with their licenses, counted live. Free. Page with offset.",
    inputSchema: {
      contains: z.string().optional().describe("Case-insensitive filter on source id/name, e.g. 'bank' or 'imf'"),
      limit: z.number().int().min(1).max(200).default(120),
      offset: z.number().int().min(0).default(0).describe("Skip this many sources (paging)"),
    },
    annotations: { readOnlyHint: true },
  }, async ({ contains, limit, offset }) => {
    let list = await readSources();
    if (!list) return fail(SOURCES_UNREADABLE);
    if (contains) {
      const c = contains.toLowerCase();
      list = list.filter((x) => x.source.toLowerCase().includes(c) || String(x.name ?? "").toLowerCase().includes(c));
    }
    const shown = list.slice(offset, offset + limit);
    const more = list.length - offset - shown.length;
    return new Warnings().addRows(shown).on(text(
      `${num(list.length)} source(s)${contains ? ` matching "${contains}"` : ""}` +
      (shown.length < list.length ? ` (showing ${shown.length ? `${offset + 1}-${offset + shown.length}` : "none"}${more > 0 ? `; ${more} more with offset=${offset + shown.length}` : ""})` : "") +
      ":\n\n" +
      shown.map((x) => `${x.source} — ${x.name ?? ""} · ${licenceText(x.license)}` +
        (/terms_url/i.test(x.license?.name ?? "") && x.license?.url ? ` (${x.license.url})` : "")).join("\n")));
  });

  s.registerTool("get_data_freshness", {
    title: "Data Freshness",
    description:
      "When each econ source was last updated successfully, from the updater's own record: the date of the last full success, " +
      "the state of the latest run, the normal interval, and - apart from that - the newest date in the data. " +
      "The newest date is not freshness: some series hold dates after today. A source with no update record is " +
      "reported as such. Free.",
    inputSchema: {
      source: z.string().optional().describe("One source id; omit for the full board, the ones that need attention first"),
      limit: z.number().int().min(1).max(150).default(100),
      offset: z.number().int().min(0).default(0).describe("Skip this many sources of the board (paging)"),
    },
    annotations: { readOnlyHint: true },
  }, async ({ source, limit, offset }) => {
    const [all, ledger] = await Promise.all([
      readSources(),
      (async () => {
        try {
          const r = await upstream(`${ECON}/v1/last-updates`);
          if (!r.ok) { await discard(r); return null; }
          return await jsonCapped<{ generated?: string; datasets?: UnitRow[] }>(r);
        } catch { return null; }
      })(),
    ]);
    if (!all) return fail(SOURCES_UNREADABLE);
    if (source) {
      const bad = unknownSource(source, all);
      if (bad) return bad;
    }
    const today = todayUtc();
    const list = source ? all.filter((x) => x.source === source) : all;
    // only the listed sources: a ledger row of a source that is not offered says nothing a user can act on
    const b = buildBoard(list, ledger?.datasets ?? [], today);
    const page = source ? b.rows : b.rows.slice(offset, offset + limit);
    const more = b.rows.length - offset - page.length;
    const named = new Set(page.map((x) => x.source));
    return new Warnings().addRows(list.filter((x) => named.has(x.source))).on(text(
      `Econ data freshness, read ${new Date().toISOString().slice(0, 16)}Z` +
      (source ? "" : ` - ${num(b.rows.length)} sources: ${b.counts.map(([k, v]) => `${k}=${v}`).join(", ")}`) + "\n" +
      (ledger ? "" : "The record of the latest runs could not be read just now: only the last full success is shown.\n") +
      (source ? "" : `Showing ${page.length ? `${offset + 1}-${offset + page.length}` : "none"}${more > 0 ? `; ${more} more with offset=${offset + page.length}` : ""}.\n`) +
      `\n${page.map((x) => x.line).join("\n")}\n\n` +
      `What the words mean: ${b.legend.join("; ")}.\n` +
      (b.anyFuture ? `${FUTURE_NOTE}\n` : "") +
      (b.counts.some(([k]) => k === NO_RECORD) && source
        ? "Do not call this source up to date, and do not call it out of date: that is not known here.\n" : "") +
      "An update run that succeeded does not prove that the cells hold values: check_econ_series_values reads them."));
  });

  s.registerTool("get_econ_bundle_manifest", {
    title: "Economic Data Bundle Manifest",
    description:
      "A citable bundle manifest (Frictionless data package) for several econ series - up to 50 " +
      "explicit ids, or every series of one small source (up to " + `${BUNDLE_SOURCE_MAX.toLocaleString("en-US")}` +
      " series): the per-series download URLs grouped by source, each source's attribution and " +
      "licence, and any id that could not be resolved (reported, never dropped). The URLs serve " +
      "the CURRENT data - this is not a frozen vintage. Free, no key needed for the manifest; " +
      "downloading the URLs needs the key.",
    inputSchema: {
      ids: z.array(z.string().min(3)).min(1).max(50).optional()
        .describe("Up to 50 exact catalog ids from search_econ_series"),
      source: z.string().optional()
        .describe(`One source id - every series of that source, if it has at most ${BUNDLE_SOURCE_MAX.toLocaleString("en-US")}`),
    },
    annotations: { readOnlyHint: true },
  }, async ({ ids, source }) => {
    if ((ids?.length ? 1 : 0) + (source ? 1 : 0) !== 1) {
      return fail("Give exactly one of ids (a list of series ids) or source (one source id).");
    }
    // The endpoint splits every ids= value on commas, so an id that CONTAINS a comma would come
    // back as invented not_found fragments (AR-186 #4: 150,362 catalogue ids contain one).
    const commaIds = (ids ?? []).filter((x) => x.includes(","));
    if (commaIds.length) {
      return fail(`These ids contain a comma, which the manifest endpoint cannot carry (it would split them ` +
        `into ids that do not exist): [${commaIds.slice(0, 5).join("] [")}]. Leave them out of the manifest and ` +
        `get each one with get_econ_series / get_econ_series_metadata instead.`);
    }
    const clock = startClock();
    const warn = new Warnings();
    if (source) {
      // SIZE IT FIRST. The manifest does one catalogue read per series, so a large source takes
      // longer than this tool waits (AR-186 #2). The catalogue's total for a source is cheap and edge-cached.
      const c = new URL(`${ECON}/v1/catalog`);
      c.searchParams.set("source", source);
      c.searchParams.set("limit", "1");
      let cr: Response;
      try { cr = await upstream(c.toString(), null, true, clock); } catch (e) { return unreachable("get_econ_bundle_manifest (sizing the source)", e); }
      if (!cr.ok) return relayError(cr, "get_econ_bundle_manifest (sizing the source)");
      const size = await jsonCapped<{ total?: number; results?: Array<Record<string, any>> }>(cr);
      warn.addRows(size?.results);
      const total = Number(size?.total ?? NaN);
      if (!Number.isFinite(total)) return fail(`Could not read how many series '${source}' has; nothing was requested.`);
      if (total === 0) return fail(`The catalogue lists no series for source '${source}' - check the id with list_econ_sources.`);
      if (total > BUNDLE_SOURCE_MAX) {
        return warn.on(fail(`Source '${source}' has ${num(total)} catalogued series - more than one manifest ` +
          `can be built for within this tool's time limit (${num(BUNDLE_SOURCE_MAX)}). Narrow it: ` +
          `search_econ_series(query, source="${source}") and pass up to 50 ids, or fetch series one by one ` +
          `with get_econ_series.`));
      }
    }
    const u = new URL(`${ECON}/v1/bundle`);
    if (ids?.length) u.searchParams.set("ids", ids.join(","));
    if (source) u.searchParams.set("source", source);
    let r: Response;
    let body: { text: string; capped: boolean };
    try {
      r = await upstream(u.toString(), null, false, clock);
      if (!r.ok) return warn.on(await relayError(r, "get_econ_bundle_manifest"));
      body = await readCapped(r, MCP_MAX_JSON_BYTES);
    } catch (e) {
      // the sizing total comes from a cached count that has drifted before (R709), so a
      // manifest under the limit can still take longer than the wait (AR-186 L1)
      return warn.on(fail(`The manifest did not arrive in time ` +
        `(${e instanceof Error ? e.message : String(e)}) - the server builds it one series at a time. ` +
        `Ask for fewer series: pass up to 50 ids from search_econ_series.`));
    }
    if (body.capped) return warn.on(fail("The manifest is larger than this tool can hold. Ask for fewer series."));
    type Manifest = {
      "econdl:resource_url_count"?: number;
      resources?: Array<{
        name: string; path: string[];
        "econdl:provenance"?: { name?: string | null; attribution?: string | null; terms_url?: string | null;
          license?: SourceRow["license"]; data_warning?: string | null;
          series_warnings?: Array<{ series_ids: string[]; warning: string }>; series_notes?: Array<{ series_id: string; mark: string }> };
      }>;
      "econdl:unresolved"?: Array<{ id: string; reason: string }>;
    };
    let d: Manifest;
    try { d = JSON.parse(body.text) as Manifest; } catch { return warn.on(fail("The manifest arrived but could not be read (it is not valid JSON). Try again.")); }
    const res = d.resources ?? [];
    for (const x of res) {
      const p = x["econdl:provenance"];
      warn.add(x.name, p?.data_warning);
      for (const w of p?.series_warnings ?? []) warn.addSeries(w.series_ids, w.warning);
    }
    const unresolved = d["econdl:unresolved"] ?? [];
    const SHOW = 40;
    let shown = 0;
    const blocks = res.map((x) => {
      const take = Math.max(0, Math.min(x.path.length, SHOW - shown));
      shown += take;
      const p = x["econdl:provenance"] ?? {};
      const lic = p.license ?? {};
      const head = `${x.name}${p.name ? ` (${p.name})` : ""}: ${num(x.path.length)} series\n` +
        `   licence: ${lic.name ?? lic.id ?? "see the source's metadata"}${lic.commercial_ok === false ? " - NON-COMMERCIAL" : ""}${lic.no_modify ? " - NO MODIFICATION" : ""}` +
        `${p.terms_url ? ` · terms ${p.terms_url}` : ""}\n` +
        (p.attribution ? `   attribution: ${p.attribution}\n` : "");
      const marks = new Map((p.series_notes ?? []).map((n) => [`/v1/series/${encodeURIComponent(n.series_id)}.csv`, n.mark]));
      const urls = x.path.slice(0, take).map((u2) => `   ${ECON}${u2}${marks.has(u2) ? ` (${marks.get(u2)})` : ""}`);
      const more = x.path.length - take;
      return head + urls.join("\n") + (more > 0 ? `\n   … ${num(more)} more URL(s) for this source` : "");
    });
    return warn.on(text(
      `Bundle manifest generated ${todayUtc()}: ` +
      `${num(d["econdl:resource_url_count"] ?? 0)} series URL(s) in ${res.length} source(s)` +
      `${unresolved.length ? `; ${unresolved.length} id(s) NOT resolved` : ""}. The URLs serve the current data, ` +
      `not a frozen vintage - record the date you download.\n\n` +
      blocks.join("\n\n") +
      (unresolved.length ? `\n\nNot resolved (reported, never dropped):\n` +
        unresolved.slice(0, 50).map((x) => `- ${x.id}: ${x.reason}`).join("\n") : "") +
      (res.some((x) => x.path.length) ? `\n\n${keyNote(true)}\nFetch each URL with the key, e.g. curl --compressed -H "X-API-Key: $ELKASSABGIDATA_KEY" -o <file>.csv "<url>".`
        : "\n\nThere is nothing to download in this manifest.")));
  });

  // ═════════════════ HF DATA LIBRARY ═════════════════
  /** The ticker's public file list: an answer to give (unknown ticker), or the list, or null when it cannot be read. */
  async function hfManifest(tool: string, t: string): Promise<{ bad: ToolResult } | { m: HfManifest | null }> {
    let r: Response;
    try { r = await upstream(`${HF_API}/v1/manifest/${encodeURIComponent(t)}`); } catch { return { m: null }; }
    if (r.status === 404) {
      await discard(r);
      return { bad: fail(`${tool}: the HF Data Library has no ticker '${t}'. Look it up with list_hf_tickers(starts_with=...).`) };
    }
    if (!r.ok) { await discard(r); return { m: null }; }
    return { m: await jsonCapped<HfManifest>(r) };
  }
  /** The trading days with no data inside the published range, in words. */
  function hfMissingDays(m: Record<string, any> | null): string {
    if (!m || !dayOf(m.start_date) || !dayOf(m.end_date) || !Array.isArray(m.missing_days)) return "";
    // only the days inside the stated range: a later day is simply not reached yet
    const gaps = m.missing_days.filter((x: unknown) => dayOf(x) && String(x) > m.start_date && String(x) < m.end_date);
    const asOf = typeof m.data_updated === "string" ? ` as of ${m.data_updated}` : "";
    return gaps.length
      ? `Trading days inside that range with no data${asOf}: ${gaps.slice(0, 30).join(", ")}${gaps.length > 30 ? `, and ${gaps.length - 30} more` : ""}.`
      : `No trading day inside that range is listed as missing${asOf}.`;
  }
  const objectLine = (o: HfObject) => o.record
    ? `${num(o.bytes)} bytes, ${num(o.row_count)} rows, data through ${o.observed_through ?? "not stated"}, published ${o.published_utc ?? "?"}, sha256 ${o.sha256}`
    : "in the store; no size or hash record for it yet";

  s.registerTool("list_hf_tickers", {
    title: "HF Tickers",
    description:
      "The tickers (US stocks and ETFs) that the HF Data Library has data for, read live. Free, no key needed. " +
      "Filter with starts_with; page with offset.",
    inputSchema: {
      starts_with: z.string().regex(/^[A-Za-z0-9.-]{1,12}$/).optional().describe("First letters of the ticker, e.g. 'BRK'"),
      limit: z.number().int().min(1).max(2000).default(300),
      offset: z.number().int().min(0).default(0),
    },
    annotations: { readOnlyHint: true },
  }, async ({ starts_with, limit, offset }) => {
    let r: Response;
    try { r = await upstream(`${HF_API}/v1/symbols`); } catch (e) { return unreachable("list_hf_tickers", e); }
    if (!r.ok) return relayError(r, "list_hf_tickers");
    const d = await jsonCapped<{ symbols?: Array<{ ticker: string }> }>(r);
    if (!d?.symbols) return fail("list_hf_tickers: the ticker list could not be read. Try again in a minute.");
    const all = d.symbols.map((x) => x.ticker);
    const p = starts_with?.toUpperCase();
    const hit = p ? all.filter((x) => x.startsWith(p)) : all;
    const page = hit.slice(offset, offset + limit);
    const more = hit.length - offset - page.length;
    return text(
      `HF Data Library: ${num(hit.length)} ticker(s)${p ? ` starting with ${p} (of ${num(all.length)})` : ""}` +
      (page.length < hit.length ? `, showing ${page.length ? `${offset + 1}-${offset + page.length}` : "none"}${more > 0 ? `; ${more} more with offset=${offset + page.length}` : ""}` : "") +
      `:\n${page.join(", ") || "(none)"}\n\n` +
      "The list is not point-in-time: names are not added or removed automatically as companies list or delist. " +
      "Files of one ticker: get_hf_file_manifest(ticker). Download link: get_hf_download_link(ticker).");
  });

  s.registerTool("get_hf_file_manifest", {
    title: "HF File Manifest",
    description:
      "Every file the HF Data Library has for one ticker (raw and clean; the eight bar intervals; variables; quality) " +
      "with its size, row count, last trading day in it, publication time and SHA-256, to check a download. Free, no key needed.",
    inputSchema: { ticker: HF_TICKER.describe("e.g. AAPL, SPY, BRK-B") },
    annotations: { readOnlyHint: true },
  }, async ({ ticker }) => {
    const t = ticker.toUpperCase();
    const got = await hfManifest("get_hf_file_manifest", t);
    if ("bad" in got) return got.bad;
    const objects = got.m?.objects;
    if (!objects?.length) return fail(`get_hf_file_manifest: the file list of ${t} could not be read just now. Try again in a minute.`);
    return text(
      `${t}: ${objects.length} files\n` +
      objects.map((o) => `- ${o.version} ${o.dataset}${o.timeframe ? " " + o.timeframe : ""} ${o.format}: ${objectLine(o)}`).join("\n") +
      `\n\n${HF_NOTICE}\nDownload with get_hf_download_link(ticker, dataset, version, timeframe, format).`);
  });

  s.registerTool("get_hf_download_link", {
    title: "HF Equity Data Download Link",
    description:
      "Authenticated download instructions for HF Data Library's OHLCV bars (per-ticker US stocks/ETFs from IEX Exchange " +
      "HIST, 2022-03-07 to the present; 1-minute bars or 5min, 15min, 30min, hourly, daily, weekly, monthly; parquet, and csv " +
      "for 1-minute), the 25 pre-computed academic variables, or the daily data-quality report. " +
      "Each file holds all of a ticker's rows, so it is fetched by YOUR code, " +
      "not returned inline. The data is provided for academic research; relay that notice with the link. " +
      "Works with the same ElkassabgiData key.",
    inputSchema: {
      ticker: HF_TICKER.describe("e.g. AAPL, SPY, BRK-B"),
      dataset: z.enum(["bars", "variables", "quality"]).default("bars"),
      version: z.enum(["clean", "raw"]).default("clean"),
      timeframe: z.enum(HF_TIMEFRAMES).default("1min").describe("Bar interval; applies to bars only"),
      format: z.enum(["parquet", "csv"]).default("parquet").describe("csv exists only for 1-minute bars"),
    },
    annotations: { readOnlyHint: true },
  }, async ({ ticker, dataset, version, timeframe, format }) => {
    const t = ticker.toUpperCase();
    const bars = dataset === "bars";
    if (!bars && timeframe !== "1min") return fail(`timeframe applies to dataset='bars' only; ${dataset} has one row per trading day. Call again without timeframe.`);
    if (format === "csv" && !(bars && timeframe === "1min")) {
      return fail(`There is no CSV file for ${bars ? `${timeframe} bars` : dataset}: csv exists for 1-minute bars only. Call again with format='parquet'.`);
    }
    // Look before handing out a link: 1.1.0 gave a link for any string of letters.
    const [got, status] = await Promise.all([hfManifest("get_hf_download_link", t), readJson(`${HF_SITE}/data/metadata.json`, startClock(LIMITS.callMs / 6))]);
    if ("bad" in got) return got.bad;
    const gaps = hfMissingDays(status);
    let file = "The file list could not be read just now, so this link was not checked.";
    if (got.m?.objects) {
      const o = got.m.objects.find((x) => x.version === version && x.dataset === dataset && x.format === format &&
        (bars ? x.timeframe === timeframe : true));
      if (!o) return fail(`The HF Data Library has ${t}, but not this file (${version} ${dataset}${bars ? ` ${timeframe}` : ""} ${format}). See what it has with get_hf_file_manifest('${t}').`);
      file = `File: ${objectLine(o)}.`;
    }
    const url = bars
      ? `${HF_API}/v1/download/${t}?version=${version}&timeframe=${timeframe}&format=${format}&via=mcp`
      : `${HF_API}/v1/${dataset}/${t}?version=${version}&via=mcp`;
    const out = `${t}_${version}_${bars ? timeframe : dataset}.${format}`;
    return text(
      `${t} · ${dataset}${bars ? ` · ${timeframe}` : ""} · ${version} · ${format}\n\n` +
      `${HF_NOTICE}\n\n` +
      `URL: ${url}\n${file}\n` +
      `Auth: send your ElkassabgiData key as the X-API-Key header (do NOT paste keys into chat):\n` +
      `  curl -f -H "X-API-Key: $ELKASSABGIDATA_KEY" -o ${out} "${url}"\n` +
      (format === "parquet"
        ? `  # or pandas: pd.read_parquet(io.BytesIO(requests.get(url, headers={"X-API-Key": KEY}).content))\n\n`
        : `  # or pandas: pd.read_csv(io.BytesIO(requests.get(url, headers={"X-API-Key": KEY}).content))\n\n`) +
      (bars
        ? (timeframe === "1min"
          ? `Columns: datetime (Eastern Time), Date, Time, Open, High, Low, Close, Volume, source. One row per minute with an IEX trade, regular session. `
          : `Open, High, Low, Close and Volume per ${timeframe} interval, aggregated from the 1-minute bars. `) +
          `Prices are adjusted for stock splits only, not for dividends or spin-offs.\n`
        : dataset === "variables"
          ? `Columns: the trading date + the 25 academic variables (get_hf_variables_dictionary). One row per trading day.\n`
          : `Daily data-quality report: gap rate, observed bars, longest gap, bars since last trade. One row per trading day.\n`) +
      (gaps ? `The library covers ${status!.start_date} to ${status!.end_date}. ${gaps} Check this before you study a day.\n`
        : "The list of trading days with no data could not be read just now: read it with get_family_status before you study a day.\n") +
      "The API allows 100 downloads per minute per account: wait between files when you fetch many tickers.\n" +
      `${keyNote(false)}\n${IEX_ATTRIBUTION}\n\n` +
      `Caveats that MUST accompany analysis: IEX Exchange only (~2-3% of consolidated volume), 2022-03-07 to the present; 1-minute bars ≠ tick data; for academic research only, not for trading.`);
  });

  s.registerTool("get_hf_variables_dictionary", {
    title: "HF Variables Dictionary",
    description:
      "The exact definitions/formulas of HF Data Library's 25 pre-computed " +
      "academic variables (realized volatility family, spreads, jumps, " +
      "liquidity, data-quality), as in the published dictionary. Free.",
    inputSchema: {},
    annotations: { readOnlyHint: true },
  }, async () => text(VARIABLES_25));

  // ═════════════════ IP (patents & innovation) ═════════════════
  type Bundle = { vintage: string; file: string; bytes?: number; description?: string | null };
  async function ipBundles(tool: string): Promise<{ bad: ToolResult } | { bundles: Bundle[]; citation: string }> {
    let r: Response;
    try { r = await upstream(`${IP_API}/v1/bundles`); } catch (e) { return { bad: unreachable(tool, e) }; }
    if (!r.ok) return { bad: await relayError(r, tool) };
    const d = await jsonCapped<{ bundles?: Bundle[]; citation?: string }>(r);
    if (!d?.bundles) return { bad: fail(`${tool}: the bundle list could not be read. Try again in a minute.`) };
    return { bundles: d.bundles, citation: d.citation ?? "" };
  }

  s.registerTool("list_ip_bundles", {
    title: "IP Data Library Bundles",
    description:
      "List the IP Data Library's snapshot-pinned patent/innovation bundles " +
      "(patent-level measures on US patents granted 1976 to 2025; assignee-year panels) with " +
      "sizes, vintages and download paths. Free, no key needed.",
    inputSchema: {},
    annotations: { readOnlyHint: true },
  }, async () => {
    const d = await ipBundles("list_ip_bundles");
    if ("bad" in d) return d.bad;
    const rows = d.bundles.map((b) =>
      `- ${b.vintage}/${b.file} (${(Number(b.bytes) / 1e6).toFixed(0)} MB)` +
      (b.description ? `\n    ${b.description}` : ""));
    return text(
      `IP Data Library bundles (ipdatalibrary.com):\n${rows.join("\n")}\n\n${IP_PERIOD}\n` +
      `Download with get_ip_download_link(file, vintage).\nCitation: ${d.citation}`);
  });

  s.registerTool("get_ip_download_link", {
    title: "IP Patent Data Download Link",
    description:
      "Authenticated download instructions for an IP Data Library bundle — " +
      "patent-level innovation measures (citations, originality/generality, " +
      "grant lag, team size) or the assignee-year panel, for US patents granted 1976 to 2025. Parquet " +
      "files fetched by YOUR code, not returned inline. Works with the same " +
      "ElkassabgiData key as every family library.",
    inputSchema: {
      file: z.string().regex(/^[\w.-]+\.parquet$/)
        .describe("File name from list_ip_bundles, e.g. patent_measures.parquet or assignee_year.parquet"),
      vintage: z.string().regex(/^v[\w.-]+$/).optional()
        .describe("Snapshot vintage from list_ip_bundles; omit for the newest"),
    },
    annotations: { readOnlyHint: true },
  }, async ({ file, vintage }) => {
    const d = await ipBundles("get_ip_download_link");
    if ("bad" in d) return d.bad;
    const of = d.bundles.filter((b) => b.file === file);
    const v = vintage ?? of.map((b) => b.vintage).sort().pop();
    if (!v || !of.some((b) => b.vintage === v)) {
      return fail(`The IP Data Library does not serve ${file}${vintage ? ` in vintage ${vintage}` : ""}. It serves: ` +
        `${d.bundles.map((b) => `${b.vintage}/${b.file}`).join(", ")}.`);
    }
    const url = `${IP_API}/v1/bundles/${v}/${file}`;
    return text(
      `${file} · vintage ${v}\n\n` +
      `URL: ${url}\n` +
      `Auth: send your ElkassabgiData key as the X-API-Key header (do NOT paste keys into chat):\n` +
      `  curl -fL -H "X-API-Key: $ELKASSABGIDATA_KEY" -o ${file} "${url}"\n` +
      `  # or pandas: pd.read_parquet(io.BytesIO(requests.get(url, headers={"X-API-Key": KEY}).content))\n\n` +
      `${IP_PERIOD}\n${keyNote(false)}\n\n` +
      `Caveats that MUST accompany analysis: forward-citation counts are right-censored for ` +
      `recent patents (fixed-window counts carry truncation flags); originality/generality use ` +
      `CPC subclasses, so levels are not comparable to the USPC-based 2001 NBER files. ` +
      `Responses carry x-citation and x-snapshot-vintage headers.`);
  });

  // ═════════════════ FAMILY ═════════════════
  /** A JSON body, or null: a status line is never built from a body that did not arrive. */
  async function readJson(url: string, clock: Clock = startClock()): Promise<Record<string, any> | null> {
    try {
      const r = await upstream(url, null, true, clock);
      if (!r.ok) { await discard(r); return null; }
      return await jsonCapped<Record<string, any>>(r);
    } catch { return null; }
  }

  s.registerTool("get_family_status", {
    title: "ElkassabgiData Family Status",
    description:
      "Live status of the whole ElkassabgiData family - HF, Econ and IP: each library's " +
      "headline stats and data currency, read live. Free.",
    inputSchema: {},
    annotations: { readOnlyHint: true },
  }, async () => {
    const [m, st, ip] = await Promise.all([
      readJson(`${HF_SITE}/data/metadata.json`), readJson(`${ECON}/v1/stats`), readJson(`${IP_API}/v1/stats`),
    ]);
    const whole = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v);
    const out: string[] = ["ElkassabgiData family status\n"];
    // a file without its figures is "unreachable": never a line with NaN or undefined in it
    if (m && whole(m.tickers) && whole(m.bars_clean) && dayOf(m.start_date) && dayOf(m.end_date)) {
      const last = typeof m.update_summary === "string" ? m.update_summary
        : typeof m.data_updated === "string" ? m.data_updated : null;
      const gaps = hfMissingDays(m);
      out.push(
        `HF Data Library (hfdatalibrary.com): ${num(m.tickers)} tickers, ` +
        `${num(m.bars_clean)} clean 1-minute bars from IEX Exchange HIST, ` +
        `${m.start_date} to ${m.end_date}.` + (last ? ` Last update: ${last}` : "") +
        (gaps ? ` ${gaps}` : ""));
    } else out.push("HF Data Library: status ledger unreachable right now.");
    if (st && whole(st.individual_series) && whole(st.observations)) {
      out.push(
        `Econ Data Library (econdatalibrary.com): ${num(st.individual_series)} individual series, ` +
        `${num(st.observations)} observations, ${st.sources_catalogued ?? "?"} sources ` +
        `(measured ${st.as_of}; method: ${st.method}).` +
        (st.recalculating ? ` NOTE: ${st.recalculating_note ?? "these totals are being recalculated and may change."}` : "") +
        " Update state per source: get_data_freshness.");
    } else out.push("Econ Data Library: stats endpoint unreachable right now.");
    if (ip && whole(ip.bundles) && Array.isArray(ip.vintages)) {
      out.push(
        `IP Data Library (ipdatalibrary.com): ${ip.bundles} patent/innovation bundles ` +
        `(${(Number(ip.total_bytes) / 1e6).toFixed(0)} MB) across vintages ${ip.vintages.join(", ")}; ` +
        `source: ${ip.source}.`);
    } else out.push("IP Data Library: stats endpoint unreachable right now.");
    out.push(`\nOne free account covers every library: ${ACCOUNT_URL}`);
    return text(out.join("\n"));
  });

  s.registerTool("get_auth_status", {
    title: "Authentication Status",
    description:
      "Whether this MCP connection has an ElkassabgiData API key configured " +
      "(masked — the key itself is never echoed), and how to add one.",
    inputSchema: {},
    annotations: { readOnlyHint: true },
  }, async () => {
    const k = getKey();
    return text(k
      ? `A key is configured (${k.slice(0, 4)}…, ${k.length} chars). This tool does not test it: the first data call shows whether the API accepts it. The same key works on every ElkassabgiData library. It is used server-side only and never echoed into the conversation.`
      : `No key configured. These work without one: search, metadata, sources, freshness, manifests, ticker list, status, and the download links themselves. ` +
        `get_econ_series, check_econ_series_values and every file download need ${KEY_HOWTO}`);
  });

  // ═════════════════ RESOURCES ═════════════════
  const resource = (name: string, uri: string, description: string, body: string) =>
    s.registerResource(name, uri, { description, mimeType: "text/plain" }, async (u) => ({
      contents: [{ uri: u.href, mimeType: "text/plain", text: body }],
    }));
  resource("data-honesty-charter", "elkassabgidata://honesty",
    "Standing data caveats every analysis should disclose (HF coverage, licensing, freshness semantics).", HONESTY_CHARTER);
  resource("hf-variables-dictionary", "elkassabgidata://variables",
    "The 25 pre-computed academic variables, as the published dictionary defines them.", VARIABLES_25);
  resource("about", "elkassabgidata://about", "What the ElkassabgiData family is and how accounts work.", ABOUT);

  // ═════════════════ PROMPTS ═════════════════
  const ask = (t: string) => ({ messages: [{ role: "user" as const, content: { type: "text" as const, text: t } }] });
  s.registerPrompt("analyze_econ_series", {
    description: "Guided, honesty-first analysis of one economic series.",
    argsSchema: { series_id: z.string() },
  }, ({ series_id }) => ask(
    `Analyze the economic series ${series_id} from the Econ Data Library. Steps: ` +
    `1) get_econ_series_metadata for title/license/citation; 2) get_econ_series for the data ` +
    `(window with date_from if long) and read its value check: stop if it says there are no real values; ` +
    `3) describe level/trend/turning points, compute growth rates ` +
    `where meaningful; keep rows dated after today apart; 4) check get_data_freshness for its source and state when it was ` +
    `last updated and the newest number dated today or before; ` +
    `5) end with the required attribution line and any license restriction, plus the caveats from ` +
    `the elkassabgidata://honesty resource that apply. Never interpolate missing values.`));

  s.registerPrompt("compare_countries", {
    description: "Cross-country comparison of one indicator, honestly aligned.",
    argsSchema: {
      indicator: z.string().describe("e.g. 'inflation, consumer prices'"),
      countries: z.string().describe("comma-separated, e.g. 'DEU,FRA,ITA'"),
    },
  }, ({ indicator, countries }) => ask(
    `Compare "${indicator}" across ${countries} using the Econ Data Library. ` +
    `search_econ_series per country (prefer one source for comparability — worldbank ids follow ` +
    `'worldbank:<INDICATOR>:<ISO3>'); fetch each with get_econ_series; align by date WITHOUT ` +
    `interpolation; present a compact table + the 3 most decision-relevant observations; ` +
    `cite with each series' attribution and note any license restrictions.`));

  s.registerPrompt("hf_event_study", {
    description: "Event-study scaffold on HF 1-minute equity data (code-executing agents).",
    argsSchema: {
      ticker: z.string(),
      event_date: z.string().describe("YYYY-MM-DD"),
    },
  }, ({ ticker, event_date }) => ask(
    `Run an intraday event study for ${ticker} around ${event_date} using HF Data Library 1-minute bars. ` +
    `1) get_family_status lists the trading days with no data: if ${event_date} or a day of the window is one of them, say so and stop or ` +
    `state the gap; then get_hf_download_link(ticker=${ticker}, dataset=bars, version=clean) and download the parquet in your ` +
    `code environment with the user's key from $ELKASSABGIDATA_KEY (never paste the key into chat); ` +
    `2) window ±5 trading days, counted on the days that are in the file; compute minute returns, cumulative abnormal return vs the ticker's own ` +
    `intraday mean pattern, and realized volatility before/after; 3) plot; 4) disclose the standing caveats: ` +
    `IEX Exchange only (~2-3% of consolidated volume), 2022-03-07 to the present, ` +
    `1-minute bars are not tick data; the data is provided for academic research. ` +
    `Cite: HF Data Library (hfdatalibrary.com), DOI 10.5281/zenodo.19501604.`));
}
