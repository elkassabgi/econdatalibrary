// ---------------------------------------------------------------------------
// src/catalog.ts  --  GET /v1/catalog  (search + browse), fully live from D1.
//
// Params: q= (FTS5 over title/geography), source=, limit= (default 50, max 500),
// offset=. A search reads at most SEARCH_ROW_BUDGET rows (scopedSearch.ts), whatever its form. A search that was cut
// short says so (`total_is_lower_bound`), and one that was cut short with nothing found is an error, never an empty
// result.
// Response carries catalog_coverage so absence is never read as nonexistence.
// ---------------------------------------------------------------------------

import type { Env, CatalogResultRow, CountRow } from "./types.ts";
import { datesNote } from "./datesNote.ts";
import {
  searchFtsSql, searchIdPrefixSql, searchIdPrefixCountSql, searchBareCodeSql,
  searchFtsSourceSql, searchFtsSourceRangeSql, searchSmallSourceSql, searchPartsSourceSql,
  searchRowsByIdsSql, searchEndDatesSql,
  FTS_LAYOUT, LAYOUT_PROBES, FIRST_ID, browseAllIdsSql,
  browseSourceSql, browseSourceVisibleCountSql, hasCarveouts, withheldPresentCountSql,
  BROWSE_SOURCE_COUNT, BROWSE_SOURCE_COUNT_CACHED, browseAllSql, BROWSE_ALL_COUNT_CACHED,
  SERVED_CARVEOUT_SOURCES,
} from "./sql.ts";
import { type Withheld, WITHHELD_ID_RE, forSource, isSourceClosed, isWithheld } from "./withheld.ts";
import {
  isFtsSyntaxError, json, clampInt, offsetInt, reqLang, localizedTitle, dbFor, supportedSources, SHARDED_SOURCES,
} from "./util.ts";
import { blsSeriesId, blsTablesOf, insideTable } from "./blsTables.ts";
import {
  Budget, PARTS_MATCH_CAP, PARTS_SLICE, PARTS_SOURCE_MAX, ROWS_PER_MATCH, SCOPED_INDEX_CAP, SMALL_SOURCE_MAX, SOURCE_WALK_CAP,
  matchSmall, partPatterns, refuseQuery, usesFtsSyntax, type SmallRow,
} from "./scopedSearch.ts";
import { ftsExpr, otherNamesExpr, parsePlain, rank, relaxPlurals, type MatchRow } from "./searchQuery.ts";
import { hintIds } from "./searchHints.ts";
import { seriesNote, seriesWarning } from "./sourceNotices.ts";
import { YEAR_MARK, hasYearFiles } from "./yearFiles.ts";
import { NON_REDISTRIBUTABLE, isSeriesCarvedOut, promotesToSourceBrowse } from "./denylist.ts";

// Carries no COUNT, and — the part that matters — it KEEPS THE CAVEAT. The old value,
// "series-level for 33 sources; source-level for the rest", had rotted (33 was accurate when
// written, months ago). My first repair replaced it with "series-level for every served
// source", which is FALSE and was caught in adversarial review before it shipped: measured
// 2026-08-30, some served sources are catalogued at TABLE or FLOW grain — ons_uk holds 42
// catalogue rows for 3,897,884 series, istat 14,267 flows for 43,564,079, insee_melodi 139.
// _resolve.py registers the sets (_FLOW_GRAIN, 11; _DOT_TABLE_GRAIN, 13) and each source's
// generated page states its own grain (catalog/site/istat.html: "Served at FLOW grain";
// usda.html: "Served at TABLE grain") — that page is the authority.
//
// Do NOT infer grain from the catalogue row count. An earlier version of this comment cited
// statcan (20), oecd (28), abs (18) and bls (9) as table-grain examples; all four are small
// hand-curated PER-SERIES catalogues (bls:CUUR0000SA0 is one series) carrying a scalar
// FREQUENCY on every row, which a table row does not. The converse fails too: wid has
// 2,465,197 rows with no frequency and each still names one series.
//
// CORRECTED 2026-09-06: this test used to say "frequency AND geography", and the
// geography half is FALSE - refuted by usda, which this very comment cites as table grain
// three lines up. Measured over data/catalog.db:
//
//     usda   69,704 rows   frequency   0.0%   geography 100.0%   (site page: TABLE grain)
//     abs        18 rows   frequency 100.0%   geography 100.0%   (per-series)
//     bls         9        frequency 100.0%   geography 100.0%   (per-series)
//     bis        49        frequency 100.0%   geography 100.0%   (per-series)
//     bfs       582        frequency   0.0%   geography   0.0%   (_FLOW_GRAIN)
//     cbs_nl  5,255        frequency   0.0%   geography   0.0%   (file grain)
//     istat  14,267        frequency   0.0%   geography   0.0%   (FLOW grain)
//
// A TABLE ROW CAN CARRY A GEOGRAPHY. Only the frequency column separated cleanly across
// every source measured, so a guard keyed on "frequency and geography" would have passed
// usda as per-series - the same class of error this paragraph exists to prevent, one layer
// down. Key any such guard on FREQUENCY ALONE, and treat it as a positive test only:
// frequency present on every row is evidence of per-series; its absence is not proof of
// coarse grain, only an absence of evidence.
//
// Also stale above: _DOT_TABLE_GRAIN is 18, not 13 (read from _resolve.py, 2026-09-06).
//
// Deleting the "source-level for the rest" half would have removed exactly the warning line 7
// says this field exists to give: a caller who searches for an ISTAT indicator, gets nothing,
// and reads "series-level for every served source" concludes the series does not exist. It
// does — inside one of 14,267 flow CSVs. A stale number is a rot problem; that would have been
// a correctness problem, and worse than what it replaced.
//
// So: no number (nothing to keep it true), and no claim of uniform grain (it is not uniform).
const COVERAGE =
  "mixed grain: some sources are catalogued per series, others per table or flow — " +
  "absence from this catalogue does not mean a series is unavailable";

/** Per list load (AR-341 finding 5): the present counts are memoised on the loaded list object, which the
 *  per-isolate cache of src/withheld.ts keeps for its 300 s (30 s after a failed read). So the PK count runs at
 *  most once per database and id set per isolate per list reload - not once per uncached request. A failed
 *  count is not memoised. */
const presentMemo = new WeakMap<Withheld, Map<string, Promise<number>>>();

/** How many of `ids` the database holds (0 for none): what a cached or whole-table count must lose. `dbKey`
 *  names the database (`ids` alone does not: the same ids are counted in both). */
export function presentCount(db: D1Database, ids: readonly string[], w: Withheld, dbKey: string): Promise<number> {
  if (ids.length === 0) return Promise.resolve(0);
  let m = presentMemo.get(w);
  if (!m) presentMemo.set(w, (m = new Map()));
  const k = `${dbKey}|${ids.join(",")}`;
  let p = m.get(k);
  if (!p) {
    const memo = m;
    p = db.prepare(withheldPresentCountSql(ids)).first<CountRow>().then((c) => c?.n ?? 0);
    p.catch(() => memo.delete(k));
    m.set(k, p);
  }
  return p;
}

/** Visible rows per database for a browse with no q and no source, [CATALOG, CATALOG_CLIMATE], withheld rows still
 *  counted. From source_counts (one row per source) plus a PK-range count for each served carve-out source. null
 *  when either database gives no total: the caller answers 503, never a whole-table COUNT and never a guess. */
async function browseAllCounts(env: Env): Promise<[number, number] | null> {
  try {
    const [p, s, ...carved] = await Promise.all([
      env.CATALOG.prepare(BROWSE_ALL_COUNT_CACHED).first<{ n: number | null }>(),
      env.CATALOG_CLIMATE.prepare(BROWSE_ALL_COUNT_CACHED).first<{ n: number | null }>(),
      ...SERVED_CARVEOUT_SOURCES.map((src) => dbFor(env, src).prepare(browseSourceVisibleCountSql(src))
        .bind(src + ":", src + ";").first<{ n: number | null }>()),
    ]);
    if (p?.n == null || s?.n == null || carved.some((x) => x?.n == null)) return null;
    const out: [number, number] = [p.n, s.n];
    SERVED_CARVEOUT_SOURCES.forEach((src, i) => { out[dbFor(env, src) === env.CATALOG ? 0 : 1] += carved[i]!.n!; });
    return out;
  } catch {
    return null;
  }
}

/** A malformed MATCH expression rewritten as plain FTS5 terms: every run of letters/digits, double-quoted,
 *  space-joined (implicit AND). A quoted string holding only word characters always parses, and the tokenizer
 *  splits it exactly as it split the indexed titles. null when q has no word characters (nothing to search). */
export function ftsTermsQuery(q: string): string | null {
  const toks = q.match(/[\p{L}\p{N}]+/gu);
  return toks && toks.length ? toks.map((t) => `"${t}"`).join(" ") : null;
}

/** The shortest last word the prefix retry will expand: `"e"*` or `"in"*` would match a large share of every
 *  title in the catalogue. */
export const PREFIX_MIN_CHARS = 3;
/** The most matches one global search walks in each database, for the page and for the count: a common word matches
 *  a large share of every title. Reaching it marks `total` as a lower bound. */
export const FTS_COUNT_CAP = 10_000;
/** The prefix retry's count ceiling per database; reaching it marks `total` as a lower bound. */
export const PREFIX_COUNT_CAP = 1_000;

/** The prefix retry: q's terms quoted as in ftsTermsQuery, the LAST one as a prefix (`"chôm"*`). null when the
 *  last word is shorter than PREFIX_MIN_CHARS characters, or there are no words. */
export function ftsPrefixQuery(q: string): string | null {
  const toks = q.match(/[\p{L}\p{N}]+/gu);
  if (!toks || !toks.length) return null;
  const last = toks[toks.length - 1];
  if ([...last].length < PREFIX_MIN_CHARS) return null;
  return [...toks.slice(0, -1).map((t) => `"${t}"`), `"${last}"*`].join(" ");
}

/** An id-shaped q -> the PK range that holds every series id starting with it, inside its source's database.
 *  Shape: `<source>:<native prefix>` with no whitespace (printable ASCII), the source part case-folded (source
 *  ids are lower case) and the native part kept as typed (the PK compares bytes). Only a SUPPORTED or a gated
 *  source qualifies - anything else is free text for FTS. hi is lo with its last character incremented, so
 *  [lo, hi) is exactly the ids that begin with lo under the PK's BINARY collation. */
export interface IdPrefix { source: string; lo: string; hi: string }
export function idPrefixQuery(q: string, supported: ReadonlySet<string>): IdPrefix | null {
  const m = /^([A-Za-z0-9_]+):([\x21-\x7e]+)$/.exec(q.trim());
  if (!m) return null;
  const source = m[1].toLowerCase();
  if (!supported.has(source) && !NON_REDISTRIBUTABLE.has(source)) return null;
  const lo = `${source}:${m[2]}`;
  const hi = lo.slice(0, -1) + String.fromCharCode(lo.charCodeAt(lo.length - 1) + 1);
  return { source, lo, hi };
}

/** A bare native code -> the full ids it could be, split by the database that holds each source: for every
 *  served source (not gated, not closed) `<source>:<code>` as typed and, when different, upper-cased (LIKE was
 *  ASCII-case-insensitive; PK equality is not, and native codes are overwhelmingly upper case). The code must
 *  look like an id's native part (WITHHELD_ID_RE's alphabet, 2-200 characters, at least one letter or digit);
 *  anything else - a sentence, a word with an accent - returns no candidates. */
export function bareCodeIds(q: string, supported: ReadonlySet<string>, withheld: Withheld):
    { primary: string[]; shard: string[] } {
  const code = q.trim();
  const out = { primary: [] as string[], shard: [] as string[] };
  if (!/^[A-Za-z0-9_.:-]{2,200}$/.test(code) || !/[A-Za-z0-9]/.test(code)) return out;
  const forms = code.toUpperCase() === code ? [code] : [code, code.toUpperCase()];
  for (const s of [...supported].sort()) {
    if (NON_REDISTRIBUTABLE.has(s) || isSourceClosed(withheld, s)) continue;
    const ids = forms.map((f) => `${s}:${f}`).filter((id) => WITHHELD_ID_RE.test(id));
    (SHARDED_SOURCES.has(s) ? out.shard : out.primary).push(...ids);
  }
  return out;
}

/** The id-prefix count's ceiling: the most PK entries one request walks to count a prefix. */
export const ID_PREFIX_COUNT_CAP = 10_000;

/** The id-prefix search: one source, one database, two PK-range statements (page + capped count). `total` is
 *  the capped count, never below what this page returned, so a page and its total always agree; `lowerBound`
 *  says the cap was reached. */
async function idPrefixSearch(env: Env, idq: IdPrefix, withheld: Withheld, limit: number, offset: number):
    Promise<{ results: CatalogResultRow[]; total: number; lowerBound: boolean }> {
  const source = idq.source;
  const db = dbFor(env, source);
  const res = await db.prepare(searchIdPrefixSql(source, forSource(withheld, source)))
    .bind(idq.lo, idq.hi, limit, offset).all<CatalogResultRow>();
  const results = res.results ?? [];
  const c = await db.prepare(searchIdPrefixCountSql(source, forSource(withheld, source)))
    .bind(idq.lo, idq.hi, ID_PREFIX_COUNT_CAP + 1).first<CountRow>();
  const n = c?.n ?? 0;
  const total = Math.max(Math.min(n, ID_PREFIX_COUNT_CAP), results.length ? offset + results.length : 0);
  return { results, total, lowerBound: n > ID_PREFIX_COUNT_CAP };
}

/** A search that cannot be answered as asked: a 400 with the reason, because an empty 200 would read as "there is no
 *  such series". */
class Refused extends Error {
  readonly body: { error: string; detail: string };
  constructor(body: { error: string; detail: string }) { super(body.error); this.body = body; }
}
const tooBroad = () => new Refused({ error: "search_too_broad",
  detail: "These words are too common in the whole catalogue to be looked up completely here, and no match was found " +
          "in the part that was read. This is NOT a statement that nothing matches. Add a word, leave out operators and " +
          "quotes, or name another source" });
const pastTheEnd = (n: number) => new Refused({ error: "offset_too_deep",
  detail: `this search has more matches than one request reads; it can be paged up to offset ${n}. Add a word, or name ` +
          "a source with source=, to reach the others" });

/** Where each source sits in a database's full-text index (sql.ts FTS_LAYOUT), kept for an hour. Only the data is
 *  kept, never another request's promise. */
type Run = [number, number];
const LAYOUT_TTL_MS = 3_600_000;
const layouts = new WeakMap<object, { at: number; runs: Map<string, Run[]> }>();
async function sourceRuns(db: D1Database, src: string, budget: Budget): Promise<Run[]> {
  let l = layouts.get(db);
  if (!l || Date.now() - l.at > LAYOUT_TTL_MS) {
    if (!budget.take(2 * LAYOUT_PROBES)) return [];
    const rows = (await db.prepare(FTS_LAYOUT).all<{ at: number; top: number; id: string | null }>()).results ?? [];
    const step = rows.length ? Math.ceil(rows[0].top / LAYOUT_PROBES) : 0;
    const runs = new Map<string, Run[]>();
    for (const r of rows) {
      if (!r.id) continue;
      const s = r.id.slice(0, r.id.indexOf(":"));
      const list = runs.get(s) ?? [];
      const last = list[list.length - 1];
      if (last && r.at - step <= last[1] + 2 * step) last[1] = r.at + step;   // one run, or a short gap in it
      else list.push([Math.max(1, r.at - step), r.at + step]);
      runs.set(s, list);
    }
    l = { at: Date.now(), runs };
    layouts.set(db, l);
  }
  return (l.runs.get(src) ?? []).slice().sort((a, b) => (b[1] - b[0]) - (a[1] - a[0])).slice(0, 2);
}

/** A search inside one source (src/scopedSearch.ts says why it does not simply join series_fts to the source).
 *    1. a source of up to SMALL_SOURCE_MAX rows: its own rows by PK range, matched in the worker;
 *    2. larger: the first SCOPED_INDEX_CAP matches of the index over all sources. Most searches end by themselves
 *       there, and the answer is exact;
 *    3. a commoner word: a source of up to SOURCE_WALK_CAP rows is read as in 1 (exact); for a larger one the index is
 *       read again where that source's rows sit, and the total is "at least";
 *    4. nothing found in a source above SOURCE_WALK_CAP: parts of words, in one read of the source (exact: a whole word
 *       is a part too); above PARTS_SOURCE_MAX rows instead an id prefix, then the last word as a prefix, and `note`
 *       says that parts of words were not looked for. */
interface Found { results: CatalogResultRow[]; total: number; lowerBound: boolean; note?: string }
type Walked = Omit<MatchRow, "series_id"> & { series_id: string | null; walked: number };
const DATED = 500;
/** Every row of the lists once, in the order given. */
function union<T extends MatchRow>(...lists: T[][]): T[] {
  const seen = new Set<string>();
  return lists.flat().filter((r) => !seen.has(r.series_id) && seen.add(r.series_id));
}
const isRow = (r: Walked): r is Walked & MatchRow => r.series_id !== null;
async function scopedSearch(db: D1Database, src: string, q: string, whSrc: readonly string[], limit: number,
    offset: number): Promise<Found> {
  const lo = src + ":", hi = src + ";";
  const budget = new Budget();
  const syntax = usesFtsSyntax(q);
  const plain = syntax ? null : parsePlain(q);
  /** Best first. A row from the index carries no last date: those of the best DATED are read, and they are ranked again. */
  const ranked = async (rows: MatchRow[]): Promise<string[]> => {
    let best = plain ? rank(rows, plain, hintIds(q)) : rows;
    if (plain && rows.length > 1 && rows[0].end_date === undefined) {
      const top = best.slice(0, DATED);
      const res = await db.prepare(searchEndDatesSql(src, whSrc)).bind(JSON.stringify(top.map((r) => r.series_id)))
        .all<{ series_id: string; end_date: string | null }>();
      const end = new Map((res.results ?? []).map((r) => [r.series_id, r.end_date]));
      best = [...rank(top.map((r) => ({ ...r, end_date: end.get(r.series_id) ?? null })), plain, hintIds(q)), ...best.slice(DATED)];
    }
    return best.map((r) => r.series_id);
  };
  const page = async (ids: string[], complete: boolean): Promise<Found> => {
    if (!complete && !ids.length) throw tooBroad();
    if (!complete && offset >= ids.length) throw pastTheEnd(ids.length);
    const want = ids.slice(offset, offset + limit);
    if (!want.length) return { results: [], total: ids.length, lowerBound: !complete };
    const res = await db.prepare(searchRowsByIdsSql(src, whSrc)).bind(JSON.stringify(want)).all<CatalogResultRow>();
    const by = new Map((res.results ?? []).map((r) => [r.series_id, r]));
    return { results: want.map((id) => by.get(id)).filter((r): r is CatalogResultRow => r !== undefined),
             total: ids.length, lowerBound: !complete };
  };
  const walkSource = async (found: MatchRow[] = []) => {
    if (!budget.take(SOURCE_WALK_CAP + 1)) throw tooBroad();
    const res = await db.prepare(searchSmallSourceSql(src, whSrc)).bind(lo, hi, SOURCE_WALK_CAP + 1).all<SmallRow>();
    const rows = res.results ?? [];
    return page(await ranked(union(matchSmall(rows.slice(0, SOURCE_WALK_CAP), q), found)), rows.length <= SOURCE_WALK_CAP);
  };
  const index = async (expr: string, run?: Run) => {
    if (!budget.take(ROWS_PER_MATCH * (SCOPED_INDEX_CAP + 1))) return { rows: [], complete: false };
    const st = run
      ? db.prepare(searchFtsSourceRangeSql(src, whSrc)).bind(expr, lo, hi, SCOPED_INDEX_CAP + 1, run[0], run[1])
      : db.prepare(searchFtsSourceSql(src, whSrc)).bind(expr, lo, hi, SCOPED_INDEX_CAP + 1);
    const rows = (await st.all<Walked>()).results ?? [];
    const walked = rows.find((r) => r.series_id === null)?.walked ?? SCOPED_INDEX_CAP + 1;
    budget.giveBack(ROWS_PER_MATCH * (SCOPED_INDEX_CAP + 1 - walked));
    return { rows: rows.filter(isRow), complete: walked <= SCOPED_INDEX_CAP };
  };
  /** The index over all sources, then - when that was cut short - where this source's rows sit. */
  const whole = async (expr: string) => {
    const f = await index(expr);
    if (f.complete) return f;
    const by = new Map(f.rows.map((r) => [r.series_id, r]));
    for (const run of await sourceRuns(db, src, budget)) for (const r of (await index(expr, run)).rows) by.set(r.series_id, r);
    return { rows: [...by.values()], complete: false };
  };

  const cached = await db.prepare(BROWSE_SOURCE_COUNT_CACHED).bind(src).first<CountRow>();
  const size = cached && typeof cached.n === "number" && cached.n > 0 ? cached.n : null;   // null: not known
  if (size !== null && size <= SMALL_SOURCE_MAX && !syntax) return walkSource();

  const walkable = !syntax && (size === null || size <= SOURCE_WALK_CAP);
  const look = walkable ? (expr: string) => index(expr) : whole;
  let f: { rows: MatchRow[]; complete: boolean };
  try {
    f = await look(q);
  } catch (e) {
    if (!isFtsSyntaxError(e)) throw e; // a busy or lost database is not a malformed expression: no more work for it
    const terms = ftsTermsQuery(q);
    f = terms ? await look(terms) : { rows: [], complete: true };
  }
  if (walkable && !(f.complete && f.rows.length)) return walkSource();
  /** The country's other names, on top of what the typed words found. */
  const names = async (typed: string | null) => {
    const expr = plain && otherNamesExpr(plain, typed);
    return expr ? look(expr) : { rows: [], complete: true };
  };
  if (f.rows.length) {
    const more = await names(f.complete ? ftsTermsQuery(q) : null);
    if (walkable && !more.complete) return walkSource(f.rows);
    return page(await ranked(union(f.rows, more.rows)), f.complete && more.complete);
  }

  const parts = syntax ? null : partPatterns(q);
  if (parts && size !== null && size <= PARTS_SOURCE_MAX) {
    // The other names first, when the whole source can still be read after them: that read must not be cut for them.
    const room = ROWS_PER_MATCH * (SCOPED_INDEX_CAP + 1) + size + PARTS_SLICE;
    const expr = plain ? otherNamesExpr(plain, null) : null;
    // Without that room they are not looked for, and the answer is not a complete one.
    const more = expr && budget.fits(room) ? await index(expr) : { rows: [], complete: !expr };
    const ids: string[] = [];
    let from = lo, ended = false;
    while (!ended && ids.length <= PARTS_MATCH_CAP && budget.take(PARTS_SLICE)) {
      const r = await db.prepare(searchPartsSourceSql(src, whSrc, parts.length)).bind(from, hi, PARTS_SLICE, ...parts)
        .first<{ last: string | null; walked: number; ids: string }>();
      ids.push(...JSON.parse(r?.ids ?? "[]") as string[]);
      ended = !r || r.walked < PARTS_SLICE;
      from = r?.last ?? hi;
    }
    return page([...new Set([...await ranked(more.rows), ...ids])], ended && more.complete);
  }

  // From here on parts of words are not looked for, so nothing below is a complete answer: "at least", and the note.
  const note = "Whole words, the beginning of a code and the beginning of the last word were looked for. This source is " +
    "too large to look for parts of words.";
  const idq = idPrefixQuery(q.toLowerCase().startsWith(lo) ? q : lo + q.trim(), new Set([src]));
  if (idq && budget.take(offset + limit + ID_PREFIX_COUNT_CAP + 1)) {
    const res = await db.prepare(searchIdPrefixSql(src, whSrc)).bind(idq.lo, idq.hi, limit, offset).all<CatalogResultRow>();
    const c = await db.prepare(searchIdPrefixCountSql(src, whSrc)).bind(idq.lo, idq.hi, ID_PREFIX_COUNT_CAP + 1).first<CountRow>();
    const n = c?.n ?? 0;
    if (n) return { results: res.results ?? [], total: Math.min(n, ID_PREFIX_COUNT_CAP), lowerBound: true, note };
  }
  const prefix = syntax ? null : ftsPrefixQuery(q);
  if (prefix) {
    const p = await whole(prefix);
    f = { rows: p.rows, complete: f.complete && p.complete };
  }
  const more = await names(null);
  if (f.rows.length || more.rows.length) {
    return { ...await page(await ranked(union(f.rows, more.rows)), f.complete && more.complete), lowerBound: true, note };
  }
  if (!f.complete) throw tooBroad();
  return { results: [], total: 0, lowerBound: false, note };
}

export async function handleCatalog(url: URL, env: Env, withheld: Withheld): Promise<Response> {
  try {
    return await answerCatalog(url, env, withheld);
  } catch (e) {
    if (e instanceof Refused) return json(e.body, 400);
    throw e;
  }
}

async function answerCatalog(url: URL, env: Env, withheld: Withheld): Promise<Response> {
  const { lang, error } = reqLang(url);
  if (error) return error; // unsupported ?lang= -> honest 400, never silent English
  const qRaw = url.searchParams.get("q");
  const source = url.searchParams.get("source");
  let src = source && source.trim() ? source : null; // null-narrowed for binds

  // A query that IS a source id resolves to that source (2026-08-25).
  //
  // `ftsOk` USED TO BE set from `results.length > 0` (tightened 2026-09-03 to judge the SQL:
  // `merged.length` globally, the COUNT scoped). Either way it means "FTS returned
  // something", NOT "FTS answered this query". Unscoped, `MATCH 'wid'` also
  // matched 10 unrelated unctad_rfia rows, so a non-empty-from-anywhere result
  // suppressed the LIKE fallback for everyone else. It was masked only because
  // wid's index still held 7,395,591 code-as-title rows -- `q=wid` returned
  // total=7,395,601 and looked fine. Deduplicating that index would have turned
  // the most obvious query for the source into 10 rows of a different source.
  //
  // Matching the id up front is cheaper and more correct than either path: it
  // routes to the PK-range browse instead of a leading-wildcard LIKE scan over
  // millions of rows, and it fixes every source at once rather than whichever
  // ones happen to have code-titled rows left in the index.
  let q = qRaw;
  if (q && q.trim() && !src) {
    const cand = q.trim().toLowerCase();
    if (promotesToSourceBrowse(cand, supportedSources(env))) {
      src = cand;
      q = null; // browse the source; do not also MATCH its own name
    }
  }
  const limit = clampInt(url.searchParams.get("limit"), 50, 1, 500);
  const offset = offsetInt(url.searchParams.get("offset"));

  // OFFSET cap (2026-08-15 cost incident): OFFSET N is O(N) rows read no matter
  // the plan, so an unbounded crawl of a multi-million-series source costs real
  // money per page. 100k covers every human browse; whole-source consumers get
  // the honest pointer to the bulk surface instead of a silent bill.
  const MAX_OFFSET = 100_000;
  if (offset > MAX_OFFSET) {
    return json({
      error: "offset_too_deep",
      detail: `offset is capped at ${MAX_OFFSET}; to enumerate a whole source use ` +
              "/v1/bundle?source= (all series ids of a source of up to 10,000 series) or the bulk parquet downloads",
    }, 400);
  }

  // Redistribution gate: a denylisted source is not browsable at all — same
  // rule as /v1/sources (hidden), /v1/series (451), and /v1/bundle (rejected).
  // The unscoped statements exclude these sources at the SQL layer (sql.ts);
  // a direct ?source= ask gets the honest refusal, not an empty result.
  if (src && NON_REDISTRIBUTABLE.has(src)) {
    return json({
      error: "non_redistributable",
      detail: `source '${src}' cannot be re-hosted under its licence; ` +
              "fetch it from the original publisher (see /v1/sources terms links)",
    }, 451);
  }

  if (q && q.trim()) {
    const no = refuseQuery(q);
    if (no) return json(no, 400);
  }

  let results: CatalogResultRow[] = [];
  let total = 0;
  let note: string | undefined;
  // True only when a CAPPED count reached its cap (the global prefix retry, the id-prefix seek): `total` is then
  // "at least". Emitted as `total_is_lower_bound: true` in exactly that case, so every other body is unchanged.
  let lowerBound = false;
  // A BLS id that is not a row of its own but would be inside a public table (blsTables.ts). Emitted only then.
  let inside: ReturnType<typeof insideTable> | null = null;
  const blsId = q && (!src || src === "bls") ? blsSeriesId(q) : null;
  const showTables = async (whAll: readonly string[]) => {
    if (!blsId || NON_REDISTRIBUTABLE.has("bls") || isSourceClosed(withheld, "bls") || !supportedSources(env).has("bls")) return;
    const rows = await blsTablesOf(dbFor(env, "bls"), blsId, whAll);
    if (!rows.length) return;
    results = rows.slice(offset, offset + limit);
    total = rows.length;
    inside = insideTable(blsId, rows);
  };

  // Sharding (util.ts, task #45): source-scoped queries route to the shard that
  // holds that source; GLOBAL queries hit BOTH databases and merge, or sharded
  // sources silently vanish from search/browse. Merge strategy: fetch the first
  // (offset+limit) window from each DB, concatenate primary-then-shard (browse
  // re-sorts by series_id, the unscoped SQL's order), slice the window, and SUM
  // the counts. Deep offsets cost proportionally on both DBs; limit is capped
  // at 500 and real offsets are shallow, so this stays bounded.
  const scopedDb = dbFor(env, src);
  const window = limit + offset;
  // WITHHELD series (src/withheld.ts): the source's own ids for a scoped statement, every id for a global one
  const whAll = [...withheld.ids].sort();
  const whSrc = src ? forSource(withheld, src) : [];

  if (src && isSourceClosed(withheld, src)) {
    // The whole source is withheld (src/withheld.ts: the list is unreadable and this isolate has no good copy, so
    // the floor applies): a scoped browse or search lists nothing and counts nothing; no statement runs.
  } else if (q && q.trim() && src) {
    if (blsId) {
      // A BLS id is looked up by key only: it is never a word of a title, so no index and no row walk can find it.
      const res = await scopedDb.prepare(searchBareCodeSql(whAll)).bind(JSON.stringify([`bls:${blsId}`])).all<CatalogResultRow>();
      const own = res.results ?? [];
      if (own.length) {
        results = own.slice(offset, offset + limit);
        total = own.length;
      } else await showTables(whAll);
      // an incomplete id: the ids that begin with it, by key range
      if (total === 0) {
        const range = idPrefixQuery(`bls:${blsId}`, new Set(["bls"]));
        if (range) ({ results, total, lowerBound } = await idPrefixSearch(env, range, withheld, limit, offset));
      }
    } else ({ results, total, lowerBound, note } = await scopedSearch(scopedDb, src, q, whSrc, limit, offset));
  } else if (q && q.trim()) {
    // GLOBAL search (no source=). EVERY STATEMENT ON THIS PATH IS INDEX-BOUNDED (2026-11-09).
    //
    // Until now a global q that FTS did not match - zero rows, or a MATCH that threw - fell to a
    // `title LIKE '%q%' OR series_id LIKE '%q%'` over the whole `series` table of BOTH databases, plus a COUNT
    // of each: up to four full table scans per request. A 200 is edge-cached per URL, but every DISTINCT no-match
    // q paid the set, and a client that gives up before the scan ends (the MCP server aborts at 25 s and
    // retries once) never gets a cacheable answer at all and pays again on each repeat. `wrangler d1 insights`
    // put that one statement at most of the catalogue's rows read.
    //
    // This SUPERSEDES a deliberate decision (ledger R675, 2026-09-03: the zero-result fallback was left in
    // place for the malformed-MATCH case, for infix matching, and for parity with the local client). What
    // replaces each reason, in the order tried:
    //   1. an id or id prefix (`bls:CUUR0000SA0`, which FTS5 parses as a column filter and throws on) is a
    //      PK-range seek inside that source's database (idPrefixQuery; no FTS at all);
    //   2. FTS5 on q as given; a malformed expression (`GDP (nominal`, `covid-19`, `U.S.`) is retried ONCE as
    //      quoted terms (ftsTermsQuery) - still the index;
    //   3. nothing matched: a bare native code (`CUUR0000SA0`, `NY.GDP.MKTP.CD`) is looked up as an exact id in
    //      every served source - PK equality seeks, about one row each (bareCodeIds);
    //   4. still nothing: the last word as an FTS prefix (`"emplo"*`, at least 3 characters), with a CAPPED count - a
    //      partial word typed into a search box finds its completions - and with it the words in singular and plural
    //      (`house prices` / "House price index");
    //   5. on top of 2 and 4: the other names of a named country (searchQuery.ts). It can only add rows;
    //   then total 0. Infix matching inside a source of up to PARTS_SOURCE_MAX rows stays on the scoped path above.
    //   Every statement walks at most FTS_COUNT_CAP + 1 matches in each database.
    //   LOST, by decision: a global infix q (`onfarm` without source=) and a case-mangled bare code that
    //   matches no FTS title. The local client keeps its LIKE fallback; the served API does not mirror it for
    //   the unscoped case, because there it cannot be bounded.
    const supported = supportedSources(env);
    const idq = idPrefixQuery(q, supported);
    if (idq) {
      if (!NON_REDISTRIBUTABLE.has(idq.source) && !isSourceClosed(withheld, idq.source)) {
        ({ results, total, lowerBound } = await idPrefixSearch(env, idq, withheld, limit, offset));
        if (total === 0 && idq.source === "bls") await showTables(whAll);
      } // a gated or closed source's id: nothing, and no statement (the SQL would exclude it anyway)
    } else {
      const budget = new Budget();
      const plain = usesFtsSyntax(q) ? null : parsePlain(q);
      const dbs = [env.CATALOG, env.CATALOG_CLIMATE];
      // The matches of all steps and both databases, each once: the page and the total come from this one list. JUDGE FTS
      // ON IT, NOT ON WHAT SURVIVED THE SLICE (R675): an empty page of a successful search is legitimate.
      const all: MatchRow[] = [], from = new Map<string, number>();
      let cutShort = false;
      const runFts = async (expr: string, ceil = FTS_COUNT_CAP) => {
        if (!budget.take(2 * ROWS_PER_MATCH * (ceil + 1))) { cutShort = true; return; }   // two databases
        const read = await Promise.all(dbs.map(async (db) =>
          (await db.prepare(searchFtsSql(whAll)).bind(expr, ceil + 1).all<Walked>()).results ?? []));
        read.forEach((rows, i) => {
          if ((rows.find((r) => r.series_id === null)?.walked ?? 0) > ceil) cutShort = true;
          for (const r of rows.filter(isRow).slice(0, ceil)) if (!from.has(r.series_id)) { from.set(r.series_id, i); all.push(r); }
        });
        total = all.length;
      };
      const readPage = async () => {
        if (cutShort && total === 0) throw tooBroad();
        if (cutShort && offset >= total) throw pastTheEnd(total);
        lowerBound = cutShort;
        const want = (plain ? rank(all, plain, hintIds(q)) : all).slice(offset, offset + limit).map((r) => r.series_id);
        const got = await Promise.all(dbs.map(async (db, i) => {
          const ids = want.filter((id) => from.get(id) === i);
          return ids.length ? (await db.prepare(searchBareCodeSql(whAll)).bind(JSON.stringify(ids)).all<CatalogResultRow>()).results ?? [] : [];
        }));
        const by = new Map(got.flat().map((r) => [r.series_id, r]));
        results = want.flatMap((id) => by.get(id) ?? []);
      };
      try {
        await runFts(q);   // as typed; what this finds is never lost by a later step
      } catch (e) {
        if (!isFtsSyntaxError(e)) throw e; // a busy or lost database is not a malformed expression
        // A malformed MATCH expression. Retry ONCE as plain quoted terms, which FTS5 always parses; if q has
        // no word characters at all there is nothing to search. A second failure is not a syntax problem
        // (the retry's expression cannot be malformed), so it propagates as a 500 - which is not edge-cached
        // - instead of becoming a cached empty 200.
        const terms = ftsTermsQuery(q);
        if (terms) await runFts(terms);
      }
      if (total > 0) {
        const more = plain && otherNamesExpr(plain, cutShort ? null : ftsTermsQuery(q));
        if (more) await runFts(more);
      } else if (cutShort) throw tooBroad();
      if (total === 0) {
        const byDb = bareCodeIds(q, supported, withheld);
        if (byDb.primary.length || byDb.shard.length) {
          const run = (db: D1Database, ids: string[]) => ids.length
            ? db.prepare(searchBareCodeSql(whAll)).bind(JSON.stringify(ids)).all<CatalogResultRow>()
            : Promise.resolve({ results: [] as CatalogResultRow[] });
          const [p, sh] = await Promise.all([run(env.CATALOG, byDb.primary), run(env.CATALOG_CLIMATE, byDb.shard)]);
          const merged = [...(p.results ?? []), ...(sh.results ?? [])];
          results = merged.slice(offset, offset + limit);
          total = merged.length; // every match was read: the candidate list bounds it
        }
      }
      if (total === 0) await showTables(whAll);
      if (total === 0) {
        const prefix = ftsPrefixQuery(q);
        if (prefix) await runFts(prefix, PREFIX_COUNT_CAP);
        const more = plain && (relaxPlurals(plain) ?? (plain.countries.length ? plain : null));
        if (more) await runFts(ftsExpr(more));
      }
      if (all.length || cutShort) await readPage();
    }
  } else if (src) {
    // PK-range browse: [src+':', src+';') — ';' is ':'+1, closing the prefix
    // range. Reads offset+limit PK entries instead of sort-scanning the whole
    // source (the 87.3B-rows-read/day incident; rationale in sql.ts).
    const res = await scopedDb.prepare(browseSourceSql(src, whSrc))
      .bind(src + ":", src + ";", limit, offset).all<CatalogResultRow>();
    results = res.results ?? [];
    if (hasCarveouts(src)) {
      // source_counts counts carved rows, so it advertised 692 for worldbank where 262 are
      // reachable. Only the 3 carve-out sources take this bounded PK-range count; every other
      // source keeps the free cached read (this path is why that cache exists).
      const c = await scopedDb.prepare(browseSourceVisibleCountSql(src, whSrc))
        .bind(src + ":", src + ";").first<CountRow>();
      total = c?.n ?? results.length;
    } else {
      const cached = await scopedDb.prepare(BROWSE_SOURCE_COUNT_CACHED).bind(src).first<CountRow>();
      if (cached && typeof cached.n === "number" && !(cached.n === 0 && results.length > 0)) {
        // source_counts counts withheld rows too: lose the ones the catalogue holds (a PK count, ~1 row each)
        total = Math.max(0, cached.n - await presentCount(scopedDb, whSrc, withheld, `src:${src}`));
      } else if (cached && cached.n === 0 && results.length > 0) {
        // THE CACHE IS PROVABLY WRONG, so do not serve it. `total: 0` beside a non-empty page is
        // self-contradictory: this very request just read rows for the source. statcan entered
        // this state on 2026-09-04 when an aborted push (R709) left 63,000 rows in `series` with
        // source_counts still 0 — and since source_counts is written only at the END of a sync,
        // ANY interrupted push lands here. (ECONLIB_COMPLETION_PLAN.md:77 records `ilo` at
        // `total:1157` over `results:[]` — that is the INVERSE shape, a non-zero cache over an
        // empty page, and this branch deliberately does not touch it: a non-zero cached value
        // still goes out verbatim above.)
        //
        // ONLY THE FIRST PAGE RECOUNTS, and that bound is the point. The recount rides the
        // autoindex, but sql.ts:225-228 is explicit that its cheapness is for carve-out sources
        // of 692 and 1,486 rows and that "on a giant ... a full-range count per page view is
        // exactly what source_counts exists to avoid" — and the sources that reach this branch
        // are interrupted big pushes, i.e. giants. Unbounded, a crawler walking statcan's ~4,664
        // offsets would read 466,341 index entries per distinct URL. Restricted to offset 0 it
        // is one URL per source per 6 h edge cache (index.ts:74-86).
        //
        // Deeper pages take a floor instead, which costs nothing and still cannot contradict
        // itself: total is never below the rows this page actually returned.
        if (offset === 0) {
          const c = await scopedDb.prepare(browseSourceVisibleCountSql(src, whSrc))
            .bind(src + ":", src + ";").first<CountRow>();
          total = c?.n ?? results.length;
        } else {
          total = offset + results.length;
        }
      } else {
        // Fallback: a source synced before its source_counts row exists. Live
        // COUNT once — the sync backfills the row and this path goes cold.
        const c = await scopedDb.prepare(BROWSE_SOURCE_COUNT).bind(src).first<CountRow>();
        total = c ? Math.max(0, c.n - await presentCount(scopedDb, whSrc, withheld, `src:${src}`)) : results.length;
      }
    }
  } else {
    // The page is cut in SQL. The series of the climate database sort together after its first id, so a page of the
    // primary database that ends before that id is the page of both: one walk of offset+limit keys.
    const [p, first] = await Promise.all([
      env.CATALOG.prepare(browseAllSql(whAll)).bind(limit, offset).all<CatalogResultRow>(),
      env.CATALOG_CLIMATE.prepare(FIRST_ID).first<{ id: string | null }>(),
    ]);
    results = p.results ?? [];
    if (first?.id && !(results.length === limit && results[results.length - 1].series_id < first.id)) {
      // the page can hold rows of both: merge the two key lists, then read the page's rows
      const [a, b] = await Promise.all([env.CATALOG, env.CATALOG_CLIMATE].map((db) =>
        db.prepare(browseAllIdsSql(whAll)).bind(window).all<{ series_id: string }>()));
      const want = [...(a.results ?? []), ...(b.results ?? [])].map((r) => r.series_id)
        .sort((x, y) => (x < y ? -1 : x > y ? 1 : 0)).slice(offset, offset + limit);
      const [ra, rb] = await Promise.all([env.CATALOG, env.CATALOG_CLIMATE].map((db) =>
        db.prepare(searchBareCodeSql(whAll)).bind(JSON.stringify(want)).all<CatalogResultRow>()));
      const by = new Map([...(ra.results ?? []), ...(rb.results ?? [])].map((r) => [r.series_id, r]));
      results = want.flatMap((id) => by.get(id) ?? []);
    }
    const counts = await browseAllCounts(env);
    if (counts === null) {
      return json({
        error: "catalog_unavailable",
        detail: "The catalogue total could not be read. This is a temporary backend condition, NOT a statement " +
                "that the catalogue is empty. Try again shortly.",
      }, 503);
    }
    const [np, ns] = counts;
    // these counts include withheld rows: the ones each database holds are subtracted
    const [wp, ws] = await Promise.all([presentCount(env.CATALOG, whAll, withheld, "CATALOG"),
                                        presentCount(env.CATALOG_CLIMATE, whAll, withheld, "CATALOG_CLIMATE")]);
    total = Math.max(0, np - wp) + Math.max(0, ns - ws);
  }

  const toItem = (r: CatalogResultRow) => {
    const part = seriesNote(r.series_id).data_mark, byYear = hasYearFiles(r) ? YEAR_MARK : undefined;
    const data_mark = part && byYear ? `${part}; ${byYear}` : part ?? byYear;
    // Localize the title from metadata.titles[<lang>] when ?lang= was asked for;
    // English (r.title) otherwise. metadata is selected but NEVER emitted.
    let title: unknown = r.title;
    if (lang !== "en") {
      let parsed: { titles?: Record<string, string> } | null = null;
      if (r.metadata) {
        try {
          parsed = JSON.parse(r.metadata) as { titles?: Record<string, string> };
        } catch {
          parsed = null;
        }
      }
      title = localizedTitle(parsed, r.title, lang);
    }
    return {
      series_id: r.series_id,
      source: r.source_id,
      title,
      frequency: r.frequency,
      unit: r.unit,
      geography: r.geography,
      license_id: r.license_id,
      start_date: r.start_date,
      end_date: r.end_date,
      ...seriesWarning(r.series_id),
      ...(data_mark ? { data_mark } : {}),
    };
  };
  const mapped = results.map(toItem);

  // Redistribution gate: hide sources whose licence forbids re-hosting, and hide
  // individual third-party carve-out series within an otherwise-served source
  // (denylist.ts). Belt-and-suspenders over the SQL exclusion (covers the browse path).
  const mayShow = (m: ReturnType<typeof toItem>) =>
    !NON_REDISTRIBUTABLE.has(m.source) && !isSeriesCarvedOut(m.series_id) && !isWithheld(withheld, m.series_id);
  const visible = mapped.filter(mayShow);

  // The usual series for a common question (searchHints.ts): first page of a global search only, at most
  // MAX_HINTS primary-key reads, through the same gate as every result. `results` and `total` do not change.
  let suggested: ReturnType<typeof toItem>[] = [];
  const hinted = q && !src && offset === 0
    ? hintIds(q).filter((id) => {
      const s = id.slice(0, id.indexOf(":"));
      return supportedSources(env).has(s) && !SHARDED_SOURCES.has(s) && !isSourceClosed(withheld, s);
    }) : [];
  if (hinted.length) {
    const r = await env.CATALOG.prepare(searchBareCodeSql(whAll)).bind(JSON.stringify(hinted)).all<CatalogResultRow>();
    const byId = new Map((r.results ?? []).map((x) => [x.series_id, x]));
    suggested = hinted.flatMap((id) => byId.get(id) ?? []).map(toItem).filter(mayShow);
  }

  // For lang=en this body is byte-identical to the pre-i18n contract (no `lang`).
  const body: Record<string, unknown> = {
    total,
    limit,
    offset,
    catalog_coverage: COVERAGE,
    ...datesNote(env),
    results: visible,
  };
  if (lowerBound) body.total_is_lower_bound = true;
  if (inside) body.inside_table = inside;
  if (note) body.note = note;
  if (suggested.length) body.suggested = suggested;
  if (lang !== "en") body.lang = lang;
  return json(body);
}
