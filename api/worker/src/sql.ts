// ---------------------------------------------------------------------------
// src/sql.ts  --  the SAME SQL the Python dev shim / econdl client run.
//
// D1 *is* SQLite (CONTRACT.md "Backend binding"), so every query below is the
// byte-for-byte query the local SQLite path runs. They are kept here, in one
// place, so the Worker and the dev shim can never silently drift:
//   * catalog search  -> mirrors clients/python/econdl/_catalog.py::search
//                        and core/catalog.py::search (FTS5 + LIKE fallback). The served
//                        GLOBAL fallback deliberately differs since 2026-11-09: it is
//                        index-bounded, never a whole-table LIKE (see searchIdPrefixSql).
//   * last-updates    -> the CANONICAL SQL spelled out verbatim in CONTRACT.md
//                        (validated: 48 datasets, 0 ok/no_change with null).
//   * series / source / license lookups -> the exact _catalog.py statements.
//
// Nothing here fabricates a value. Honest-status decisions live in the handlers;
// this file only holds the statements + their bound-parameter contracts.
// ---------------------------------------------------------------------------

// catalog.db (D1 binding `CATALOG`) ----------------------------------------

import { WITHHELD_ID_RE } from "./withheld.ts";
import {
  NON_REDISTRIBUTABLE, SERIES_CARVEOUT_LIKE, SERIES_CARVEOUT_EXACT, SERIES_CARVEOUTS, likeEscape,
} from "./denylist.ts";

/** Compliance layer ON TOP of the shim-mirrored statements: series from
 *  non-redistributable sources must never surface in catalog search/browse
 *  (matching /v1/sources, /v1/series's 451, and the bundle gate). Generated
 *  from denylist.ts so SQL and handler logic cannot drift. The dev shim runs
 *  the un-excluded statements; the divergence is deliberate and documented —
 *  redistribution gating is a SERVING concern, not a catalog-semantics one.
 *  (source ids are static compile-time identifiers; no injection surface.) */
const DENY_LIST_SQL = [...NON_REDISTRIBUTABLE].map((s) => `'${s}'`).join(",");
// Series-level carve-outs (denylist.ts SERIES_CARVEOUTS): exclude specific
// third-party indicators within an otherwise-served source (e.g. worldbank's
// IMF-sourced CPI + ILO-sourced unemployment). Prefix match on `<src>:<ind>:`.
// Two terms per carve-out, because ids come in two shapes and the prefix only covers one.
// `<src>:<ind>:` matches three-part ids; the equality covers two-part ids like
// `worldbank_wdi:FP.CPI.TOTL.ZG`, for which the prefix had
// always matched zero rows. ESCAPE '\' because `_` is a LIKE wildcard and two of the three
// carve-out source ids contain one.
const _exclFor = (col: string) =>
  [
    ...SERIES_CARVEOUT_LIKE.map((p) => `AND ${col} NOT LIKE '${p}%' ESCAPE '\\'`),
    ...SERIES_CARVEOUT_EXACT.map((e) => `AND ${col} <> '${e.replace(/'/g, "''")}'`),
  ].join(" ");
const SERIES_EXCL_A = _exclFor("s.series_id");
const SERIES_EXCL_B = _exclFor("series_id");
const EXCL_ALIASED = `${NON_REDISTRIBUTABLE.size ? `AND s.source_id NOT IN (${DENY_LIST_SQL})` : ""} ${SERIES_EXCL_A}`.trim();
const EXCL_BARE = `${NON_REDISTRIBUTABLE.size ? `AND source_id NOT IN (${DENY_LIST_SQL})` : ""} ${SERIES_EXCL_B}`.trim();
const EXCL_BARE_WHERE = NON_REDISTRIBUTABLE.size
  ? `WHERE source_id NOT IN (${DENY_LIST_SQL}) ${SERIES_EXCL_B}`.trim()
  : (SERIES_EXCL_B ? `WHERE 1=1 ${SERIES_EXCL_B}`.trim() : "");

/** One series row, exact id. Mirrors _catalog.get_series. */
export const SELECT_SERIES = `SELECT * FROM series WHERE series_id = ?`;

/** One source row, exact id. Mirrors _catalog.get_source. */
export const SELECT_SOURCE = `SELECT * FROM source WHERE source_id = ?`;

/** One license row, exact id. Mirrors _catalog.get_license. */
export const SELECT_LICENSE = `SELECT * FROM license WHERE license_id = ?`;

/** Every source WITH DATA + its license + freshness summary. LEFT JOINs so a
 *  source with no license row or no freshness row still appears. Sources with
 *  ZERO series are excluded (owner display policy 2026-07-15: no references to
 *  databases we don't host; gated-pending sources have series and remain). */
export const SELECT_SOURCES = `
SELECT s.source_id, s.name, s.homepage, s.license_id, s.attribution, s.terms_url,
       l.name AS license_name, l.url AS license_url,
       l.reservable, l.commercial_ok, l.attribution_required, l.no_modify,
       ss.cadence, ss.status AS source_status, ss.last_success_utc AS source_last_success,
       dt.data_through AS data_through
FROM source s
LEFT JOIN license l ON l.license_id = s.license_id
LEFT JOIN source_state ss ON ss.source_id = s.source_id
LEFT JOIN source_data_through dt ON dt.source_id = s.source_id
WHERE EXISTS (SELECT 1 FROM series se WHERE se.source_id = s.source_id)
ORDER BY s.source_id`;

/** One source row, joined exactly like SELECT_SOURCES but WITHOUT the
 *  `EXISTS (series)` filter. Needed for SHARDED sources: noaa's series rows live in
 *  CATALOG_CLIMATE, so the EXISTS check against the PRIMARY database is false and the
 *  source vanishes from /v1/sources even while 3.1M of its series are served. The
 *  existence test for those is done against the shard, in the handler, and then the
 *  descriptive row is fetched with this. `?` is the source_id. */
export const SELECT_SOURCE_JOINED = `
SELECT s.source_id, s.name, s.homepage, s.license_id, s.attribution, s.terms_url,
       l.name AS license_name, l.url AS license_url,
       l.reservable, l.commercial_ok, l.attribution_required, l.no_modify,
       ss.cadence, ss.status AS source_status, ss.last_success_utc AS source_last_success,
       dt.data_through AS data_through
FROM source s
LEFT JOIN license l ON l.license_id = s.license_id
LEFT JOIN source_state ss ON ss.source_id = s.source_id
LEFT JOIN source_data_through dt ON dt.source_id = s.source_id
WHERE s.source_id = ?`;

/** WITHHELD series (src/withheld.ts): ` AND <col> NOT IN ('id', ...)`, or "" for none.
 *
 * Literals, never bound parameters: D1 caps a statement at 100 bound variables (R224) and these statements
 * already bind theirs. Every id is checked against WITHHELD_ID_RE here - [a-z0-9_]:[A-Za-z0-9_.:-] admits no
 * quote, space or wildcard (a ':' in the native part, as in dst:DST:DNINTVAL, cannot end a literal) - and a bad
 * one THROWS (src/withheld.ts never lets one through; this is the second barrier). Cost, the carveoutExcl precedent (2026-08-30): a NOT IN over literal series_ids is evaluated on the
 * PK autoindex entry, so EXPLAIN QUERY PLAN and D1's billed rows_read do not move; the source-scoped forms
 * inline only that source's ids, so a source with none gets byte-identical SQL. */
export function withheldExcl(ids: readonly string[], col: string = "series_id"): string {
  if (!ids || ids.length === 0) return "";
  for (const id of ids) {
    if (!WITHHELD_ID_RE.test(id)) throw new Error(`withheldExcl: invalid series id ${JSON.stringify(id)}`);
  }
  return ` AND ${col} NOT IN (${[...ids].sort().map((id) => `'${id}'`).join(",")})`;
}

/** How many of these ids the catalogue holds - what a cached or whole-table COUNT must lose, so a total
 *  never counts a withheld row. Primary-key lookups: about one row read per id. Never called with no ids. */
export function withheldPresentCountSql(ids: readonly string[]): string {
  const excl = withheldExcl(ids);
  if (!excl) throw new Error("withheldPresentCountSql: no ids");
  return `SELECT COUNT(*) AS n FROM series WHERE series_id IN (${excl.slice(excl.indexOf("(") + 1, -1)})`;
}

/** A search of every source: the first `?2` matches of the index, with what the ranking needs (searchQuery.ts rank).
 *  Binds: ?1 match, ?2 matches to walk. The first row is no series: series_id NULL and `walked`, which tells the caller
 *  whether the walk ended by itself. A function since 2026-10-17: the withheld ids (ALL sources, it is a global search)
 *  are excluded in the SQL, so a page and its total agree. CROSS JOIN keeps the walk on the outside. */
export function searchFtsSql(withheld: readonly string[] = []): string {
  return `
WITH f AS MATERIALIZED (SELECT series_id FROM series_fts WHERE series_fts MATCH ?1 LIMIT ?2)
SELECT NULL AS series_id, NULL AS title, NULL AS geography, NULL AS end_date, COUNT(*) AS walked FROM f
UNION ALL
SELECT s.series_id, s.title, s.geography, s.end_date, 0 FROM f CROSS JOIN series s ON s.series_id = f.series_id
WHERE 1 ${EXCL_ALIASED}${withheldExcl(withheld, "s.series_id")}`;
}

/* THERE IS NO GLOBAL (UNSCOPED) LIKE SEARCH ANY MORE (2026-11-09).
 *
 * `searchLikeSql` / `searchLikeCountSql` were `WHERE (title LIKE '%q%' OR series_id LIKE '%q%')` over the
 * whole `series` table of BOTH catalogue databases. A leading wildcard cannot use an index and LIMIT does not
 * bound a scan that finds nothing, so every global q that FTS did not match read every row of both tables, four
 * statements per request. `wrangler d1 insights` attributed most of the catalogue's rows read to that one
 * statement. The unscoped fallback is now index-bounded (catalog.ts): an id-shaped q takes the PK-range pair
 * below, a bare native code takes searchBareCodeSql (PK equality), a malformed MATCH is retried as quoted
 * terms, and a partial last word as a capped FTS prefix query. This supersedes the decision (ledger R675) to
 * keep the served fallback identical to the local client's: the local LIKE stays, the served one cannot be
 * bounded. A search inside one source has its own statements further down (src/scopedSearch.ts). */

/** A bare native code (`CUUR0000SA0`, `NY.GDP.MKTP.CD`) as an exact id in any source. The one bind is a JSON array
 *  of candidate full ids (`<source>:<code>` for each served source the database holds, as typed and upper-cased):
 *  `IN (SELECT value FROM json_each(?))` is a PK equality seek per candidate - about one row read each, hit or
 *  miss - and keeps the statement at one bind (D1 caps bound parameters). Bounded by the candidate count. */
export function searchBareCodeSql(withheld: readonly string[] = []): string {
  return `
SELECT series_id, source_id, title, frequency, unit, geography,
       license_id, start_date, end_date, metadata
FROM series WHERE series_id IN (SELECT value FROM json_each(?)) ${EXCL_BARE}${withheldExcl(withheld)}
ORDER BY series_id`;
}

/** An id-shaped q (`<source>:<native prefix>`), as a PK-range seek inside that source. Binds: lo, hi, limit,
 *  offset, where [lo, hi) is the id-prefix range (catalog.ts idPrefixRange). Reads offset+limit PK entries at
 *  most - the browseSourceSql plan with a longer prefix. The caller routes to the source's own database and
 *  never calls this for a gated source, so only that source's carve-outs and withheld ids apply. */
export function searchIdPrefixSql(source: string, withheld: readonly string[] = []): string {
  return `
SELECT series_id, source_id, title, frequency, unit, geography,
       license_id, start_date, end_date, metadata
FROM series WHERE series_id >= ? AND series_id < ?${carveoutExcl(source)}${withheldExcl(withheld)}
ORDER BY series_id LIMIT ? OFFSET ?`;
}

/** Count for searchIdPrefixSql, CAPPED: the inner LIMIT stops the range walk after `cap` entries, so a short
 *  prefix of a big source (`wid:`) reads at most `cap` index entries instead of the whole source. Binds: lo, hi,
 *  cap. The handler reports min(true count, cap), and never less than the rows the page itself returned. */
export function searchIdPrefixCountSql(source: string, withheld: readonly string[] = []): string {
  return `
SELECT COUNT(*) AS n FROM (SELECT 1 FROM series WHERE series_id >= ? AND series_id < ?${carveoutExcl(source)}${withheldExcl(withheld)} LIMIT ?)`;
}

/** Carve-out exclusion for ONE source, or "" when that source has none.
 *
 * Built per source rather than globally, and this matters for cost. The exclusion is
 * index-resident (series_id lives in the PK autoindex, so `EXPLAIN QUERY PLAN` is unchanged
 * and D1's billed `rows_read` does not move), but the terms are evaluated per candidate
 * entry BEFORE OFFSET. Measured 2026-08-30 on the local catalogue at the MAX_OFFSET of
 * 100,000: applying every carve-out term globally costs 3.70M VDBE steps / 148 ms against
 * 400.8k / 29.6 ms unfiltered, while the 2 terms `worldbank` actually needs cost 1.00M /
 * 52.8 ms. Per source, sources without carve-outs therefore pay exactly nothing.
 *
 * BOTH id shapes are emitted. The historical `<src>:<ind>:` prefix cannot match a two-part
 * id, so the SQL exclusion for `worldbank_wdi:FP.CPI.TOTL.ZG` and every other two-part
 * carved id
 * had always matched 0 rows; the equality term closes that. ESCAPE is required because `_`
 * is a LIKE wildcard and carve-out source ids can contain one.
 *
 * Values are interpolated, not bound, because they must be inside a prepared statement that
 * also takes positional binds; they come from SERIES_CARVEOUTS in this repo, never from a
 * request. Quotes are doubled anyway so a future id containing one cannot break out.
 */
export function carveoutExcl(source: string, col: string = "series_id"): string {
  const inds = (SERIES_CARVEOUTS as Record<string, readonly string[]>)[source];
  if (!inds || inds.length === 0) return "";
  const lit = (s: string) => s.replace(/'/g, "''");
  return inds
    .map(
      (ind) =>
        ` AND ${col} NOT LIKE '${lit(likeEscape(`${source}:${ind}:`))}%' ESCAPE '\\'` +
        ` AND ${col} <> '${lit(`${source}:${ind}`)}'`,
    )
    .join("");
}

/** FTS search constrained to ONE source (q + source combined). Mirrors the dev
 *  shim, which ANDs the source filter onto the FTS JOIN. Binds: q, source, limit, offset.
 *
 *  A function, not a constant, because the carve-out exclusion is per source. Without it
 *  `?q=unemployment&source=worldbank` answered `total=235` with an EMPTY results array on
 *  EVERY page — the JS gate in catalog.ts filtered each page after LIMIT, and for this query
 *  every matching row is carved. Verified live 2026-08-30 before the fix.
 *
 *  Walks the first `?4` matches of all sources (the index cannot be entered by source) and keeps this source's.
 *  Binds: ?1 match, ?2 lo, ?3 hi, ?4 matches to walk. The first row is no series: series_id NULL and `walked`, which
 *  tells the caller whether the walk ended by itself. Title and geography come from the index entry, which is read anyway:
 *  `series` is entered by its key only (a covering index), never row by row for thousands of matches. */
export function searchFtsSourceSql(source: string, withheld: readonly string[] = []): string {
  return `
WITH f AS MATERIALIZED (SELECT series_id, title, geography FROM series_fts WHERE series_fts MATCH ?1 LIMIT ?4)
SELECT NULL AS series_id, NULL AS title, NULL AS geography, COUNT(*) AS walked FROM f
UNION ALL
SELECT s.series_id, f.title, f.geography, 0 FROM f CROSS JOIN series s ON s.series_id = f.series_id
WHERE f.series_id >= ?2 AND f.series_id < ?3${carveoutExcl(source, "f.series_id")}${withheldExcl(withheld, "f.series_id")}`;
}

/** The same walk, but only over the index rows ?5..?6: where this source's rows sit (FTS_LAYOUT). FTS5 enters its
 *  lists at a rowid, so the matches before the range are not read. The CASTs are needed: D1 binds a JavaScript
 *  number as a REAL, and FTS5 ignores a rowid limit that is not an INTEGER and reads every match from the first. */
export function searchFtsSourceRangeSql(source: string, withheld: readonly string[] = []): string {
  return searchFtsSourceSql(source, withheld)
    .replace("MATCH ?1 LIMIT ?4", "MATCH ?1 AND rowid BETWEEN CAST(?5 AS INTEGER) AND CAST(?6 AS INTEGER) LIMIT ?4");
}

/** Which source sits where in the full-text index: the id at LAYOUT_PROBES evenly spaced index rows (a seek each).
 *  The catalogue is written source by source, so a source's rows lie in one or a few runs. A hint for where to look,
 *  never a proof that nothing lies elsewhere. The ids are used inside the worker only. */
export const LAYOUT_PROBES = 1_000;
export const FTS_LAYOUT = `
WITH RECURSIVE m(top) AS (SELECT id FROM series_fts_content ORDER BY id DESC LIMIT 1),
p(k) AS (SELECT 0 UNION ALL SELECT k + 1 FROM p WHERE k + 1 < ${LAYOUT_PROBES})
SELECT 1 + k * top / ${LAYOUT_PROBES} AS at, top,
       (SELECT c0 FROM series_fts_content WHERE id >= 1 + k * top / ${LAYOUT_PROBES} ORDER BY id LIMIT 1) AS id
FROM p, m`;

/** The last date of some series of one source, for the ranking. The bind is a JSON array of ids: a key lookup each. */
export function searchEndDatesSql(source: string, withheld: readonly string[] = []): string {
  return `
SELECT series_id, end_date FROM series
WHERE series_id IN (SELECT value FROM json_each(?))${carveoutExcl(source)}${withheldExcl(withheld)}`;
}

/** What a search inside a SMALL source matches on (src/scopedSearch.ts): the source's own rows by PK range.
 *  Binds: lo, hi, limit. No metadata: it is large and the page needs it for its own rows only. */
export function searchSmallSourceSql(source: string, withheld: readonly string[] = []): string {
  return `
SELECT series_id, title, geography, end_date
FROM series WHERE series_id >= ? AND series_id < ?${carveoutExcl(source)}${withheldExcl(withheld)}
ORDER BY series_id LIMIT ?`;
}

/** Parts of words in a source above SOURCE_WALK_CAP and up to PARTS_SOURCE_MAX rows (scopedSearch.ts), the last thing a
 *  search tries: the source's own key range, one slice of ?3 rows for each statement, so that other requests get their
 *  turn between two slices. Binds: ?1 the last id read before (or lo), ?2 hi, ?3 rows, then `parts` LIKE patterns.
 *  One row comes back: `last`, `walked`, and `ids`, a JSON array of the matches in id order. */
export function searchPartsSourceSql(source: string, withheld: readonly string[] = [], parts = 1): string {
  const has = (n: number) => `(title LIKE ?${n} OR geography LIKE ?${n} OR series_id LIKE ?${n})`;
  return `
SELECT MAX(series_id) AS last, COUNT(*) AS walked,
       json_group_array(series_id) FILTER (WHERE ${Array.from({ length: parts }, (_, i) => has(i + 4)).join(" AND ")}) AS ids
FROM (SELECT series_id, title, geography FROM series
  WHERE series_id > ?1 AND series_id < ?2${carveoutExcl(source)}${withheldExcl(withheld)} ORDER BY series_id LIMIT ?3)`;
}

/** The page's rows, by id: PK seeks. Bind: a JSON array of ids. The caller restores the match order. */
export function searchRowsByIdsSql(source: string, withheld: readonly string[] = []): string {
  return `
SELECT series_id, source_id, title, frequency, unit, geography,
       license_id, start_date, end_date, metadata
FROM series WHERE series_id IN (SELECT value FROM json_each(?))${carveoutExcl(source)}${withheldExcl(withheld)}`;
}

/** Browse one source (q absent) — PK-range form, COST-CRITICAL (2026-08-15).
 *
 * The old form (WHERE source_id = ? ORDER BY series_id LIMIT ? OFFSET ?) forced
 * SQLite to read and sort the source's ENTIRE row set on every page: 4.93M rows
 * read PER PAGE on wid, and a crawler paging through wid drove 87.3 BILLION rows
 * read in one day (measured with `wrangler d1 insights`).
 * A composite index cannot be built — CREATE INDEX on the 9.2M-row table dies
 * with SQLITE_NOMEM on D1 — so the fix rides the PK: every series_id begins with
 * `source_id + ':'` (invariant VERIFIED on both DBs 2026-08-15: 0 violations in
 * 9,214,639 + 3,137,871 rows), so the [src+':', src+';') range walks the PK
 * autoindex already in series_id order and reads only offset+limit entries.
 * Binds: lo (src+':'), hi (src+';'), limit, offset. */
export function browseSourceSql(source: string, withheld: readonly string[] = []): string {
  return `
SELECT series_id, source_id, title, frequency, unit, geography,
       license_id, start_date, end_date, metadata
FROM series WHERE series_id >= ? AND series_id < ?${carveoutExcl(source)}${withheldExcl(withheld)}
ORDER BY series_id LIMIT ? OFFSET ?`;
}

/** Kept for callers/tests that want the un-scoped shape. Prefer browseSourceSql. */
export const BROWSE_SOURCE = `
SELECT series_id, source_id, title, frequency, unit, geography,
       license_id, start_date, end_date, metadata
FROM series WHERE series_id >= ? AND series_id < ? ORDER BY series_id LIMIT ? OFFSET ?`;

/** Visible-row count for a source that HAS carve-outs, over the PK range.
 *
 * Two things this must not be. It must not be `source_counts`, which counts carved rows and
 * so advertised 692 for worldbank where 262 are reachable. And it must not be
 * BROWSE_SOURCE_COUNT (`WHERE source_id = ?`). That form measured 13.85 s locally for
 * worldbank in the 2026-08-15 incident, when `source_id` carried no index. IT DOES NOW —
 * `idx_series_source` in D1, `ix_series_source_id` locally, both added since — so the old
 * reason has expired: measured 2026-09-22, D1 reads 693 rows for worldbank and the local
 * plan plainly says SEARCH ... USING COVERING INDEX (692 rows, 1.0 ms).
 *
 * The advice below still holds, for the reason that did NOT expire: D1 bills rows READ, and
 * an index does not make a giant cheap. bea is 913,230 rows — 50.5 ms locally, but 913k rows
 * read on every page view, which is precisely the shape of the 2026-08-15 bill.
 *
 * The PK range rides the autoindex, so this stays cheap for the sources that need it
 * (worldbank 692 rows / 1.1 ms, worldbank_wdi 1,486 / 2.8 ms). Call it ONLY when
 * `hasCarveouts(source)` — on a giant like wid (2.47M rows) or bea (913k) a full-range count
 * per page view is exactly what source_counts exists to avoid. */
export function browseSourceVisibleCountSql(source: string, withheld: readonly string[] = []): string {
  return `
SELECT COUNT(*) AS n FROM series
WHERE series_id >= ? AND series_id < ?${carveoutExcl(source)}${withheldExcl(withheld)}`;
}

/** Does this source carry any series-level carve-out? Gate the live count on THIS, never on
 *  a size heuristic — membership is the property that makes the bounded count correct. */
export function hasCarveouts(source: string): boolean {
  const inds = (SERIES_CARVEOUTS as Record<string, readonly string[]>)[source];
  return !!inds && inds.length > 0;
}

/** Same incident: COUNT(*) WHERE source_id ran on EVERY catalog page view —
 * 2.47M rows read per call, 42.2B rows in a day. source_counts (1 row per
 * source) is populated at catalog-sync time; the live COUNT below is only the
 * fallback for a source synced before its count row exists. */
export const BROWSE_SOURCE_COUNT_CACHED = `SELECT n FROM source_counts WHERE source_id = ?`;
export const BROWSE_SOURCE_COUNT = `SELECT COUNT(*) AS n FROM series WHERE source_id = ?`;

/** Browse all series (no q, no source). Withheld ids excluded in the SQL. `series_id > ''` is true for every row;
 *  it makes every SQLite version walk the primary-key index in order and stop at LIMIT (3.50.4 plans the form
 *  without it as a full scan plus a sort; test/browseAllCount.test.ts pins the plan). */
export function browseAllSql(withheld: readonly string[] = []): string {
  const w = withheldExcl(withheld);
  const where = `${EXCL_BARE_WHERE || "WHERE 1=1"}${w} AND series_id > ''`;
  return `
SELECT series_id, source_id, title, frequency, unit, geography,
       license_id, start_date, end_date, metadata
FROM series ${where} ORDER BY series_id LIMIT ? OFFSET ?`;
}

/** The keys of browseAllSql only, for a page where the two databases meet. Bind: limit. */
export function browseAllIdsSql(withheld: readonly string[] = []): string {
  const w = withheldExcl(withheld);
  return `
SELECT series_id FROM series ${EXCL_BARE_WHERE || "WHERE 1=1"}${w} AND series_id > '' ORDER BY series_id LIMIT ?`;
}

/** The first key of a database: one seek. */
export const FIRST_ID = `SELECT MIN(series_id) AS id FROM series`;

/** The carve-out sources a user can reach at all. Their source_counts row counts carved series too, so the
 *  browse-all total leaves them out of the SUM and counts each one with browseSourceVisibleCountSql. */
export const SERVED_CARVEOUT_SOURCES: readonly string[] =
  Object.keys(SERIES_CARVEOUTS).filter((s) => !NON_REDISTRIBUTABLE.has(s) && hasCarveouts(s)).sort();

/** The browse-all total from source_counts: one row read per source. It replaced a COUNT(*) over every row of
 *  `series` in both databases, paid again for each distinct offset (the edge cache keys on the URL). There is NO
 *  whole-table fallback: when this fails or is NULL the handler answers 503, because the likeliest failure is an
 *  overloaded database and a full count is the one thing that must not be sent to it. */
export const BROWSE_ALL_COUNT_CACHED = (() => {
  const out = [...new Set([...NON_REDISTRIBUTABLE, ...SERVED_CARVEOUT_SOURCES])];
  return `SELECT SUM(n) AS n FROM source_counts${out.length ? ` WHERE source_id NOT IN (${out.map((s) => `'${s}'`).join(",")})` : ""}`;
})();

/** Every series id of one source (for /v1/bundle?source=). Mirrors _bundle.bundle. */
/** Every series id of a source, MINUS its series-level carve-outs.
 *
 * This query is what `/v1/bundle?source=` enumerates, and it was the ONE member of this family
 * that did not apply `carveoutExcl` — `browseSourceSql`, `browseSourceVisibleCountSql` and both
 * scoped search forms all do. The omission made the bundle an enumeration oracle: the per-id
 * loop in bundle.ts correctly refuses a carved id a CSV path, but the id had already been read
 * out of this result set, so it still reached the manifest — echoed in
 * `econdl:series_requested` and listed in `econdl:unresolved` with a reason naming it as gated.
 *
 * Verified live and anonymously on 2026-09-17 against a PUBLISHED carve-out, so the probe named
 * nothing protected: `/v1/bundle?ids=worldbank:FP.CPI.TOTL.ZG:AGO,...` returned that id in both
 * fields. bundle.ts:98-101 states the opposite intent in its own comment — "a series from a
 * denylisted source must never appear in a bundle manifest, even as a stable URL ... the
 * manifest itself must not advertise it" — so the code and its stated contract disagreed, and
 * the contract is the right one.
 *
 * A function, not a const, for the same reason `browseSourceSql` is: the exclusion is built from
 * SERIES_CARVEOUTS for THIS source. Sources without carve-outs get a byte-identical query.
 *
 * NOTE this narrows only the ENUMERATION. A client that names a carved id explicitly still gets
 * it back in `unresolved` with an honest reason, which matches the 451 the direct route returns
 * and discloses nothing the caller did not already hold. */
export function seriesIdsForSourceSql(source: string, withheld: readonly string[] = []): string {
  return `
SELECT series_id, CASE WHEN instr(metadata, '"year_files"') > 0 AND json_valid(metadata) THEN json_type(metadata, '$.year_files') = 'true' ELSE 0 END AS by_year FROM series WHERE source_id = ?${carveoutExcl(source)}${withheldExcl(withheld)} ORDER BY series_id`;
}

/** Kept for callers/tests that want the un-scoped shape. Prefer seriesIdsForSourceSql. */
export const SERIES_IDS_FOR_SOURCE = `
SELECT series_id FROM series WHERE source_id = ? ORDER BY series_id`;

// state.db (D1 binding `STATE`, or same DB with both tables) -----------------

/** THE CANONICAL last-updates SQL, copied verbatim from CONTRACT.md §/v1/last-updates.
 *  Runs unchanged on D1 (D1 is SQLite). 48 rows; 0 ok/no_change with null.
 *  The last four columns (2026-10-20) feed the freshness vocabulary (src/freshness.ts): the source's
 *  success-only status and stamp, and each unit's note and last attempt. Same rows, same join: the
 *  rows read do not change. */
export const LAST_UPDATES = `
SELECT u.source_id, u.unit_id, u.status, u.last_success_utc, u.upstream_vintage,
       u.last_obs_date, u.obs_count, s.cadence,
       s.status AS source_status, s.last_success_utc AS source_last_success,
       u.last_error, u.last_attempt_utc
FROM unit_state u LEFT JOIN source_state s ON s.source_id = u.source_id
ORDER BY u.source_id, u.unit_id`;

/** The unit rows /v1/sources needs for the freshness vocabulary: only the sources whose label is judged on
 *  their latest pass (src/freshness.ts needsUnits - registry `rotating: true` and `served_by: lane`), so
 *  the statement is a primary-key seek per id ((source_id, unit_id) is the key), never a scan. `n`
 *  placeholders, n <= 100 (D1's bound-variable cap, R224); the handler checks. */
export function unitFreshnessSql(n: number): string {
  if (!Number.isInteger(n) || n < 1 || n > 100) throw new Error(`unitFreshnessSql: bad id count ${n}`);
  return `SELECT source_id, unit_id, status, last_error, last_attempt_utc, last_success_utc
FROM unit_state WHERE source_id IN (${Array(n).fill("?").join(", ")}) ORDER BY source_id, unit_id`;
}

/** Freshness for ONE source's units (used to enrich series metadata last_updated). */
export const UNIT_STATE_FOR_SOURCE = `
SELECT u.source_id, u.unit_id, u.status, u.last_success_utc, u.last_obs_date,
       u.obs_count, s.cadence
FROM unit_state u LEFT JOIN source_state s ON s.source_id = u.source_id
WHERE u.source_id = ?
ORDER BY u.unit_id`;
