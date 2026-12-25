// ---------------------------------------------------------------------------
// src/blsTables.ts  --  a BLS series id -> the public table that would hold it.
//
// Large BLS surveys are published as tables (tools/bls_grain.json): bls:table:<survey> holds a whole survey,
// bls:table:<survey>:<head> the series whose id starts with <head>. The length of <head> is fixed per survey, but the
// worker does not know it and does not need to: the survey is the first two characters of the id, and each possible
// head is ONE primary-key candidate. That is at most 1 + 15 seeks in one statement, never a scan.
//
// The rule names the table; it does not prove that BLS publishes the id. Every text here says so.
// ---------------------------------------------------------------------------

import type { CatalogResultRow, Env } from "./types.ts";
import { searchBareCodeSql } from "./sql.ts";
import { unknownOrReplaced } from "./replacedIds.ts";
import { dbFor, json, supportedSources } from "./util.ts";

/** The longest head in tools/bls_grain.json (tests/test_bls_publish.py holds it to this). */
export const BLS_HEAD_MAX = 15;

/** What a BLS series id looks like: two letters for the survey, then letters, digits, `_` or `-`, with a digit,
 *  10 characters or more (the ids of the table surveys are longer; `or2025` is a word, not an id). The ids of pd are shorter and hold a `#` (PDU1011#, PDUACRD#):
 *  PDU, 8 or more, with a digit, a `#` or a `_` (PDUACRDAF__).
 *  Some ids of eb hold letters only: EBU and 13 letters (EBUEDUCJRINCBXAP). */
const BLS_ID = /^(?:[A-Z]{2}(?=.*[0-9])[A-Z0-9_-]{8,48}|PDU(?=.*[0-9#_])[A-Z0-9_]{2}[A-Z0-9_#]{3,44}|EBU[A-Z]{13})$/;

/** `OEUS010000000000000000001` (with or without `bls:`) -> itself, upper case; anything else -> null. */
export function blsSeriesId(q: string): string | null {
  const id = q.trim().replace(/^bls:/i, "").toUpperCase();
  return BLS_ID.test(id) ? id : null;
}

/** Every table id that could hold the series: the whole survey, then each head. */
export function blsTableIds(id: string): string[] {
  const table = `bls:table:${id.slice(0, 2).toLowerCase()}`;
  const out = [table];
  for (let n = 1; n <= Math.min(BLS_HEAD_MAX, id.length); n++) out.push(`${table}:${id.slice(0, n)}`);
  return out;
}

/** The catalogue rows of the tables that could hold the series (normally one). `withheld` as in searchBareCodeSql. */
export async function blsTablesOf(db: D1Database, id: string, withheld: readonly string[] = []):
    Promise<CatalogResultRow[]> {
  const r = await db.prepare(searchBareCodeSql(withheld)).bind(JSON.stringify(blsTableIds(id))).all<CatalogResultRow>();
  return r.results ?? [];
}

/** The `inside_table` field of an answer: which id was asked for and which tables would hold it. */
export function insideTable(id: string, rows: readonly CatalogResultRow[]) {
  return { series_id: id, tables: rows.map((r) => r.series_id as string), detail: insideTableNote(id) };
}

/** 404 for a series id without a catalogue row; for a BLS id inside a table the answer names the table,
 *  for a retired id of another source it is the 410 of replacedIds.ts. */
export async function notFoundOrTable(env: Env, seriesId: string, withheld: readonly string[] = []): Promise<Response> {
  const id = supportedSources(env).has("bls") ? blsSeriesId(seriesId) : null;
  const rows = id ? await blsTablesOf(dbFor(env, "bls"), id, withheld) : [];
  if (!id || !rows.length) return unknownOrReplaced(seriesId, env);
  return json({ error: "not_found", series_id: seriesId, detail: insideTableNote(id),
                inside_table: insideTable(id, rows) }, 404);
}

export function insideTableNote(id: string): string {
  return `${id} has no download of its own. The table named here may hold it: ` +
         `look for the rows with series_id ${id}.`;
}
