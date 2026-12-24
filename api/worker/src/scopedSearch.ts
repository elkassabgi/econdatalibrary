// ---------------------------------------------------------------------------
// src/scopedSearch.ts  --  the pure half of a search INSIDE one source (?source=X&q=...).
//
// series_fts holds the titles of every source and cannot be entered by source, so a search inside one source must not
// be a join of the two: its cost would follow the word, not the source (2026-12-23).
//
// A source of at most SMALL_SOURCE_MAX rows is therefore read by its primary-key range (its own rows,
// nothing else) and matched here. The rule is the one the two SQL engines applied: FTS5 first (every word
// of q is a word of the title or the geography, case and accents ignored), then part-words, in the title,
// the geography or the id.
// ---------------------------------------------------------------------------
import { matchesRow, parsePlain, type MatchRow } from "./searchQuery.ts";

/** Largest source matched in the worker. 238 of 321 served sources hold at most this many series
 *  (catalog/served_facts.json, 2026-11-18). */
export const SMALL_SOURCE_MAX = 10_000;
/** The most rows of a source that are matched in the worker. */
export const SOURCE_WALK_CAP = 50_000;
/** Largest source whose rows the last resort (parts of words) reads in the database. In a larger one a search finds whole
 *  words, a code's beginning and the beginning of the last word. */
export const PARTS_SOURCE_MAX = 400_000;
/** The rows that one statement of it reads. */
export const PARTS_SLICE = 20_000;
/** A parts-of-words search stops after the slice in which it has more matches than this. */
export const PARTS_MATCH_CAP = 10_000;
/** The most matches of the words, over all sources, that one statement reads to find those of one source. */
export const SCOPED_INDEX_CAP = 20_000;

/** THE UPPER LIMIT OF ONE SEARCH, whatever its form: the rows that all of its searching statements may read together,
 *  as D1 counts them (meta.rows_read). Every statement of catalog.ts's search paths asks `Budget.take` for its own
 *  worst case BEFORE it runs, and does not run when that is refused; the answer then says that it is incomplete. The rows
 *  of the page itself and of the end dates the ranking looks up (3 for each of up to 500 series, each) come on top. */
export const SEARCH_ROW_BUDGET = 500_000;
/** Rows that D1 counts for one match walked, measured on a full-size catalogue: 5 (index entry, its content row, the two reads of
 *  the list, the series' row). */
export const ROWS_PER_MATCH = 5;
export class Budget {
  private left = SEARCH_ROW_BUDGET;
  /** true, and the rows are set aside; false when they are not there. */
  take(rows: number): boolean {
    if (rows > this.left) return false;
    this.left -= rows;
    return true;
  }
  /** Is there room for this many rows? Sets nothing aside. */
  fits(rows: number): boolean { return rows <= this.left; }
  /** Rows that were set aside and that the statement did not need. */
  giveBack(rows: number): void { this.left += Math.max(0, rows); }
}

export type SmallRow = MatchRow;

const ASCII = /^[\x00-\x7f]*$/;
/** Lower case, accents removed: what FTS5's unicode61 tokenizer compares. */
export function fold(s: string | null | undefined): string {
  if (ASCII.test(s ?? "")) return (s ?? "").toLowerCase();   // most titles: no accents to remove
  return (s ?? "").normalize("NFD").replace(/\p{M}+/gu, "").toLowerCase();
}

export function words(s: string | null | undefined): string[] {
  const t = fold(s?.replace(/[—–]/g, " "));   // a dash separates words, and without it most titles are plain ASCII
  return (ASCII.test(t) ? t.match(/[a-z0-9]+/g) : t.match(/[\p{L}\p{N}]+/gu)) ?? [];
}

/** FTS5 query syntax a caller may rely on (a phrase, a prefix star, a boolean operator): left to FTS5. */
export function usesFtsSyntax(q: string): boolean {
  return /["*]|(^|\s)(AND|OR|NOT)(\s|$)|\bNEAR\s*\(|\b(title|geography)\s*:/.test(q);
}

/** What one search may ask for. FTS5 merges the lists of every word that starts with a prefix BEFORE the first match, which
 *  no LIMIT bounds, so a prefix needs PREFIX_MIN letters and a search has few of them. null: the search is allowed. */
const PREFIX_MIN = 3, PREFIXES_MAX = 2, WORDS_MAX = 32, CHARS_MAX = 500;
export function refuseQuery(q: string): { error: string; detail: string } | null {
  if (q.length > CHARS_MAX || words(q).length > WORDS_MAX) {
    return { error: "query_too_long", detail: `a search takes up to ${WORDS_MAX} words and ${CHARS_MAX} characters` };
  }
  const stars = [...q.matchAll(/([\p{L}\p{N}_]+|"[^"]*")\s*\*/gu)];
  if (stars.some((m) => [...(words(m[1]).pop() ?? "")].length < PREFIX_MIN)) {
    return { error: "prefix_too_short", detail: `a prefix search (word*) needs at least ${PREFIX_MIN} characters before the star` };
  }
  if (stars.length > PREFIXES_MAX) return { error: "query_too_long", detail: `a search takes up to ${PREFIXES_MAX} prefixes (word*)` };
  return null;
}

/** The `rows` that q matches, in the order given: every word anywhere in the title or the geography, else parts of
 *  words; and with both the rows that name the country in another way (searchQuery.ts). */
export function matchSmall<T extends SmallRow>(rows: readonly T[], q: string): T[] {
  const terms = words(q), plain = parsePlain(q);
  if (!plain) {
    const raw = q.trim().toLowerCase();
    return rows.filter((r) => (r.title ?? "").toLowerCase().includes(raw)
      || r.series_id.toLowerCase().includes(raw));
  }
  const whole = new Set<T>(), other = new Set<T>();
  for (const r of rows) {
    const title = words(r.title), geo = words(r.geography);
    if (terms.every((t) => title.includes(t) || geo.includes(t))) whole.add(r);
    else if (plain.countries.length && matchesRow(plain, title, geo)) other.add(r);
  }
  if (whole.size) return rows.filter((r) => whole.has(r) || other.has(r));
  return rows.filter((r) => {
    const text = `${fold(r.title)} ${fold(r.geography)} ${fold(r.series_id)}`;
    return other.has(r) || terms.every((t) => text.includes(t));
  });
}

/** The LIKE patterns of a parts-of-words search; null when q cannot be one: no word, or more than D1 takes (a pattern
 *  has at most 50 bytes). */
export function partPatterns(q: string): string[] | null {
  const parts = q.match(/[\p{L}\p{N}]+/gu) ?? [];
  const bytes = new TextEncoder();
  return parts.length && parts.length <= 8 && parts.every((p) => bytes.encode(p).length <= 48) ? parts.map((p) => `%${p}%`) : null;
}
