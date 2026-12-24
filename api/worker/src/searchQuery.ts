// ---------------------------------------------------------------------------
// src/searchQuery.ts  --  what a plain query (words only) means, and which matching row comes first. No database here.
//
// A plain query is a list of groups that must ALL match, each a list of alternatives. ftsExpr() writes them for FTS5,
// matchesRow() applies them to a row in the worker; test/searchQuery.test.ts compares the two on a real FTS5 table.
//
// COUNTRIES. Many national series carry only a code: `bls:LNS14000000` is "Unemployment rate, 16+ (SA, %)" with
// geography `US`, `worldbank:NY.GDP.MKTP.CD:DEU` is "GDP (current US$) - DEU". A country word therefore also matches
// the country's other names, and its ISO codes in the GEOGRAPHY column.
//
// THE RULE: the groups only ADD rows. The words as typed are searched first and by themselves, in the way they always
// were, and every row they find stays in the answer; the other names and the singular or plural come on top.
//
// A query with FTS5 syntax (scopedSearch.ts usesFtsSyntax) does not come here: it means what FTS5 says.
// ---------------------------------------------------------------------------
import { fold, words } from "./scopedSearch.ts";

/** ISO3 -> the words people type. `U.S.` is joined to `US` first (joinInitials). */
export const COUNTRIES: Readonly<Record<string, readonly string[]>> = {
  USA: ["us", "usa", "united states", "america", "american"], GBR: ["uk", "gbr", "united kingdom", "britain", "british", "great britain"],
  NLD: ["netherlands", "nld", "dutch", "holland"], DEU: ["germany", "deu", "german"], FRA: ["france", "fra", "french"],
  ITA: ["italy", "ita", "italian"], ESP: ["spain", "esp", "spanish"], PRT: ["portugal", "prt", "portuguese"],
  BEL: ["belgium", "bel", "belgian"], AUT: ["austria", "aut", "austrian"], CHE: ["switzerland", "che", "swiss"],
  IRL: ["ireland", "irl", "irish"], GRC: ["greece", "grc", "greek"], SWE: ["sweden", "swe", "swedish"],
  NOR: ["norway", "nor", "norwegian"], DNK: ["denmark", "dnk", "danish"], FIN: ["finland", "fin", "finnish"],
  POL: ["poland", "pol", "polish"], CZE: ["czech republic", "czechia", "cze", "czech"], HUN: ["hungary", "hun", "hungarian"],
  TUR: ["turkey", "turkiye", "tur", "turkish"], RUS: ["russia", "rus", "russian"], CAN: ["canada", "can", "canadian"],
  MEX: ["mexico", "mex", "mexican"], BRA: ["brazil", "bra", "brazilian"], ARG: ["argentina", "arg"],
  CHL: ["chile", "chl"], COL: ["colombia", "col"], CHN: ["china", "chn", "chinese"], JPN: ["japan", "jpn", "japanese"],
  IND: ["india", "ind", "indian"], KOR: ["south korea", "korea", "kor", "korean"], IDN: ["indonesia", "idn"],
  AUS: ["australia", "aus", "australian"], NZL: ["new zealand", "nzl"], ZAF: ["south africa", "zaf"],
  EGY: ["egypt", "egy", "egyptian"], NGA: ["nigeria", "nga", "nigerian"], KEN: ["kenya", "ken"],
  SAU: ["saudi arabia", "sau"], ARE: ["united arab emirates", "uae", "are"], ISR: ["israel", "isr"],
};
/** The ISO 3166 two-letter codes of the same countries, matched in the geography column only. */
const ISO2: Readonly<Record<string, string>> = {
  USA: "us", GBR: "gb", NLD: "nl", DEU: "de", FRA: "fr", ITA: "it", ESP: "es", PRT: "pt", BEL: "be", AUT: "at", CHE: "ch",
  IRL: "ie", GRC: "gr", SWE: "se", NOR: "no", DNK: "dk", FIN: "fi", POL: "pl", CZE: "cz", HUN: "hu", TUR: "tr", RUS: "ru",
  CAN: "ca", MEX: "mx", BRA: "br", ARG: "ar", CHL: "cl", COL: "co", CHN: "cn", JPN: "jp", IND: "in", KOR: "kr", IDN: "id",
  AUS: "au", NZL: "nz", ZAF: "za", EGY: "eg", NGA: "ng", KEN: "ke", SAU: "sa", ARE: "ae", ISR: "il",
};
/** Three-letter codes that are also English words: only the country's name counts. */
const NOT_A_CODE = new Set(["can", "are", "che", "nor", "fin", "col", "ind"]);
/** Every way to name a country, longest first (`south korea` before `korea`). */
export const COUNTRY_NAMES: ReadonlyArray<readonly [string, string]> = Object.entries(COUNTRIES)
  .flatMap(([iso, names]): Array<[string, string]> => names.filter((n) => !NOT_A_CODE.has(n)).map((n) => [n, iso]))
  .sort((a, b) => b[0].length - a[0].length);
const COUNTRY_BY_NAME = new Map(COUNTRY_NAMES);

/** `U.S.` and `U.K.` tokenize to single letters; join them first. */
export function joinInitials(q: string): string {
  return q.replace(/\bU\.\s?S\.(\s?A\.)?/gi, "US").replace(/\bU\.\s?K\.?/gi, "UK");
}

/** One way to satisfy a group: these words side by side in the title or the geography. */
interface Alt { words: string[]; geo?: boolean }
export interface Plain {
  /** every group must match */
  groups: Alt[][];
  /** the typed words that are not a country, for ranking */
  topic: string[];
  /** ISO3 of the named countries */
  countries: string[];
}

/** Words as groups; null when q has no word characters. */
export function parsePlain(q: string): Plain | null {
  const run = words(joinInitials(q)), groups: Alt[][] = [], topic: string[] = [], countries = new Set<string>();
  for (let i = 0; i < run.length;) {
    let used = 0;
    for (const n of [3, 2, 1]) {
      const name = run.slice(i, i + n).join(" "), iso = i + n <= run.length ? COUNTRY_BY_NAME.get(name) : undefined;
      if (iso) { groups.push(countryGroup(name, iso)); countries.add(iso); used = n; break; }
    }
    if (!used) { groups.push([{ words: [run[i]] }]); topic.push(run[i]); used = 1; }
    i += used;
  }
  return groups.length ? { groups, topic, countries: [...countries] } : null;
}

function countryGroup(typed: string, iso: string): Alt[] {
  const names = new Set([typed, COUNTRIES[iso].find((n) => n.length > 3) ?? typed]);
  // The word `us` only when it was typed: it is also in every title with "US$".
  if (iso === "USA") { names.add("u s"); names.add("usa"); }
  if (iso === "GBR") { names.add("u k"); names.add("uk"); }
  return [...[...names].map((n) => ({ words: n.split(" ") })),
          { words: [iso.toLowerCase()], geo: true }, { words: [ISO2[iso]], geo: true }];
}

/** The same query with the singular and the plural of each topic word: the retry for a query that matched nothing
 *  (`house prices` / "House price index"). null when it would change nothing. */
export function relaxPlurals(p: Plain): Plain | null {
  let changed = false;
  const groups = p.groups.map((g) => {
    if (g.length !== 1 || g[0].geo || g[0].words.length !== 1) return g;
    const w = g[0].words[0];
    if (!/^[a-z]{3,}$/.test(w)) return g;
    changed = true;
    const other = w.endsWith("ies") ? w.slice(0, -3) + "y" : w.endsWith("s") ? w.slice(0, -1) : w + "s";
    return [...g, { words: [other] }];
  });
  return changed ? { ...p, groups } : null;
}

/** The expression that adds the other names of the named countries; null when no country is named. `typed`: what was
 *  searched already, when that walk was complete, so that the limit of this one is not spent on the same rows. */
export function otherNamesExpr(p: Plain, typed: string | null): string | null {
  if (!p.countries.length) return null;
  return typed ? `(${ftsExpr(p)}) NOT (${typed})` : ftsExpr(p);
}

const lit = (a: Alt) => `${a.geo ? "geography : " : ""}"${a.words.join(" ")}"`;
/** The groups as an FTS5 expression. Every word is quoted and holds only word characters, so it always parses. */
export function ftsExpr(p: Plain): string {
  return p.groups.map((g) => (g.length === 1 ? lit(g[0]) : `(${g.map(lit).join(" OR ")})`)).join(" AND ");
}

const hasPhrase = (text: readonly string[], w: readonly string[]) =>
  text.some((_, i) => w.every((x, k) => text[i + k] === x));
export interface MatchRow { series_id: string; title: string | null; geography: string | null; end_date?: string | null }

/** Does this row match the query, by FTS5's rule (whole words, side by side for a phrase, within one column)? */
export function matchesRow(p: Plain, title: readonly string[], geo: readonly string[]): boolean {
  return p.groups.every((g) => g.some((a) => (!a.geo && hasPhrase(title, a.words)) || hasPhrase(geo, a.words)));
}

/** Words that say little about which series is meant. */
export const FILLER: ReadonlySet<string> = new Set(["the", "of", "in", "for", "a", "and", "to", "data", "series", "time",
  "rate", "rates", "level", "annual", "yearly", "monthly", "quarterly", "daily", "historical", "history", "total", "s"]);

/** Publishers whose series are the usual reference for their subject: the tie between two equal titles. */
const REFERENCE = new Set(["abs", "bea", "bis", "bls", "boc", "boe", "bundesbank", "ecb", "eia", "eurostat", "fed_board",
  "fhfa", "imf_weo", "nyfed", "oecd", "ons_uk", "penn_world_table", "rba", "riksbank", "snb", "treasury", "undp_hdr",
  "un_wpp", "worldbank", "worldbank_wdi"]);

/** Order matching rows best first. A title that says what was asked and little else comes first: the score is the
 *  share of the title's words that the query names, plus the query's words standing side by side, the named country
 *  being the row's own geography, and a reference publisher; minus a pair of countries (a bilateral row) and data
 *  that ended years ago. `hints` (searchHints.ts) are the usual series for a known question and lead when they
 *  match. Ties keep the order given, so every page of one search is cut from the same list. */
export function rank<T extends MatchRow>(rows: readonly T[], p: Plain, hints: readonly string[],
    thisYear = new Date().getUTCFullYear()): T[] {
  const hint = new Map(hints.map((id, i) => [id, i]));
  const names = new Set(p.countries.flatMap((c) => COUNTRIES[c].flatMap((n) => n.split(" "))));
  const codes = new Set(p.countries.flatMap((c) => [c.toLowerCase(), ISO2[c], ...COUNTRIES[c]]));
  const topic = [...new Set(p.topic)];
  const known = new Map<string, boolean>();   // the same words return in thousands of titles
  const asked = (w: string): boolean => {
    let v = known.get(w);
    if (v === undefined) known.set(w, v = names.has(w) || topic.some((q) => w === q || (q.length > 3 && w.startsWith(q))));
    return v;
  };
  const one = (r: T): number => {
    const h = hint.get(r.series_id);
    if (h !== undefined) return 1000 - h;
    let title = r.title ?? "";
    if (title.includes("U")) title = joinInitials(title).replaceAll("US$", "USD");   // a currency is no country
    const t = words(title), once = new Set(t);
    let said = 0;
    for (const w of once) if (asked(w)) said++;
    let s = t.length ? 6 * (said / once.size) : 0;
    if (p.topic.length > 1 && hasPhrase(t, p.topic)) s += 2;
    if (topic.length && t[0] === topic[0]) s += 1;
    if (p.countries.length) {
      if (codes.has(fold(r.geography))) s += 2;
      else if (t.some((w) => names.has(w))) s += 1;
    }
    if (REFERENCE.has(r.series_id.slice(0, r.series_id.indexOf(":")))) s += 1;
    if (title.includes("→") || title.includes("->")) s -= 3;
    const y = Number((r.end_date ?? "").slice(0, 4));
    if (y && y < thisYear - 4) s -= 2;
    return s;
  };
  return rows.map((r, i) => ({ r, i, s: one(r) })).sort((a, b) => b.s - a.s || a.i - b.i).map((x) => x.r);
}
