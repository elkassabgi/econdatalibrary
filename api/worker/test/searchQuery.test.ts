// node --test test/searchQuery.test.ts
// What a plain query means and which row comes first (src/searchQuery.ts): the two engines agree on a real FTS5 table,
// and the REAL handleCatalog puts the usual series of an obvious search on top.
import assert from "node:assert/strict";
import { register } from "node:module";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { parsePlain, ftsExpr, matchesRow, relaxPlurals, rank } = await import("../src/searchQuery.ts");
const { fold, words } = await import("../src/scopedSearch.ts");
const { handleCatalog, ftsPrefixQuery, ftsTermsQuery } = await import("../src/catalog.ts");

const ROWS: Array<[string, string, string | null, string?]> = [
  ["gapminder:u:pri", "Aged 15 24 Unemployment Rate Percent - Puerto Rico (US)", null],
  ["gapminder:u:usa", "Aged 15 24 Unemployment Rate Percent - United States", null],
  ["bls:LNS14000000", "Unemployment rate, 16+ (SA, %)", "US"],
  ["bundesbank:X", "Gross value added, GDP, Germany, chemical industry, chain index, seasonally adjusted", "DE"],
  ["dots:T1", "Trade share of GDP Germany → France", null],
  ["old:GDP", "GDP Germany", "DEU", "1998-12-31"],
  ["penn_world_table:rgdpe:DEU", "Expenditure-side real GDP at chained PPPs - Germany", "DEU"],
  ["worldbank:NY.GDP.MKTP.CD:DEU", "GDP (current US$) - DEU", "DEU"],
  ["worldbank:NY.GDP.MKTP.CD:FRA", "GDP (current US$) - FRA", "FRA"],
  ["eia:C", "U.S. Crude Oil Stocks", null],
  ["fhfa:H", "House price index - United States", "USA"],
  ["ons_uk:H", "House price index, United Kingdom", "GB"],
  ["wid:de", "Income share, de facto population", null],
  ["cbs:N", "Consumer prices, Nederland", "NL"],
  ["x:KOR", "GDP growth", "KR"],
  ["x:PRK", "GDP growth, North Korea", "KP"],
  ["x:BR", "População residente, Québec", null],
];
const DDL = `CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, frequency TEXT, unit TEXT,
    geography TEXT, category TEXT, license_id TEXT, start_date TEXT, end_date TEXT, last_updated TEXT, metadata TEXT);
  CREATE TABLE source_counts (source_id TEXT PRIMARY KEY, n INTEGER);
  CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title, geography);`;
function build(rows: typeof ROWS) {
  const db = new DatabaseSync(":memory:");
  db.exec(DDL);
  for (const [id, title, geo, end] of rows) {
    db.prepare("INSERT INTO series (series_id, source_id, title, geography, end_date) VALUES (?,?,?,?,?)").run(id, id.split(":")[0], title, geo, end ?? "2026-10-01");
    db.prepare("INSERT INTO series_fts (series_id, title, geography) VALUES (?,?,?)").run(id, title, geo);
  }
  return db;
}
const DB = build(ROWS), SHARD = build([["noaa:X", "Daily rain", null]]);
const d1 = (db: DatabaseSync, log: string[] = []) => ({ prepare(sql: string) {
  log.push(sql);
  const all = (b: unknown[]) => db.prepare(sql).all(...(b as never[]));
  const st = (b: unknown[]) => ({ all: async () => ({ results: all(b) }), first: async () => all(b)[0] ?? null });
  return { bind: (...b: unknown[]) => st(b), ...st([]) };
} });
async function ids(qs: string, db = DB, bigIs = 0) {
  if (bigIs) db.prepare("INSERT INTO source_counts VALUES ('big', ?)").run(bigIs);
  const log: string[] = [];
  const env = { CATALOG: d1(db, log), CATALOG_CLIMATE: d1(SHARD, log), SUPPORTED_SOURCES: ["big", ...new Set(ROWS.map((r) => r[0].split(":")[0])), "noaa"].join() };
  const wh = { ids: new Set<string>(), etag: "t", from: "store", closed: new Set<string>() };
  const r = await handleCatalog(new URL(`https://x/v1/catalog?${qs}`), env as never, wh as never);
  const b = await r.json() as { total: number; total_is_lower_bound?: boolean; results: { series_id: string }[] };
  return { log, status: r.status, total: b.total, cut: b.total_is_lower_bound === true, ids: b.results.map((x) => x.series_id) };
}

test("FTS5 and the worker's own matching find the same rows", () => {
  let hits = 0;
  for (const q of ["US unemployment rate", "U.S. unemployment", "GDP Germany", "german gdp", "united states", "house prices", "UK house price",
    "de", "netherlands prices", "south korea gdp", "north korea gdp", "korea gdp growth", "quebec", "POPULAÇÃO", "16+", "gdp (current",
    "united kingdom house price index", "france gdp germany", "trade → france", "america", "United States crude oil", "US GDP"]) {
    for (const p of [parsePlain(q)!, relaxPlurals(parsePlain(q)!)]) {
      if (!p) continue;
      const fts = DB.prepare("SELECT series_id FROM series_fts WHERE series_fts MATCH ? ORDER BY rowid").all(ftsExpr(p)).map((r) => r.series_id);
      assert.deepEqual(ROWS.filter((r) => matchesRow(p, words(r[1]), words(r[2]))).map((r) => r[0]), fts, q);
      hits += fts.length;
    }
  }
  assert.ok(hits > 40, "control: they are not equal because both are empty");
  for (const q of ["", "(( ))", "!!"]) assert.equal(parsePlain(q), null);
});

test("a country finds its other names and its codes, the codes only as a geography", async () => {
  const p = parsePlain("GDP Germany")!;
  assert.deepEqual([p.topic, p.countries], [["gdp"], ["DEU"]]);
  assert.ok((await ids("q=GDP+Germany")).ids.includes("worldbank:NY.GDP.MKTP.CD:DEU"));
  assert.ok(!(await ids("q=Germany+population")).ids.includes("wid:de"), "`de` in a title is no country");
  assert.deepEqual((await ids("q=can+gdp")).ids, [], "`can` is a word, not Canada");
});

test("a currency is no country", async () => {
  assert.deepEqual((await ids("q=GDP+United+States")).ids, [], "US$ in the title of another country's GDP");
  assert.deepEqual((await ids("q=United+States+crude+oil")).ids, ["eia:C"], "U.S. is the United States");
  assert.deepEqual((await ids("q=US+crude+oil")).ids, ["eia:C"]);
});

test("the obvious series comes first, over all sources and inside one", async () => {
  assert.equal((await ids("q=US+unemployment+rate")).ids[0], "bls:LNS14000000");
  const g = await ids("q=GDP+Germany");
  assert.equal(g.ids[0], "worldbank:NY.GDP.MKTP.CD:DEU");
  assert.equal(g.ids.at(-1), "dots:T1", "a pair of countries comes last");
  assert.ok(g.ids.indexOf("old:GDP") > 0, "data that ended years ago does not lead");
  assert.deepEqual([g.total, new Set(g.ids).size], [5, 5], "the order changed, the set did not");
  assert.deepEqual((await ids("q=GDP+Germany&source=worldbank")).ids, ["worldbank:NY.GDP.MKTP.CD:DEU"]);
  assert.equal((await ids("q=UK+house+prices")).ids[0], "ons_uk:H", "singular for plural when the words as typed find nothing");
});

test("inside a source above the size that is read whole, the index gives the words and the end dates are looked up", async () => {
  const many = Array.from({ length: 700 }, (_, i): (typeof ROWS)[number] => [`big:${String(i).padStart(4, "0")}`, "Wheat price", null, i < 600 ? "1990-12-31" : "2026-10-01"]);
  const got = await ids("q=wheat+price&source=big&limit=500", build(many), 60_000);
  assert.deepEqual([got.total, new Set(got.ids).size], [700, 500]);
  assert.ok(got.log.some((s) => s.includes("json_each") && !s.includes("metadata")), "the dates were asked for");
  assert.ok(!got.log.some((s) => /MATCH/.test(s) && /s\.(title|geography|end_date)/.test(s)), "no row of series for each match");
  const small = await ids("q=wheat+price&source=big&limit=500", build(many.slice(400)), 60_000);
  assert.deepEqual([small.total, small.ids[0], small.ids[100]], [300, "big:0600", "big:0400"], "series that go on come before those that ended");
});

test("pages of one search are cut from one list", async () => {
  const whole = (await ids("q=gdp")).ids, parts: string[] = [];
  for (let o = 0; o < whole.length; o += 2) parts.push(...(await ids(`q=gdp&limit=2&offset=${o}`)).ids);
  assert.ok(whole.length > 5);
  assert.deepEqual(parts, whole);
});

/** Every page of one search. */
async function every(qs: string, db: DatabaseSync) {
  const got: string[] = [];
  let r = await ids(qs + "&limit=500", db);
  const { cut, total } = r;
  while (r.ids.length) { got.push(...r.ids); if (got.length >= total) break; r = await ids(`${qs}&limit=500&offset=${got.length}`, db); }
  assert.equal(new Set(got).size, got.length, "no id twice");
  assert.equal(got.length, total);
  return { ids: new Set(got), cut };
}

test("the names of a country, the plural and the order never cost a match: what the words alone find is in the answer", async () => {
  const rows: typeof ROWS = [...ROWS,
    ["x:HI", "जनसंख्या हिन्दी", null], ["x:EL", "ΟΔΌΣ", null], ["x:RU", "Валовой внутренний продукт", "RUS"],
    ["x:I1", "Industry output", null], ["x:I2", "Indus river flow", null], ["x:I3", "Industrial production, Germany", "DEU"],
    ["x:T1", "Transport prices", null], ["x:T2", "Trans fats", null],
    ["x:K1", "Exports", "Korea, South"], ["x:K2", "South Africa exports to Korea", null], ["x:U1", "Exports of the States, united", null],
    ["x:C1", "GDP of a country known as DEU", null]];
  const db = build(rows);
  const find = (expr: string): string[] => db.prepare("SELECT series_id i FROM series_fts WHERE series_fts MATCH ?").all(expr).map((r) => String(r.i));
  /** The search without this file: the query as typed, else as quoted words, else the last word as a prefix. */
  const wordsAlone = (q: string): string[] => {
    let got: string[] = [];
    try { got = find(q); } catch { got = find(ftsTermsQuery(q)!); }
    const prefix = got.length ? null : ftsPrefixQuery(q);
    return prefix ? find(prefix) : got;
  };
  /** The same inside a small source. */
  const inSource = (q: string): string[] => {
    const mine = rows.filter((r) => r[0].startsWith("x:")), w = words(q);
    const whole = mine.filter((r) => w.every((t) => words(r[1]).includes(t) || words(r[2]).includes(t)));
    return (whole.length ? whole : mine.filter((r) => w.every((t) => `${fold(r[1])} ${fold(r[2])} ${fold(r[0])}`.includes(t)))).map((r) => r[0]);
  };
  let seen = 0;
  for (const q of ["हिन्दी", "ΟΔΌΣ", "внутренний", "indu", "indus", "tran", "trans", "south korea exports", "exports south korea", "united states exports",
    "GDP Germany", "germany gdp", "german industrial production", "house prices", "house pric", "UK house price", "U.S. crude oil", "us unemployment rate",
    "DEU", "deu gdp", "gdp (current", "population", "populacao", "Québec", "korea", "france", "expo", "zzzz"]) {
    for (const [scope, old] of [["", wordsAlone(q)], ["&source=x", inSource(q)]] as const) {
      const now = await every("q=" + encodeURIComponent(q) + scope, db);
      assert.deepEqual(old.filter((id) => !now.ids.has(id)), [], `${q}${scope}: a match is lost`);
      assert.ok(!now.cut);
      seen += old.length;
    }
  }
  assert.ok(seen > 60, `control: the words alone found something (${seen})`);
});

test("a country with very many rows under its other names: the limit of that walk costs no match of the typed words", async () => {
  const many = Array.from({ length: 10_050 }, (_, i): (typeof ROWS)[number] => [`big:${i}`, "Exports", "US"]);
  const typed = Array.from({ length: 30 }, (_, i): (typeof ROWS)[number] => [`x:${i}`, "Exports, United States", null]);
  const now = await every("q=united+states+exports", build([...many, ...typed]));
  assert.ok(now.cut, "said, because not all of the other rows are there");
  assert.deepEqual(typed.filter((r) => !now.ids.has(r[0])), []);
  assert.equal(now.ids.size, 10_000 + 30);
});

test("rank keeps every row, and equal rows keep their order", () => {
  const rows = [3, 1, 2].map((n) => ({ series_id: `a:${n}`, title: "same title", geography: null }));
  assert.deepEqual(rank(rows, parsePlain("same")!, []).map((r) => r.series_id), ["a:3", "a:1", "a:2"]);
  assert.equal(rank(rows, parsePlain("same")!, ["a:2"])[0].series_id, "a:2");
});

test("FTS5 syntax keeps FTS5's own meaning", async () => {
  assert.deepEqual((await ids("q=" + encodeURIComponent('"GDP Germany"'))).ids.sort(), ["bundesbank:X", "dots:T1", "old:GDP"]);
  assert.deepEqual((await ids("q=" + encodeURIComponent("geography:DEU NOT expenditure"))).ids.sort(), ["old:GDP", "worldbank:NY.GDP.MKTP.CD:DEU"]);
});
