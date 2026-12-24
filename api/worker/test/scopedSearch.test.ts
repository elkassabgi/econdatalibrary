// node --test test/scopedSearch.test.ts
//
// A SEARCH INSIDE ONE SOURCE READS A BOUNDED NUMBER OF ROWS, AND SAYS SO WHEN IT IS NOT COMPLETE.
//
// These cases run the REAL handleCatalog and the REAL SQL on a real SQLite database with an FTS5 table, in
// which one source is small and the rest of the catalogue is full of the searched word. The oracle is the
// result set of the two engines the change replaces, computed here with the old statements.
import assert from "node:assert/strict";
import { register } from "node:module";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { handleCatalog } = await import("../src/catalog.ts");
const { matchSmall, usesFtsSyntax, words, Budget, PARTS_MATCH_CAP, PARTS_SLICE, ROWS_PER_MATCH, SEARCH_ROW_BUDGET, partPatterns, PARTS_SOURCE_MAX, SCOPED_INDEX_CAP, SMALL_SOURCE_MAX, SOURCE_WALK_CAP } = await import("../src/scopedSearch.ts");
const { isD1Overload, isFtsSyntaxError, temporarilyBusy } = await import("../src/util.ts");

const NO_WITHHELD = { ids: new Set<string>(), etag: "t", from: "store", closed: new Set<string>() };
const DDL = `CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, frequency TEXT, unit TEXT,
    geography TEXT, category TEXT, license_id TEXT, start_date TEXT, end_date TEXT, last_updated TEXT, metadata TEXT);
  CREATE INDEX idx_series_source ON series(source_id);
  CREATE TABLE source_counts (source_id TEXT PRIMARY KEY, n INTEGER);
  CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title, geography);`;
const NOISE = 25_000;        // a middle source: more matches than SCOPED_INDEX_CAP, fewer rows than SOURCE_WALK_CAP
const BIG = 52_000;          // a source above SOURCE_WALK_CAP, written after the noise
const BIG_HITS = 60;

function build(rows: Array<[string, string, string | null]>) {
  const db = new DatabaseSync(":memory:");
  db.exec(DDL);
  const s = db.prepare("INSERT INTO series (series_id, source_id, title, geography) VALUES (?,?,?,?)");
  const f = db.prepare("INSERT INTO series_fts (series_id, title, geography) VALUES (?,?,?)");
  db.exec("BEGIN");
  for (const [id, title, geo] of rows) { s.run(id, id.split(":")[0], title, geo); f.run(id, title, geo); }
  db.exec("INSERT INTO source_counts SELECT source_id, COUNT(*) FROM series GROUP BY source_id; COMMIT");
  return db;
}
const BLS: Array<[string, string, string | null]> = [
  ["tiny:CES0000000001", "Total zinnia employment (SA, thousands)", "US"],
  ["tiny:CUUR0000SA0", "CPI-U: All items, US city avg (NSA)", "US"],
  ["tiny:LNS14000000", "Unemployment rate, 16+ (SA, %)", "US"],
  ["tiny:QC1", "Prix à la consommation, Québec", "Québec"],
];
const PRIMARY = build([
  ...Array.from({ length: NOISE }, (_, i): [string, string, null] =>
    [`mid:N${String(i).padStart(6, "0")}`, `Private zinnia earnings, item ${i}`, null]),
  ...Array.from({ length: BIG }, (_, i): [string, string, null] =>
    [`large:W${String(i).padStart(6, "0")}`, i % 1000 < 1 || i > BIG - 9 ? `Rural zinnia income ${i}` : `Wealth share ${i}`, null]),
  ...BLS,
]);
const SHARD = build([["noaa:X", "Daily rain", "US"]]);

type Call = { sql: string; binds: unknown[]; rows: number; walked?: number };
function d1(db: DatabaseSync, calls: Call[]) {
  return { prepare(sql: string) {
    const all = (b: unknown[]) => { const rows = db.prepare(sql).all(...(b as never[])); calls.push({ sql, binds: b, rows: rows.length, walked: (rows[0] as { walked?: number } | undefined)?.walked }); return rows; };
    const st = (b: unknown[]) => ({ all: async () => ({ results: all(b) }), first: async () => all(b)[0] ?? null });
    return { bind: (...b: unknown[]) => st(b), ...st([]) };
  } };
}
async function ask(qs: string, supported = "mid,tiny,noaa,large") {
  const calls: Call[] = [];
  const env = { CATALOG: d1(PRIMARY, calls), CATALOG_CLIMATE: d1(SHARD, calls), SUPPORTED_SOURCES: supported };
  const r = await handleCatalog(new URL(`https://x/v1/catalog?${qs}`), env as never, NO_WITHHELD as never);
  return { status: r.status, body: await r.json() as { error?: string; note?: string; total: number; results: { series_id: string }[]; total_is_lower_bound?: boolean }, calls };
}
const isSlice = (c: Call) => /MAX\(series_id\) AS last/.test(c.sql);
const ids = (b: { results: { series_id: string }[] }) => b.results.map((x) => x.series_id);

/** What the old code answered: FTS5 joined to the source, then the LIKE pair when FTS found nothing or threw. */
function old(src: string, q: string): string[] {
  try {
    const r = PRIMARY.prepare(`SELECT s.series_id FROM series_fts f JOIN series s ON s.series_id = f.series_id
      WHERE series_fts MATCH ? AND s.source_id = ?`).all(q, src) as { series_id: string }[];
    if (r.length) return r.map((x) => x.series_id).sort();
  } catch { /* malformed */ }
  return (PRIMARY.prepare("SELECT series_id FROM series WHERE (title LIKE ? OR series_id LIKE ?) AND source_id = ?")
    .all(`%${q}%`, `%${q}%`, src) as { series_id: string }[]).map((x) => x.series_id).sort();
}

test("a small source is searched without touching the full-text index", async () => {
  const r = await ask("source=tiny&q=zinnia");
  assert.deepEqual(ids(r.body), ["tiny:CES0000000001"]);
  assert.equal(r.body.total, 1);
  assert.ok(r.calls.every((c) => !c.sql.includes("series_fts")), "the word matches 25,000 rows of another source");
  const read = r.calls.reduce((n, c) => n + c.rows, 0);
  assert.ok(read <= BLS.length + 2, `rows returned to the worker: ${read}`);
  // the plan reads the source's key range, not the table
  const small = r.calls.find((c) => /ORDER BY series_id LIMIT/.test(c.sql))!;
  const plan = (PRIMARY.prepare("EXPLAIN QUERY PLAN " + small.sql).all(...(small.binds as never[])) as { detail: string }[])
    .map((x) => x.detail).join(" | ");
  assert.match(plan, /SEARCH series USING INDEX sqlite_autoindex_series_1 \(series_id>\? AND series_id<\?\)/);
});

test("the answers for a small source are the ones the old engines gave", async () => {
  for (const q of ["zinnia", "employment total", "rate", "UNEMPLOYMENT", "US", "innia", "CUUR", "CPI-U", "quebec", "consommation", "zzzz"]) {
    const r = await ask("source=tiny&q=" + encodeURIComponent(q));
    assert.deepEqual(ids(r.body).sort(), old("tiny", q), q);
    assert.equal(r.body.total, old("tiny", q).length, q);
  }
});

test("part-words of several words are found too (the old LIKE needed them side by side)", async () => {
  assert.deepEqual(ids((await ask("source=tiny&q=unemploy%20rat")).body), ["tiny:LNS14000000"]);
  assert.deepEqual(old("tiny", "unemploy rat"), []);
});

test("a small source pages and keeps one total", async () => {
  const a = await ask("source=tiny&q=US&limit=2"), b = await ask("source=tiny&q=US&limit=2&offset=2");
  assert.equal(a.body.total, b.body.total);
  assert.equal(new Set([...ids(a.body), ...ids(b.body)]).size, a.body.total);
});

test("a middle source: a common word costs one capped index statement, then the source's own rows; the total is exact", async () => {
  const r = await ask("source=mid&q=zinnia&limit=5&offset=10");
  const fts = r.calls.filter((c) => c.sql.includes("series_fts"));
  assert.equal(fts.length, 1);
  assert.equal(fts[0].binds[3], SCOPED_INDEX_CAP + 1);
  assert.equal(r.body.results.length, 5);
  assert.equal(r.body.total, NOISE);
  assert.equal(r.body.total_is_lower_bound, undefined);
  assert.ok(NOISE > SMALL_SOURCE_MAX && NOISE > SCOPED_INDEX_CAP && NOISE < SOURCE_WALK_CAP, "control: the sizes");
  assert.deepEqual(ids(r.body), ids((await ask("source=mid&q=zinnia&limit=15")).body).slice(10), "the pages agree");
  const rare = await ask("source=mid&q=" + encodeURIComponent("item 7"));
  assert.equal(rare.body.total, 1);
  assert.equal(rare.calls.filter((c) => /ORDER BY series_id LIMIT/.test(c.sql)).length, 0, "a rare word needs no walk");
});

test("a large source: the common word is read where the source's rows sit, and the total says 'at least'", async () => {
  const r = await ask("source=large&q=zinnia");
  assert.equal(r.body.total, BIG_HITS, "the first SCOPED_INDEX_CAP matches are all of another source");
  assert.equal(r.body.total_is_lower_bound, true);
  assert.ok(ids(r.body).every((i) => i.startsWith("large:")));
  const range = r.calls.filter((c) => /rowid BETWEEN/.test(c.sql));
  assert.ok(range.length >= 1 && range.length <= 2);
  assert.ok(range.every((c) => c.rows <= BIG_HITS + 1));
  assert.ok(!r.calls.some((c) => /ORDER BY series_id LIMIT \?$/.test(c.sql)), "the source itself is not walked");
  const deep = await ask("source=large&q=zinnia&offset=100");
  assert.deepEqual([deep.status, deep.body.error], [400, "offset_too_deep"]);
});

test("a large source: complete answers stay exact; a code and a word's beginning are found; parts of words are named", async () => {
  const one = await ask("source=large&q=" + encodeURIComponent("wealth 777"));
  assert.deepEqual([one.body.total, one.body.total_is_lower_bound], [1, undefined]);
  assert.equal((await ask("source=large&q=W0000")).body.total, 100, "part of the id");
  const part = await ask("source=large&q=ealth%2077");
  assert.equal(part.body.total, Array.from({ length: BIG }, (_, i) => i).filter((i) => !(i % 1000 < 1 || i > BIG - 9)
    && `${i} w${String(i).padStart(6, "0")}`.includes("77")).length);
  assert.equal(part.body.total_is_lower_bound, undefined);
  const slices = part.calls.filter(isSlice);
  assert.equal(slices.length, Math.ceil(BIG / PARTS_SLICE), "the source once, in slices");
  assert.ok(slices.every((c) => c.binds[2] === PARTS_SLICE));
  const many = await ask("source=large&q=ealth");
  assert.equal(many.body.total_is_lower_bound, true, "more than PARTS_MATCH_CAP matches in the first slice: it stops there");
  assert.equal(many.calls.filter(isSlice).length, 1);
  assert.ok(many.body.total > PARTS_MATCH_CAP && many.body.total <= PARTS_SLICE);
  const none = await ask("source=large&q=qqqq");
  assert.deepEqual([none.body.total, none.body.note, none.body.total_is_lower_bound], [0, undefined, undefined], "an exact zero");
});

test("a source above PARTS_SOURCE_MAX is not read row by row: prefix and code are tried, and a note names what was not", async () => {
  PRIMARY.exec(`UPDATE source_counts SET n = ${PARTS_SOURCE_MAX + 1} WHERE source_id = 'large'`);
  try {
    const c = await ask("source=large&q=W0000");
    assert.deepEqual([c.body.total, c.body.total_is_lower_bound], [100, true], "a code's beginning");
    const p = await ask("source=large&q=" + encodeURIComponent("rural zinn"));
    assert.deepEqual([p.body.total, p.body.total_is_lower_bound], [BIG_HITS, true], "a word's beginning, never as complete");
    assert.match(p.body.note!, /parts of words/);
    const r = await ask("source=large&q=ealth");
    assert.equal(r.body.total, 0);
    assert.match(r.body.note!, /parts of words/);
    assert.ok(!r.calls.some(isSlice));
  } finally { PRIMARY.exec(`UPDATE source_counts SET n = ${BIG} WHERE source_id = 'large'`); }
});

test("a count that is much too small (a source that just grew): the answer is 'at least' or an error, never an exact zero", async () => {
  PRIMARY.exec("UPDATE source_counts SET n = 9 WHERE source_id = 'large'");
  try {
    const some = await ask("source=large&q=zinnia");
    assert.deepEqual([some.body.total, some.body.total_is_lower_bound], [50, true], "the rows after SOURCE_WALK_CAP are not read");
    const none = await ask("source=large&q=51900");
    assert.deepEqual([none.status, none.body.error], [400, "search_too_broad"], "the one match is after the cap");
  } finally { PRIMARY.exec(`UPDATE source_counts SET n = ${BIG} WHERE source_id = 'large'`); }
  const right = await ask("source=large&q=51900");
  assert.deepEqual(ids(right.body), ["large:W051900"], "with the right count it is found");
});

test("common words with an operator in a source that has none of them: an error, not 'no match'", async () => {
  const r = await ask("source=tiny&q=" + encodeURIComponent("private OR earnings"));
  assert.deepEqual([r.status, r.body.error], [400, "search_too_broad"]);
  assert.match(JSON.stringify(r.body), /NOT a statement that nothing matches/);
});

test("query syntax still goes to FTS5; a malformed expression is retried as plain words", async () => {
  assert.deepEqual(ids((await ask("source=tiny&q=" + encodeURIComponent("employment OR unemployment"))).body).sort(),
                   ["tiny:CES0000000001", "tiny:LNS14000000"]);
  assert.equal((await ask("source=mid&q=" + encodeURIComponent("zinnia (item 7")).then((r) => r.body)).total, 1);
  assert.equal(usesFtsSyntax("Trinidad and Tobago"), false);
  assert.equal(usesFtsSyntax("emplo*"), true);
});

test("an infix word is still found in a middle source", async () => {
  const r = await ask("source=mid&q=innia&limit=3");
  assert.equal(r.body.total, NOISE);
});

test("a global search reads at most the cap in each database and says 'at least'", async () => {
  const r = await ask("q=zinnia&limit=1");
  assert.equal(r.body.total, 10_000);
  assert.equal(r.body.total_is_lower_bound, true);
  const few = await ask("q=wealth%20777");
  assert.deepEqual([few.body.total, few.body.total_is_lower_bound], [1, undefined]);
});

test("a busy database is a 503 with Retry-After, and is not answered with more work", async () => {
  const busy = new Error("D1_ERROR: D1 DB is overloaded. Too many resources consumed within a 10 second window.");
  assert.equal(isD1Overload(busy), true);
  assert.equal(isD1Overload(new Error("D1_ERROR: fts5: syntax error near \"(\"")), false);
  assert.equal(isD1Overload(new Error("D1 down")), false);
  // the database repeats the caller's own words in these messages
  for (const w of ["reset", "timeout", "timed out", "overloaded", "D1 DB is overloaded"]) {
    const e = new Error(`D1_ERROR: no such column: ${w}: SQLITE_ERROR`);
    assert.equal(isD1Overload(e), false, w);
    assert.equal(isFtsSyntaxError(e), true, w);
    assert.equal(isD1Overload(new Error(`D1_ERROR: fts5: syntax error near "${w}": SQLITE_ERROR`)), false, w);
  }
  for (const m of ["D1_ERROR: Network connection lost.", "D1_ERROR: D1 DB storage operation exceeded timeout which caused object to be reset.",
    "D1_ERROR: D1 DB exceeded its CPU time limit and was reset.", "D1_ERROR: Too many requests queued."]) assert.equal(isD1Overload(new Error(m)), true, m);
  const r = temporarilyBusy();
  assert.equal(r.status, 503);
  assert.equal(r.headers.get("retry-after"), "10");
  assert.equal(r.headers.get("access-control-allow-origin"), "*");
  assert.match(await r.text(), /NOT a statement that nothing matches/);
  let n = 0;
  const db = { prepare: (sql: string) => ({ bind: () => ({
    first: async () => (sql.includes("source_counts") ? { n: 900_000 } : null),
    all: async () => { n++; throw busy; } }) }) };
  const env = { CATALOG: db, CATALOG_CLIMATE: db, SUPPORTED_SOURCES: "mid" };
  await assert.rejects(handleCatalog(new URL("https://x/v1/catalog?source=mid&q=x"), env as never, NO_WITHHELD as never), /overloaded/);
  assert.equal(n, 1);
  assert.equal(isFtsSyntaxError(busy), false);
  assert.equal(isFtsSyntaxError(new Error("D1_ERROR: Network connection lost.")), false);
  for (const bad of ["GDP (nominal", "covid-19", "\"open", "bogus:x", "*"]) {
    let e: unknown;
    try { PRIMARY.prepare("SELECT 1 FROM series_fts WHERE series_fts MATCH ?").all(bad); } catch (x) { e = x; }
    assert.ok(e, bad);
    assert.equal(isFtsSyntaxError(e), true, bad + ": " + (e as Error).message);
  }
});

test("one budget holds for every form of a search: what the statements may read together never passes it", async () => {
  const cost = (c: Call) => {
    if (/MATCH \?/.test(c.sql)) return ROWS_PER_MATCH * (c.sql.includes("?4") ? c.walked! : Number(c.binds[1]));
    if (isSlice(c)) return Number(c.binds[2]);
    if (/SELECT series_id, title, geography\nFROM series/.test(c.sql)) return Number(c.binds[2]);
    return 0;
  };
  PRIMARY.exec(`UPDATE source_counts SET n = ${PARTS_SOURCE_MAX} WHERE source_id = 'large'`);
  try {
    for (const src of ["", "&source=tiny", "&source=mid", "&source=large", "&source=unknown"]) {
      for (const q of ["zinnia", '"zinnia"', "zinnia OR wealth OR share", "zinnia NOT wealth", "zin* OR wea*", "wealth share zinnia", "qqqq", "ealth", "(zinnia"]) {
        const r = await ask("q=" + encodeURIComponent(q) + src);
        const read = r.calls.reduce((n, c) => n + cost(c), 0);
        assert.ok(read <= SEARCH_ROW_BUDGET, `${q}${src}: ${read}`);
        assert.ok(r.status === 200 || ["search_too_broad", "query_too_long"].includes(r.body.error!), q + src);
      }
    }
  } finally { PRIMARY.exec(`UPDATE source_counts SET n = ${BIG} WHERE source_id = 'large'`); }
  const b = new Budget();
  assert.equal(b.take(SEARCH_ROW_BUDGET), true);
  assert.equal(b.take(1), false, "control: a spent budget refuses");
  b.giveBack(5);
  assert.deepEqual([b.take(6), b.take(5), b.take(1)], [false, true, false]);
  assert.equal(partPatterns("a b c d e f g h i"), null);
});

test("a country's other names that were not looked for: never an exact zero", async () => {
  const q = "source=large&q=" + encodeURIComponent("qqqq britain");
  const all = await ask(q);
  assert.deepEqual([all.status, all.body.total, all.body.total_is_lower_bound], [200, 0, undefined], "control: with room for them, zero is exact");
  PRIMARY.exec(`UPDATE source_counts SET n = ${PARTS_SOURCE_MAX} WHERE source_id = 'large'`);
  try {
    const r = await ask(q);
    assert.deepEqual([r.status, r.body.error], [400, "search_too_broad"]);
    const plain = await ask("source=large&q=qqqq");
    assert.deepEqual([plain.status, plain.body.total], [200, 0], "control: no country in the words, nothing was left out");
  } finally { PRIMARY.exec(`UPDATE source_counts SET n = ${BIG} WHERE source_id = 'large'`); }
});

test("matchSmall and words", () => {
  assert.deepEqual(words("Québec, CPI-U 16+"), ["quebec", "cpi", "u", "16"]);
  const rows = BLS.map(([series_id, title, geography]) => ({ series_id, title, geography }));
  assert.deepEqual(matchSmall(rows, "%").map((r) => r.series_id), ["tiny:LNS14000000"], "no word characters: the text itself");
});

test("a BLS id that the table lookup leaves alone finds its own series, with and without the source", async () => {
  // Ids of 6 to 9 characters, or without a digit: each is a series with its own row (src/blsTables.ts).
  const db = build([
    ...Array.from({ length: BIG }, (_, i): [string, string, null] => [`bls:CXU${String(i).padStart(7, "0")}`, `Spending, item ${i}`, null]),
    ["bls:NDUBBLD--BBLD--", "Construction, building", null], ["bls:NDUBBLD--BBLE--", "Construction, other", null],
    ["bls:PCUAINFO-AINFO-", "Information", null], ["bls:EIUCDCANMANU", "Canada, manufacturing", null],
    ["bls:WSU001", "Work stoppages in the period", "US"], ["bls:WSU002", "Workers involved", "US"],
  ]);
  for (const q of ["WSU001", "wsu001", "bls:WSU001", "NDUBBLD--BBLD--", "bls:NDUBBLD--BBLD--", "PCUAINFO-AINFO-", "pcuainfo-ainfo-", "EIUCDCANMANU"]) {
    const want = "bls:" + q.replace(/^bls:/, "").toUpperCase();
    for (const src of ["", "&source=bls"]) {
      const calls: Call[] = [];
      const env = { CATALOG: d1(db, calls), CATALOG_CLIMATE: d1(SHARD, calls), SUPPORTED_SOURCES: "bls,noaa" };
      const r = await handleCatalog(new URL(`https://x/v1/catalog?q=${q}${src}`), env as never, NO_WITHHELD as never);
      const got = ids(await r.json() as never);
      // an id with hyphens is searched by its parts, so a neighbour can follow it
      assert.deepEqual([r.status, got[0], got.length], [200, want, q.includes("NDU") && src ? 2 : 1], q + src);
    }
  }
});
