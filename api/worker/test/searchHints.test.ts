// node --test test/searchHints.test.ts
// The usual series for a common question (src/searchHints.ts), through the REAL handleCatalog on real SQLite.
import assert from "node:assert/strict";
import { register } from "node:module";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { handleCatalog } = await import("../src/catalog.ts");
const { supportedSources } = await import("../src/util.ts");
const { hintIds, HINTS, MAX_HINTS } = await import("../src/searchHints.ts");

const DDL = `CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, frequency TEXT, unit TEXT,
    geography TEXT, category TEXT, license_id TEXT, start_date TEXT, end_date TEXT, last_updated TEXT, metadata TEXT);
  CREATE TABLE source_counts (source_id TEXT PRIMARY KEY, n INTEGER);
  CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title, geography);`;
function build(rows: Array<[string, string]>) {
  const db = new DatabaseSync(":memory:");
  db.exec(DDL);
  for (const [id, title] of rows) {
    db.prepare("INSERT INTO series (series_id, source_id, title) VALUES (?,?,?)").run(id, id.split(":")[0], title);
    db.prepare("INSERT INTO series_fts (series_id, title) VALUES (?,?)").run(id, title);
  }
  return db;
}
const PRIMARY = build([
  ["bls:CES0000000001", "Total nonfarm employment (SA, thousands)"],
  ["cbs_nl:86141ENG", "Consumer prices; CPI 2025=100, index and rates of change"],
  ["imf_weo:PCPIPCH:NLD", "Inflation rate, average consumer prices - Netherlands"],
  ["fed_board:H6:M2.M", "M2; Seasonally adjusted"],
  ["nb:M2", "M2 money supply, Norway"],
]);
const SHARD = build([["noaa:X", "Daily rain"]]);
const d1 = (db: DatabaseSync, log: string[]) => ({ prepare(sql: string) {
  const all = (b: unknown[]) => { log.push(sql); return db.prepare(sql).all(...(b as never[])); };
  const st = (b: unknown[]) => ({ all: async () => ({ results: all(b) }), first: async () => all(b)[0] ?? null });
  return { bind: (...b: unknown[]) => st(b), ...st([]) };
} });
async function ask(qs: string, withheldIds: string[] = [], supported = "bls,cbs_nl,imf_weo,fed_board,nb,noaa") {
  const log: string[] = [];
  const env = { CATALOG: d1(PRIMARY, log), CATALOG_CLIMATE: d1(SHARD, log), SUPPORTED_SOURCES: supported };
  const wh = { ids: new Set(withheldIds), etag: "t", from: "store", closed: new Set<string>() };
  const r = await handleCatalog(new URL(`https://x/v1/catalog?${qs}`), env as never, wh as never);
  const b = await r.json() as { total: number; results: { series_id: string }[]; suggested?: { series_id: string }[] };
  return { ...b, log, hint: b.suggested?.map((x) => x.series_id) };
}

test("the searches that failed on 2026-12-23 name the usual series", () => {
  for (const [q, id] of [
    ["nonfarm payrolls", "bls:CES0000000001"], ["Dutch inflation", "cbs_nl:86141ENG"],
    ["Netherlands consumer price index", "cbs_nl:86141ENG"], ["M2 money supply", "fed_board:H6:M2.M"],
    ["Bank of England bank rate", "boe:IUDBEDR"], ["federal funds rate", "fed_board:H15:RIFSPFF_N.M"],
    ["10-year treasury yield", "fed_board:H15:RIFLGFCY10_N.M"], ["government debt to GDP", "worldbank_wdi:GC.DOD.TOTL.GD.ZS"],
    ["Japan population", "imf_weo:LP:JPN"], ["China exports", "worldbank_wdi:NE.EXP.GNFS.CD"], ["oil price", "eia:PET.RBRTE.D"],
    ["natural gas price", "eia:NG.RNGWHHD.D"], ["Penn World Table TFP", "penn_world_table:rtfpna:USA"],
    ["U.S. unemployment rate", "bls:LNS14000000"], ["GDP Germany", "worldbank:NY.GDP.MKTP.CD:DEU"],
    ["south korea gdp growth", "imf_weo:NGDP_RPCH:KOR"],
  ]) assert.ok(hintIds(q).includes(id), `${q} -> ${hintIds(q)}`);
});

test("a query that is not known whole gets no suggestion", () => {
  for (const q of ["youth unemployment Germany", "unemployment", "Germany", "GDP Germany France", "UK house prices",
    "gdp deflator", "core inflation", "palm oil price", "food bank", "", "!!", "bls:CES0000000001", "can inflation persist",
    "north korea gdp", "new mexico population", "west germany gdp", "american samoa population", "british columbia gdp"]) {
    assert.deepEqual(hintIds(q), [], q);
  }
});

test("a suggestion is added; results and total stay as they were", async () => {
  const r = await ask("q=Dutch+inflation");
  assert.deepEqual(r.hint, ["cbs_nl:86141ENG", "imf_weo:PCPIPCH:NLD"]); // 86144ENG is not in this catalogue: not shown
  assert.deepEqual([r.total, r.results.map((x) => x.series_id)], [1, ["imf_weo:PCPIPCH:NLD"]], "only what the words match");
  const p = await ask("q=nonfarm+payrolls");
  assert.deepEqual([p.total, p.results, p.hint], [0, [], ["bls:CES0000000001"]]);
  const m = await ask("q=M2+money+supply");
  assert.deepEqual(m.hint, ["fed_board:H6:M2.M"]);
  assert.deepEqual(m.results.map((x) => x.series_id), ["nb:M2"]);
  assert.equal(m.total, 1);
});

test("no field, and no extra statement, when there is nothing to suggest", async () => {
  const none = await ask("q=rain");
  assert.ok(!("suggested" in none));
  assert.equal(none.log.filter((s) => s.includes("json_each")).length, 1, "the page itself");
  for (const qs of ["q=nonfarm+payrolls&source=bls", "q=nonfarm+payrolls&offset=50"]) assert.ok(!("suggested" in await ask(qs)), qs);
});

test("a withheld series and an unserved source are never suggested", async () => {
  assert.equal((await ask("q=nonfarm+payrolls", ["bls:CES0000000001"])).hint, undefined);
  assert.equal((await ask("q=nonfarm+payrolls", [], "cbs_nl,noaa")).hint, undefined);
  assert.deepEqual((await ask("q=nonfarm+payrolls")).hint, ["bls:CES0000000001"], "control");
});

test("every listed id is of a served source and within the bound", () => {
  const served = supportedSources({} as never); // the committed list
  assert.ok(served.size > 100 && !served.has("no_such_source"), "control");
  for (const h of HINTS) for (const ids of [...Object.values(h.by ?? {}), h.none ?? []]) {
    assert.ok(ids.length <= MAX_HINTS);
    for (const id of ids) assert.ok(served.has(id.split(":")[0]), id);
  }
});
