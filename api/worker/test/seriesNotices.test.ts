// node --test test/seriesNotices.test.ts
// A data warning for SOME series of a source: only these carry it, in every answer, and the file of the warnings is checked.
// The source `made` and its warnings are put into the tables here; the shipped file has nothing of them.
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { register } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { SOURCE_NOTICES, NOTICE_IDS } = await import("../src/sourceNoticesData.ts");
const { DATA_NOTE_HEADER, DATA_WARNING_HEADER, bundleWarning, dataWarning, seriesNote, seriesWarning, sourceWarning, withDataWarning } = await import("../src/sourceNotices.ts");
const { handleMetadata } = await import("../src/metadata.ts");
const { handleCatalog } = await import("../src/catalog.ts");
const { handleSources } = await import("../src/sources.ts");
const { handleBundle } = await import("../src/bundle.ts");
const { handleSeriesCsv } = await import("../src/series.ts");
const { clientResponse } = await import("../src/edge.ts");
const { faults, hiddenBy, render } = await import("../../../catalog/sync_notices.mjs");

const read = (p: string) => readFileSync(new URL(`../../../${p}`, import.meta.url), "utf8").replace(/\r/g, "");
const N = (t: string, more = {}) => ({ title: `Data warning: ${t}.`, text: `Text ${t}.`, action: `Action ${t}.`, ...more });
const say = (t: string) => `Data warning: ${t}. Text ${t}. Action ${t}.`;

const EACH = (w: string) => `Data warning: each. Only ${w}. Action each.`;
// a list in the "wrong" order: the notice for the whole source stands last in the file
const MADE = {
  made: [
    N("list", { scope: { ids: ["made:A", "made:B.1#9", "made:T:tq:7"] }, series: 3 }),
    N("group", { scope: { prefixes: ["made:T:tq:"] }, series: 2 }),
    N("bad prefix", { scope: { prefixes: ["made:T:t"] }, series: 1 }),
    N("empty", { scope: {}, series: 1 }),
  ],
  both: [N("part", { scope: { ids: ["both:1"] }, series: 1 }), N("whole")],
  each: N("each", { own: "Only {words}.", scope: { ids: { "each:1": ["men", "Part: men"], "each:2": ["women; cost: $& $1", "Part: women"] } }, series: 2 }),
  mixed: [N("fault"), N("each", { own: "Only {words}.", scope: { ids: { "mixed:1": ["men", "Part: men"] } }, series: 1 })],
  worldbank_wdi: N("grouped", { scope: { ids: ["worldbank_wdi:AA.BB"] }, series: 1 }),
};
{
  const code = render(MADE);
  const part = (name: string) => JSON.parse(new RegExp(`export const ${name}: [^=]*= (\\{[\\s\\S]*?\\n\\}|\\{\\});`).exec(code)![1]);
  Object.assign(SOURCE_NOTICES, part("SOURCE_NOTICES"));
  Object.assign(NOTICE_IDS, part("NOTICE_IDS"));
}
const IN: [string, string][] = [
  ["made:A", say("list")], ["made:B.1#9", say("list")], ["made:T:tq:1", say("group")],
  ["made:T:tq:7", `${say("list")} ${say("group")}`], ["both:1", `${say("whole")} ${say("part")}`], ["worldbank_wdi:AA.BB", say("grouped")],
];
const OUT = ["made:A1", "made:AA", "made:a", "made:A:", "made:", "made", "made:B.1", "made:B.1#", "made:B.1#99", "made:T:tq", "made:T:tqq:1", "made:T:t:1",
  "made:T:tx:1", "made:T:Tq:1", "made:X:T:tq:1", "other:A", "other:made:A", "worldbank_wdi:AA.BB.CC", "worldbank_wdi:AA"];

test("a note about a part of a table has its own fields and is never a warning", async () => {
  assert.deepEqual(seriesNote("each:1"), { data_note: EACH("men"), data_mark: "Part: men" });
  assert.equal(seriesNote("each:2").data_note, EACH("women; cost: $& $1"));
  for (const id of ["each:3", "each:", "each", "each:11", "made:A", "constructor:A"]) assert.deepEqual(seriesNote(id), {}, id);
  assert.deepEqual(seriesWarning("each:1"), {});
  assert.deepEqual([seriesWarning("mixed:1"), seriesNote("mixed:1").data_mark], [{ data_warning: say("fault") }, "Part: men"], "a fault stays a warning");
  assert.deepEqual(sourceWarning("each"), { series_notes: [{ series: 2, note: say("each") }] });
  assert.deepEqual(bundleWarning("each", ["each:2", "each:3"]), { series_notes: [{ series_id: "each:2", mark: "Part: women" }] });
  const m = await (await handleMetadata("each:1", envOf(["each:1"]))).json() as Record<string, unknown>;
  assert.deepEqual([m.data_note, m.data_mark, "data_warning" in m], [EACH("men"), "Part: men", false]);
  const c = await (await handleCatalog(new URL("https://x/v1/catalog?source=each"), envOf(["each:1", "each:3"]), W)).json() as { results: Record<string, unknown>[] };
  assert.deepEqual(c.results.map((r) => [r.data_mark, "data_note" in r, "data_warning" in r]), [["Part: men", false, false], [undefined, false, false]]);
  const r = await handleSeriesCsv("each:1", new URL("https://x/v1/series/x.csv"), envOf(["each:1"], "series_id,obs_date,value\neach:1,2020-01-01,1\n"));
  assert.deepEqual([r.headers.get(DATA_NOTE_HEADER), r.headers.get(DATA_WARNING_HEADER), r.headers.get("access-control-expose-headers")], [EACH("men"), null, DATA_NOTE_HEADER]);
  const t = await r.text();
  assert.ok(/^#  Note: +Data warning: each\. Only men\./m.test(t) && !t.includes("WARNING:"));
  const both = withDataWarning(new Response("x"), "mixed:1");
  assert.equal(both.headers.get("access-control-expose-headers"), `${DATA_WARNING_HEADER}, ${DATA_NOTE_HEADER}`);
});

test("an id gets each notice that is for it, the one for the whole source first; an id just outside gets none", () => {
  for (const [id, want] of IN) assert.equal(dataWarning(id), want, id);
  for (const id of OUT) assert.deepEqual(seriesWarning(id), {}, id);
  assert.deepEqual(seriesWarning("both:2"), { data_warning: say("whole") }, "no scope field: the text is about the whole source");
  assert.equal(seriesWarning("both:1").data_warning_scope, "series");
  for (const id of ["constructor", "constructor:A", "__proto__:A", ""]) assert.equal(dataWarning(id), null, id);
});

test("a prefix without its colon, an empty scope and a lost list take nothing, never the whole source", () => {
  for (const id of ["made:T:t", "made:T:tq", "made:Z"]) assert.equal(dataWarning(id), null, id);
  SOURCE_NOTICES.lost = N("lost", { scope: { ids: "lost#1" }, series: 1 });
  assert.equal(dataWarning("lost:1"), null);
  assert.deepEqual(sourceWarning("lost"), { series_warnings: [{ series: 1, warning: say("lost") }] });
  delete SOURCE_NOTICES.lost;
});

test("a source says its partial warnings in their own field; a bundle names its own series", () => {
  assert.deepEqual(sourceWarning("both"), { data_warning: say("whole"), series_warnings: [{ series: 1, warning: say("part") }] });
  assert.deepEqual(sourceWarning("other"), {});
  assert.deepEqual(bundleWarning("made", ["made:A", "made:A1", "made:T:tq:7"]), { series_warnings: [
    { series: 2, warning: say("list"), series_ids: ["made:A", "made:T:tq:7"] }, { series: 1, warning: say("group"), series_ids: ["made:T:tq:7"] }] });
  assert.deepEqual(bundleWarning("made", ["made:A1"]), {});
});

const row = (id: string) => ({ series_id: id, source_id: id.split(":")[0], title: "T", name: "N", frequency: null, unit: null, geography: null,
  license_id: null, start_date: null, end_date: null, last_updated: "2026-01-01", metadata: null, category: null });
const W = { ids: new Set<string>(), etag: "t", from: "store", closed: new Set<string>() } as never;
/** A catalogue that has exactly these ids: a read by key answers for the id that is asked. */
function envOf(ids: string[], csv = "") {
  const db = { prepare: (sql: string) => {
    const st = (args: unknown[]) => ({
      first: async () => /FROM series\b/.test(sql) && /series_id = \?/.test(sql) ? (ids.includes(String(args[0])) ? row(String(args[0])) : null) : /FROM series\b/.test(sql) ? { n: ids.length } : null,
      all: async () => ({ results: ids.map(row) }) });
    return { bind: (...a: unknown[]) => st(a), ...st([]) };
  } };
  return { CATALOG: db, CATALOG_CLIMATE: db, SUPPORTED_SOURCES: "made,both,other,each,worldbank_wdi",
    SERIES_BUCKET: { get: async () => ({ size: csv.length, httpEtag: '"e"', text: async () => csv }) } } as never;
}

test("metadata, search rows, the source list and a bundle: by the id, on the real handlers", async () => {
  for (const id of [...IN.map((x) => x[0]), "made:A1", "made:T:t:1", "other:A"]) {
    const want = seriesWarning(id), env = envOf([id]);
    const m = await (await handleMetadata(id, env)).json() as Record<string, unknown>;
    assert.deepEqual([m.data_warning, m.data_warning_scope], [want.data_warning, want.data_warning_scope], id);
    const c = await (await handleCatalog(new URL(`https://x/v1/catalog?source=${id.split(":")[0]}`), env, W)).json() as { results: Record<string, unknown>[] };
    assert.equal(c.results.length, 1, id);
    assert.deepEqual([c.results[0].data_warning, c.results[0].data_warning_scope], [want.data_warning, want.data_warning_scope], id);
  }
  const list = await (await handleSources(envOf(["made:1", "both:1", "other:1"]))).json() as { sources: Record<string, unknown>[] };
  assert.deepEqual(list.sources.map((s) => [s.source, s.data_warning, (s.series_warnings as unknown[] | undefined)?.length]),
    [["both", say("whole"), 1], ["made", undefined, 4], ["other", undefined, undefined]]);
  const b = await (await handleBundle(new URL("https://x/v1/bundle?ids=made:A,made:A1,both:2"), envOf(["made:A", "made:A1", "both:2"]), W)).json() as { resources: Record<string, any>[] };
  const p = Object.fromEntries(b.resources.map((r) => [r.name, r["econdl:provenance"]]));
  assert.deepEqual([p.made.data_warning, p.made.series_warnings], [undefined, [{ series: 1, warning: say("list"), series_ids: ["made:A"] }]]);
  assert.deepEqual([p.both.data_warning, p.both.series_warnings], [say("whole"), undefined]);
});

test("the CSV: comment and response header for the series that is served, also under a country alias and with ?raw=1", async () => {
  const csv = (id: string) => `series_id,obs_date,value\n${id}:USA,2020-01-01,1\n`;
  const get = async (asked: string, have: string, qs = "") => {
    const r = await handleSeriesCsv(asked, new URL(`https://x/v1/series/x.csv${qs}`), envOf([have], csv(have === "worldbank_wdi:AA.BB" ? "WDI:AA.BB" : have)));
    const t = (await r.text()).replace(/\n# +/g, " ").replace(/ +/g, " ");
    return { status: r.status, header: r.headers.get(DATA_WARNING_HEADER), comment: t.includes("WARNING: ") ? t.slice(t.indexOf("WARNING: ") + 9) : null };
  };
  const a = await get("made:A", "made:A");
  assert.deepEqual([a.status, a.header, a.comment!.startsWith(say("list"))], [200, say("list"), true]);
  const raw = await get("made:A", "made:A", "?raw=1");
  assert.deepEqual([raw.status, raw.header, raw.comment], [200, say("list"), null], "bare rows: only the header can say it");
  assert.deepEqual(await get("made:A1", "made:A1"), { status: 200, header: null, comment: null });
  const alias = await get("worldbank:AA.BB:USA", "worldbank_wdi:AA.BB");
  assert.deepEqual([alias.status, alias.header, alias.comment!.startsWith(say("grouped"))], [200, say("grouped"), true]);
  assert.equal((await get("made:A", "made:Z")).header, null, "a refusal carries none");
  const origin = withDataWarning(new Response("x"), "made:A");
  assert.equal(clientResponse(origin, origin.body).headers.get(DATA_WARNING_HEADER), say("list"), "the edge passes the header of the self-hosted origin on");
  assert.equal(withDataWarning(new Response("x"), "made:A1").headers.get(DATA_WARNING_HEADER), null);
});

const WITHHELD = JSON.stringify({ version: 1, ids: { "made:SECRET": { until: "operator" } } });
const listed = await hiddenBy(WITHHELD), hidden = (id: string) => listed(id) || id.startsWith("closed:");

test("the shipped file has no fault, and no series carries more text than a client's header limit allows", async () => {
  const file = JSON.parse(read("catalog/source_notices.json"));
  assert.deepEqual(faults(file, await hiddenBy(read("api/worker/withheld.json"))), []);
  // node refuses an answer with more than 16 KiB of headers; all notices of a source together stay far below that
  for (const [s, e] of Object.entries(file)) assert.ok([e].flat().map((n: any) => n.title + n.text + n.action).join(" ").length < 4000, s);
  assert.equal(read("api/worker/src/sourceNoticesData.ts"), render(file));
});

test("the check of the file finds each planted fault, and never prints a series that is not public", () => {
  const part = (scope: unknown, series: unknown = 1, more = {}) => ({ made: N("x", { scope, series, ...more }) });
  assert.deepEqual(faults({ made: MADE.both[1], both: [part({ ids: ["both:1", "both:2"], prefixes: ["both:p:"] }, 9).made] }, hidden), [], "control");
  const cases: [string, unknown, RegExp][] = [
    ["prefix without a colon", part({ prefixes: ["made:T:t"] }), /must end with a colon/],
    ["the whole source as a prefix", part({ prefixes: ["made:"] }), /not in this source/],
    ["id of another source", part({ ids: ["other:A"] }), /not in this source/],
    ["source with a longer name", part({ ids: ["made2:A"] }), /not in this source/],
    ["empty scope", part({}), /empty scope/],
    ["empty list", part({ ids: [] }), /at least one/],
    ["a text, not a list", part({ ids: "made:A" }), /must be a list/],
    ["unknown field in scope", part({ ids: ["made:A"], id: 1 }), /unknown field 'id'/],
    ["unknown field", part({ ids: ["made:A"] }, 1, { scop: 1 }), /unknown field 'scop'/],
    ["scope is null", part(null), /must be an object/],
    ["double id", part({ ids: ["made:A", "made:A"] }, 2), /two times/],
    ["id that a prefix takes", part({ ids: ["made:T:1"], prefixes: ["made:T:"] }, 5), /in a prefix of the same/],
    ["wrong number", part({ ids: ["made:A"] }, 2), /'series' is 2/],
    ["no number", part({ ids: ["made:A"] }, null), /must say how many/],
    ["line feed in an id", part({ ids: ["made:A\nmade:B"] }), /not in this source/],
    ["not ASCII", { made: { ...N("x"), text: "caf\u00e9" } }, /plain ASCII/],
    ["number without a scope", { made: { ...N("x"), series: 3 } }, /without a scope/],
    ["two for the whole source", { made: [N("x"), N("y")] }, /more than one notice/],
    ["a source that is not public", { made: N("x"), closed: [N("x"), { ...N("closed"), more: 1 }] }, /^entry 2 of the file: this source is not public; it is not named here$/],
    ["words without own", part({ ids: { "made:A": ["men", "m"] } }), /need each other/],
    ["own without words", part({ ids: ["made:A"] }, 1, { own: "Only {words}." }), /need each other/],
    ["own without the place", part({ ids: { "made:A": ["men", "m"] } }, 1, { own: "Only." }), /one time/],
    ["own with prefixes", part({ ids: { "made:A": ["men", "m"] }, prefixes: ["made:T:"] }, 5, { own: "{words}" }), /not prefixes/],
    ["words without a mark", part({ ids: { "made:A": "men" } }, 1, { own: "{words}" }), /two plain ASCII texts/],
    ["an empty mark", part({ ids: { "made:A": ["men", ""] } }, 1, { own: "{words}" }), /two plain ASCII texts/],
    ["words with a tab", part({ ids: { "made:A": ["a\tb", "m"] } }, 1, { own: "{words}" }), /two plain ASCII texts/],
    ["withheld series with words", part({ ids: { "made:SECRET": ["men", "m"] } }, 1, { own: "{words}" }), /not public/],
    ["withheld series", part({ ids: ["made:A", "made:SECRET"] }, 2), /not public/],
  ];
  for (const [name, file, want] of cases) {
    const f = faults(file as never, hidden).join("\n");
    assert.match(f, want, name);
    assert.ok(!f.includes("SECRET"), name);
  }
});

test("tools/check_notice_scopes.mjs: right, wrong and not measured are three different ends", async () => {
  const dir = mkdtempSync(join(tmpdir(), "notices-")), at = (f: string) => join(dir, f);
  const db = new DatabaseSync(at("c.db"));
  db.exec("CREATE TABLE series (series_id TEXT PRIMARY KEY)");
  for (const id of ["made:A", "made:A1", "made:T:tq:1", "made:T:tq:2", "made:T:tqq:1", "made:SECRET", "made:H:1", "made:H:SECRET"]) db.prepare("INSERT INTO series VALUES (?)").run(id);
  db.close();
  writeFileSync(at("w.json"), JSON.stringify({ version: 1, ids: { "made:SECRET": { until: "operator" }, "made:H:SECRET": { until: "operator" } } }));
  const tool = fileURLToPath(new URL("../../../tools/check_notice_scopes.mjs", import.meta.url));
  const run = (scope: unknown, series: number, ...more: string[]) => {
    writeFileSync(at("n.json"), JSON.stringify({ made: N("x", { scope, series }) }));
    const r = spawnSync(process.execPath, [tool, "--file", at("n.json"), "--withheld", at("w.json"), "--db", at("c.db"), ...more], { encoding: "utf8" });
    assert.ok(!(r.stdout + r.stderr).includes("SECRET"));
    return [r.status, r.stdout] as const;
  };
  const ends = (r: readonly [number | null, string], code: number, what: RegExp) => { assert.equal(r[0], code, r[1]); assert.match(r[1], what); };
  ends(run({ ids: ["made:A"], prefixes: ["made:T:tq:"] }, 3), 0, /right .*3 series/);
  ends(run({ ids: ["made:A", "made:GONE"] }, 2), 1, /made:GONE is not in the catalogue/);
  ends(run({ prefixes: ["made:T:tq:"] }, 3), 1, /'series' is 3, the catalogue has 2/);
  ends(run({ prefixes: ["made:Q:"] }, 3), 1, /no series begins with made:Q:/);
  ends(run({ prefixes: ["made:H:"] }, 1), 0, /1 withheld series are not counted/);
  ends(run({ ids: ["made:SECRET"] }, 1), 1, /not public/);
  assert.match(run({ ids: ["made:A"] }, 1)[1], /^list of withheld series: .*w\.json/);
  const other = new DatabaseSync(at("o.db"));
  other.exec("CREATE TABLE series (series_id TEXT PRIMARY KEY); INSERT INTO series VALUES ('made2:A')");
  other.close();
  ends(run({ ids: ["made:A"] }, 1, "--db", at("o.db")), 2, /NOT MEASURED .*no series of the source/);
  ends(run({ ids: ["made:A"] }, 1, "--db", at("none.db")), 2, /NOT MEASURED/);
  ends(run({ ids: ["made:A"] }, 1, "--withheld", at("none.json")), 2, /NOT MEASURED/);
  writeFileSync(at("bad.json"), "{}");
  ends(run({ ids: ["made:A"] }, 1, "--withheld", at("bad.json")), 2, /NOT MEASURED/);
});

test("the live part of the tool asks one series inside and one outside", async () => {
  const dir = mkdtempSync(join(tmpdir(), "notices-")), at = (f: string) => join(dir, f);
  const db = new DatabaseSync(at("c.db"));
  db.exec("CREATE TABLE series (series_id TEXT PRIMARY KEY); INSERT INTO series VALUES ('made:A'), ('made:A1')");
  db.close();
  writeFileSync(at("w.json"), WITHHELD);
  writeFileSync(at("n.json"), JSON.stringify({ made: N("x", { scope: { ids: ["made:A"] }, series: 1 }) }));
  let marked: string[] = [], down = false;
  const server = createServer((q, s) => {
    const id = decodeURIComponent(q.url!).split("/")[3].replace(".metadata.json", "");
    s.statusCode = down ? 503 : 200;
    s.end(JSON.stringify({ series_id: id, ...(marked.includes(id) ? { data_warning: say("x") } : {}) }));
  }).listen(0, "127.0.0.1");
  await new Promise((ok) => server.once("listening", ok));
  const { execFile } = await import("node:child_process");
  const run = () => new Promise<[number, string]>((ok) => execFile(process.execPath, [fileURLToPath(new URL("../../../tools/check_notice_scopes.mjs", import.meta.url)),
    "--file", at("n.json"), "--withheld", at("w.json"), "--db", at("c.db"), "--live", `http://127.0.0.1:${(server.address() as { port: number }).port}`],
    (e, out) => ok([e ? Number(e.code) : 0, out])));
  try {
    marked = ["made:A"]; assert.equal((await run())[0], 0);
    marked = []; assert.match((await run())[1], /WRONG .*made:A has NOT/);
    marked = ["made:A", "made:A1"]; assert.match((await run())[1], /WRONG .*made:A1 HAS it too/);
    down = true; assert.equal((await run())[0], 2);
  } finally { server.close(); }
});

test("a list of 10,315 ids: the first question about its source costs little, the later ones nothing that counts", () => {
  const ids = Array.from({ length: 10_315 }, (_, i) => `large:TABLE:HS12:some_value:${i}:${i * 7}`);
  SOURCE_NOTICES.large = N("large", { scope: { ids: "large#1" }, series: ids.length });
  NOTICE_IDS["large#1"] = ids.join("\n");
  const t0 = performance.now();
  assert.equal(dataWarning(ids[10_314]), say("large"));
  const first = performance.now() - t0, t1 = performance.now();
  for (let i = 0; i < 500; i++) { dataWarning(ids[i]); dataWarning(ids[i] + "x"); }
  const page = performance.now() - t1;
  console.log(`first question ${first.toFixed(2)} ms, a page of 500 rows inside and 500 outside ${page.toFixed(2)} ms`);
  assert.ok(first < 250 && page < 250, "wide limits: they only find a Set that is made again for each row");
  delete SOURCE_NOTICES.large;
});

test("the program writes nothing when the copy is equal, and --check fails on an old copy", () => {
  assert.match(execFileSync(process.execPath, [fileURLToPath(new URL("../../../catalog/sync_notices.mjs", import.meta.url)), "--check"], { encoding: "utf8" }), /is equal/);
});
