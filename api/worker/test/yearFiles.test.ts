// node --test test/yearFiles.test.ts
//
// A table that is given in one file for each year (src/yearFiles.ts): the REAL handlers on a real SQLite database and a
// bucket in memory. `ONE` is the control: a table with one file, for which nothing changes.
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { register } from "node:module";
import { DatabaseSync } from "node:sqlite";
import { gzipSync } from "node:zlib";
import { test } from "node:test";
import { CSV_HEADER, STREAM_MIN_BYTES } from "../src/csvStream.ts";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { handleSeriesCsv } = await import("../src/series.ts");
const { handleMetadata } = await import("../src/metadata.ts");
const { handleBundle } = await import("../src/bundle.ts");
const { YEAR_MARK, fileKey, fileName, hasYearFiles, listKey, readList, yearText } = await import("../src/yearFiles.ts");

const BIG = "scb:HA:Big(1)", ONE = "scb:HA:One", V1 = "20261224a1", V2 = "20261225b2";
const PATH = `/v1/series/${encodeURIComponent(BIG)}`;
const db = new DatabaseSync(":memory:");
db.exec(`CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, frequency TEXT, unit TEXT, geography TEXT,
    category TEXT, license_id TEXT, start_date TEXT, end_date TEXT, last_updated TEXT, metadata TEXT);
  CREATE TABLE source (source_id TEXT PRIMARY KEY, name TEXT, homepage TEXT, license_id TEXT, attribution TEXT, terms_url TEXT);
  INSERT INTO source VALUES ('scb', 'Statistics Sweden', 'https://www.scb.se', 'cc0', 'Source: Statistics Sweden', NULL);
  CREATE TABLE license (license_id TEXT PRIMARY KEY, name TEXT, reservable INTEGER, commercial_ok INTEGER, attribution_required INTEGER,
    no_modify INTEGER, url TEXT);
  INSERT INTO license VALUES ('cc0', 'CC0', 1, 1, 0, 0, NULL);`);
const ins = db.prepare("INSERT INTO series VALUES (?, 'scb', 'A table', NULL, NULL, NULL, NULL, 'cc0', '2000-01-01', '2026-01-01', '2026-12-24', ?)");
ins.run(BIG, '{"year_files": true, "description": "x"}');
ins.run(ONE, '{"description": "speaks of \\"year_files\\" in a text"}');

type File = Record<string, unknown> & { year: string; version: string; rows: number };
const file = (year: string, version: string, rows: number, more: Record<string, unknown> = {}): File => ({
  year, version, rows, bytes: 10, sha256: "a".repeat(64), first_date: year === "none" ? null : `${year}-01-01`,
  last_date: year === "none" ? null : `${year}-12-01`, ...more });
const body = (year: string, rows: number, tag: string) => CSV_HEADER + "\n" +
  Array.from({ length: rows }, (_, i) => `k${i}=${tag},${year}-${String(i % 12 + 1).padStart(2, "0")}-01,${i}.5`).join("\n") + "\n";

const store = new Map<string, Uint8Array | string>();
const put = (key: string, text: string, gz = false) => store.set(key, gz ? gzipSync(text) : text);
const FILES = [file("2023", V1, 12), file("2024", V2, 30000),
  file("2025", V2, 5, { month: "01", first_date: "2025-01-01", last_date: "2025-01-01" }),
  file("2025", V2, 4, { month: "02", piece: 1, first_date: "2025-02-01", last_date: "2025-02-01", first_key: "a", last_key: "m" }),
  file("2025", V2, 3, { month: "02", piece: 2, first_date: "2025-02-01", last_date: "2025-02-01", first_key: "n", last_key: "z" }), file("none", V2, 2)];
/** A list whose sums and dates are those of its files, so that a test of a fault has that fault only. */
const listOf = (files: File[], more: Record<string, unknown> = {}) => {
  const days = files.flatMap((f) => [f.first_date, f.last_date] as string[]).filter(Boolean).sort();
  return { series_id: BIG, version: V2, rows: files.reduce((n, f) => n + f.rows, 0), start_date: days[0] ?? null, end_date: days.at(-1) ?? null, files, ...more };
};
const LIST = listOf(FILES);
function fill(list: unknown = LIST): void {
  store.clear();
  put(`series/${encodeURIComponent(BIG).replace("(", "%28").replace(")", "%29")}.csv`, body("1999", 12, "THE_OLD_ONE_FILE"));
  put(`series/${encodeURIComponent(ONE)}.csv`, body("2023", 12, "one") + body("2024", 12, "one").split("\n").slice(1).join("\n"));
  for (const f of FILES) put(fileKey(BIG, f as never), body(f.year === "none" ? "2000" : f.year, f.rows, `${f.year}${f.month ?? ""}${f.piece ?? ""}`), true);
  if (list !== null) put(listKey(BIG), typeof list === "string" ? list : JSON.stringify(list));
}
const reads: string[] = [];
const bucket = { get: async (key: string, o?: { range?: { offset: number; length: number } }) => {
  reads.push(key);
  const v = store.get(key);
  if (v === undefined) return null;
  const all = typeof v === "string" ? new TextEncoder().encode(v) : v;
  const b = o?.range ? all.subarray(o.range.offset, o.range.offset + o.range.length) : all;
  return { size: all.length, etag: "e", httpEtag: '"e"', httpMetadata: typeof v === "string" ? {} : { contentEncoding: "gzip" }, customMetadata: {},
           body: new Blob([b as never]).stream(), arrayBuffer: async () => b.slice().buffer, text: async () => new TextDecoder().decode(b) };
} };   // no head(): the self-hosted bucket has none
const d1 = { prepare: (q: string) => ({ bind: (...b: unknown[]) => {
  const run = () => /unit_state/.test(q) ? [] : db.prepare(q).all(...(b as never[]));
  return { all: async () => ({ results: run() }), first: async () => run()[0] ?? null };
} }) };
const env = { CATALOG: d1, CATALOG_CLIMATE: d1, SERIES_BUCKET: bucket, SUPPORTED_SOURCES: "scb" } as never;
async function ask(id: string, query = "") {
  reads.length = 0;
  const r = await handleSeriesCsv(id, new URL(`https://x/v1/series/${encodeURIComponent(id)}.csv${query}`), env, undefined, undefined);
  const raw = new Uint8Array(await r.arrayBuffer());
  const { gunzipSync } = await import("node:zlib");
  const text = new TextDecoder().decode(r.headers.get("content-encoding") === "gzip" ? gunzipSync(raw) : raw);
  return { status: r.status, text, headers: r.headers, json: () => JSON.parse(text) as Record<string, never> };
}
const rows = (t: string) => t.split("\n").filter((l) => /^k\d/.test(l));

test("the mark: only true counts, and a word in another text is no mark", () => {
  assert.equal(hasYearFiles({ metadata: '{"year_files": true}' }), true);
  for (const m of [null, "", '{"year_files": false}', '{"year_files": 1}', '{"a": "\\"year_files\\""}', '{"year_files": true']) assert.equal(hasYearFiles({ metadata: m }), false, String(m));
});

test("without a year: 400 with the text and the address of the list; never the old one file", async () => {
  fill();
  for (const q of ["", "?raw=1", "?format=full"]) {
    const r = await ask(BIG, q), j = r.json() as Record<string, string>;
    assert.deepEqual([r.status, j.error, j.years_url], [400, "table_in_years", `${PATH}.metadata.json`], q);
    assert.match(j.detail, /^This table has 30,026 rows\..* 6 files.*every row that we have of this table\. Add \?year=2025/);
    assert.equal(r.headers.get("cache-control"), "no-store");
    assert.deepEqual(reads, [listKey(BIG)], "the old object is not read");
  }
});

test("a year: that file and no other; small ones as text, large ones as the stored bytes", async () => {
  fill();
  const small = await ask(BIG, "?year=2023&raw=1");
  assert.deepEqual([small.status, rows(small.text).length, rows(small.text).every((l) => l.includes("=2023,2023-"))], [200, 12, true]);
  assert.ok((store.get(fileKey(BIG, FILES[1] as never)) as Uint8Array).length < STREAM_MIN_BYTES * 4);
  const large = await ask(BIG, "?year=2024");
  assert.deepEqual([large.status, rows(large.text).length], [200, 30000]);
  const none = await ask(BIG, "?year=none&raw=1");
  assert.deepEqual([none.status, rows(none.text).length], [200, 2]);
  assert.match((await ask(BIG, "?year=2023")).text, /DATA CITATION[\s\S]*Statistics Sweden/, "the credit stands in the file");
});

test("each file says that it is a part: in its head, and in a header when the head is left out", async () => {
  fill();
  const cases: [string, RegExp][] = [["year=2023", /^only year 2023\. This is not the whole table/], ["year=2024", /^only year 2024\. /],
    ["year=2025&month=02&piece=2", /^only year 2025, month 02, piece 2\. /], ["year=none", /^only the rows without a date\. /], [`year=2023&v=${V1}`, /^only year 2023\. /],
    ["from=2023-03-01&to=2023-05-31", /^only year 2023, and of it only the dates from 2023-03-01 to 2023-05-31\. /]];
  for (const [q, words] of cases) {
    const bare = await ask(BIG, `?${q}&raw=1`), said = bare.headers.get("x-econdl-part") ?? "";
    assert.match(said, words, q);
    assert.match(bare.headers.get("access-control-expose-headers") ?? "", /x-econdl-part/);
    assert.ok(bare.text.startsWith(CSV_HEADER), "raw stays bare");
    const r = await ask(BIG, `?${q}`);
    if (r.headers.get("x-econdl-citation-omitted") === null) assert.ok(r.text.includes(`#  Part:      ${said}\n`), q);
    else assert.equal(r.headers.get("x-econdl-part"), said, "a large file without a head has the header");
  }
  for (const q of ["", "?year=2024", "?raw=1"]) { const r = await ask(ONE, q); assert.deepEqual([r.headers.get("x-econdl-part"), r.text.includes("Part:")], [null, false], "control: one file"); }
});

test("a year in several files: 400 that names them, then month and piece choose one", async () => {
  fill();
  const r = await ask(BIG, "?year=2025"), j = r.json() as unknown as { error: string; files: { csv_url: string }[] };
  assert.deepEqual([r.status, j.error, j.files.length], [400, "table_in_years", 3]);
  assert.equal((await ask(BIG, "?year=2025&month=02")).status, 400);
  assert.equal(rows((await ask(BIG, "?year=2025&month=01&raw=1")).text).length, 5);
  assert.equal(rows((await ask(BIG, "?year=2025&month=02&piece=2&raw=1")).text).length, 3);
  for (const f of j.files) assert.equal((await ask(BIG, f.csv_url.slice(f.csv_url.indexOf("?")))).status, 200, f.csv_url);
});

test("a version in the address: the same file during an update, and 410 when it is gone", async () => {
  fill();
  const old = { year: "2023", version: "20261201zz" };
  put(fileKey(BIG, old), body("2023", 7, "before"), true);
  assert.equal(rows((await ask(BIG, "?year=2023&v=20261201zz&raw=1")).text).length, 7);
  assert.equal(rows((await ask(BIG, `?year=2023&v=${V1}&raw=1`)).text).length, 12);
  const r = await ask(BIG, "?year=2023&v=20261130yy");
  assert.deepEqual([r.status, (r.json() as Record<string, string>).error], [410, "file_replaced"]);
});

test("wrong requests are refused with a reason", async () => {
  fill();
  const cases: [string, number, string][] = [["?year=2019", 404, "year_not_found"], ["?year=2023&month=05", 404, "year_not_found"], ["?year=23", 400, "bad_request"],
    ["?year=2023&month=13", 400, "bad_request"], ["?month=01", 400, "bad_request"], ["?year=2023&piece=0", 400, "bad_request"],
    ["?year=2023&v=../../x", 400, "bad_request"], ["?year=2023&from=2023-01-01", 400, "bad_request"]];
  for (const [q, status, error] of cases) {
    const r = await ask(BIG, q);
    assert.deepEqual([r.status, (r.json() as Record<string, string>).error], [status, error], q);
  }
});

test("from and to: answered inside one file, else 400 with the files; no joined answer", async () => {
  fill();
  const one = await ask(BIG, "?from=2023-03-01&to=2023-05-31&raw=1");
  assert.deepEqual([one.status, rows(one.text).length], [200, 3]);
  const two = await ask(BIG, "?from=2023-03-01&to=2024-05-31");
  assert.deepEqual([two.status, (two.json() as unknown as { files: unknown[] }).files.length], [400, 2]);
  assert.equal((await ask(BIG, "?from=2010-01-01&to=2010-12-31")).status, 502);
});

test("a list that is absent, broken or does not agree with itself is not used", async () => {
  const [a, b, jan, p1, p2, none] = FILES, year = file("2025", V2, 12), feb = file("2025", V2, 7, { month: "02", first_date: "2025-02-01", last_date: "2025-02-01" });
  const good = [[a], [a, year], [a, jan, feb], [jan, p1, p2, none], [{ ...a, piece: 1 }, { ...a, piece: 2 }], [none]];
  for (const files of good) { fill(listOf(files)); assert.ok(await readList(BIG, env), "control: " + JSON.stringify(files.map((f) => [f.year, f.month, f.piece]))); }
  const bad: unknown[] = [null, "{", { ...LIST, rows: 30025 }, listOf([]), listOf([a, a]), listOf([{ ...a, first_date: "2022-01-01" }]), listOf([{ ...a, version: "../x/../y" }]),
    listOf([a, year, jan, feb]), listOf([a, jan, feb, year]), listOf([a, jan, feb, p1, p2]), listOf([a, jan, p1, p2, feb]), listOf([p2]), listOf([p1, { ...p2, piece: 3 }]), listOf([p2, p1]),
    listOf([b, a]), listOf([none, a]), listOf([feb, jan]), listOf([{ ...a, first_date: "2023-12-01", last_date: "2023-01-01" }]),
    listOf([{ ...a, last_date: "2023zzz" }]), listOf([{ ...a, last_date: "2023-13-01" }]), listOf([a], { start_date: "2020-01-01" }), listOf([a], { end_date: null }),
    listOf([a], { exception: 5 }), listOf([a], { exception: " " }), listOf([a], { series_id: ONE }), listOf([a], { series_id: undefined })];
  for (const l of bad) {
    fill(l);
    assert.equal(await readList(BIG, env), null, JSON.stringify(l)?.slice(0, 80));
    assert.equal((await ask(BIG)).status, 502);
    const answer = await handleMetadata(BIG, env), m = await answer.json() as Record<string, unknown>;
    // not a 200: an edge in front keeps each metadata answer with that status for an hour
    assert.deepEqual([answer.status, answer.headers.get("cache-control"), m.error], [502, "no-store", "data_unavailable"]);
    assert.deepEqual([m.csv_url, m.files], [null, null], "no address of the one file is offered");
    assert.match(String(m.files_note), /can not be read now/);
  }
  fill();
  store.delete(fileKey(BIG, FILES[0] as never));
  assert.equal((await ask(BIG, "?year=2023")).status, 502, "a file of the list that is not there is a fault of ours");
});

test("metadata: the list with an address for each file; the control has its one address", async () => {
  fill({ ...LIST, exception: "Two pairs were not asked." });
  const m = await (await handleMetadata(BIG, env)).json() as Record<string, never>;
  assert.deepEqual([m.csv_url, m.rows, m.start_date, m.end_date, m.data_mark, m.files_version], [null, 30026, "2023-01-01", "2025-02-01", YEAR_MARK, V2]);
  assert.match(m.files_note, /of this table\. Two pairs were not asked\. Add/);
  const files = m.files as { csv_url: string; sha256: string }[];
  assert.equal(files[0].csv_url, `${PATH}.csv?year=2023&v=${V1}`);
  for (const f of files) assert.equal((await ask(BIG, f.csv_url.slice(f.csv_url.indexOf("?")))).status, 200);
  const o = await (await handleMetadata(ONE, env)).json() as Record<string, unknown>;
  assert.deepEqual([o.csv_url, "files" in o, "files_note" in o, "data_mark" in o], [`/v1/series/${encodeURIComponent(ONE)}.csv`, false, false, false]);
});

test("control: a table with one file is served as before, and year is its date window", async () => {
  fill();
  assert.equal(rows((await ask(ONE, "?raw=1")).text).length, 24);
  assert.equal(rows((await ask(ONE, "?raw=1&year=2024")).text).length, 12);
  assert.equal((await ask(ONE, "?year=1990")).status, 502);
  for (const q of ["?year=none", "?year=2024&month=01", "?v=20261224a1", "?year=2024&to=2024-05-01"]) {
    const r = await ask(ONE, q);
    assert.deepEqual([r.status, r.headers.get("cache-control")], [400, "no-store"], q);
  }
});

test("a bundle lists all files of such a table, for a named id and for a whole source", async () => {
  fill();
  const none = { ids: new Set<string>(), etag: "t", from: "store", closed: new Set<string>() } as never;
  for (const q of [`ids=${encodeURIComponent(BIG)},${encodeURIComponent(ONE)}`, "source=scb"]) {
    const b = await (await handleBundle(new URL("https://x/v1/bundle?" + q), env, none)).json() as { resources: Record<string, never>[] };
    const [r] = b.resources, paths = r.path as string[];
    assert.equal(paths.length, 7, q);
    assert.ok(!paths.includes(`${PATH}.csv`), "never the address that is refused");
    assert.equal((r["econdl:files_by_year"] as Record<string, string[]>)[BIG].length, 6);
  }
  ins.run("scb:HA:No", '{"year_files": false}');
  const w = await (await handleBundle(new URL("https://x/v1/bundle?source=scb"), env, none)).json() as { resources: Record<string, never>[] };
  assert.deepEqual(Object.keys(w.resources[0]["econdl:files_by_year"]), [BIG], "year_files false is no mark");
  db.exec("DELETE FROM series WHERE series_id = 'scb:HA:No'");
  fill("{");
  const b = await (await handleBundle(new URL("https://x/v1/bundle?ids=" + encodeURIComponent(BIG)), env, none)).json() as Record<string, unknown>;
  assert.match(JSON.stringify(b["econdl:unresolved"]), /data_unavailable/);
});

/** Requests with their answers, for this service and for the local server (api/year_answers.py, api/test_conformance.py). After a
 *  change that is meant: WRITE_YEAR_CASES=1 writes the answers again, and the difference of the file is read before the commit. */
test("the shared cases: the answers of the local server too", async () => {
  const at = new URL("../../../tests/fixtures/year_files_cases.json", import.meta.url);
  const doc = JSON.parse(readFileSync(at, "utf8")) as { long_name: { id: string; file: never; name: string }; year_table: string; one_file: string; objects: Record<string, unknown>; cases: { get: string; list?: unknown; answer: unknown }[] };
  assert.equal(doc.cases.length > 30, true);
  assert.equal(fileName(doc.long_name.id, doc.long_name.file), doc.long_name.name);
  const own = { ...(env as object), SUPPORTED_SOURCES: "bls" } as never, none = { ids: new Set<string>(), etag: "t", from: "store", closed: new Set<string>() } as never;
  db.exec("INSERT INTO source VALUES ('bls', 'Bureau of Labor Statistics', NULL, 'cc0', NULL, NULL)");
  const add = db.prepare("INSERT INTO series VALUES (?, 'bls', 't', NULL, NULL, NULL, NULL, 'cc0', NULL, NULL, NULL, ?)");
  add.run(doc.year_table, '{"year_files": true}'); add.run(doc.one_file, "{}");
  try {
    for (const c of doc.cases) {
      store.clear();
      for (const [k, v] of Object.entries(doc.objects)) put(k, typeof v === "string" ? v : JSON.stringify(v), k.endsWith("2024.csv"));
      if ("list" in c) { const k = listKey(doc.year_table); if (c.list === null) store.delete(k); else put(k, typeof c.list === "string" ? c.list : JSON.stringify(c.list)); }
      const url = new URL("https://x" + c.get), id = decodeURIComponent(url.pathname.split("/")[3] ?? "").replace(/\.(csv|metadata\.json)$/, "");
      const r = url.pathname === "/v1/bundle" ? await handleBundle(url, own, none) : url.pathname.endsWith(".csv") ? await handleSeriesCsv(id, url, own) : await handleMetadata(id, own);
      const text = await r.text(), j = r.status === 200 && url.pathname.endsWith(".csv") ? null : JSON.parse(text);
      const pick = (o: Record<string, unknown>, names: string[]) => Object.fromEntries(names.filter((n) => n in o).map((n) => [n, o[n]]));
      const answer = { status: r.status, body: j === null ? text : url.pathname === "/v1/bundle"
        ? { files: j["econdl:resource_url_count"], unresolved: j["econdl:unresolved"], resources: j.resources.map((x: Record<string, unknown>) => pick(x, ["name", "path", "econdl:series_ids", "econdl:files_by_year"])) }
        : url.pathname.endsWith(".csv") ? j : pick(j, ["error", "detail", "csv_url", "start_date", "end_date", "rows", "files_note", "files_version", "files", "data_mark"]),
        part: r.headers.get("x-econdl-part"), name: r.headers.get("content-disposition") };
      if (process.env.WRITE_YEAR_CASES) c.answer = answer; else assert.deepEqual(answer, c.answer, c.get + " " + JSON.stringify(c.list)?.slice(0, 90));
    }
  } finally { db.exec("DELETE FROM series WHERE source_id = 'bls'; DELETE FROM source WHERE source_id = 'bls'"); }
  if (process.env.WRITE_YEAR_CASES) writeFileSync(at, JSON.stringify(doc, null, 1) + "\n");
});

test("the text for a table with one file for each year", () => {
  const l = { ...LIST, rows: 42, files: [file("2023", V1, 12), file("2024", V2, 30)] };
  assert.equal(yearText(l as never), "This table has 42 rows. That is too much for one file, so we give it as 2 files, one for each year from 2023 to 2024. " +
    "Together they hold every row that we have of this table. Add ?year=2024 to the address, or see the list of files in the metadata.");
});
