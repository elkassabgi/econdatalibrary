// node --test test/bundleLimit.test.ts
//
// /v1/bundle?source= lists a source of up to BUNDLE_SOURCE_MAX series and refuses a larger one BEFORE it reads the ids;
// /v1/stats never counts the rows of `series`. The REAL handlers on a real SQLite database.
import assert from "node:assert/strict";
import { register } from "node:module";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { handleBundle, BUNDLE_SOURCE_MAX } = await import("../src/bundle.ts");

const NO_WITHHELD = { ids: new Set<string>(), etag: "t", from: "store", closed: new Set<string>() };
const db = new DatabaseSync(":memory:");
db.exec(`CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, frequency TEXT, unit TEXT,
    geography TEXT, category TEXT, license_id TEXT, start_date TEXT, end_date TEXT, last_updated TEXT, metadata TEXT);
  CREATE INDEX idx_series_source ON series(source_id);
  CREATE TABLE sources (source_id TEXT PRIMARY KEY, name TEXT, homepage TEXT, attribution TEXT, terms_url TEXT, license_id TEXT);
  BEGIN`);
const ins = db.prepare("INSERT INTO series (series_id, source_id, title) VALUES (?,?,'t')");
for (let i = 0; i <= BUNDLE_SOURCE_MAX; i++) {
  const n = String(i).padStart(6, "0");
  ins.run("large:" + n, "large");
  if (i < BUNDLE_SOURCE_MAX) ins.run("fits:" + n, "fits");
}
db.exec("COMMIT");

async function bundle(qs: string) {
  const sql: string[] = [];
  const d1 = { prepare: (q: string) => ({ bind: (...b: unknown[]) => {
    const run = () => { sql.push(q); return /FROM (series|\()/.test(q) ? db.prepare(q).all(...(b as never[])) : []; };
    return { all: async () => ({ results: run() }), first: async () => run()[0] ?? null };
  } }) };
  const env = { CATALOG: d1, CATALOG_CLIMATE: d1, SUPPORTED_SOURCES: "large,fits" };
  const r = await handleBundle(new URL("https://x/v1/bundle?" + qs), env as never, NO_WITHHELD as never);
  return { status: r.status, body: await r.json() as Record<string, unknown>, sql };
}

test("a source above the limit is refused before its ids are read, and the answer says what to do", async () => {
  const r = await bundle("source=large");
  assert.deepEqual([r.status, r.body.error], [400, "source_too_large"]);
  assert.match(String(r.body.detail), /\/v1\/catalog\?source=large.*\/v1\/bundle\?ids=/);
  assert.equal(r.sql.length, 1, "the count only");
  assert.match(r.sql[0], /LIMIT \?\)/, "and the count stops at the limit");
});

test("control: a source at the limit is listed whole, with one read for all its ids", async () => {
  const r = await bundle("source=fits");
  assert.equal(r.status, 200);
  assert.equal(r.body["econdl:resource_url_count"], BUNDLE_SOURCE_MAX);
  assert.deepEqual(r.body["econdl:unresolved"], []);
  assert.equal(r.sql.filter((q) => /WHERE series_id = \?/.test(q)).length, 0);
});

test("control: an id that the caller names is still looked up", async () => {
  const r = await bundle("ids=fits:000001,fits:nope");
  assert.equal(r.body["econdl:resource_url_count"], 1);
  assert.match(JSON.stringify(r.body["econdl:unresolved"]), /fits:nope.*not_found/);
});

test("no public route counts the rows of series", async () => {
  const { readFileSync } = await import("node:fs");
  for (const f of ["index.ts", "bundle.ts", "catalog.ts"]) {
    const code = readFileSync(new URL("../src/" + f, import.meta.url), "utf8").replace(/\/\*[\s\S]*?\*\/|\/\/.*/g, "");
    assert.ok(!/COUNT\(\*\)[^"`]*FROM series\b/.test(code), f);
  }
});
