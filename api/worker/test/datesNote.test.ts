// node --test test/datesNote.test.ts
// Until T0 the metadata and the search say that the catalogue dates can be older than the file; the origin does not.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { register } from "node:module";
import { test } from "node:test";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { DATES_NOTE } = await import("../src/datesNote.ts");
const { handleMetadata } = await import("../src/metadata.ts");
const { handleCatalog } = await import("../src/catalog.ts");

const ID = "ecb:EXR";
const ROW = { series_id: ID, source_id: "ecb", title: "T", frequency: null, unit: null, geography: null, license_id: null,
  start_date: "2000-01-01", end_date: "2026-06-30", last_updated: "2026-12-01", metadata: null, category: null };

function env(local: boolean) {
  const asked: string[] = [];
  const db = { prepare: (sql: string) => {
    asked.push(sql);
    const st = { first: async () => ({ ...ROW, n: 1 }), all: async () => ({ results: [ROW] }) };
    return { bind: () => st, ...st };
  } };
  return { asked, env: { CATALOG: db, CATALOG_CLIMATE: db, SUPPORTED_SOURCES: "ecb", ...(local ? { LOCAL: "1" } : {}) } as never };
}
const W = { ids: new Set<string>(), etag: "t", from: "store", closed: new Set<string>() } as never;
type Body = { dates_note?: string; end_date?: string; results?: Record<string, unknown>[] };

for (const local of [false, true]) {
  test(`dates_note, ${local ? "origin: absent" : "before T0: present"}`, async () => {
    const want = local ? undefined : DATES_NOTE;
    const m = await (await handleMetadata(ID, env(local).env)).json() as Body;
    assert.equal(m.dates_note, want);
    assert.equal(m.end_date, "2026-06-30", "the date itself stays");
    const c = await (await handleCatalog(new URL("https://x/v1/catalog?source=ecb"), env(local).env, W)).json() as Body;
    assert.equal(c.dates_note, want);
    assert.equal(c.results!.length, 1);
    assert.ok(!("dates_note" in c.results![0]), "once for each answer, not for each row");
  });
}

test("the note costs no statement", async () => {
  const [a, b] = [env(false), env(true)];
  for (const e of [a, b]) {
    await handleMetadata(ID, e.env);
    await handleCatalog(new URL("https://x/v1/catalog?source=ecb"), e.env, W);
  }
  assert.ok(a.asked.length > 0);
  assert.deepEqual(a.asked, b.asked);
});

test("the dev server says the same words", () => {
  const py = readFileSync(new URL("../../devserver.py", import.meta.url), "utf8");
  assert.ok(py.includes(`_DATES_NOTE = "${DATES_NOTE}"`));
});
