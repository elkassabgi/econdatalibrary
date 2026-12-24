// node --test test/valueMarks.test.ts
//
// A publisher's mark in place of a number (confidential, not available, unreliable) is a row the CSV
// leaves out. metadata.json must say so for the sources concerned, and for no other source.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { register } from "node:module";
import { test } from "node:test";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { handleMetadata } = await import("../src/metadata.ts");
const { VALUE_MARKS, valueMarks } = await import("../src/valueMarks.ts");

const FILE = JSON.parse(readFileSync(new URL("../../../catalog/value_marks.json", import.meta.url), "utf8"));

/** A D1 that knows one series and nothing else. */
function env(seriesId: string) {
  const db = {
    prepare: (sql: string) => ({
      bind: () => ({
        first: async () => /FROM series\b/.test(sql)
          ? { series_id: seriesId, title: "t", metadata: null, license_id: null, last_updated: "2026-01-01" } : null,
        all: async () => ({ results: [] }),
      }),
    }),
  };
  return { CATALOG: db, CATALOG_CLIMATE: db } as never;
}
const meta = async (id: string) => (await handleMetadata(id, env(id))).json() as Promise<Record<string, unknown>>;

test("the worker's table is the file the source pages read", () => {
  assert.deepEqual(VALUE_MARKS, FILE);
});

test("each listed source's metadata.json carries the note, its marks and the publisher's page", async () => {
  assert.ok(Object.keys(FILE).length >= 3);
  for (const src of Object.keys(FILE)) {
    const m = await meta(`${src}:SOME_ID`);
    assert.deepEqual(m.value_marks, FILE[src], src);
    assert.match(String((m.value_marks as { note: string }).note), /CSV leaves these rows out/);
    assert.match(FILE[src].definitions_url, /^https:\/\//);
  }
});

test("control: another source has no value_marks key at all", async () => {
  const m = await meta("bls:LNS14000000");
  assert.equal(m.series_id, "bls:LNS14000000");
  assert.equal("value_marks" in m, false);
  assert.equal(valueMarks("constructor"), null); // an inherited name is not a source
});
