// node --test test/citation.test.ts
//
// A series without a citation in its row gets the source's own text (citationsData.ts), else one from the name and the
// homepage of its source, in the words of core/build_series_metadata.py. citation_cases.json has one real series of each source that had such rows on
// 2026-12-24. This file asks the two route handlers; tests/test_citation_words.py asks the Python program for the
// same cases. So the two programs cannot drift apart without a red test.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { register } from "node:module";
import { test } from "node:test";
import { sourceCitation } from "../src/citation.ts";
import { OWN_CITATIONS } from "../src/citationsData.ts";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { handleMetadata } = await import("../src/metadata.ts");
const { handleSeriesCsv } = await import("../src/series.ts");

type Case = { id: string; name: string; homepage: string | null; citation_short: string; citation_long: string };
const CASES: Case[] = JSON.parse(readFileSync(new URL("./citation_cases.json", import.meta.url), "utf8"));
const CREDIT = "Source: the credit text of the source";

async function ask(id: string, src: { name: string | null; homepage: string | null }, metadata: string | null) {
  const source = id.split(":")[0];
  const d1 = { prepare: (sql: string) => ({ bind: () => ({
    all: async () => ({ results: [] }),
    first: async () => /FROM series\b/.test(sql) ? { series_id: id, source_id: source, title: "t", license_id: null, metadata }
      : /FROM source\b/.test(sql) ? { source_id: source, license_id: null, attribution: CREDIT, ...src } : null,
  }) }) };
  const body = `series_id,obs_date,value\n${id},2020-12-31,1\n`;
  const bucket = { get: async () => ({ size: body.length, etag: "e", httpEtag: '"e"', httpMetadata: {}, body: new Blob([body]).stream(),
    arrayBuffer: async () => new TextEncoder().encode(body).buffer, text: async () => body }) };
  const env = { CATALOG: d1, CATALOG_CLIMATE: d1, SERIES_BUCKET: bucket, SUPPORTED_SOURCES: source } as never;
  const meta = await (await handleMetadata(id, env)).json() as Record<string, unknown>;
  const r = await handleSeriesCsv(id, new URL("https://econdl.test/x.csv"), env);
  assert.equal(r.status, 200, id);
  const csv = await r.text();
  assert.match(csv, /^#  Source: +the credit text of the source$/m, id);
  assert.equal(meta.attribution, CREDIT, id);
  return { short: meta.citation_short, long: meta.citation_long, cite: /^#  Cite as: +(.*)$/m.exec(csv)?.[1] };
}

test("one series of each source without citations: both answers have the words of the Python program", async () => {
  assert.ok(CASES.length >= 100, `${CASES.length} cases`);
  assert.ok(CASES.some((c) => !c.homepage), "a source without a homepage is among the cases");
  const own = CASES.filter((c) => Object.hasOwn(OWN_CITATIONS, c.id.split(":")[0]));
  assert.ok(own.length >= 7 && CASES.length - own.length >= 100, "both ways are among the cases");
  for (const c of CASES) {
    for (const metadata of [null, "{}", '{"description":"d"}', '{"citation_long":"","citation":null}', "not json"]) {
      assert.deepEqual(await ask(c.id, c, metadata), { short: c.citation_short, long: c.citation_long, cite: c.citation_long }, c.id);
    }
  }
});

test("a citation in the row wins, in each form, and nothing is added to it", async () => {
  const src = { name: "Producer", homepage: "https://p.example" };
  assert.deepEqual(await ask("bls:A", src, '{"citation_short":"S.","citation_long":"L."}'), { short: "S.", long: "L.", cite: "L." });
  assert.deepEqual(await ask("bls:A", src, '{"citation_long":"L."}'), { short: undefined, long: "L.", cite: "L." });
  assert.deepEqual(await ask("bls:A", src, '{"citation_short":"S."}'), { short: "S.", long: undefined, cite: "S." });
  assert.deepEqual(await ask("bls:A", src, '{"citation":"C"}'), { short: "C", long: "C. Compiled by Elkassabgi Data Library.", cite: "C" });
});

test("a part that is not there is left out", async () => {
  const end = "Compiled and redistributed by the Elkassabgi Data Library.";
  assert.equal(sourceCitation({ source_id: "zz", name: " P ", homepage: "" })?.citation_long, `P. ${end}`);
  for (const name of [null, "", "  "]) {
    assert.deepEqual(await ask("constructor:A", { name, homepage: "https://p.example" }, null), { short: undefined, long: undefined, cite: undefined });
  }
  assert.equal(sourceCitation(null), null);
  assert.deepEqual(sourceCitation({ source_id: "eia", name: null, homepage: null }), OWN_CITATIONS.eia);
});
