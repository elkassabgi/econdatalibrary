// node --test test/sourceNotices.test.ts
// A warning about a source's data is the same text in the four places that hold it, and reaches a user of each surface.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { register } from "node:module";
import { test } from "node:test";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { BEA_MIXED, beaMixed, beaMixedWarning, beaQuarters } = await import("../src/beaMixed.ts");
const { SOURCE_NOTICES, DATA_WARNING_HEADER, dataWarning, withDataWarning } = await import("../src/sourceNotices.ts");
const { handleMetadata } = await import("../src/metadata.ts");
const { handleCatalog } = await import("../src/catalog.ts");

const read = (p: string) => readFileSync(new URL(`../../../catalog/${p}`, import.meta.url), "utf8").replace(/\r/g, "");
const FILE = JSON.parse(read("source_notices.json"));
const MIXED = beaMixedWarning("bea:70:21227")!;

test("the worker, the download page and the file hold the same notices", () => {
  assert.deepEqual(SOURCE_NOTICES, FILE);
  const inPage = /const SOURCE_NOTICES=(\{.*\});\n/.exec(read("site/download.html"));
  assert.deepEqual(JSON.parse(inPage![1]), FILE);
});

test("the page of each source with a notice shows it, before the coverage; another page shows none", () => {
  for (const [id, n] of Object.entries(FILE) as [string, { title: string; text: string; action: string }][]) {
    const html = read(`site/${id}.html`);
    const h = (s: string) => s.replaceAll('"', "&quot;").replaceAll("'", "&#x27;");      // gen_site.py esc()
    const block = `<div class="callout meta" role="alert"><b>${h(n.title)}</b> ${h(n.text)} <b>${h(n.action)}</b></div>`;
    assert.equal(html.split(block).length, 2, id);
    assert.ok(html.indexOf(block) < html.indexOf("<h2>Coverage</h2>"), id);
  }
  assert.ok(!read("site/ecb.html").includes('role="alert"'), "control");
  // bea has the same words in configs/series_metadata.yaml, for the metadata; the page says them once
  const words = `${FILE.bea.text} ${FILE.bea.action}`;
  const yaml = readFileSync(new URL("../../../configs/series_metadata.yaml", import.meta.url), "utf8");
  assert.equal(yaml.split(words).length, 2);
  assert.equal(read("site/bea.html").split("withheld to protect confidential information").length, 2);
});

const row = (id: string) => ({ series_id: id, source_id: id.split(":")[0], title: "T", frequency: null, unit: null, geography: null,
  license_id: null, start_date: null, end_date: null, last_updated: "2026-01-01", metadata: null, category: null });
const db = (id: string) => ({ prepare: () => {
  const st = { first: async () => ({ ...row(id), n: 1 }), all: async () => ({ results: [row(id)] }) };
  return { bind: () => st, ...st };
} });

test("metadata.json and the search rows carry the warning for a source with a notice only", async () => {
  for (const [id, want] of [...Object.keys(FILE).map((s) => [`${s}:X:1`, dataWarning(s, `${s}:X:1`)] as const), ["bea:70:21227", MIXED + " " + dataWarning("bea", "bea:X:1")] as const,
    ["bea:1100:00000", beaMixedWarning("bea:1100:00000") + " " + dataWarning("bea", "bea:X:1")] as const, ["ecb:EXR", undefined] as const]) {
    const src = id.split(":")[0];
    const env = { CATALOG: db(id), CATALOG_CLIMATE: db(id), SUPPORTED_SOURCES: [...Object.keys(FILE), "ecb"].join() } as never;
    const m = await (await handleMetadata(id, env)).json() as { data_warning?: string };
    assert.equal(m.data_warning, want, id);
    const w = { ids: new Set<string>(), etag: "t", from: "store", closed: new Set<string>() } as never;
    const c = await (await handleCatalog(new URL(`https://x/v1/catalog?source=${src}`), env, w)).json() as { results: { data_warning?: string }[] };
    assert.equal(c.results.length, 1);
    assert.equal(c.results[0].data_warning, want, id);
  }
  assert.match(dataWarning("fao_et", "fao_et:X")!, /Do not use a value dated 1 January/);
});

test("a CSV answer carries the warning as a header; an error and another source do not", () => {
  const h = (status: number, id: string) => withDataWarning(new Response("x", { status }), id.split(":")[0], id).headers.get(DATA_WARNING_HEADER);
  for (const id of [...Object.keys(FILE).map((s) => `${s}:X`), "bea:70:21227", "bea:70:06000", "bea:1100:00000"]) {
    const w = dataWarning(id.split(":")[0], id)!;
    assert.equal(h(200, id), w);
    assert.equal(h(404, id), null);
    assert.match(w, /^[\x20-\x7e]+$/, "a header value must be plain ASCII");
  }
  assert.equal(h(200, "ecb:X"), null);
  assert.equal(dataWarning("constructor", "constructor:X"), null);
});

test("the CSV route and the comment header use it", () => {
  const src = (f: string) => readFileSync(new URL(`../src/${f}`, import.meta.url), "utf8");
  assert.equal(src("index.ts").split("withDataWarning(await handleSeriesCsv(").length, 3, "both CSV answers");
  assert.ok(!/(?<!withDataWarning\()await handleSeriesCsv\(/.test(src("index.ts")));
  assert.match(src("series.ts"), /headerRows\("WARNING", dataWarning\(source, seriesId\)\)/);
});

test("a BEA series that mixes tables is named, and no other", () => {
  assert.equal(beaMixed("bea:70:21227"), "small");
  assert.equal(beaMixed("bea:70:06000"), "large");
  assert.equal(beaMixed("bea:70:00000"), "large");
  for (const id of ["bea:70:00999", "bea:70:21228x", "bea:070:21227", "bea:99999:21227", "bea:NIPA:T10101:1", "ecb:70:21227", "bea:70"]) assert.equal(beaMixed(id), null, id);
  const list = (s: string) => s.trim().split(" ");
  const areas = BEA_MIXED.flatMap((g) => list(g.areas));
  assert.equal(new Set(areas).size, areas.length, "an area stands in one group");
  let pairs = 0;
  let ids = 0;
  for (const g of BEA_MIXED) for (const r of list(g.lines)) {
    const [a, b] = r.split("-").map(Number);
    pairs += (b ?? a) - a + 1;
    ids += ((b ?? a) - a + 1) * list(g.areas).length;
  }
  assert.equal(pairs, 476);
  assert.ok(ids >= 148298, "more than the ids that exist: a line code is not published for each area");
});

test("a BEA series with quarters and years says so; the arts lines and three US lines are mixed, Puerto Rico is not", () => {
  const w = (id: string) => beaMixedWarning(id) ?? "";
  for (const id of ["bea:114:01000", "bea:250:56000", "bea:102:00000"]) assert.equal(beaMixed(id), "large", id);
  for (const id of ["bea:114:00000", "bea:114:91000", "bea:1:72000", "bea:6:72000", "bea:12:72000", "bea:413:54033"]) assert.equal(w(id), "", id);
  assert.match(w("bea:1100:00000"), /^Note: This series holds quarters and years together\. .* their mean is the year\.$/);
  assert.equal(beaMixed("bea:1100:00000"), null, "a note, not a warning");
  assert.match(w("bea:17:00000"), /^Data warning: .* Note: This series holds quarters and years together\. .* whole years\.$/);
  assert.doesNotMatch(w("bea:17:00000"), /mean/, "in a mixed series the mean of the quarters need not be the year");
  assert.ok(beaQuarters("bea:17:00000") && !beaQuarters("bea:70:21227") && !beaQuarters("bea:102:00000") && !w("bea:70:21227").includes("Note:"));
});
