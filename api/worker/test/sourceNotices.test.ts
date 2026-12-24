// node --test test/sourceNotices.test.ts
// A warning about a source's data is the same text in the worker and in its file, and reaches a user of each surface.
// (Warnings for some series of a source: seriesNotices.test.ts.)
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { register } from "node:module";
import { test } from "node:test";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { SOURCE_NOTICES } = await import("../src/sourceNoticesData.ts");
const { DATA_WARNING_HEADER, dataWarning, withDataWarning } = await import("../src/sourceNotices.ts");
const { handleMetadata } = await import("../src/metadata.ts");
const { handleCatalog } = await import("../src/catalog.ts");
const { handleSources } = await import("../src/sources.ts");
const { handleBundle } = await import("../src/bundle.ts");

const read = (p: string) => readFileSync(new URL(`../../../catalog/${p}`, import.meta.url), "utf8").replace(/\r/g, "");
// A notice with a scope of ids is about some series, not about the source: seriesNotices.test.ts has those.
const whole = (o: any) => Object.fromEntries(Object.entries(o).filter(([, e]) => ![e].flat().some((n: any) => n.scope)));
const FILE: Record<string, any> = whole(JSON.parse(read("source_notices.json")));

test("the worker and the file hold the same notices; the download page holds none and takes them from the answers", () => {
  assert.deepEqual(whole(SOURCE_NOTICES), FILE);
  assert.ok(Object.keys(FILE).length > 1, "control");
  for (const n of Object.values(FILE) as { title: string }[]) assert.ok(!read("site/download.html").includes(n.title));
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
  for (const [id, want] of [...Object.keys(FILE).map((s) => [`${s}:X:1`, dataWarning(s)] as const), ["ecb:EXR", undefined] as const]) {
    const src = id.split(":")[0];
    const env = { CATALOG: db(id), CATALOG_CLIMATE: db(id), SUPPORTED_SOURCES: [...Object.keys(FILE), "ecb"].join() } as never;
    const m = await (await handleMetadata(id, env)).json() as { data_warning?: string };
    assert.equal(m.data_warning, want, id);
    const w = { ids: new Set<string>(), etag: "t", from: "store", closed: new Set<string>() } as never;
    const c = await (await handleCatalog(new URL(`https://x/v1/catalog?source=${src}`), env, w)).json() as { results: { data_warning?: string }[] };
    assert.equal(c.results.length, 1);
    assert.equal(c.results[0].data_warning, want, id);
  }
  assert.match(dataWarning("fao_et")!, /Do not use a value dated 1 January/);
});

test("the source list and a bundle manifest carry it, for a source with a notice only", async () => {
  const ids = [...Object.keys(FILE).map((s) => `${s}:X:1`), "ecb:EXR"];
  const all = { results: ids.map((id) => ({ ...row(id), name: "N" })) };
  const st = { all: async () => all, first: async () => null };
  const env = { CATALOG: { prepare: () => ({ bind: () => st, ...st }) }, CATALOG_CLIMATE: { prepare: () => ({ bind: () => st, ...st }) } } as never;
  const list = await (await handleSources(env)).json() as { sources: { source: string; data_warning?: string }[] };
  assert.equal(list.sources.length, ids.length);
  for (const s of list.sources) assert.equal(s.data_warning, s.source === "ecb" ? undefined : dataWarning(s.source)!, s.source);
  const w = { ids: new Set<string>(), etag: "t", from: "store", closed: new Set<string>() } as never;
  for (const id of ids) {
    const src = id.split(":")[0];
    const e = { CATALOG: db(id), CATALOG_CLIMATE: db(id), SUPPORTED_SOURCES: [...Object.keys(FILE), "ecb"].join() } as never;
    const m = await (await handleBundle(new URL(`https://x/v1/bundle?ids=${id}`), e, w)).json() as { resources: Record<string, any>[] };
    assert.equal(m.resources.length, 1, id);
    const p = m.resources[0]["econdl:provenance"];
    assert.equal(p.data_warning, src === "ecb" ? undefined : dataWarning(src), id);
    assert.equal("data_warning" in p, src !== "ecb");
  }
});

test("a CSV answer carries the warning as a header; an error and another source do not", () => {
  const h = (status: number, src: string) => withDataWarning(new Response("x", { status }), src).headers.get(DATA_WARNING_HEADER);
  for (const s of Object.keys(FILE)) {
    assert.equal(h(200, s), dataWarning(s));
    assert.equal(h(404, s), null);
    assert.match(dataWarning(s)!, /^[\x20-\x7e]+$/, "a header value must be plain ASCII");
  }
  assert.equal(h(200, "ecb"), null);
  assert.equal(dataWarning("constructor"), null);
});

test("the CSV route and the comment header use it", () => {
  const src = (f: string) => readFileSync(new URL(`../src/${f}`, import.meta.url), "utf8");
  assert.equal(src("index.ts").split("await handleSeriesCsv(").length, 3, "both CSV answers");
  assert.ok(!src("index.ts").includes("readSeriesCsv") && !src("series.ts").includes("export async function readSeriesCsv"));
  assert.match(src("series.ts"), /return withDataWarning\(await readSeriesCsv\(served, /);
  assert.match(src("series.ts"), /headerRows\("WARNING", dataWarning\(seriesId\)\)/);
});
