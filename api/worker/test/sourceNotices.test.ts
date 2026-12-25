// node --test test/sourceNotices.test.ts
// A warning about a source's data is the same text in the worker and in its file, and reaches a user of each surface.
// (Warnings for some series of a source: seriesNotices.test.ts.)
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { register } from "node:module";
import { test } from "node:test";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { BEA_MIXED, beaMixed, beaMixedWarning, beaQuarters } = await import("../src/beaMixed.ts");
const { SOURCE_NOTICES } = await import("../src/sourceNoticesData.ts");
const { DATA_WARNING_HEADER, bundleWarning, dataWarning, seriesWarning, withDataWarning } = await import("../src/sourceNotices.ts");
const { handleMetadata } = await import("../src/metadata.ts");
const { handleCatalog } = await import("../src/catalog.ts");
const { handleSources } = await import("../src/sources.ts");
const { handleBundle } = await import("../src/bundle.ts");

const read = (p: string) => readFileSync(new URL(`../../../catalog/${p}`, import.meta.url), "utf8").replace(/\r/g, "");
// Only the notice for the whole source; a notice with a scope is about some series: seriesNotices.test.ts has those, and the last test here those of bea.
const whole = (o: any) => Object.fromEntries(Object.entries(o).flatMap(([s, e]) => [e].flat().filter((n: any) => !n.scope).map((n: any) => [s, n])));
const FILE: Record<string, any> = whole(JSON.parse(read("source_notices.json")));
const MIXED = beaMixedWarning("bea:70:21227")!;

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
  for (const [id, want] of [...Object.keys(FILE).map((s) => [`${s}:X:1`, dataWarning(s)] as const), ["bea:70:21227", MIXED + " " + dataWarning("bea")] as const,
    ["bea:1100:00000", beaMixedWarning("bea:1100:00000") + " " + dataWarning("bea")] as const, ["ecb:EXR", undefined] as const]) {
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
  for (const s of [...Object.keys(FILE), "bea:70:21227", "bea:70:06000", "bea:1100:00000"]) {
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

test("a bundle names its own BEA series that mix tables; the source says only the warning for all of it", () => {
  assert.deepEqual(bundleWarning("bea", ["bea:70:21227", "bea:114:00000"]), { data_warning: dataWarning("bea"),
    series_warnings: [{ series: 1, warning: MIXED, series_ids: ["bea:70:21227"] }] });
  assert.equal(seriesWarning("bea:70:21227").data_warning_scope, "series");
  assert.equal("data_warning_scope" in seriesWarning("bea:114:00000"), false);
});

test("four other BEA data sets: a series whose name stands for more than one thing says which, its neighbour does not", () => {
  const all = [JSON.parse(read("source_notices.json")).bea].flat();
  const part = all.filter((n: any) => n.scope);
  assert.deepEqual(part.map((n: any) => n.series), [4097, 5433, 4400, 444]);
  assert.ok(FILE.bea && all.length === part.length + 1, "the warning for the whole source stays");
  const titled = (id: string) => part.filter((n: any) => (dataWarning(id) ?? "").includes(n.title)).map((n: any) => part.indexOf(n));
  for (const [id, want] of [["bea:BalGds:China", 0], ["bea:21|21", 1], ["bea:HS|721", 1], ["bea:22:100:0000", 2], ["bea:22:259:3110", 2], ["bea:T6:11:A", 3], ["bea:T30:FIRE:A", 3]] as const) {
    assert.deepEqual(titled(id), [want], id);
    assert.ok(dataWarning(id)!.startsWith(`${FILE.bea.title} `), id);
    assert.equal(seriesWarning(id).data_warning_scope, "series", id);
  }
  // T60 and T1 are other tables; a NIPA name begins with T6 but has no colon there; the regional series have their own warning
  for (const id of ["bea:T60:11:A", "bea:T1:11:A", "bea:T1:11:Q", "bea:NIPA:T60200:1", "bea:70:21227", "bea:21|21x", "bea:BalGds:china"]) assert.deepEqual(titled(id), [], id);
  const html = read("site/bea.html"), h = (s: string) => s.replaceAll('"', "&quot;").replaceAll("'", "&#x27;");
  for (const n of part) {
    const says = `<b>${h(n.title)}</b> ${h(n.text)} <b>${h(n.action)}</b> This warning is for ${n.series.toLocaleString("en-US")} series of this source.`;
    assert.equal(html.split(says).length, 2, n.title);
  }
  assert.equal(html.split('role="alert"').length, 6);
});
