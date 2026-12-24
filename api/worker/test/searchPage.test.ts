// node --test test/searchPage.test.ts
// The two search pages of the site, with their own script run against a made API answer: the rows of `suggested` stand
// first and once, and a source with a data warning shows it. No browser: only the elements that the script touches.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

const read = (p: string) => readFileSync(new URL(`../../../catalog/${p}`, import.meta.url), "utf8").replace(/\r/g, "");
const cut = (s: string, from: string, to: string) => {
  const a = s.indexOf(from), b = s.indexOf(to, a);
  assert.ok(a >= 0 && b > a, `${from} ... ${to}`);
  return s.slice(a, b);
};

interface El { innerHTML: string; textContent: string; value: string; style: Record<string, string>; children: El[]; appendChild(e: El): void; querySelectorAll(): [] }
function dom() {
  const make = (): El => ({ innerHTML: "", textContent: "", value: "", style: {}, children: [], appendChild(e) { this.children.push(e); }, querySelectorAll: () => [] });
  const by = new Map<string, El>();
  const el = (id: string) => { if (!by.has(id)) by.set(id, make()); return by.get(id)!; };
  return { el, document: { getElementById: el, createElement: make } };
}
const row = (id: string, more = {}) => ({ series_id: id, source: id.split(":")[0], title: `Title of ${id}`, frequency: "M", ...more });

const DOWNLOAD = read("site/download.html");
let marked: string[] = [];   // the rows of the last search that have the badge of a data warning
async function search(body: unknown, state = {}, more?: unknown, before = "") {
  const { el, document } = dom();
  const code = cut(DOWNLOAD, "// The API gives a data warning with each series", "document.getElementById('more').onclick");
  const ctx = vm.createContext({ document, URLSearchParams, API: "https://x", PAGE: 50, selected: new Map(),
    state: { q: "nonfarm payrolls", source: "", freq: "", offset: 0, total: 0, loading: false, ...state },
    fetch: async () => ({ ok: true, status: 200, json: async () => body }) });
  await vm.runInContext(`${code}\nlet ready;\n${before}\nPromise.resolve(ready).then(()=>runSearch(true))`, ctx);
  if (more) { body = more; await vm.runInContext("state.offset+=PAGE; runSearch(false)", ctx); }
  const rows = el("rows").children.map((r) => ({ id: /<div class="sid">([^<]*)</.exec(r.innerHTML)![1], suggested: r.innerHTML.includes(">Suggested<") }));
  marked = el("rows").children.filter((r) => r.innerHTML.includes(">Data warning: see above<")).map((r) => /<div class="sid">([^<]*)</.exec(r.innerHTML)![1]);
  return { rows, el };
}

test("download page: a search with no match shows the suggested series, marked, and not the empty box", async () => {
  const { rows, el } = await search({ total: 0, results: [], suggested: [row("aa:1")] });
  assert.deepEqual(rows, [{ id: "aa:1", suggested: true }]);
  assert.match(el("meta").textContent, /^1 suggested, listed first\. 0 series match/);
  assert.equal(el("empty").style.display, "none");
  assert.equal(el("tbl").style.display, "table");
});

test("download page: suggested first and once, the frequency filter holds, and without the field nothing changes", async () => {
  const body = { total: 2, results: [row("bb:1"), row("aa:1")], suggested: [row("aa:1"), row("aa:2", { frequency: "A" })] };
  assert.deepEqual((await search(body)).rows, [{ id: "aa:1", suggested: true }, { id: "aa:2", suggested: true }, { id: "bb:1", suggested: false }]);
  assert.deepEqual((await search(body, { freq: "M" })).rows.map((r) => r.id), ["aa:1", "bb:1"]);
  const plain = await search({ total: 2, results: [row("bb:1"), row("aa:1")] });
  assert.deepEqual(plain.rows, [{ id: "bb:1", suggested: false }, { id: "aa:1", suggested: false }]);
  assert.match(plain.el("meta").textContent, /^2 series match/);
  const none = await search({ total: 0, results: [] });
  assert.equal(none.el("empty").style.display, "block");
  assert.equal(none.el("tbl").style.display, "none");
});

test("download page: 'load more' does not show a suggested series a second time", async () => {
  const more = { total: 60, results: [row("aa:1"), row("cc:1")], suggested: [row("aa:1")] };
  const { rows } = await search({ total: 60, results: [row("bb:1")], suggested: [row("aa:1")] }, {}, more);
  assert.deepEqual(rows.map((r) => r.id), ["aa:1", "bb:1", "cc:1"]);
  const plain = await search({ total: 60, results: [row("bb:1")] }, {}, { total: 60, results: [row("aa:1")] });
  assert.deepEqual(plain.rows.map((r) => r.id), ["bb:1", "aa:1"], "control");
});

test("download page: each different warning stands once above the table, and only the rows that have one are marked", async () => {
  const all = { data_warning: 'Made <a> "b".' }, part = { data_warning: "Made part.", data_warning_scope: "series" };
  const box = async (...a: Parameters<typeof search>) => { const { el } = await search(...a); return { html: el("srcnotice").innerHTML, shown: el("srcnotice").style.display }; };
  const one = await box({ total: 3, results: [row("bb:1", all), row("bb:2", all), row("aa:1")], suggested: [row("cc:1", part)] });
  assert.equal(one.shown, "block");
  assert.equal(one.html, '<div><b>cc, the series marked "Data warning" with this text:</b> Made part.</div><div><b>bb:</b> Made &lt;a&gt; &quot;b&quot;.</div>');
  assert.deepEqual(marked, ["cc:1", "bb:1", "bb:2"]);
  assert.deepEqual(await box({ total: 1, results: [row("aa:1")] }), { html: "", shown: "none" }, "control");
  assert.deepEqual(marked, []);
  const two = await box({ total: 60, results: [row("cc:1", part)] }, {}, { total: 60, results: [row("cc:2", part), row("cc:3", { ...part, data_warning: "Other." })] });
  assert.equal(two.html.split("Made part.").length, 2, "load more does not say it again");
  assert.ok(two.html.includes("Other."), "a second text of the same source is not lost");
  assert.equal((await box({ total: 1, results: [row("aa:1")] }, {}, undefined, "showNotices([{source:'bb',data_warning:'Of the search before.'}],false)")).html, "", "a new search clears the box");
  const none = cut(DOWNLOAD, "async function loadSources(){", "// deep link:") + `const api=fetch;
    fetch=async()=>({json:async()=>({sources:[{source:'bb',data_warning:'Whole.',series_warnings:[{series:7,warning:'Part.'}]},{source:'dd',series_warnings:[{series:8,warning:'Only part.'}]},{source:'cc'}]})});
    ready=loadSources().then(()=>{fetch=api});`;
  assert.match((await box({ total: 0, results: [] }, { source: "bb" }, undefined, none)).html, /<b>bb:<\/b> Whole\.<\/div><div><b>bb, 7 of its series:<\/b> Part\./, "a chosen source with no rows");
  assert.match((await box({ total: 0, results: [] }, { source: "dd" }, undefined, none)).html, /^<div><b>dd, 8 of its series:<\/b> Only part\./);
  assert.equal((await box({ total: 0, results: [] }, { source: "cc" }, undefined, none)).html, "", "control");
  assert.equal((await box({ total: 1, results: [row("bb:1")] }, { source: "bb" }, undefined, none)).html, "");
});

test("download page: a part of a table has a short mark in its row and no block above the results", async () => {
  const { el } = await search({ total: 2, results: [row("aa:1", { data_mark: "Part of a table: men <b>" }), row("aa:2")] });
  assert.deepEqual([el("srcnotice").innerHTML, el("srcnotice").style.display, marked], ["", "none", []]);
  const html = el("rows").children.map((r) => r.innerHTML);
  assert.ok(html[0].includes(">Part of a table: men &lt;b&gt;</span>") && !html[1].includes("Part of a table"));
});

test("catalogue page, other languages: suggested first and once, each data warning once; the generator writes the same script", async () => {
  const fn = (s: string) => cut(s, "async function renderApi(){", "// Deep links:");
  const page = read("site/catalog.html");
  assert.equal(fn(page), fn(read("gen_site.py")));
  const run = async (body: unknown) => {
    const { el, document } = dom();
    el("q").value = "nonfarm payrolls";
    const ctx = vm.createContext({ document, API: "https://x", curLang: () => "fr", fetch: async () => ({ ok: true, json: async () => body }),
      esc: (s: unknown) => String(s ?? "").replace(/</g, "&lt;") });
    await vm.runInContext(`${fn(page)}\nrenderApi()`, ctx);
    return { html: el("results").innerHTML, count: el("count").textContent };
  };
  const w = { data_warning: "Data warning: made <here>." };
  const { html, count } = await run({ total: 2, results: [row("bb:1", w), row("aa:1")], suggested: [row("aa:1"), row("bb:2", w)] });
  assert.deepEqual([...html.matchAll(/<div class="cid">([^<]*)</g)].map((m) => m[1]), ["aa:1", "bb:2", "bb:1"]);
  assert.equal(html.split(">Suggested<").length, 3);
  assert.equal(html.split("Data warning: made &lt;here>.").length, 2);
  assert.ok(html.indexOf('role="alert"') < html.indexOf('class="cid"'));
  assert.equal(count, "2 series");
  const some = await run({ total: 4, results: [row("bb:1", w), row("bb:2", { data_warning: "Part.", data_warning_scope: "series" }), row("bb:3", { data_warning: "Part.", data_warning_scope: "series" }), row("bb:4")] });
  assert.ok(some.html.includes("<b>bb:</b> Data warning: made") && some.html.includes("<b>bb:2, bb:3:</b> Part.</div>"), "two texts of one source, and the series of the second");
  const many = await run({ total: 12, results: Array.from({ length: 12 }, (_, i) => row(`bb:${i}`, { data_warning: "Part.", data_warning_scope: "series" })) });
  assert.ok(many.html.includes(", bb:9 and 2 more:</b> Part."), "ten names, then the number");
  const mark = await run({ total: 1, results: [row("aa:1", { data_mark: "Part of a table: men" })] });
  assert.ok(mark.html.includes('<span class="badge">Part of a table: men</span>') && !mark.html.includes('role="alert"'));
  const plain = await run({ total: 1, results: [row("aa:1")] });
  assert.doesNotMatch(plain.html, /Suggested|role="alert"/);
  assert.match((await run({ total: 0, results: [] })).html, /No series match/);
});
