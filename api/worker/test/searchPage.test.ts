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
async function search(body: unknown, state = {}, more?: unknown) {
  const { el, document } = dom();
  const code = cut(DOWNLOAD, "const SOURCE_NOTICES=", "document.getElementById('more').onclick");
  const ctx = vm.createContext({ document, URLSearchParams, API: "https://x", PAGE: 50, selected: new Map(),
    state: { q: "nonfarm payrolls", source: "", freq: "", offset: 0, total: 0, loading: false, ...state },
    fetch: async () => ({ ok: true, status: 200, json: async () => body }) });
  await vm.runInContext(`${code}\nrunSearch(true)`, ctx);
  if (more) { body = more; await vm.runInContext("state.offset+=PAGE; runSearch(false)", ctx); }
  const rows = el("rows").children.map((r) => ({ id: /<div class="sid">([^<]*)</.exec(r.innerHTML)![1], suggested: r.innerHTML.includes(">Suggested<") }));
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

test("download page: a suggested row of a source with a notice brings the notice", async () => {
  const id = Object.keys(JSON.parse(read("source_notices.json")))[0];
  if (id) assert.equal((await search({ total: 0, results: [], suggested: [row(`${id}:1`)] })).el("srcnotice").style.display, "block");
  assert.equal((await search({ total: 0, results: [], suggested: [row("aa:1")] })).el("srcnotice").style.display, "none", "control");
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
  const plain = await run({ total: 1, results: [row("aa:1")] });
  assert.doesNotMatch(plain.html, /Suggested|role="alert"/);
  assert.match((await run({ total: 0, results: [] })).html, /No series match/);
});
