// node --test test/*.test.ts
//
// series_details and prepare_download for a series that is in the catalog while its publisher shows no
// number for it (metadata.json: `no_published_values`, api/CONTRACT.md). globalThis.fetch is a stub: no network.
import { test, afterEach } from "node:test";
import assert from "node:assert/strict";

import { executeTool, type ToolCtx } from "../src/tools.ts";
import { runAgent } from "../src/agent.ts";
import { loadConfig } from "../src/types.ts";

const realFetch = globalThis.fetch;
afterEach(() => { globalThis.fetch = realFetch; });

const SENTENCE = "BEA withholds all values of this series";
const PLAIN = { series_id: "bea:X", source: "bea", title: "Income, one county", start_date: "2001-01-01", end_date: "2020-01-01" };
const NONE = { ...PLAIN, start_date: null, end_date: null, csv_url: null, no_published_values: SENTENCE };

function answer(body: unknown, status = 200): string[] {
  const asked: string[] = [];
  globalThis.fetch = (async (u: string | URL | Request) => {
    asked.push(String(u));
    return new Response(typeof body === "string" ? body : JSON.stringify(body), { status });
  }) as typeof fetch;
  return asked;
}
const ctxFor = (registered: boolean): ToolCtx => ({
  visitor: { registered, userId: null, email: null, name: null, apiKey: null } as ToolCtx["visitor"],
  offers: [], register: { needed: false },
});
const prepare = (ctx: ToolCtx) => executeTool("prepare_download", { series_id: "bea:X" }, ctx);

test("prepare_download: no published values gives the sentence, no offer and no request to register", async () => {
  for (const registered of [true, false]) {
    const asked = answer(NONE);
    const ctx = ctxFor(registered);
    const out = await prepare(ctx);
    assert.match(out, /^no_published_values: BEA withholds all values of this series\. No download exists/);
    assert.deepEqual(ctx.offers, []);
    assert.equal(ctx.register.needed, false);
    assert.doesNotMatch(out, /account|https?:/);
    assert.ok(asked.every((u) => u.endsWith(".metadata.json")));
  }
});

test("prepare_download, control: a series with values is offered, or asks for the account", async () => {
  for (const extra of [{}, { no_published_values: null }, { no_published_values: "" }]) {
    answer({ ...PLAIN, ...extra });
    const user = ctxFor(true);
    assert.match(await prepare(user), /^ready: /);
    assert.equal(user.offers.length, 1);
    assert.match(user.offers[0].url, /\/v1\/series\/bea%3AX\.csv$/);
    const anon = ctxFor(false);
    assert.match(await prepare(anon), /^gate: /);
    assert.equal(anon.register.needed, true);
    assert.deepEqual(anon.offers, []);
  }
});

test("prepare_download: nothing is offered when the catalog did not answer", async () => {
  for (const [body, status, said] of [[{}, 404, /^not_found: /], [{}, 503, /^prepare_download failed: HTTP 503/], ["<html>", 200, /^error: /]] as const) {
    answer(body, status);
    const ctx = ctxFor(true);
    assert.match(await prepare(ctx), said);
    assert.deepEqual(ctx.offers, []);
  }
});

test("the mock adapter says what the tool said", async () => {
  for (const [meta, status, said, offers] of [
    [NONE, 200, /There is no download for the first one: BEA withholds all values of this series\./, 0],
    [PLAIN, 200, /I've prepared your download/, 1],
    [{}, 503, /I could not prepare a download just now/, 0],
  ] as const) {
    globalThis.fetch = (async (u: string | URL | Request) => String(u).includes("/v1/catalog")
      ? new Response(JSON.stringify({ total: 1, results: [PLAIN] }))
      : new Response(JSON.stringify(meta), { status })) as typeof fetch;
    const r = await runAgent({} as any, loadConfig({} as any), ctxFor(true).visitor, [{ role: "user", content: "income by county" }], () => {});
    assert.match(r.text, said);
    assert.equal(r.offers.length, offers);
  }
});

test("series_details: the sentence in place of the empty dates; a series with values keeps its dates", async () => {
  answer(NONE);
  const none = JSON.parse(await executeTool("series_details", { series_id: "bea:X" }, ctxFor(false)));
  assert.equal(none.no_published_values, `${SENTENCE}. There is no data to download for this series.`);
  assert.ok(!("start_date" in none) && !("end_date" in none));
  answer(PLAIN);
  const plain = JSON.parse(await executeTool("series_details", { series_id: "bea:X" }, ctxFor(false)));
  assert.equal(plain.start_date, "2001-01-01");
  assert.equal(plain.end_date, "2020-01-01");
  assert.ok(!("no_published_values" in plain));
});

// ── data warnings: the API's text (`data_warning`, api/CONTRACT.md), in each answer that names the source ──
const NOTICE = 'Data warning: made for this test. A 0 can be "(D)". ' + "Long text. ".repeat(60) + "END OF THE NOTICE.";
const hit = (id: string) => ({ series_id: id, source: id.split(":")[0], title: "T", ...(id.startsWith("marked") ? { data_warning: NOTICE } : {}) });
const api = (over: Record<string, () => Response> = {}) => {
  globalThis.fetch = (async (u: string | URL | Request) => {
    const path = decodeURIComponent(new URL(String(u)).pathname);
    if (over[path]) return over[path]();
    if (path === "/v1/catalog") return Response.json({ total: 4, results: ["plain:1", "marked:1", "marked:2", "plain:2"].map(hit) });
    if (path === "/v1/sources") return Response.json({ sources: [hit("marked:"), hit("plain:")] });
    if (path === "/v1/last-updates") return Response.json({ generated: "g", datasets: ["marked", "plain"].map((source) => ({ source, unit: "_all", status: "ok" })) });
    return Response.json({ ...PLAIN, ...hit(path.split("/")[3].replace(".metadata.json", "")) });
  }) as typeof fetch;
};
test("a data warning is passed on whole and once for each source, also in lists; a source without one has none", async () => {
  api();
  const run = async (tool: string, args: Record<string, unknown>) => JSON.parse(await executeTool(tool, args, ctxFor(false)));
  const s = await run("search_series", { query: "prices" });
  assert.deepEqual(s.data_warnings, { marked: NOTICE });
  assert.equal(Object.keys(s)[0], "data_warnings", "first, so that nothing cuts it off");
  assert.equal(s.results.length, 4);
  assert.deepEqual((await run("series_details", { series_id: "marked:1" })).data_warnings, { marked: NOTICE });
  assert.ok(!("data_warnings" in await run("series_details", { series_id: "plain:1" })));
  assert.deepEqual((await run("data_freshness", {})).data_warnings, { marked: NOTICE });
  assert.ok(!("data_warnings" in await run("data_freshness", { source: "plain" })));
});
test("a long answer is cut, the warning is not; the ledger is still an answer when the source list cannot be read", async () => {
  api({ "/v1/catalog": () => Response.json({ total: 25, results: Array.from({ length: 25 }, (_, i) => ({ ...hit("marked:" + i), title: "x".repeat(900) })) }) });
  const long = await executeTool("search_series", { query: "prices", limit: 25 }, ctxFor(false));
  assert.match(long, /\[truncated\]$/);
  assert.ok(long.includes(JSON.stringify(NOTICE)));
  for (const down of [() => new Response("x", { status: 503 }), () => { throw new Error("down"); }]) {
    api({ "/v1/sources": down });
    const f = JSON.parse(await executeTool("data_freshness", {}, ctxFor(false)));
    assert.equal(f.datasets.length, 2);
    assert.ok(!("data_warnings" in f));
  }
});
test("data_freshness gives the source list 5 seconds, and the ledger the usual 20", async (t) => {
  api();
  const made = globalThis.fetch, stopped: string[] = [];
  t.mock.timers.enable({ apis: ["setTimeout"] });
  globalThis.fetch = ((u: string, o: RequestInit) => new Promise((_, no) =>
    o.signal!.addEventListener("abort", () => { stopped.push(new URL(u).pathname); no(new Error("time")); }))) as typeof fetch;
  try {
    const answer = executeTool("data_freshness", {}, ctxFor(false));
    t.mock.timers.tick(5000);
    assert.deepEqual(stopped, ["/v1/sources"]);
    t.mock.timers.tick(15000);
    assert.deepEqual(stopped, ["/v1/sources", "/v1/last-updates"]);
    await answer;
  } finally { globalThis.fetch = made; }
});
test("prepare_download: the warning is in the answer and on the offer that the page shows, for signed-in and anonymous users", async () => {
  api();
  const user = ctxFor(true), anon = ctxFor(false), control = ctxFor(true);
  assert.ok((await executeTool("prepare_download", { series_id: "marked:1" }, user)).endsWith(NOTICE));
  assert.equal(user.offers[0].warning, NOTICE);
  assert.ok((await executeTool("prepare_download", { series_id: "marked:1" }, anon)).endsWith(NOTICE));
  assert.doesNotMatch(await executeTool("prepare_download", { series_id: "plain:1" }, control), /warning/i);
  assert.ok(!("warning" in control.offers[0]));
});
test("a note about a part of a table is passed on as a note, not as a warning", async () => {
  const x = { series_id: "mixed:1", source: "mixed", title: "T" };
  api({ "/v1/catalog": () => Response.json({ total: 1, results: [{ ...x, data_mark: "Part: men" }] }), "/v1/series/mixed:1.metadata.json": () => Response.json({ ...x, data_note: "Note: men only.", data_mark: "Part: men" }) });
  const s = JSON.parse(await executeTool("search_series", { query: "prices" }, ctxFor(false)));
  assert.deepEqual([s.results[0].data_mark, "data_warnings" in s], ["Part: men", false]);
  const d = JSON.parse(await executeTool("series_details", { series_id: "mixed:1" }, ctxFor(false)));
  assert.deepEqual([d.data_note, "data_warnings" in d], ["Note: men only.", false]);
  const user = ctxFor(true), p = await executeTool("prepare_download", { series_id: "mixed:1" }, user);
  assert.ok(p.endsWith("Note: men only.") && !p.includes("data_warning") && !("warning" in user.offers[0]));
});
test("a warning for some series names them, never the whole source; two texts of one source are both kept", async () => {
  const at = (n: number, more = {}) => ({ series_id: `mixed:${n}`, source: "mixed", title: "T", ...more });
  const part = (t: string) => ({ data_warning: t, data_warning_scope: "series" });
  const run = async (tool: string, args: Record<string, unknown>) => JSON.parse(await executeTool(tool, args, ctxFor(false)));
  api({
    "/v1/catalog": () => Response.json({ total: 4, results: [at(1, part("One.")), at(2, part("One.")), at(3, part("Two.")), at(4)] }),
    "/v1/sources": () => Response.json({ sources: [{ source: "mixed", series_warnings: [{ series: 3, warning: "One." }, { series: 3, warning: "Two." }] }] }),
    "/v1/last-updates": () => Response.json({ generated: "g", datasets: [{ source: "mixed", unit: "_all", status: "ok" }] }),
    "/v1/series/mixed:1.metadata.json": () => Response.json(at(1, part("One."))),
    "/v1/series/mixed:4.metadata.json": () => Response.json(at(4)),
  });
  assert.deepEqual((await run("search_series", { query: "prices" })).data_warnings, { "only mixed:1, mixed:2": "One.", "only mixed:3": "Two." });
  assert.deepEqual((await run("series_details", { series_id: "mixed:1" })).data_warnings, { "only mixed:1": "One." });
  assert.ok(!("data_warnings" in await run("series_details", { series_id: "mixed:4" })));
  assert.deepEqual((await run("data_freshness", {})).data_warnings, { "3 series of mixed, not all": "One. Two." });
  api({ "/v1/catalog": () => Response.json({ total: 13, results: Array.from({ length: 13 }, (_, i) => at(i, part("One."))) }) });
  assert.match(Object.keys((await run("search_series", { query: "prices", limit: 20 })).data_warnings)[0], /mixed:9 and 3 more in this answer$/);
});
