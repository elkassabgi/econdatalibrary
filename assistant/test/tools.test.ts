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
