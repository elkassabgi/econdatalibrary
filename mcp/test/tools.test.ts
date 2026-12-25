// Every tool, called by a real MCP client over an in-memory transport, against a stubbed fetch.
// No network, no key. Each stub answers in the shape the live API answers in (read 2026-12-23).
import assert from "node:assert/strict";
import { afterEach, test } from "node:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { registerTools } from "../src/tools.ts";
import { VERSION } from "../src/texts.ts";
import { LIMITS } from "../src/upstream.ts";

const realFetch = globalThis.fetch;
afterEach(() => { globalThis.fetch = realFetch; });

const KEY = "hfd_test_key_never_shown";
type Handler = (u: URL, headers: Record<string, string>) => Response | Promise<Response>;
interface Call { url: URL; headers: Record<string, string> }

const json = (b: unknown, status = 200) => new Response(JSON.stringify(b), { status, headers: { "content-type": "application/json" } });

/** Routes by path; an unexpected request is an error, never a silent 200. */
function stub(routes: Record<string, Handler>): Call[] {
  const calls: Call[] = [];
  globalThis.fetch = (async (input: string | URL, init?: RequestInit) => {
    const url = new URL(String(input));
    const headers = (init?.headers ?? {}) as Record<string, string>;
    calls.push({ url, headers });
    const h = routes[url.pathname];
    if (!h) throw new Error(`unexpected request ${url.pathname}`);
    return h(url, headers);
  }) as typeof fetch;
  return calls;
}

async function client(key: string | null): Promise<Client> {
  const server = new McpServer({ name: "elkassabgidata", version: VERSION });
  registerTools(server, () => key);
  const [a, b] = InMemoryTransport.createLinkedPair();
  const c = new Client({ name: "test", version: "1" });
  await Promise.all([server.connect(a), c.connect(b)]);
  return c;
}

async function call(name: string, args: Record<string, unknown>, key: string | null = null) {
  const c = await client(key);
  const r = await c.callTool({ name, arguments: args }) as { content: Array<{ text: string }>; isError?: boolean };
  await c.close();
  const t = r.content.map((x) => x.text).join("\n");
  assert.ok(!t.includes(KEY), "the key must never be in an answer");
  assert.doesNotMatch(t.replace(/^\S+,NaN$/gm, ""), /\bNaN\b|undefined|\[object/, "an unformatted value reached the user");
  return { text: t, isError: r.isError === true };
}

const SOURCES = { total: 4, sources: [
  { source: "cbs_nl", name: "Statistics Netherlands", license: { name: "cc-by-4.0", commercial_ok: true, no_modify: false },
    freshness: { status: null, last_updated: null, cadence: null, data_through: "2070-12-31" } },
  { source: "ecb", name: "European Central Bank", license: { name: "x", commercial_ok: true, no_modify: true },
    freshness: { status: "ok", last_updated: "2026-07-16T18:57:46+00:00", cadence: "daily", data_through: "2026-06-03" } },
  { source: "istat", name: "Istat", license: { name: "y", commercial_ok: false },
    freshness: { status: "late", last_updated: "2026-07-14T11:23:06+00:00", cadence: "monthly", data_through: "2050-12-31" } },
  { source: "worldbank", name: "World Bank", license: { name: "Source-specific terms — see terms_url", url: "https://example.org/terms" },
    freshness: { status: "ok", last_updated: "2026-12-11T06:03:42+00:00", cadence: "weekly", data_through: "2024-12-31" } },
] };
const LEDGER = { generated: "2026-12-23T19:37:32Z", datasets: [
  { source: "ecb", unit: "_all", status: "partial", last_updated: "2026-07-16T18:57:46+00:00", last_obs_date: "2031-12-31", next_update_expected: "2026-07-17" },
  { source: "istat", unit: "_all", status: "late", last_updated: "2026-07-14T11:23:06+00:00", next_update_expected: "2026-08-13" },
  { source: "worldbank", unit: "_all", status: "no_change", last_updated: "2026-12-11T06:03:42+00:00" },
  { source: "not_offered", unit: "_all", status: "ok", last_updated: "2026-12-20T00:00:00+00:00" },
] };
const sources: Handler = () => json(SOURCES);
const META = { series_id: "bls:X", title: "CPI", frequency: "M", geography: "US", unit: null, start_date: "2020-01-01",
  end_date: "2020-03-01", license: { name: "us-public-domain", commercial_ok: true }, attribution: "Source: BLS", last_updated: "2026-12-19T23:03:28+00:00" };

/** A CSV answer; `len` as the string path declares it, or none as the streamed path does. */
const csv = (body: string, opt: { len?: boolean; headers?: Record<string, string> } = {}): Response => {
  const r = new Response(new Blob([body]).stream(), { headers: { "content-type": "text/csv", ...(opt.headers ?? {}) } });
  if (opt.len !== false) r.headers.set("content-length", String(new TextEncoder().encode(body).length));
  return r;
};
const rows = (id: string, values: Array<[string, string]>) => "series_id,obs_date,value\n" + values.map(([d, v]) => `${id},${d},${v}\n`).join("");
const seriesRoutes = (id: string, answer: Handler, meta: Handler = () => json({ ...META, series_id: id })) => ({
  [`/v1/series/${encodeURIComponent(id)}.metadata.json`]: meta,
  [`/v1/series/${encodeURIComponent(id)}.csv`]: answer,
});

test("the list of tools", async () => {
  const c = await client(null);
  const { tools } = await c.listTools();
  assert.deepEqual(tools.map((t) => t.name).sort(), [
    "check_econ_series_values", "get_auth_status", "get_data_freshness", "get_econ_bundle_manifest", "get_econ_series",
    "get_econ_series_metadata", "get_family_status", "get_hf_download_link", "get_hf_file_manifest", "get_hf_variables_dictionary",
    "get_ip_download_link", "list_econ_sources", "list_hf_tickers", "list_ip_bundles", "search_econ_series",
  ]);
  for (const t of tools) assert.equal(t.annotations?.readOnlyHint, true, t.name);
  await c.close();
});

// ── search_econ_series ──────────────────────────────────────────────────────
test("search: results, no '?' for a field the catalogue does not have, future end dates marked, lower bound said", async () => {
  const calls = stub({ "/v1/sources": sources, "/v1/catalog": () => json({ total: 1000, total_is_lower_bound: true, results: [
    { series_id: "cbs_nl:1", title: "Prognose", frequency: null, geography: null, unit: null, start_date: "2003-12-31", end_date: "2070-12-31", license_id: "cc-by-4.0" },
    { series_id: "bls:2", title: "CPI", frequency: "M", geography: "US", unit: null, start_date: "2003-12-31", end_date: "2020-12-31", license_id: "pd" }] }) });
  const r = await call("search_econ_series", { query: "bevolking", source: "cbs_nl", limit: 2, lang: "fr", offset: 5 });
  assert.equal(r.isError, false);
  assert.match(r.text, /^At least 1,000 series match/);
  assert.match(r.text, /Prognose 2003-12-31→2070-12-31 \(ends after today\)/);
  assert.match(r.text, /CPI \[M, US\] 2003-12-31→2020-12-31 ·/);
  const q = calls.find((c) => c.url.pathname === "/v1/catalog")!.url.searchParams;
  assert.deepEqual([q.get("source"), q.get("lang"), q.get("offset"), q.get("limit")], ["cbs_nl", "fr", "5", "2"]);
});
test("search: an unknown source is refused before the catalogue is asked", async () => {
  const calls = stub({ "/v1/sources": sources });
  const r = await call("search_econ_series", { query: "prices", source: "world" });
  assert.equal(r.isError, true);
  assert.match(r.text, /not a source id.*Close matches: worldbank/);
  assert.equal(calls.length, 1);
});
test("search: a failed search inside one source is asked once, and never reads as 'no series'", async () => {
  const failed = () => json({ error: "internal_error", detail: "text for the operator" }, 500);
  let calls = stub({ "/v1/sources": sources, "/v1/catalog": failed });
  const r = await call("search_econ_series", { query: "prices", source: "istat" });
  assert.equal(r.isError, true);
  assert.match(r.text, /the service could not answer this request just now/);
  assert.doesNotMatch(r.text, /internal_error|operator|\b500\b/, "a fault inside the service is not described to the user");
  assert.match(r.text, /does not mean that no series exists/);
  assert.equal(calls.filter((c) => c.url.pathname === "/v1/catalog").length, 1);
  calls = stub({ "/v1/catalog": failed });
  await call("search_econ_series", { query: "prices" });
  assert.equal(calls.length, 2, "one retry when no source is given");
});
test("search: no result is not presented as proof of absence", async () => {
  stub({ "/v1/catalog": () => json({ total: 0, results: [] }) });
  const r = await call("search_econ_series", { query: "zzqq" });
  assert.match(r.text, /^0 series match "zzqq"\. No result is not proof/);
});
test("search: an answer without a list of results is an error, not 'no series'", async () => {
  for (const body of [{}, { total: 0 }, { total: 3, results: null }, { results: { a: 1 } }, null, []]) {
    stub({ "/v1/catalog": () => json(body) });
    const r = await call("search_econ_series", { query: "prices" });
    assert.ok(r.isError && /could not be read/.test(r.text) && !/series match/.test(r.text), JSON.stringify(body));
  }
});
test("the 5xx answers that the contract defines are relayed; any other one is not described", async () => {
  for (const [code, status] of [["not_migrated", 501], ["resolver_empty", 502], ["data_unavailable", 502]] as const) {
    stub(seriesRoutes("a:b", () => json({ error: code, detail: "why" }, status)));
    const r = await call("get_econ_series", { series_id: "a:b" }, KEY);
    assert.ok(r.isError && r.text.includes(`HTTP ${status} (${code} — why)`) && !/Try again later/.test(r.text), r.text);
  }
  stub(seriesRoutes("a:b", () => json({ error: "other", detail: "why" }, 502)));
  assert.doesNotMatch((await call("get_econ_series", { series_id: "a:b" }, KEY)).text, /other|why/);
});
test("search: the source list being unreadable does not block a search", async () => {
  stub({ "/v1/sources": () => json({}, 404), "/v1/catalog": () => json({ total: 0, results: [] }) });
  assert.equal((await call("search_econ_series", { query: "prices", source: "istat" })).isError, false);
});

// ── get_econ_series ─────────────────────────────────────────────────────────
test("series: without a key the answer is an error that names the key, and no data is asked for", async () => {
  const calls = stub(seriesRoutes("bls:X", () => { throw new Error("must not be asked"); }));
  const r = await call("get_econ_series", { series_id: "bls:X" });
  assert.equal(r.isError, true);
  assert.match(r.text, /^API KEY NEEDED - no data was read for bls:X/);
  assert.match(r.text, /in the catalogue: CPI, 2020-01-01 to 2020-03-01/);
  assert.match(r.text, /https:\/\/econdatalibrary\.com\/account/);
  assert.ok(calls.every((c) => !c.url.pathname.endsWith(".csv")));
});
test("series: without a key an unknown id is said to be unknown", async () => {
  stub(seriesRoutes("no:thing", () => json({}, 500), () => json({ error: "not_found" }, 404)));
  assert.match((await call("get_econ_series", { series_id: "no:thing" })).text, /does not know this exact id/);
});
test("series: a licence refusal (451) comes before the key message", async () => {
  stub(seriesRoutes("a:b", () => json({}, 500), () => json({ error: "not_redistributable", detail: "publisher terms" }, 451)));
  const r = await call("get_econ_series", { series_id: "a:b" });
  assert.match(r.text, /HTTP 451 \(not_redistributable — publisher terms\)/);
  assert.doesNotMatch(r.text, /API KEY NEEDED/);
});
test("series: a retired id (410) gives its new ids, and comes before the key message", async () => {
  const gone = () => json({ error: "id_replaced", detail: "This series number is closed: bea:SAINC4:50:01000 = Wages", new_ids: ["bea:SAINC4:50:01000"] }, 410);
  stub(seriesRoutes("bea:50:01000", () => json({}, 500), gone));
  for (const tool of ["get_econ_series", "get_econ_series_metadata"]) {
    const r = await call(tool, { series_id: "bea:50:01000" });
    assert.equal(r.isError, true);
    assert.match(r.text, /HTTP 410 \(id_replaced — This series number is closed: bea:SAINC4:50:01000 = Wages\)/, tool);
    assert.doesNotMatch(r.text, /API KEY NEEDED|does not know/);
  }
});
test("series: a refused key says so and does not show the key", async () => {
  const calls = stub(seriesRoutes("bls:X", () => json({ error: "auth_required", detail: "key" }, 401)));
  const r = await call("get_econ_series", { series_id: "bls:X" }, KEY);
  assert.equal(r.isError, true);
  assert.match(r.text, /refused the key/);
  assert.equal(calls.find((c) => c.url.pathname.endsWith(".csv"))!.headers["X-API-Key"], KEY);
  assert.ok(calls.filter((c) => !c.url.pathname.endsWith(".csv")).every((c) => !c.headers["X-API-Key"]), "the key goes to the data call only");
});
test("series: a small series comes back whole, with licence and value check", async () => {
  const calls = stub(seriesRoutes("bls:X", () => csv(rows("bls:X", [["2020-01-01", "1.5"], ["2020-02-01", "2.5"], ["2020-03-01", "0"]]))));
  const r = await call("get_econ_series", { series_id: "bls:X", date_from: "2020-01-01", date_to: "2020-12-31", geo: "USA" }, KEY);
  assert.equal(r.isError, false);
  assert.match(r.text, /3 rows; showing all 3 rows/);
  assert.match(r.text, /Value check \(all 3 rows of the window read\): 3 numbers, 0 empty; 1 are zero; smallest 0, largest 2\.5/);
  assert.match(r.text, /bls:X,2020-02-01,2\.5/);
  assert.match(r.text, /License: us-public-domain/);
  const q = calls.at(-1)!.url.searchParams;
  assert.deepEqual([q.get("raw"), q.get("from"), q.get("to"), q.get("geo")], ["1", "2020-01-01", "2020-12-31", "USA"]);
});
test("series: rows that are all empty are an error with a loud warning", async () => {
  stub(seriesRoutes("cbs:E", () => csv(rows("cbs:E", [["2020-01-01", ""], ["2020-02-01", "NaN"], ["2020-03-01", "."]]))));
  const r = await call("get_econ_series", { series_id: "cbs:E" }, KEY);
  assert.equal(r.isError, true);
  assert.match(r.text, /0 numbers, 3 empty/);
  assert.match(r.text, /NO REAL VALUES/);
});
test("series: numbers dated after today are counted apart and the newest number up to today is named", async () => {
  stub(seriesRoutes("cbs:P", () => csv(rows("cbs:P", [["2020-12-31", "1"], ["2021-12-31", "2"], ["2090-12-31", "3"]]))));
  const r = await call("get_econ_series", { series_id: "cbs:P" }, KEY);
  assert.match(r.text, /1 rows are dated after today/);
  assert.match(r.text, /newest number dated today or before is 2021-12-31/);
});

// ── what a value check may say, window by window and layout by layout ──
const FHFA = "dataset,series_key,obs_date,hpi,hpi_1990,hpi_2000,annual_change\n";
const both = async (id: string, body: string, args: Record<string, unknown> = {}) => {
  stub(seriesRoutes(id, () => csv(body)));
  return [await call("check_econ_series_values", { series_id: id }, KEY), await call("get_econ_series", { series_id: id, ...args }, KEY)];
};
test("B1: an empty value column is an error, whatever the other columns hold", async () => {
  // year and period filled; and the annual layout with a filled rebased column
  for (const body of ["dataset,series_key,obs_date,year,period,hpi\nd,k,2024-01-01,2024,1,\nd,k,2024-04-01,2024,2,\n",
    FHFA + "annual_cbsa,01,2023-12-31,,95.1,88.0,2.1\nannual_cbsa,01,2024-12-31,,96.1,89.0,2.2\n"]) {
    const [c, g] = await both("fhfa:annual_cbsa:01", body);
    assert.ok(c.isError && g.isError);
    assert.match(c.text, /^fhfa:annual_cbsa:01: NO REAL VALUES - the value column hpi holds no number\n/);
    assert.match(g.text, /WARNING: NO REAL VALUES - every value cell is empty/);
    assert.doesNotMatch(c.text + g.text, /VALUES FOUND/);
  }
});
test("B1: the value column of each source with its own columns", async () => {
  const cases: Array<[string, string, RegExp]> = [
    ["fhfa:annual_cbsa:01", FHFA + "annual_cbsa,01,2024-12-31,101.5,,,\n", /NUMBERS IN THE VALUE COLUMN hpi\n/],
    ["fhfa:hpi_master:traditional|purchase-only|monthly|USA", "dataset,series_key,obs_date,index_nsa,index_sa,rstderr\nhpi_master,k,2024-01-01,10,,\n",
      /NUMBERS IN THE VALUE COLUMN index_nsa; EMPTY VALUE COLUMNS: index_sa\n/],
    ["treasury:avg_interest_rates:marketable:total_marketable", "series_key,obs_date,record_date,security_desc,avg_interest_rate_amt,record_calendar_year\nk,2024-01-31,2024-01-31,T,3.1,2024\n",
      /NUMBERS IN THE VALUE COLUMN avg_interest_rate_amt\n/],
    ["treasury:debt_to_penny:debt_held_public_amt", "series_key,obs_date,debt_held_public_amt,tot_pub_debt_out_amt\nk,2024-01-31,null,5\n",
      /NO REAL VALUES - the value column debt_held_public_amt holds no number\n/],
    ["census:advm3:DXD:NO:sa", "series_key,obs_date,cell_value,time_slot_id,category_code,us\nk,2024-01-01,(S),0,1,1\n", /NO REAL VALUES - the value column cell_value holds no number\n/],
    ["census:eits__marts", "series_key,obs_date,cell_value,time_slot_id,us\nk,2024-01-01,5,0,1\n", /NUMBERS IN THE VALUE COLUMN cell_value\n/],
    ["census:intltrade__exports__hs#010", "series_key,obs_date,E_COMMODITY,ALL_VAL_MO,ALL_VAL_YR,YEAR\nk,2024-01-01,0101,7,,2024\n",
      /NUMBERS IN THE VALUE COLUMN ALL_VAL_MO; EMPTY VALUE COLUMNS: ALL_VAL_YR\n/],
  ];
  for (const [id, body, head] of cases) {
    const [c] = await both(id, body);
    assert.match(c.text, head, id);
    assert.equal(c.isError, /NO REAL VALUES/.test(c.text), id);
  }
});
test("B1: where no rule names the value column, that is said, and key columns alone are an error", async () => {
  let [c, g] = await both("census:bds", "series_key,obs_date,NAICS,FIRM,EMP,YEAR\nk,2020-01-01,00,12,,2020\nk,2021-01-01,00,13,,2021\n");
  assert.match(c.text, /^census:bds: VALUE COLUMN NOT KNOWN - numbers in FIRM; EMPTY COLUMNS: EMP\n/);
  assert.match(g.text, /THE VALUE COLUMN IS NOT KNOWN to this tool/);
  assert.equal(c.isError || g.isError, false);
  [c, g] = await both("census:bds", "series_key,obs_date,NAICS,FIRM,YEAR,geo_level_code\nk,2020-01-01,00,,2020,1\n");
  assert.ok(c.isError && g.isError);
  assert.match(c.text, /^census:bds: NO NUMBERS OUTSIDE KEY AND DATE COLUMNS\n/);
  // a column that the rule expects and the file does not have is not guessed either
  [c] = await both("fhfa:annual_cbsa:01", "dataset,series_key,obs_date,price\nd,k,2020-01-01,5\n");
  assert.match(c.text, /VALUE COLUMN NOT KNOWN[\s\S]*the expected value column \(hpi\) is not in the file/);
  // a list of companies has no value: that is not an empty series
  [c] = await both("wikidata:Q42", "series_key,qid,name,sec_cik,inception\nQ42,Q42,Acme,12345,1950-01-01\n");
  assert.equal(c.isError, false);
  assert.match(c.text, /^wikidata:Q42: NOT A TIME SERIES/);
});
test("B3: 'latest' in a file with its own columns, newest first: the order and the dates after today are said", async () => {
  const id = "treasury:avg_interest_rates:marketable:total_marketable";
  const file = (years: number[]) => "record_date,avg_interest_rate_amt\n" + years.map((y) => `${y}-01-01,${y - 1900}\n`).join("");
  const years = Array.from({ length: 30 }, (_, i) => 2098 - i * 4);
  let [, g] = await both(id, file(years), { rows_from: "latest", max_rows: 10 });
  assert.match(g.text, /not in date order.*sort it by record_date/);
  assert.match(g.text, /rows are dated after today.*newest number dated today or before is 20\d\d-01-01/);
  [, g] = await both(id, file([...years].reverse()), { rows_from: "latest", max_rows: 10 });
  assert.doesNotMatch(g.text, /not in date order/);
  [, g] = await both(id, "avg_interest_rate_amt\n" + "1.5\n".repeat(30), { rows_from: "latest", max_rows: 10 });
  assert.match(g.text, /no date column was found, so the order of the rows was not checked/);
});
test("B4: a window without rows is not an empty series, and it is asked once", async () => {
  const none = () => json({ error: "resolver_empty", detail: "it has zero observations" }, 502);
  let calls = stub(seriesRoutes("bls:X", none));
  let r = await call("get_econ_series", { series_id: "bls:X", date_from: "2026-06-01" }, KEY);
  assert.equal(r.isError, true);
  assert.match(r.text, /NO ROWS IN THIS WINDOW \(2026-06-01 to the end\)\. This does not say that the series is empty\. The catalogue says the series runs from 2020-01-01 to 2020-03-01: ask for a window inside/);
  assert.doesNotMatch(r.text, /zero observations/);
  const asked = () => calls.filter((c) => c.url.pathname.endsWith(".csv")).length;
  assert.equal(asked(), 1);
  // without a window the API's words are relayed; another 5xx is still tried twice
  r = await call("get_econ_series", { series_id: "bls:X" }, KEY);
  assert.match(r.text, /resolver_empty/);
  calls = stub(seriesRoutes("bls:X", () => json({ error: "internal_error" }, 500)));
  await call("get_econ_series", { series_id: "bls:X" }, KEY);
  assert.equal(asked(), 2);
});
test("B5: a window or a part that is empty is not a verdict on the series", async () => {
  stub(seriesRoutes("bls:X", () => csv(rows("bls:X", [["2026-12-01", ""]]))));
  let r = await call("get_econ_series", { series_id: "bls:X", date_from: "2026-12-01" }, KEY);
  assert.ok(r.isError);
  assert.match(r.text, /NO NUMBERS IN THIS WINDOW - every value cell is empty\. This says nothing about the rest/);
  assert.doesNotMatch(r.text, /NO REAL VALUES|Do not analyse this series/);
  // a read that stops at the size limit before the first number
  const chunk = new TextEncoder().encode("x:a,2020-01-01,\n".repeat(60_000));
  let sent = 0;
  stub(seriesRoutes("x:a", () => new Response(new ReadableStream({ pull(c) {
    if (sent === 0) c.enqueue(new TextEncoder().encode("series_id,obs_date,value\n"));
    c.enqueue(chunk); sent += chunk.length;
    if (sent > 80e6) c.close();
  } }), { headers: { "x-econdl-citation-omitted": "large-object", "content-encoding": "gzip", "content-length": "900000" } })));
  r = await call("check_econ_series_values", { series_id: "x:a" }, KEY);
  assert.match(r.text, /^x:a: NO NUMBERS IN THE PART THAT WAS READ\n/);
  assert.doesNotMatch(r.text, /NO REAL VALUES|Do not analyse this series/);
});
test("B6: no tool schema has a $ref; every argument keeps its own type", async () => {
  const c = await client(null);
  const { tools } = await c.listTools();
  await c.close();
  for (const t of tools) assert.doesNotMatch(JSON.stringify(t.inputSchema), /\$ref/, t.name);
  const p = tools.find((t) => t.name === "get_econ_series")!.inputSchema.properties as Record<string, { type?: string }>;
  assert.deepEqual([p.date_from.type, p.date_to.type], ["string", "string"]);
});
test("S1: the series of a table that hold no number are counted", async () => {
  const table = (empty: number, order: number[]) => rows("", []) + order.map((i) =>
    `t:${String(i).padStart(3, "0")},2020-01-01,${i < empty ? "" : 5}\nt:${String(i).padStart(3, "0")},2021-01-01,${i < empty ? "" : 6}\n`).join("");
  const up = Array.from({ length: 100 }, (_, i) => i);
  for (const order of [up, [...up].reverse()]) {
    const [c, g] = await both("cbs_nl:t", table(40, order));
    assert.match(c.text, /^cbs_nl:t: REAL VALUES FOUND, BUT 40 OF 100 SERIES HOLD NO NUMBER\n/);
    assert.match(g.text, /WARNING: 40 of the 100 series hold no number at all, for example t:0\d\d ; /);
  }
  const [c] = await both("cbs_nl:t", table(0, up));
  assert.match(c.text, /^cbs_nl:t: REAL VALUES FOUND\n/);
});
test("a large series whose length was lost on the way is shown as not proved, never refused and never called whole", async () => {
  const lost = { len: false, headers: { "x-econdl-citation-omitted": "large-object", "content-encoding": "gzip" } };
  stub(seriesRoutes("bls:X", () => csv(rows("bls:X", [["2020-01-01", "1"], ["2020-02-01", "2"]]), lost)));
  let r = await call("get_econ_series", { series_id: "bls:X" }, KEY);
  assert.equal(r.isError, false);
  assert.match(r.text, /^bls:X — at least 2 rows received \(NOT PROVED COMPLETE\); showing the 2 rows received\nNOT PROVED COMPLETE: .*There may be more rows/m);
  assert.match(r.text, /bls:X,2020-02-01,2/);
  r = await call("check_econ_series_values", { series_id: "bls:X" }, KEY);
  assert.match(r.text, /^bls:X: at least 2 rows received \(NOT PROVED COMPLETE\) - REAL VALUES FOUND in the part that was read\n/);
  stub(seriesRoutes("bls:X", () => csv(rows("bls:X", [["2020-01-01", ""]]), lost)));
  r = await call("check_econ_series_values", { series_id: "bls:X" }, KEY);
  assert.match(r.text, /^bls:X: at least 1 rows received \(NOT PROVED COMPLETE\) - NO NUMBERS IN THE PART THAT WAS READ/);
  // the other case: the length arrived, so nothing is said
  stub(seriesRoutes("bls:X", () => { const a = csv(rows("bls:X", [["2020-01-01", "1"]]), lost); a.headers.set("content-length", "999"); return a; }));
  assert.doesNotMatch((await call("get_econ_series", { series_id: "bls:X" }, KEY)).text, /NOT PROVED/);
});
// ── C1: an answer that is not proved complete ──
const LOST = { len: false, headers: { "x-econdl-citation-omitted": "large-object" } };
const L = "series_id,obs_date,value\n";
const lostBoth = async (body: string, args: Record<string, unknown> = {}) => {
  stub(seriesRoutes("bls:X", () => csv(body, LOST)));
  return [await call("get_econ_series", { series_id: "bls:X", ...args }, KEY), await call("check_econ_series_values", { series_id: "bls:X" }, KEY)];
};
test("C1/N1: not proved and cut in the last number: the piece is in no table and no count", async () => {
  const [g, c] = await lostBoth(L + "bls:X,2025-11-01,1200.5\nbls:X,2025-12-01,1210.5\nbls:X,2026-01-01,12", { rows_from: "latest", max_rows: 10 });
  assert.match(g.text, /^bls:X — at least 2 rows received \(NOT PROVED COMPLETE\); showing the 2 rows received$/m);
  assert.match(c.text, /^bls:X: at least 2 rows received \(NOT PROVED COMPLETE\) - REAL VALUES FOUND in the part that was read\n/);
  for (const r of [g, c]) {
    assert.doesNotMatch(r.text, /2026-01-01|showing all|\ball \d/);
    assert.match(r.text, /2 numbers, 0 empty; 0 are zero; smallest 1200\.5, largest 1210\.5/);
    assert.match(r.text, /the last rows received may not be the newest\. The last line had no line end, .*left out of the table and of all counts/);
  }
});
test("C1/N4: not proved and cut in the date: no second series, no empty series", async () => {
  for (const r of await lostBoth(L + "bls:X,2025-12-01,5\nbls:X,20")) {
    assert.match(r.text, /at least 1 rows received \(NOT PROVED COMPLETE\)/);
    assert.doesNotMatch(r.text, /2 series|WARNING|bls:X,20$/m);
  }
});
test("C1: a cut on a line end leaves nothing out; the last series is not judged; the last rows are 'received'", async () => {
  // b lost its numbers in the cut: it may not be called empty
  let [g, c] = await lostBoth(L + "a,2020-01-01,1\na,2020-02-01,2\nb,2020-01-01,\n");
  assert.doesNotMatch(g.text + c.text, /had no line end|HOLD NO NUMBER|hold no number/);
  assert.match(g.text, /in at least 2 series/);
  const many = L + Array.from({ length: 50 }, (_, i) => `bls:X,${1970 + i}-01-01,${i}\n`).join("");
  [g, c] = await lostBoth(many, { max_rows: 10, rows_from: "latest" });
  assert.match(g.text, /showing the last 10 rows received, which may not be the newest\n/);
  assert.match(c.text, /\nLast rows received, which may not be the newest:\n/);
  [g] = await lostBoth(many, { max_rows: 10 });
  assert.match(g.text, /showing the first 6 and the last 4 rows received, which may not be the newest\n/);
  // nothing whole arrived: not an empty series, and not a broken contract
  for (const body of ["series_id,obs", L + "bls:X,20"]) {
    [g] = await lostBoth(body);
    assert.ok(g.isError && /no whole data row arrived.*This says nothing about the series/.test(g.text));
  }
  // an open quoted field is a cut row too
  [g] = await lostBoth(L + 'bls:X,2020-01-01,1\n"bls:X, a\n');
  assert.match(g.text, /at least 1 rows received[\s\S]*had no line end/);
  // decoded on the way with the old length: more bytes than announced
  stub(seriesRoutes("bls:X", () => { const a = csv(L + "bls:X,2020-01-01,1\nbls:X,2020-02-01,1", LOST); a.headers.set("content-length", "30"); return a; }));
  assert.match((await call("get_econ_series", { series_id: "bls:X" }, KEY)).text, /at least 1 rows received \(NOT PROVED COMPLETE\)/);
});
test("C1: where the length proves the answer, a last line without a line end still counts", async () => {
  stub(seriesRoutes("bls:X", () => csv(L + "bls:X,2020-01-01,1\nbls:X,2020-02-01,2")));
  const g = await call("get_econ_series", { series_id: "bls:X" }, KEY);
  assert.match(g.text, /bls:X — 2 rows; showing all 2 rows\n[\s\S]*bls:X,2020-02-01,2/);
  assert.doesNotMatch(g.text, /NOT PROVED/);
});
test("a bundle manifest that stalls is late, not too large", async () => {
  const old = { ...LIMITS };
  Object.assign(LIMITS, { callMs: 200, tryMs: 200, bodyMs: 50 });
  try {
    stub({ "/v1/bundle": () => new Response(new ReadableStream({ start(c) { c.enqueue(new TextEncoder().encode("{")); } })) });
    let r = await call("get_econ_bundle_manifest", { ids: ["bls:X"] });
    assert.ok(r.isError && /did not arrive in time/.test(r.text) && !/larger/.test(r.text), r.text);
    stub({ "/v1/bundle": () => new Response("x".repeat(5e6)) });
    r = await call("get_econ_bundle_manifest", { ids: ["bls:X"] });
    assert.match(r.text, /larger than this tool can hold/);
    stub({ "/v1/bundle": () => new Response("{") });
    r = await call("get_econ_bundle_manifest", { ids: ["bls:X"] });
    assert.match(r.text, /not valid JSON/);
  } finally { Object.assign(LIMITS, old); }
});
test("S5: one time budget for a whole call, below the 60 s at which a client gives up", async () => {
  assert.ok(LIMITS.callMs + LIMITS.bodyMs < 55_000);
  const old = { ...LIMITS };
  Object.assign(LIMITS, { callMs: 400, tryMs: 200, bodyMs: 50, retryWaitMs: 10, retryNeedsMs: 150 });
  try {
    const stall = (init?: RequestInit) => new Promise<Response>((_, no) => init!.signal!.addEventListener("abort", () => no(new Error("aborted"))));
    const stalledBody = () => new Response(new ReadableStream({ pull() { return new Promise(() => {}); } }), { headers: { "content-length": "99" } });
    for (const mode of ["headers", "body"]) {
      globalThis.fetch = ((_: string, init?: RequestInit) => mode === "headers" ? stall(init) : Promise.resolve(stalledBody())) as typeof fetch;
      for (const [name, args] of [["get_econ_series", { series_id: "bls:X" }], ["search_econ_series", { query: "prices", source: "ecb" }], ["get_data_freshness", {}],
        ["get_econ_bundle_manifest", { source: "ecb" }], ["get_family_status", {}], ["get_hf_download_link", { ticker: "AAPL" }], ["list_ip_bundles", {}]] as const) {
        const t = Date.now();
        await call(name, args, KEY);
        assert.ok(Date.now() - t < 700, `${name}, stalled ${mode}: ${Date.now() - t} ms`);
      }
    }
  } finally { Object.assign(LIMITS, old); }
});

const day = (i: number) => new Date(Date.UTC(1900, 0, 1) + i * 86_400_000).toISOString().slice(0, 10);
const BIG = 40_000;
const big = () => rows("l:B", Array.from({ length: BIG }, (_, i) => [day(i), String(i)]));
test("series: a large stored object is answered, not refused: all rows counted, both ends shown", async () => {
  // the header of a gzip passthrough above the 1 MiB at which 1.1.0 gave up
  stub(seriesRoutes("l:B", () => {
    const r = csv(big(), { headers: { "x-econdl-citation-omitted": "large-object", "content-encoding": "gzip" } });
    r.headers.set("content-length", String(3 * 1024 * 1024));
    return r;
  }));
  const r = await call("get_econ_series", { series_id: "l:B", max_rows: 10 }, KEY);
  assert.equal(r.isError, false);
  assert.match(r.text, /40,000 rows; showing the first 6 and the last 4 rows/);
  assert.match(r.text, /all 40,000 rows read\): 40,000 numbers, 0 empty; 1 are zero; smallest 0, largest 39999/);
  assert.match(r.text, new RegExp(`l:B,${day(BIG - 1)},39999`));
  assert.match(r.text, /39,990 rows omitted/);
  const l = await call("get_econ_series", { series_id: "l:B", max_rows: 10, rows_from: "latest" }, KEY);
  assert.match(l.text, /showing the last 10 rows/);
  assert.ok(l.text.includes(`,${BIG - 10}\n`) && !l.text.includes(`,${BIG - 11}\n`));
  const f = await call("get_econ_series", { series_id: "l:B", max_rows: 10, rows_from: "first" }, KEY);
  assert.match(f.text, /showing the first 10 rows/);
  assert.ok(!f.text.includes(",39999\n"));
});
test("series: 'latest' in a file that is not in date order says so", async () => {
  const v = Array.from({ length: 20 }, (_, i) => [day(i % 10), String(i)] as [string, string]);
  stub(seriesRoutes("t:U", () => csv(rows("t:U", v))));
  assert.match((await call("get_econ_series", { series_id: "t:U", max_rows: 10, rows_from: "latest" }, KEY)).text, /not in date order/);
  assert.doesNotMatch((await call("get_econ_series", { series_id: "t:U", max_rows: 100 }, KEY)).text, /not in date order/);
  stub(seriesRoutes("t:U", () => csv(rows("t:U", v.map(([, x], i) => [day(i), x])))));
  assert.doesNotMatch((await call("get_econ_series", { series_id: "t:U", max_rows: 10 }, KEY)).text, /not in date order/);
});
test("series: very long rows are cut to whole rows and the count shown is the count sent", async () => {
  const wide = "date,rate_note\n" + Array.from({ length: 2000 }, (_, i) => `${day(i)},1${"x".repeat(100)}\n`).join("");
  stub(seriesRoutes("w:L", () => csv(wide)));
  const r = await call("get_econ_series", { series_id: "w:L", max_rows: 2000 }, KEY);
  assert.doesNotMatch(r.text, /Output truncated/);
  const m = /showing the first ([\d,]+) and the last ([\d,]+) rows/.exec(r.text)!;
  const said = Number(m[1].replace(",", "")) + Number(m[2].replace(",", ""));
  assert.equal(r.text.split("\n").filter((l) => /^\d{4}-\d\d-\d\d,1x/.test(l)).length, said);
});
test("series: a cut transfer is refused (no completeness line, wrong count, fewer bytes than announced)", async () => {
  const body = rows("bls:X", [["2020-01-01", "1"], ["2020-02-01", "2"]]);
  const run = async (a: Handler) => { stub(seriesRoutes("bls:X", a)); return call("get_econ_series", { series_id: "bls:X" }, KEY); };
  let r = await run(() => csv(body, { len: false }));
  assert.ok(r.isError && /cut off/.test(r.text));
  r = await run(() => csv(body + "# econdl-complete rows=3\n", { len: false }));
  assert.ok(r.isError && /says 3 rows but 2/.test(r.text));
  for (const headers of [{}, { "x-econdl-citation-omitted": "large-object" }]) {   // a plain body, small or large
    r = await run(() => { const a = csv(body, { headers }); a.headers.set("content-length", "99999"); return a; });
    assert.ok(r.isError && /bytes were received but the server announced 99999/.test(r.text));
  }
  r = await run(() => csv("series_id,obs_date,value\n"));
  assert.ok(r.isError && /no data rows at all/.test(r.text));
  // the control: the same body with the right line passes
  r = await run(() => csv(body + "# econdl-complete rows=2\n", { len: false }));
  assert.equal(r.isError, false);
  assert.ok(!r.text.includes("econdl-complete"));
});
test("series: a refused filter tells the caller to ask without it", async () => {
  stub(seriesRoutes("fhfa:a", () => json({ error: "unsupported_filter", detail: "wide" }, 400)));
  const r = await call("get_econ_series", { series_id: "fhfa:a", date_from: "2020-01-01" }, KEY);
  assert.ok(r.isError);
  assert.match(r.text, /Call again without date_from, date_to and geo/);
});
test("series: a read that is stopped early says INCOMPLETE and does not show 'last' rows", async () => {
  // 200 MB of text: the source gives one chunk again and again
  const chunk = new TextEncoder().encode("l:H,2000-01-01,1\n".repeat(60_000));
  let sent = 0;
  let cancelled = false;
  const stream = new ReadableStream<Uint8Array>({
    pull(c) {
      if (sent === 0) c.enqueue(new TextEncoder().encode("series_id,obs_date,value\n"));
      c.enqueue(chunk); sent += chunk.length;
      if (sent > 200e6) c.close();
    },
    cancel() { cancelled = true; },
  });
  stub(seriesRoutes("l:H", () => new Response(stream, { headers: { "x-econdl-citation-omitted": "large-object", "content-encoding": "gzip", "content-length": "50000000" } })));
  const r = await call("get_econ_series", { series_id: "l:H", max_rows: 10, rows_from: "latest" }, KEY);
  assert.equal(r.isError, false);
  assert.match(r.text, /more than [\d,]+ rows; showing the first 10 rows/);
  assert.match(r.text, /INCOMPLETE: this series is larger/);
  assert.match(r.text, /ask again with date_from\/date_to/);
  assert.match(r.text, /only the first [\d,]+ rows read/);
  assert.ok(cancelled, "the rest of the body must be cancelled");
});

// ── check_econ_series_values ────────────────────────────────────────────────
test("check values: real, empty and all-zero series are told apart; no key is an error", async () => {
  const run = async (v: string[]) => {
    stub(seriesRoutes("bls:X", () => csv(rows("bls:X", v.map((x, i) => [day(i), x])))));
    return call("check_econ_series_values", { series_id: "bls:X" }, KEY);
  };
  let r = await run(["1", "2", "", "4", "5"]);
  assert.ok(!r.isError && /^bls:X: REAL VALUES FOUND\n/.test(r.text));
  assert.match(r.text, /4 numbers, 1 empty/);
  assert.match(r.text, /Last successful update recorded for it: 2026-12-19/);
  assert.equal(r.text.split("\n").filter((l) => l.startsWith("bls:X,")).length, 5, "no row is shown twice");
  r = await run(["", "", ""]);
  assert.ok(r.isError && /^bls:X: NO REAL VALUES/.test(r.text));
  r = await run(["0", "0", "0.0"]);
  assert.match(r.text, /WARNING: every number is zero/);
  r = await run(["", "", "", "1"]);
  assert.match(r.text, /half or more of the value cells are empty/);
  r = await run(["", "1"]);
  assert.match(r.text, /half or more of the value cells are empty/, "exactly half too");
  stub(seriesRoutes("bls:X", () => json({}, 500)));
  assert.match((await call("check_econ_series_values", { series_id: "bls:X" })).text, /API KEY NEEDED/);
});

// ── a table that is given in one file for each year (api/CONTRACT.md) ──
const YEARS_NOTE = "This table has 300,000,000 rows. That is too much for one file, so we give it as 3 files, one for each year from 2022 to 2024.";
const YEARS = [{ year: "2022", rows: 90000000 }, { year: "2023", rows: 110000000 }, { year: "2024", month: "01", piece: 2, rows: 100000000 }];
const IN_YEARS = { ...META, series_id: "scb:T", csv_url: null, files_note: YEARS_NOTE, files: YEARS };
test("a table in years: without a year the tools name the files and ask for no data and no key", async () => {
  for (const tool of ["get_econ_series", "check_econ_series_values"]) {
    for (const key of [null, KEY]) {
      stub(seriesRoutes("scb:T", () => { throw new Error("must not be asked"); }, () => json(IN_YEARS)));
      const r = await call(tool, { series_id: "scb:T" }, key);
      assert.equal(r.isError, true);
      assert.match(r.text, /^scb:T: IN SEVERAL FILES - no data was read\. This table has 300,000,000 rows\./);
      assert.match(r.text, /year=2022 \(90,000,000 rows\); year=2023 .*year=2024 month=01 piece=2 [\s\S]*One year is not the whole table/);
      assert.doesNotMatch(r.text, /API KEY NEEDED/);
    }
  }
});
test("a table in years: the chosen file is asked for, and the answer says that it is one year", async () => {
  for (const tool of ["get_econ_series", "check_econ_series_values"]) {
    const body = "series_id,obs_date,value\nk,2024-01-01,1.5\n";
    const calls = stub(seriesRoutes("scb:T", () => new Response(body, { headers: { "content-type": "text/csv", "content-length": String(body.length) } }), () => json(IN_YEARS)));
    const r = await call(tool, { series_id: "scb:T", year: "2024", month: "01", piece: 2 }, KEY);
    assert.equal(r.isError, false, r.text);
    assert.match(r.text, /scb:T \(only year 2024, month 01, piece 2\)/);
    const q = calls.find((c) => c.url.pathname.endsWith(".csv"))!.url.searchParams;
    assert.deepEqual([q.get("year"), q.get("month"), q.get("piece"), q.get("raw")], ["2024", "01", "2", "1"]);
  }
});
test("month and piece without a year are refused before any request, also with dates beside a year", async () => {
  const calls = stub(seriesRoutes("scb:T", () => { throw new Error("must not be asked"); }, () => json(IN_YEARS)));
  for (const a of [{ month: "03" }, { piece: 2 }]) for (const tool of ["get_econ_series", "check_econ_series_values"]) {
    const r = await call(tool, { series_id: "scb:T", ...a }, KEY);
    assert.ok(r.isError && /month and piece need year\. No data was read/.test(r.text), r.text);
  }
  assert.match((await call("get_econ_series", { series_id: "scb:T", year: "2024", date_from: "2024-02-01" }, KEY)).text, /use year, or date_from and date_to, not both/);
  assert.equal(calls.length, 0);
});
test("a table in years: the refusal of the data call is relayed when the metadata could not be read", async () => {
  stub(seriesRoutes("scb:T", () => json({ error: "table_in_years", detail: YEARS_NOTE, files: YEARS.slice(0, 1) }, 400), () => json({}, 500)));
  const r = await call("get_econ_series", { series_id: "scb:T" }, KEY);
  assert.equal(r.isError, true);
  assert.match(r.text, /^scb:T: IN SEVERAL FILES .*\nThe files: year=2022 \(90,000,000 rows\)\./);
});

// ── a series for which the publisher shows no number (no_published_values) ──
const SENTENCE = "BEA withholds all values of this series";
const NONE = { ...META, series_id: "bea:X", title: "Income, one county", start_date: null, end_date: null, csv_url: null, no_published_values: SENTENCE };
test("no published values: the series tools give the sentence, ask for no data and no key", async () => {
  for (const tool of ["get_econ_series", "check_econ_series_values"]) {
    for (const key of [null, KEY]) {
      const calls = stub(seriesRoutes("bea:X", () => { throw new Error("must not be asked"); }, () => json(NONE)));
      const r = await call(tool, { series_id: "bea:X" }, key);
      assert.equal(r.isError, true);
      assert.match(r.text, /^bea:X: NO PUBLISHED VALUES - BEA withholds all values of this series\.\n/);
      assert.doesNotMatch(r.text, /API KEY NEEDED|\?|curl|\.csv/);
      assert.ok(calls.every((c) => !c.url.pathname.endsWith(".csv")));
    }
  }
});
test("no published values: the data call says it when the metadata could not be read", async () => {
  stub(seriesRoutes("bea:X", () => json({ error: "no_published_values", series_id: "bea:X", detail: SENTENCE }, 404), () => json({}, 404)));
  const r = await call("get_econ_series", { series_id: "bea:X" }, KEY);
  assert.equal(r.isError, true);
  assert.match(r.text, /^bea:X: NO PUBLISHED VALUES - BEA withholds all values of this series\./);
  // control: another 404 keeps its own words
  stub(seriesRoutes("bea:Y", () => json({ error: "not_found", detail: "no such id" }, 404), () => json({}, 404)));
  assert.match((await call("get_econ_series", { series_id: "bea:Y" }, KEY)).text, /HTTP 404 \(not_found — no such id\)/);
});
test("no published values: the metadata starts with the sentence; other series do not have it", async () => {
  stub(seriesRoutes("bea:X", () => json({}, 500), () => json(NONE)));
  let r = await call("get_econ_series_metadata", { series_id: "bea:X" });
  assert.equal(r.isError, false);
  assert.match(r.text, /^NO PUBLISHED VALUES - BEA withholds all values of this series\. There is nothing to download/);
  for (const v of [undefined, null, ""]) {
    stub(seriesRoutes("bls:X", () => json({}, 500), () => json({ ...META, no_published_values: v })));
    r = await call("get_econ_series_metadata", { series_id: "bls:X" });
    assert.match(r.text, /^\{/);
  }
});
test("no published values: a manifest without a URL offers no download; with one it does", async () => {
  const unresolved = [{ id: "bea:X", reason: `no_published_values: ${SENTENCE} (HTTP 404 on direct fetch)` }];
  stub({ "/v1/bundle": () => json({ "econdl:resource_url_count": 0, resources: [], "econdl:unresolved": unresolved }) });
  let r = await call("get_econ_bundle_manifest", { ids: ["bea:X"] });
  assert.match(r.text, /- bea:X: no_published_values: BEA withholds all values of this series/);
  assert.match(r.text, /There is nothing to download in this manifest\.$/);
  assert.doesNotMatch(r.text, /Fetch each URL|curl|API key/i);
  stub({ "/v1/bundle": () => json({ "econdl:resource_url_count": 1, resources: [{ name: "bls", path: ["/v1/series/bls%3AX.csv"] }], "econdl:unresolved": unresolved }) });
  r = await call("get_econ_bundle_manifest", { ids: ["bea:X", "bls:X"] });
  assert.match(r.text, /Fetch each URL with the key/);
  assert.doesNotMatch(r.text, /nothing to download/);
});
test("dates: an entry without dates says so, one missing date stays a '?', and a full range is unchanged", async () => {
  const row = { title: "T", license_id: "x" };
  stub({ "/v1/catalog": () => json({ total: 3, results: [
    { ...row, series_id: "bea:X", start_date: null, end_date: null },
    { ...row, series_id: "bea:Y", start_date: "2001-01-01", end_date: null },
    { ...row, series_id: "bea:Z", start_date: "2001-01-01", end_date: "2020-01-01" }] }) });
  const r = await call("search_econ_series", { query: "income county" });
  assert.match(r.text, /bea:X\n   T no dates in the catalogue · license:x/);
  assert.match(r.text, /bea:Y\n   T 2001-01-01→\? ·/);
  assert.match(r.text, /bea:Z\n   T 2001-01-01→2020-01-01 ·/);
  assert.doesNotMatch(r.text, /\?→\?/);
  stub(seriesRoutes("bls:X", () => json({}, 500), () => json({ ...META, start_date: null, end_date: null })));
  assert.match((await call("get_econ_series", { series_id: "bls:X" })).text, /in the catalogue: CPI, no dates in the catalogue\./);
});

// ── get_econ_series_metadata ────────────────────────────────────────────────
test("metadata: lang is passed on; a future end date and a missing update date are explained; 404 is an error", async () => {
  const p = "/v1/series/cbs_nl%3A1.metadata.json";
  const calls = stub({ [p]: () => json({ ...META, end_date: "2070-12-31", last_updated: null }) });
  let r = await call("get_econ_series_metadata", { series_id: "cbs_nl:1", lang: "es" });
  assert.equal(calls[0].url.searchParams.get("lang"), "es");
  assert.match(r.text, /NOTE on end_date 2070-12-31/);
  assert.match(r.text, /freshness is not known/);
  stub({ [p]: () => json(META) });
  r = await call("get_econ_series_metadata", { series_id: "cbs_nl:1" });
  assert.doesNotMatch(r.text, /NOTE/);
  stub({ [p]: () => json({ error: "not_found", detail: "unknown series id" }, 404) });
  r = await call("get_econ_series_metadata", { series_id: "cbs_nl:1" });
  assert.ok(r.isError && /HTTP 404/.test(r.text));
});

// ── list_econ_sources ───────────────────────────────────────────────────────
test("sources: licence flags, the terms link, paging, and an unreadable list", async () => {
  stub({ "/v1/sources": sources });
  let r = await call("list_econ_sources", {});
  assert.match(r.text, /^4 source\(s\):/);
  assert.match(r.text, /ecb — European Central Bank · x \[no modification\]/);
  assert.match(r.text, /istat — Istat · y \[non-commercial\]/);
  assert.match(r.text, /worldbank — World Bank · .*\(https:\/\/example\.org\/terms\)/);
  r = await call("list_econ_sources", { limit: 2, offset: 1 });
  assert.match(r.text, /showing 2-3; 1 more with offset=3/);
  r = await call("list_econ_sources", { contains: "BANK" });
  assert.match(r.text, /^2 source\(s\) matching "BANK"/);
  stub({ "/v1/sources": () => json({}, 404) });
  assert.equal((await call("list_econ_sources", {})).isError, true);
});

// ── get_data_freshness ──────────────────────────────────────────────────────
test("freshness: a source with no record is not called current, and its future date is not freshness", async () => {
  stub({ "/v1/sources": sources, "/v1/last-updates": () => json(LEDGER) });
  const r = await call("get_data_freshness", { source: "cbs_nl" });
  assert.equal(r.isError, false);
  assert.match(r.text, /cbs_nl - no update record · no successful update is recorded/);
  assert.match(r.text, /2070-12-31 \(AFTER TODAY - not a sign of freshness\)/);
  assert.match(r.text, /cannot say when the source was last checked/);
  assert.doesNotMatch(r.text, /verified initial load|data through/);
});
test("freshness: the latest run, the last full success and the newest date are three separate facts", async () => {
  stub({ "/v1/sources": sources, "/v1/last-updates": () => json(LEDGER) });
  const r = await call("get_data_freshness", { source: "ecb" });
  assert.match(r.text, /ecb - partial · last full success 2026-07-16 \(\d+ days ago\) · normal interval daily · next was expected 2026-07-17 · newest date in the data: 2026-06-03\n/);
  assert.doesNotMatch(r.text, /AFTER TODAY/);
});
test("freshness: the board puts late first, pages, and leaves out a source that is not offered", async () => {
  stub({ "/v1/sources": sources, "/v1/last-updates": () => json(LEDGER) });
  let r = await call("get_data_freshness", {});
  assert.match(r.text, /4 sources: late=1, partial=1, no update record=1, no_change=1/);
  assert.ok(r.text.indexOf("istat - late") < r.text.indexOf("worldbank - no_change"));
  assert.ok(!r.text.includes("not_offered"));
  r = await call("get_data_freshness", { limit: 1, offset: 1 });
  assert.match(r.text, /Showing 2-2; 2 more with offset=2/);
});
test("freshness: an unknown source and an unreadable list are errors; an unreadable ledger is said", async () => {
  stub({ "/v1/sources": sources, "/v1/last-updates": () => json(LEDGER) });
  assert.equal((await call("get_data_freshness", { source: "nope" })).isError, true);
  stub({ "/v1/sources": () => json({}, 404), "/v1/last-updates": () => json(LEDGER) });
  assert.equal((await call("get_data_freshness", {})).isError, true);
  stub({ "/v1/sources": sources, "/v1/last-updates": () => json({}, 404) });
  assert.match((await call("get_data_freshness", {})).text, /record of the latest runs could not be read/);
});

// ── get_econ_bundle_manifest ────────────────────────────────────────────────
test("bundle: exactly one input, no comma ids, a size check first, unresolved ids reported", async () => {
  stub({});
  assert.match((await call("get_econ_bundle_manifest", {})).text, /exactly one of/);
  assert.match((await call("get_econ_bundle_manifest", { ids: ["a:b,c"] })).text, /contain a comma/);
  let calls = stub({ "/v1/catalog": () => json({ total: 5255 }) });
  const big2 = await call("get_econ_bundle_manifest", { source: "cbs_nl" });
  assert.ok(big2.isError && /5,255 catalogued series/.test(big2.text));
  assert.equal(calls.length, 1);
  calls = stub({ "/v1/bundle": () => json({ "econdl:resource_url_count": 1, resources: [{ name: "bls", path: ["/v1/series/bls%3AX.csv"],
    "econdl:provenance": { name: "BLS", attribution: "Source: BLS", license: { name: "pd", commercial_ok: true } } }],
    "econdl:unresolved": [{ id: "no:thing", reason: "not_found" }] }) });
  const r = await call("get_econ_bundle_manifest", { ids: ["bls:X", "no:thing"] });
  assert.match(r.text, /1 series URL\(s\) in 1 source\(s\); 1 id\(s\) NOT resolved/);
  assert.match(r.text, /- no:thing: not_found/);
  assert.match(r.text, /No key is configured/);
});

// ── hf ──────────────────────────────────────────────────────────────────────
const HF_OBJECTS = [
  { version: "clean", dataset: "bars", timeframe: "1min", format: "parquet", record: 1, sha256: "a".repeat(64), bytes: 100, row_count: 9, observed_through: "2026-12-14", published_utc: "2026-12-23T19:15:59Z" },
  { version: "clean", dataset: "bars", timeframe: "daily", format: "parquet", record: 1, sha256: "b".repeat(64), bytes: 50, row_count: 3, observed_through: "2026-12-14", published_utc: "2026-12-23T19:15:57Z" },
  { version: "clean", dataset: "quality", timeframe: null, format: "parquet", record: null },
];
const hf = { "/v1/manifest/BRK-B": () => json({ ticker: "BRK-B", objects: HF_OBJECTS }), "/v1/manifest/ZZZZQ": () => json({ error: "no" }, 404) };

test("hf link: intervals, a ticker with a hyphen, the file's own record, the terms and the attribution", async () => {
  stub(hf);
  let r = await call("get_hf_download_link", { ticker: "brk-b", timeframe: "daily" });
  assert.equal(r.isError, false);
  assert.match(r.text, /https:\/\/api\.hfdatalibrary\.com\/v1\/download\/BRK-B\?version=clean&timeframe=daily&format=parquet&via=mcp/);
  assert.match(r.text, /50 bytes, 3 rows, data through 2026-12-14, .*sha256 b{64}/);
  assert.match(r.text, /https:\/\/hfdatalibrary\.com\/pages\/terms/);
  assert.match(r.text, /Data provided for free by IEX/);
  assert.match(r.text, /No key is configured/);
  r = await call("get_hf_download_link", { ticker: "BRK-B", dataset: "quality" }, KEY);
  assert.match(r.text, /v1\/quality\/BRK-B\?version=clean&via=mcp/);
  assert.match(r.text, /gap rate/);
  assert.doesNotMatch(r.text, /25 academic variables/, "the quality file is not the variables file");
});
test("hf link: no link for an unknown ticker, a missing file, or a CSV that does not exist", async () => {
  const calls = stub(hf);
  let r = await call("get_hf_download_link", { ticker: "ZZZZQ" });
  assert.ok(r.isError && !r.text.includes("/v1/download/"));
  r = await call("get_hf_download_link", { ticker: "BRK-B", version: "raw" });
  assert.ok(r.isError && /not this file/.test(r.text));
  const n = calls.length;
  for (const a of [{ timeframe: "daily", format: "csv" }, { dataset: "variables", format: "csv" }, { dataset: "variables", timeframe: "daily" }]) {
    r = await call("get_hf_download_link", { ticker: "BRK-B", ...a });
    assert.ok(r.isError && !r.text.includes("https://api."), JSON.stringify(a));
  }
  assert.equal(calls.length, n, "these need no request");
});
test("hf link: when the file list cannot be read the link is given and said to be unchecked", async () => {
  stub({ "/v1/manifest/AAPL": () => json({}, 429) });
  const r = await call("get_hf_download_link", { ticker: "AAPL" });
  assert.ok(!r.isError && /this link was not checked/.test(r.text));
});
test("hf manifest: every file with its record; an unknown ticker is an error", async () => {
  stub(hf);
  const r = await call("get_hf_file_manifest", { ticker: "BRK-B" });
  assert.match(r.text, /^BRK-B: 3 files\n- clean bars 1min parquet: 100 bytes, 9 rows/);
  assert.match(r.text, /- clean quality parquet: in the store; no size or hash record/);
  assert.equal((await call("get_hf_file_manifest", { ticker: "ZZZZQ" })).isError, true);
});
test("hf tickers: prefix, paging, unreadable", async () => {
  stub({ "/v1/symbols": () => json({ count: 3, symbols: [{ ticker: "AAPL" }, { ticker: "BF-B" }, { ticker: "BRK-B" }] }) });
  let r = await call("list_hf_tickers", { starts_with: "b" });
  assert.match(r.text, /2 ticker\(s\) starting with B \(of 3\):\nBF-B, BRK-B/);
  r = await call("list_hf_tickers", { limit: 2 });
  assert.match(r.text, /3 ticker\(s\), showing 1-2; 1 more with offset=2/);
  stub({ "/v1/symbols": () => new Response("<html>", { status: 200 }) });
  assert.equal((await call("list_hf_tickers", {})).isError, true);
});
test("hf dictionary: 25 numbered variables", async () => {
  const r = await call("get_hf_variables_dictionary", {});
  assert.equal(r.text.split("\n").filter((l) => /^\d+\. /.test(l)).length, 25);
});

// ── ip ──────────────────────────────────────────────────────────────────────
const IP = { bundles: [{ vintage: "v2026-07-16", file: "assignee_year.parquet", bytes: 58327037, description: "Panel" },
  { vintage: "v2026-07-16", file: "patent_measures.parquet", bytes: 249017877, description: null }], citation: "USPTO" };
test("S4: the hf link and the event-study prompt name the trading days with no data, and the download limit", async () => {
  const meta = { start_date: "2022-03-07", end_date: "2026-12-11", data_updated: "2026-12-23T18:10:02Z", missing_days: ["2026-11-27", "2026-12-14"] };
  stub({ ...hf, "/data/metadata.json": () => json(meta) });
  let r = await call("get_hf_download_link", { ticker: "BRK-B", timeframe: "daily" });
  assert.match(r.text, /covers 2022-03-07 to 2026-12-11\. Trading days inside that range with no data as of 2026-12-23T18:10:02Z: 2026-11-27\. /);
  assert.match(r.text, /100 downloads per minute per account/);
  stub({ ...hf, "/data/metadata.json": () => json({ ...meta, missing_days: [] }) });
  assert.match((await call("get_hf_download_link", { ticker: "BRK-B", timeframe: "daily" })).text, /No trading day inside that range is listed as missing/);
  stub(hf);   // the list cannot be read: that is said, and the link is still given
  r = await call("get_hf_download_link", { ticker: "BRK-B", timeframe: "daily" });
  assert.ok(!r.isError && /could not be read just now: read it with get_family_status/.test(r.text));
  const c = await client(null);
  const p = await c.getPrompt({ name: "hf_event_study", arguments: { ticker: "AAPL", event_date: "2026-11-27" } });
  await c.close();
  assert.match((p.messages[0].content as { text: string }).text, /get_family_status lists the trading days with no data: if 2026-11-27/);
});
test("S3: the ip tools state the period of the patents", async () => {
  stub({ "/v1/bundles": () => json(IP) });
  for (const [name, a] of [["list_ip_bundles", {}], ["get_ip_download_link", { file: "patent_measures.parquet" }]] as const) {
    assert.match((await call(name, a)).text, /US patents granted 1976-01-06 to 2025-12-30 \(vintage v2026-07-16\)/);
  }
  const c = await client(null);
  const { tools } = await c.listTools();
  await c.close();
  for (const n of ["list_ip_bundles", "get_ip_download_link"]) {
    const d = tools.find((t) => t.name === n)!.description!;
    assert.ok(d.includes("granted 1976 to 2025") && !d.includes("full-history"), n);
  }
});
test("ip: the bundles, the newest link, and no link for a vintage or file that is not served", async () => {
  stub({ "/v1/bundles": () => json(IP) });
  assert.match((await call("list_ip_bundles", {})).text, /v2026-07-16\/assignee_year\.parquet \(58 MB\)/);
  let r = await call("get_ip_download_link", { file: "patent_measures.parquet" });
  assert.match(r.text, /\/v1\/bundles\/v2026-07-16\/patent_measures\.parquet/);
  for (const a of [{ file: "patent_measures.parquet", vintage: "v1999-01-01" }, { file: "other.parquet" }]) {
    r = await call("get_ip_download_link", a);
    assert.ok(r.isError && /It serves: v2026-07-16\/assignee_year/.test(r.text));
  }
});

// ── family ──────────────────────────────────────────────────────────────────
test("family status: live figures and the days that are not in the data; one library down does not hide the others", async () => {
  const routes = {
    "/data/metadata.json": () => json({ tickers: 1253, bars_clean: 307228004, start_date: "2022-03-07", end_date: "2026-12-11",
      update_summary: "Daily update.", data_updated: "2026-12-23T18:10:02Z", missing_days: ["2026-12-10", "2026-12-14", "bad"] }),
    "/v1/stats": (u: URL) => u.host.startsWith("api.ip")
      ? json({ bundles: 2, vintages: ["v2026-07-16"], total_bytes: 307344914, source: "USPTO" })
      : json({ individual_series: 3190863550, observations: 24054980219, sources_catalogued: 319, as_of: "2026-08-23", method: "m", recalculating: true, recalculating_note: "may change" }),
  };
  stub(routes);
  let r = await call("get_family_status", {});
  assert.match(r.text, /1,253 tickers, 307,228,004 clean 1-minute bars from IEX Exchange HIST, 2022-03-07 to 2026-12-11/);
  assert.match(r.text, /Trading days inside that range with no data as of 2026-12-23T18:10:02Z: 2026-12-10\.\n/, "a day after end_date is not a gap");
  assert.match(r.text, /3,190,863,550 individual series.*measured 2026-08-23.*NOTE: may change/);
  assert.match(r.text, /2 patent\/innovation bundles \(307 MB\)/);
  stub({ ...routes, "/data/metadata.json": () => json({}) });
  r = await call("get_family_status", {});
  assert.match(r.text, /HF Data Library: status ledger unreachable/);
  assert.match(r.text, /individual series/);
});
test("auth status: masked, and honest that the key is not tested", async () => {
  let r = await call("get_auth_status", {}, KEY);
  assert.match(r.text, /A key is configured \(hfd_…, 24 chars\)/);
  assert.match(r.text, /does not test it/);
  r = await call("get_auth_status", {});
  assert.match(r.text, /^No key configured/);
});

test("resources and prompts can be read", async () => {
  const c = await client(null);
  const { resources } = await c.listResources();
  assert.deepEqual(resources.map((x) => x.uri).sort(), ["elkassabgidata://about", "elkassabgidata://honesty", "elkassabgidata://variables"]);
  for (const x of resources) assert.ok(((await c.readResource({ uri: x.uri })).contents[0] as { text: string }).text.length > 200);
  const p = await c.getPrompt({ name: "analyze_econ_series", arguments: { series_id: "bls:X" } });
  assert.match((p.messages[0].content as { text: string }).text, /bls:X/);
  assert.equal((await c.listPrompts()).prompts.length, 3);
  await c.close();
});

// ── data warnings (src/warnings.ts) ─────────────────────────────────────────
const NOTICE = 'Data warning: made for this test. A 0 can be "(D)".  Two spaces stay. ' + "Long text. ".repeat(60) + "END OF THE NOTICE.";
const HEAD = "DATA WARNING for the source 'marked'.";
const said = (t: string) => t.split(NOTICE.trim()).length - 1;
const TWO = { total: 2, sources: [
  { source: "marked", name: "Marked Bank", license: { name: "x" }, data_warning: NOTICE, freshness: { status: "ok", last_updated: "2026-12-11T06:03:42+00:00", cadence: "weekly", data_through: "2024-12-31" } },
  { source: "plain", name: "Plain Bank", license: { name: "x" }, freshness: { status: "ok", last_updated: "2026-12-11T06:03:42+00:00", cadence: "weekly", data_through: "2024-12-31" } } ] };
const hit = (id: string) => ({ series_id: id, source: id.split(":")[0], title: "T", start_date: "2000-01-01", end_date: "2020-01-01", license_id: "x",
  ...(id.startsWith("marked") ? { data_warning: NOTICE } : {}) });
const metaOf = (id: string) => () => json({ ...META, series_id: id, source: id.split(":")[0], ...(id.startsWith("marked") ? { data_warning: NOTICE } : {}) });
const manifest = (srcs: string[]) => json({ "econdl:resource_url_count": srcs.length, resources: srcs.map((s) => ({ name: s, path: [`/v1/series/${s}%3A1.csv`],
  "econdl:provenance": { name: s, ...(s === "marked" ? { data_warning: NOTICE } : {}) } })) });

test("a data warning of the API stands first, once and unchanged in every answer that names the source; another source has none", async () => {
  const both = (src: string) => ({
    "/v1/sources": () => json(TWO), "/v1/last-updates": () => json(LEDGER),
    "/v1/catalog": () => json({ total: 3, results: ["1", "2", "3"].map((n) => hit(`${src}:${n}`)) }),
    "/v1/bundle": () => manifest([src]),
    ...seriesRoutes(`${src}:1`, () => csv(rows(`${src}:1`, [["2020-01-01", "1"], ["2020-02-01", "0"]])), metaOf(`${src}:1`)),
  });
  const asks: Array<[string, (s: string) => Record<string, unknown>, string | null]> = [
    ["search_econ_series", () => ({ query: "prices" }), null],
    ["search_econ_series", (s) => ({ query: "prices", source: s }), null],
    ["get_econ_series", (s) => ({ series_id: `${s}:1` }), KEY],
    ["get_econ_series", (s) => ({ series_id: `${s}:1` }), null],              // no key: the answer still names the series
    ["check_econ_series_values", (s) => ({ series_id: `${s}:1` }), KEY],
    ["get_econ_series_metadata", (s) => ({ series_id: `${s}:1` }), null],
    ["list_econ_sources", (s) => ({ contains: s }), null],
    ["get_data_freshness", (s) => ({ source: s }), null],
    ["get_econ_bundle_manifest", (s) => ({ ids: [`${s}:1`] }), null],
    ["get_econ_bundle_manifest", (s) => ({ source: s }), null],
  ];
  for (const [tool, args, key] of asks) {
    stub(both("marked"));
    const r = await call(tool, args("marked"), key);
    assert.ok(r.text.startsWith(HEAD), `${tool}: ${r.text.slice(0, 120)}`);
    assert.equal(said(r.text), 1, tool);
    stub(both("plain"));
    const c = await call(tool, args("plain"), key);
    assert.doesNotMatch(c.text, /data.warning/i, tool);
    assert.equal(r.isError, c.isError, tool);
    assert.equal(r.text.slice(r.text.indexOf(NOTICE.trim()) + NOTICE.trim().length + 2).replaceAll("marked", "plain").replaceAll("Marked", "Plain"), c.text, `${tool}: nothing else changes`);
  }
});
test("in a list with both kinds only the source with a notice is named in the warning, also when the list is long", async () => {
  stub({ "/v1/sources": () => json(TWO), "/v1/last-updates": () => json(LEDGER), "/v1/bundle": () => manifest(["plain", "marked"]),
    "/v1/catalog": () => json({ total: 4, results: ["plain:1", "marked:1", "marked:2", "plain:2"].map(hit) }) });
  for (const [tool, args] of [["search_econ_series", { query: "prices" }], ["list_econ_sources", {}], ["get_data_freshness", {}],
    ["get_econ_bundle_manifest", { ids: ["plain:1", "marked:1"] }]] as const) {
    const r = await call(tool, args);
    assert.ok(r.text.startsWith(HEAD), tool);
    assert.equal(said(r.text), 1, tool);
    assert.doesNotMatch(r.text, /DATA WARNING for the source 'plain'/, tool);
  }
  const page = await call("list_econ_sources", { limit: 1, offset: 1 });
  assert.doesNotMatch(page.text, /DATA WARNING/, "a page that does not show the source does not carry its warning");
  // an answer that is cut at its size limit keeps the whole notice
  stub({ "/v1/catalog": () => json({ total: 50, results: Array.from({ length: 50 }, (_, i) => ({ ...hit(`marked:${i}`), title: "x".repeat(2_000) })) }) });
  const cut = await call("search_econ_series", { query: "prices", limit: 50 });
  assert.match(cut.text, /Output truncated/);
  assert.equal(said(cut.text), 1);
});
test("refusals and failures that name the source carry it too", async () => {
  const catalogDown = () => json({ error: "x" }, 503);
  stub({ "/v1/sources": () => json(TWO), "/v1/catalog": catalogDown });
  const failed = await call("search_econ_series", { query: "prices", source: "marked" });
  assert.equal(failed.isError, true);
  assert.ok(failed.text.startsWith(HEAD));
  // an answer that cannot be read says nothing about the series, but the source is still named
  for (const body of [{}, { total: 0 }, null]) {
    stub({ "/v1/sources": () => json(TWO), "/v1/catalog": () => json(body) });
    const unread = await call("search_econ_series", { query: "prices", source: "marked" });
    assert.ok(unread.isError && unread.text.startsWith(HEAD) && /could not be read/.test(unread.text), JSON.stringify(body));
    assert.equal(said(unread.text), 1);
    assert.doesNotMatch((await call("search_econ_series", { query: "prices", source: "plain" })).text, /DATA WARNING/);
  }
  stub({ "/v1/sources": () => json(TWO) });
  const near = await call("search_econ_series", { query: "prices", source: "mark" });
  assert.match(near.text, /Close matches: marked/);
  assert.equal(said(near.text), 1);
  stub({ "/v1/catalog": () => json({ total: 5_000, results: [hit("marked:1")] }) });
  const big = await call("get_econ_bundle_manifest", { source: "marked" });
  assert.match(big.text, /has 5,000 catalogued series/);
  assert.equal(said(big.text), 1);
});
test("when the metadata cannot be read, the header of the CSV answer gives the warning", async () => {
  const id = "marked:1", body = () => rows(id, [["2020-01-01", "1"]]);
  for (const [headers, n] of [[{ "x-econdl-data-warning": NOTICE.trim() }, 1], [{}, 0]] as const) {
    stub(seriesRoutes(id, () => csv(body(), { headers }), () => json({ error: "x" }, 500)));
    const r = await call("get_econ_series", { series_id: id }, KEY);
    assert.equal(r.isError, false);
    assert.equal(said(r.text), n);
  }
});
test("a warning for some series names them, and is not said of the whole source", async () => {
  const part = { data_warning: "Made part.", data_warning_scope: "series" }, plain = (id: string) => ({ series_id: id, source: "mixed", title: "T" });
  const FOR = "DATA WARNING for the series mixed:1, not for all of 'mixed'. Tell the user this before you give or use their values:\nMade part.\n\n";
  const list = { total: 1, sources: [{ source: "mixed", name: "Mixed", license: { name: "x" }, series_warnings: [{ series: 1200, warning: "Made part." }], freshness: { status: "ok", last_updated: "2026-12-11T06:03:42+00:00", cadence: "weekly" } }] };
  stub({ "/v1/catalog": () => json({ total: 2, results: [{ ...plain("mixed:1"), ...part }, plain("mixed:2")] }), "/v1/sources": () => json(list), "/v1/last-updates": () => json(LEDGER) });
  assert.ok((await call("search_econ_series", { query: "prices" })).text.startsWith(FOR));
  assert.ok((await call("search_econ_series", { query: "prices", source: "mixed" })).text.startsWith(FOR), "the row names the series, so the count of the source list is not needed");
  assert.match((await call("list_econ_sources", {})).text, /^DATA WARNING for 1,200 series of the source 'mixed', not for all of it/);
  stub({ "/v1/catalog": () => json({ total: 1, results: [plain("mixed:2")] }) });
  assert.doesNotMatch((await call("search_econ_series", { query: "prices" })).text, /WARNING/, "control: a series outside");
  stub({ "/v1/catalog": () => json({ total: 13, results: Array.from({ length: 13 }, (_, i) => ({ ...plain(`mixed:${i}`), ...part })) }) });
  const many = (await call("search_econ_series", { query: "prices" })).text;
  assert.match(many, /mixed:9 and 3 more in this answer, not for all/);
  for (const id of ["mixed:1", "mixed:2"]) {
    const extra = id === "mixed:1" ? part : {};
    stub(seriesRoutes(id, () => csv(rows(id, [["2020-01-01", "1"]]), id === "mixed:1" ? { headers: { "x-econdl-data-warning": "Made part." } } : {}), () => json({ ...META, series_id: id, source: "mixed", ...extra })));
    for (const tool of ["get_econ_series", "get_econ_series_metadata"]) {
      const t = (await call(tool, { series_id: id }, KEY)).text;
      if (id === "mixed:1") { assert.ok(t.startsWith(FOR), tool); assert.equal(t.split("Made part.").length, 2, tool); assert.ok(!t.includes("data_warning_scope")); }
      else assert.doesNotMatch(t, /WARNING/, tool);
    }
  }
  stub({ "/v1/bundle": () => json({ "econdl:resource_url_count": 2, resources: [{ name: "mixed", path: ["/v1/series/mixed%3A1.csv", "/v1/series/mixed%3A2.csv"],
    "econdl:provenance": { name: "Mixed", series_warnings: [{ series: 1, warning: "Made part.", series_ids: ["mixed:1"] }] } }] }) });
  assert.ok((await call("get_econ_bundle_manifest", { ids: ["mixed:1", "mixed:2"] })).text.startsWith(FOR));
});
test("a note about a part of a table: the mark in a list, the text with the series, never as a warning", async () => {
  const id = "mixed:1", list = { series_id: id, source: "mixed", title: "T", data_mark: "Part of a table: men" }, NOTE = "Note: we hold men only.";
  stub({ "/v1/catalog": () => json({ total: 1, results: [list] }) });
  const s = (await call("search_econ_series", { query: "prices" })).text;
  assert.ok(s.includes("\n   Part of a table: men") && !/WARNING/.test(s));
  const body = () => rows(id, [["2020-01-01", "1"]]), head = { headers: { "x-econdl-data-note": NOTE } };
  for (const meta of [() => json({ ...META, series_id: id, source: "mixed", data_note: NOTE, data_mark: "m" }), () => json({ error: "x" }, 500)]) {
    stub(seriesRoutes(id, () => csv(body(), head), meta));
    for (const tool of ["get_econ_series", "check_econ_series_values"]) {
      const t = (await call(tool, { series_id: id }, KEY)).text;
      assert.equal(t.split(NOTE).length, 2, tool);
      assert.doesNotMatch(t, /WARNING/, tool);
    }
  }
  stub({ "/v1/bundle": () => json({ "econdl:resource_url_count": 2, resources: [{ name: "mixed", path: ["/v1/series/mixed%3A1.csv", "/v1/series/mixed%3A2.csv"],
    "econdl:provenance": { name: "Mixed", series_notes: [{ series_id: id, mark: "Part of a table: men" }] } }] }) });
  const b = (await call("get_econ_bundle_manifest", { ids: [id, "mixed:2"] })).text;
  assert.ok(b.includes("mixed%3A1.csv (Part of a table: men)\n") && b.split("Part of a table").length === 2);
});
test("two warnings of one source are both kept", async () => {
  stub({ "/v1/catalog": () => json({ total: 2, results: ["One.", "Two."].map((data_warning, i) => ({ series_id: `mixed:${i}`, source: "mixed", title: "T", data_warning, data_warning_scope: "series" })) }) });
  const t = (await call("search_econ_series", { query: "prices" })).text;
  assert.match(t, /mixed:0, not[^]*One\.[^]*mixed:1, not[^]*Two\./);
});
test("no notice text and no list of marked sources stands in the server's code", async () => {
  const { readFileSync, readdirSync } = await import("node:fs");
  const texts = (Object.values(JSON.parse(readFileSync(new URL("../../catalog/source_notices.json", import.meta.url), "utf8"))) as any[]).flat() as Array<Record<string, string>>;
  for (const dir of ["../src/", "../../assistant/src/"]) for (const f of readdirSync(new URL(dir, import.meta.url))) {
    const code = readFileSync(new URL(dir + f, import.meta.url), "utf8");
    for (const t of texts) for (const part of [t.title, t.text.slice(0, 60), t.action.slice(0, 60)]) assert.ok(!code.includes(part), f);
  }
});
