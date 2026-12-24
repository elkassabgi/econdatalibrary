// A BLS id that lives inside a public table is found by key lookups, and the answer names the table and the id.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { BLS_HEAD_MAX, blsSeriesId, blsTableIds } from "../src/blsTables.ts";
import { handleCatalog } from "../src/catalog.ts";
import { originRequest } from "../src/edge.ts";
import { handleMetadata } from "../src/metadata.ts";
import { handleSeriesCsv } from "../src/series.ts";

const OE = "OEUS010000000000000000001", TABLE = "bls:table:oe:OEUS01000000";
const OR = "ORUM100000000000012";
const PD = "bls:table:pd:PDU10";
const HELD = ["bls:CUUR0000SA0", TABLE, "bls:table:or", PD];
type Call = { sql: string; binds: unknown[] };

/** A catalogue that holds HELD: it answers key lookups only, and no text search finds anything. */
function world(withheldIds: string[] = [], closed: string[] = [], supported = "bls,bea") {
  const calls: Call[] = [];
  const db = {
    prepare(sql: string) {
      const run = (binds: unknown[]) => {
        calls.push({ sql, binds });
        const ids = sql.includes("json_each(?)") ? JSON.parse(String(binds[0])) as string[]
          : /series_id = \?/.test(sql) ? [String(binds[0])] : [];
        return HELD.filter((h) => ids.includes(h) && !sql.includes(`'${h}'`))
          .map((h) => ({ series_id: h, source_id: "bls", title: `title of ${h}` }));
      };
      const stmt = (b: unknown[]) => ({
        all: async () => ({ results: sql.includes("COUNT(") ? (calls.push({ sql, binds: b }), []) : run(b) }),
        first: async () => sql.includes("COUNT(") ? (calls.push({ sql, binds: b }), { n: 0 }) : run(b)[0] ?? null,
      });
      return { bind: (...b: unknown[]) => stmt(b), ...stmt([]) };
    },
  };
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  const env = { CATALOG: db, CATALOG_CLIMATE: db, SUPPORTED_SOURCES: supported } as any;
  const wh = { ids: new Set(withheldIds), etag: "t", from: "store", closed: new Set(closed) };
  const ask = async (qs: string) => {
    calls.length = 0;
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    return JSON.parse(await (await handleCatalog(new URL(`https://x/v1/catalog?${qs}`), env, wh as any)).text());
  };
  return { env, calls, ask };
}

test("what a BLS id looks like, and the tables that could hold it", () => {
  assert.equal(blsSeriesId(` bls:${OE.toLowerCase()} `), OE);
  for (const q of ["unemployment", "covid-2019", "or2025", "OEUS01 000000", "bls:table:oe", "12345678901", ""]) {
    assert.equal(blsSeriesId(q), q === "covid-2019" ? "COVID-2019" : null, q);
  }
  for (const q of ["EBUEDUCJRINCBXAP", "PDUACRD#", "PDUACRDAF__", "PDU1011#", "pdu1011#1", "bls:PDU2011#101"]) assert.equal(blsSeriesId(q), q.replace(/^bls:/, "").toUpperCase());
  for (const q of ["ebullience", "EBUEDUCJRINCBXAPX", "PDU#1011", "PDU1011", "CUUR0000SA0#", "pdu-files", "PDUCTION", "PDU1011#'x"]) assert.equal(blsSeriesId(q), null, q);
  assert.ok(blsTableIds("PDU1011#").includes("bls:table:pd:PDU10"));
  const ids = blsTableIds(OE);
  assert.equal(ids.length, 1 + BLS_HEAD_MAX);
  assert.deepEqual([ids[0], ids[1], ids[12], ids[14]],
                   ["bls:table:oe", "bls:table:oe:O", TABLE, "bls:table:oe:OEUS0100000000"]);
});

test("the longest public head is inside the lookup", () => {
  const g = JSON.parse(readFileSync(new URL("../../../tools/bls_grain.json", import.meta.url), "utf8")).surveys;
  const heads = Object.values(g).map((e) => (e as { prefix?: number }).prefix ?? 0);
  assert.ok(heads.length > 60 && Math.max(...heads) <= BLS_HEAD_MAX, String(Math.max(...heads)));
});

for (const qs of [`q=${OE}`, `q=${OE.toLowerCase()}`, `q=bls:${OE}`, `q=${OE}&source=bls`, `q=bls:${OE}&source=bls`]) {
  test(`the search finds the table: ${qs}`, async () => {
    const w = world(), r = await w.ask(qs);
    assert.deepEqual([r.total, r.results.map((x: { series_id: string }) => x.series_id)], [1, [TABLE]]);
    assert.deepEqual([r.inside_table.series_id, r.inside_table.tables], [OE, [TABLE]]);
    assert.ok(r.inside_table.detail.includes(`rows with series_id ${OE}`));
    assert.ok(w.calls.every((c) => !/LIKE \?/.test(c.sql)), "no LIKE: it would read every row of the source");
  });
}

test("an id with a # is found as %23, in the search and in the 404 of an address", async () => {
  for (const qs of ["q=PDU1011%23", "q=bls:pdu1011%231&source=bls"]) {
    const r = await world().ask(qs);
    assert.deepEqual([r.total, r.inside_table.tables], [1, [PD]], qs);
  }
  const req = originRequest(new Request("https://x/v1/series/bls%3APDU1011%231.csv"),
                            { ORIGIN_URL: "https://o.example", ORIGIN_SECRET: "s" } as never)!;
  const path = new URL(req.url).pathname;                              // the edge hands the address on unchanged
  assert.equal(path, "/v1/series/bls%3APDU1011%231.csv");
  const id = decodeURIComponent(path.slice("/v1/series/".length, -".csv".length));
  const b = JSON.parse(await (await handleSeriesCsv(id, new URL(req.url), world().env, undefined, undefined, [])).text());
  assert.deepEqual([b.error, b.series_id, b.inside_table.tables], ["not_found", "bls:PDU1011#1", [PD]]);
});

test("a series with its own row is found as before, without the note", async () => {
  for (const qs of ["q=CUUR0000SA0", "q=CUUR0000SA0&source=bls"]) {
    const r = await world().ask(qs);
    assert.deepEqual([r.total, r.results[0].series_id, "inside_table" in r], [1, "bls:CUUR0000SA0", false], qs);
  }
});

test("with source=bls an id is only looked up by key, also when nothing is found", async () => {
  const w = world(), r = await w.ask("q=CUUR0000SA0XX&source=bls");
  assert.equal(r.total, 0);
  assert.ok(w.calls.length >= 3 && w.calls.every((c) => !/LIKE \?|MATCH/.test(c.sql)), JSON.stringify(w.calls));
  assert.ok(w.calls.some((c) => c.binds.includes("bls:CUUR0000SA0XX") && c.binds.includes("bls:CUUR0000SA0XY")), "a key range");
  const word = world();
  await word.ask("q=onfarm&source=bls");
  assert.ok(word.calls.some((c) => /MATCH/.test(c.sql)), "a word is still searched");
});

test("nothing is named for a word, an unknown survey, another source, or a table that is not shown", async () => {
  assert.equal("inside_table" in await world().ask("q=unemployment"), false);
  assert.equal("inside_table" in await world().ask("q=ZZUS010000000000000000001"), false);
  assert.equal("inside_table" in await world().ask(`q=${OE}&source=bea`), false);
  assert.equal("inside_table" in await world().ask(`q=${OR}`), true, "the control of the next line");
  assert.equal("inside_table" in await world(["bls:table:or"]).ask(`q=${OR}`), false, "a withheld table");
  assert.equal("inside_table" in await world([], ["bls"]).ask(`q=${OE}`), false, "bls is closed");
  assert.equal("inside_table" in await world([], [], "bea").ask(`q=${OE}`), false, "bls is not served");
});

test("the 404 of a series inside a table names the table; another 404 is unchanged", async () => {
  const { env } = world();
  const url = new URL("https://x/v1/series/x.csv");
  for (const get of [(id: string, w?: string[]) => handleMetadata(id, env, "en", w),
                     (id: string, w?: string[]) => handleSeriesCsv(id, url, env, undefined, undefined, w)]) {
    const r = await get(`bls:${OE}`);
    assert.equal(r.status, 404);
    const b = JSON.parse(await r.text());
    assert.deepEqual([b.error, b.series_id, b.inside_table.tables], ["not_found", `bls:${OE}`, [TABLE]]);
    for (const [id, w] of [["bls:CUUR0000XX999", []], ["bea:" + OE, []], [`bls:${OR}`, ["bls:table:or"]]] as [string, string[]][]) {
      assert.deepEqual(JSON.parse(await (await get(id, w)).text()),
                       { error: "not_found", series_id: id, detail: "unknown series id" }, id);
    }
  }
});
