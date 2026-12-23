// A catalogued series without a published number (src/noValues.ts), through the REAL src/index.ts in workerd:
// 404 "no_published_values" on .csv although an object is stored under the id, and WITHOUT a read of that object.
// The controls are ids of the same source with a stored CSV: no metadata, other metadata, and a mark taken away.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { test } from "node:test";

import { ORIGIN_CONFIG, execSql, newPersist, start, withBindings } from "./_harness.ts";
import { noValuesDetail } from "../src/noValues.ts";

const D = "BEA withholds all values of this series";
const N = "BEA shows no number for this series";
const ROWS: Array<[id: string, metadata: string | null, detail: string | null]> = [
  ["bea:T1:01", '{"no_values": "withheld", "description": "x"}', D],
  ["bea:T1:02", '{"description":"x","no_values":"not_shown"}', N],
  ["bea:T1:03", '{"no_values":"a word of later"}', N],
  ["bea:T1:04", null, null],
  ["bea:T1:05", '{"description":"speaks of \\"no_values\\" in a text"}', null],
  ["bea:T1:06", '{"no_values":null}', null],
];
const csv = (id: string) => `series_id,obs_date,value\n${id.slice(4)},2020-12-31,7.5\n`;

test("the sentence for each mark, and none without a mark", () => {
  for (const [series_id, metadata, want] of ROWS) assert.equal(noValuesDetail({ series_id, metadata }), want, series_id);
  assert.equal(noValuesDetail({ series_id: "bea:X", metadata: '{"no_values": "withheld"' }), null, "not JSON: no mark");
  assert.equal(noValuesDetail({ series_id: "ecb:X", metadata: '{"no_values":"withheld"}' }),
               "The publisher withholds all values of this series", "BEA is named for BEA only");
});

test("a marked id: 404 before the object is read; its neighbours are served", { timeout: 300_000 }, async (t) => {
  const asked: string[] = [];
  const server = createServer((req, res) => {
    const path = decodeURIComponent(decodeURIComponent(String(req.url)));   // once for the URL, once for the object key
    asked.push(path);
    const row = ROWS.find(([id]) => path.includes(`series/${id}.csv`));
    if (!row) { res.writeHead(404); res.end(); return; }
    const body = Buffer.from(csv(row[0]));
    res.writeHead(200, { "content-length": String(body.length), "x-blob-size": String(body.length), "x-blob-etag": "e1",
                         "etag": '"e1"', "x-blob-content-type": "text/csv",
                         "x-blob-custom-metadata": Buffer.from("{}").toString("base64") });
    res.end(body);
  });
  await new Promise<void>((ok) => server.listen(0, "127.0.0.1", () => ok()));
  t.after(() => server.close());
  const a = server.address();
  const persist = newPersist("econ-novalues-");
  await withBindings(ORIGIN_CONFIG, persist, async (env) => {
    await execSql(env.CATALOG, `
      CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, frequency TEXT, unit TEXT,
        geography TEXT, category TEXT, license_id TEXT, start_date TEXT, end_date TEXT, last_updated TEXT, metadata TEXT);
      CREATE TABLE source (source_id TEXT PRIMARY KEY, name TEXT, homepage TEXT, license_id TEXT, attribution TEXT, terms_url TEXT);
      INSERT INTO source VALUES ('bea', 'BEA', 'https://www.bea.gov', 'pd', 'Source: BEA', NULL);
      CREATE TABLE license (license_id TEXT PRIMARY KEY, name TEXT, reservable INTEGER, commercial_ok INTEGER,
        attribution_required INTEGER, no_modify INTEGER, url TEXT);
      INSERT INTO license VALUES ('pd', 'Public domain', 1, 1, 0, 0, NULL);
      CREATE TABLE unit_state (source_id TEXT, unit_id TEXT, last_success_utc TEXT, status TEXT, last_obs_date TEXT)`);
    for (const [id, metadata] of ROWS) {
      await env.CATALOG.prepare("INSERT INTO series (series_id, source_id, title, license_id, start_date, end_date, last_updated, metadata) " +
        "VALUES (?, 'bea', 't', 'pd', '2001-12-31', '2020-12-31', '2026-01-01', ?)").bind(id, metadata).run();
    }
  });
  const w = await start(ORIGIN_CONFIG, { ORIGIN_SECRET: "no-values-test",
    BLOB_SIDECAR_URL: `http://127.0.0.1:${typeof a === "object" && a ? a.port : 0}` }, persist);
  t.after(() => w.stop());
  const secret = { headers: { "x-econ-origin-secret": "no-values-test" } };

  for (const [id, , detail] of ROWS) {
    for (const q of ["", "?raw=1", "?raw=1&from=2020-01-01"]) {
      asked.length = 0;
      const r = await w.fetch(`/v1/series/${encodeURIComponent(id)}.csv${q}`, secret);
      const text = await r.text();
      const reads = asked.filter((p) => p.includes(id));
      if (detail === null) {
        assert.equal(r.status, 200, `${id}${q}: ${text.slice(0, 200)}`);
        assert.ok(text.includes(",2020-12-31,7.5"));
        assert.equal(reads.length, 1, "the control proves that a read of the object is seen here");
      } else {
        assert.equal(r.status, 404, `${id}${q}: ${text.slice(0, 200)}`);
        assert.deepEqual(JSON.parse(text), { error: "no_published_values", series_id: id, detail });
        assert.deepEqual(reads, [], `${id}: the stored object must not be read`);
      }
    }
    const m = await w.fetch(`/v1/series/${encodeURIComponent(id)}.metadata.json`, secret);
    assert.equal(m.status, 200, "the series itself stays");
    const meta = await m.json() as Record<string, unknown>;
    assert.equal(meta.no_published_values, detail ?? undefined, "said there too, and the field is absent for the others");
    assert.deepEqual([meta.start_date, meta.end_date, meta.csv_url], detail !== null ? [null, null, null]
      : ["2001-12-31", "2020-12-31", `/v1/series/${encodeURIComponent(id)}.csv`]);
  }
  const unknown = await w.fetch("/v1/series/bea%3AT1%3A99.csv", secret);
  assert.equal(((await unknown.json()) as { error: string }).error, "not_found", "an unknown id keeps its own code");

  const b = await w.fetch("/v1/bundle?ids=" + ROWS.map(([id]) => encodeURIComponent(id)).join(","), secret);
  const bundle = await b.json() as { resources: Array<{ "econdl:series_ids": string[] }>;
                                     "econdl:unresolved": Array<{ id: string; reason: string }> };
  assert.deepEqual(bundle.resources.flatMap((r) => r["econdl:series_ids"]), ROWS.filter((r) => r[2] === null).map((r) => r[0]));
  assert.deepEqual(bundle["econdl:unresolved"], ROWS.filter((r) => r[2] !== null)
    .map(([id, , d]) => ({ id, reason: `no_published_values: ${d} (HTTP 404 on direct fetch)` })));
});
