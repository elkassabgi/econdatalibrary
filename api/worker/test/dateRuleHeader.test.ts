// node --test test/dateRuleHeader.test.ts
//
// `x-econdl-date-rule` on the CSV route: the `date-rule` metadata of the stored object, on every shape of a 200
// answer (see downloadShapes.test.ts for the shapes), absent when the object names none or something of another
// form, and never on a refusal. The clients accept the dates of a repaired table by this header alone.
import { test } from "node:test";
import assert from "node:assert/strict";
import { register } from "node:module";
import { gzipSync } from "node:zlib";
import { CSV_HEADER, STREAM_MIN_BYTES } from "../src/csvStream.ts";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { handleSeriesCsv } = await import("../src/series.ts");
const { clientResponse } = await import("../src/edge.ts");
const { finalizeLocal } = await import("../src/localMode.ts");

type Meta = Record<string, string> | undefined;
const ID = "bls:RULE.TEST";
const RULE = "2026-12-23b";
const WIN = "from=1950-01-01&to=1959-12-31";

let lcg = 4321;
const rnd = () => (lcg = (lcg * 1103515245 + 12345) % 2147483648);
function rowsCsv(rows: number): Buffer {
  const lines = [CSV_HEADER];
  for (let i = 0; i < rows; i++) {
    lines.push(`${ID},${1900 + Math.floor(i / 12)}-${String(i % 12 + 1).padStart(2, "0")}-01,${rnd()}${rnd()}${rnd()}`);
  }
  return Buffer.from(lines.join("\n") + "\n");
}
const SMALL = rowsCsv(840), LARGE = rowsCsv(40000), LARGE_GZ = gzipSync(LARGE);

/** One stored object. `second` is the metadata that the second GET (the passthrough's body) finds. */
async function ask(bytes: Uint8Array, gzip: boolean, query: string, first: Meta, second: Meta = first): Promise<Response> {
  let gets = 0;
  const bucket = { get: async (_key: string, o?: { range?: { offset: number; length: number } }) => {
    const b = o?.range ? bytes.subarray(o.range.offset, o.range.offset + o.range.length) : bytes;
    const customMetadata = gets++ === 0 ? first : second;
    return { size: bytes.length, etag: "e", httpEtag: '"e"', httpMetadata: gzip ? { contentEncoding: "gzip" } : {}, customMetadata,
             body: new Blob([b as never]).stream(), arrayBuffer: async () => b.slice().buffer, text: async () => new TextDecoder().decode(b) };
  } };
  const d1 = { prepare: (sql: string) => ({ bind: () => ({ first: async () =>
    /FROM series\b/.test(sql) ? { series_id: ID, source_id: "bls", license_id: "l", metadata: null, title: ID }
    : /FROM source\b/.test(sql) ? { source_id: "bls", license_id: "l", name: "Test publisher", url: "https://example.org" }
    : { license_id: "l", name: "CC BY 4.0", commercial_ok: 1, attribution_required: 1 } }) }) };
  const env = { CATALOG: d1, CATALOG_CLIMATE: d1, SERIES_BUCKET: bucket, SUPPORTED_SOURCES: "bls" } as never;
  return handleSeriesCsv(ID, new URL(`https://econdl.test/v1/series/${encodeURIComponent(ID)}.csv?${query}`), env, undefined, undefined);
}
const header = (r: Response) => r.headers.get("x-econdl-date-rule");

// [name, bytes, gzip, query, the header that proves the shape]
const SHAPES: [string, Uint8Array, boolean, string, string | null][] = [
  ["string, cited", SMALL, false, "", null],
  ["string, bare", SMALL, false, "raw=1", "etag"],
  ["string, stored gzip", gzipSync(SMALL), true, "raw=1", "etag"],
  ["string, window", SMALL, false, "raw=1&" + WIN, null],
  ["passthrough, cited", LARGE_GZ, true, "", "x-econdl-citation-omitted"],
  ["passthrough, bare", LARGE_GZ, true, "raw=1", "x-econdl-citation-omitted"],
  ["pump, plain cited", LARGE, false, "", "x-econdl-bytes-at-rest"],
  ["pump, plain bare", LARGE, false, "raw=1", "x-econdl-bytes-at-rest"],
  ["pump, gzip window", LARGE_GZ, true, "raw=1&" + WIN, "x-econdl-bytes-at-rest"],
];

test("every shape of a 200 answer carries the rule of the stored object", async () => {
  assert.ok(LARGE_GZ.length >= STREAM_MIN_BYTES && SMALL.length < STREAM_MIN_BYTES);
  for (const [name, bytes, gzip, query, proof] of SHAPES) {
    const r = await ask(bytes, gzip, query, { "date-rule": RULE, other: "x" });
    assert.equal(r.status, 200, name);
    if (proof) assert.ok(r.headers.has(proof), `${name}: not the shape this case is for`);
    assert.equal(header(r), RULE, name);
    await r.arrayBuffer();
  }
});

test("no rule, or a value of another form: no header, and the data is still served", async () => {
  const bad: Meta[] = [undefined, {}, { "date-rule": "" }, { "date-rule": "new" }, { "date-rule": "2026-12-23B" },
    { "date-rule": "2026-12-23bb" }, { "date-rule": " 2026-12-23" }, { "date-rule": "2026-12-23\n" },
    { "date-rule": "2026-12-23\r\nset-cookie: a=b" }, { "date-rule": 20261223 as never }, { "Date-Rule-X": RULE }];
  for (const [name, bytes, gzip, query] of SHAPES) {
    for (const meta of bad) {
      const r = await ask(bytes, gzip, query, meta);
      assert.deepEqual([r.status, header(r)], [200, null], `${name}: ${JSON.stringify(meta)}`);
      await r.arrayBuffer();
    }
  }
});

test("the passthrough names the rule of the object it sends, not of the one it looked at first", async () => {
  const r = await ask(LARGE_GZ, true, "", { "date-rule": "2026-01-01" }, { "date-rule": RULE });
  assert.equal(header(r), RULE);
  await r.arrayBuffer();
});

test("a refusal does not carry the rule", async () => {
  const empty = Buffer.from(CSV_HEADER + "\n"), broken = Buffer.from("not,a,series\n1,2,3\n");
  const cases: [Uint8Array, string, number][] = [[empty, "", 502], [broken, "", 502], [SMALL, "raw=1&from=2500-01-01", 502], [SMALL, "from=x", 400]];
  for (const [bytes, query, status] of cases) {
    const r = await ask(bytes, false, query, { "date-rule": RULE });
    assert.deepEqual([r.status, header(r)], [status, null], query);
  }
});

test("the header survives the self-hosted road: origin, then edge", async () => {
  const origin = finalizeLocal(await ask(SMALL, false, "raw=1", { "date-rule": RULE }), { download: true });
  const client = clientResponse(origin, origin.body);
  assert.equal(header(client), RULE);
  await client.arrayBuffer();
});
