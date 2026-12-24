// src/standing.ts: a series that the publisher's file of today has no numbers for.
import test from "node:test";
import assert from "node:assert/strict";
import { register } from "node:module";

import { standing, resetStanding, TTL_MS } from "../src/standing.ts";

const LIST = { version: 1, source: "fao_ic", publisher: "FAO", file: "2025-11-20", projections_after: null as number | null,
  ids: { "FAO_IC:6109.1.23018": {}, "FAO_IC:6109.2.23018": { last: "2024-10-01", on: "fao_ic:FAO_IC:6224.2.23018" },
    "FAO_IC:5420.2.1": { last: "2024-10-01", on: "fao_qcl:FAO_QCL:5417.2.1", times: 0.1 } } };

function bucket(answer: () => string | null) {
  const asked: string[] = [];
  return { asked, env: { SERIES_BUCKET: { get: async (k: string) => { asked.push(k); const t = answer(); return t === null ? null : { text: async () => t }; } } } as never };
}

test("a series of the list says it, with the date of the last file that had it", async () => {
  resetStanding();
  const b = bucket(() => JSON.stringify(LIST));
  assert.deepEqual(await standing("fao_ic:FAO_IC:6109.1.23018", "2020-01-01", b.env), {
    data_note: "FAO's file of 2025-11-20 has no numbers for this series. Our numbers come from an older FAO file; we do not have its date.",
    last_updated: null });
  assert.deepEqual(await standing("fao_ic:FAO_IC:6109.2.23018", "2020-01-01", b.env), {
    data_note: "FAO's file of 2025-11-20 has no numbers for this series. The last file with it is of 2024-10-01. " +
      "The numbers go on in fao_ic:FAO_IC:6224.2.23018. Some numbers there can be revised.",
    last_updated: "2024-10-01", new_ids: ["fao_ic:FAO_IC:6224.2.23018"] });
  assert.match((await standing("fao_ic:FAO_IC:5420.2.1", null, b.env)).data_note!, /a number of this series times 0\.1 gives about the number there\.$/);
  assert.deepEqual(b.asked, ["_aqueduct/standing/fao_ic.json"], "one read for all");
});

test("a series that moves, another source and a name of the language get nothing", async () => {
  resetStanding();
  const b = bucket(() => JSON.stringify(LIST));
  assert.deepEqual(await standing("fao_ic:FAO_IC:6224.1.23018", "2050-01-01", b.env), {}, "no projections in this file");
  assert.deepEqual(await standing("fao_ic:constructor", null, b.env), {});
  assert.deepEqual(await standing("bea:FAO_IC:6109.1.23018", null, b.env), {});
  assert.deepEqual(b.asked.length, 1);
});

test("numbers for years to come are named as projections, also for a series that moves", async () => {
  resetStanding();
  const b = bucket(() => JSON.stringify({ ...LIST, projections_after: 2025 }));
  assert.deepEqual(await standing("fao_ic:FAO_IC:1.1.1", "2050-01-01", b.env), { data_note: "The numbers for years after 2025 are projections by FAO." });
  assert.deepEqual(await standing("fao_ic:FAO_IC:1.1.1", "2025-12-31", b.env), {});
  assert.match((await standing("fao_ic:FAO_IC:6109.1.23018", "2050-01-01", b.env)).data_note!, /date\. The numbers for years after 2025 are projections by FAO\.$/);
});

test("no list, a damaged list or a store that fails: the answer is as before; the last good list stays", async () => {
  for (const bad of [() => null, () => "{", () => JSON.stringify({ ...LIST, source: "fao_gf" }), () => JSON.stringify({ ...LIST, ids: [] }),
    () => { throw new Error("down"); }]) {
    resetStanding();
    assert.deepEqual(await standing("fao_ic:FAO_IC:6109.1.23018", null, bucket(bad as () => string | null).env, 0), {});
  }
  resetStanding();
  let now: () => string | null = () => JSON.stringify(LIST);
  const b = bucket(() => now());
  assert.ok((await standing("fao_ic:FAO_IC:6109.1.23018", null, b.env, 0)).data_note);
  now = () => { throw new Error("down"); };
  assert.ok((await standing("fao_ic:FAO_IC:6109.1.23018", null, b.env, TTL_MS)).data_note, "the last good one");
  now = () => JSON.stringify({ ...LIST, ids: {} });
  assert.deepEqual(await standing("fao_ic:FAO_IC:6109.1.23018", null, b.env, 2 * TTL_MS), {}, "it came back, and the list says so");
});

test("metadata.json and the head of the CSV say it, on the real handlers", async () => {
  register(new URL("./tsResolveHooks.mjs", import.meta.url));
  const { handleMetadata } = await import("../src/metadata.ts");
  const { handleSeriesCsv } = await import("../src/series.ts");
  const row = (id: string) => ({ series_id: id, source_id: "fao_ic", title: "t", start_date: "2000-01-01", end_date: "2050-01-01", license_id: "l", last_updated: null, metadata: "{}" });
  const db = { prepare: (sql: string) => {
    const st = (args: unknown[]) => ({
      first: async () => /FROM series\b/.test(sql) ? row(String(args[0])) : null,
      all: async () => ({ results: /unit_state/.test(sql) ? [{ unit_id: "_all", last_success_utc: "2026-08-15T21:54:04+00:00" }] : [] }) });
    return { bind: (...a: unknown[]) => st(a), ...st([]) };
  } };
  const stored = JSON.stringify({ ...LIST, projections_after: 2025 });
  const env = { CATALOG: db, CATALOG_CLIMATE: db, SUPPORTED_SOURCES: "fao_ic", SERIES_BUCKET: { get: async (k: string) => {
    const t = k.startsWith("_aqueduct/") ? stored : "series_id,obs_date,value\nfao_ic:X,2020-01-01,1\n";
    return { size: t.length, httpEtag: '"e"', text: async () => t };
  } } } as never;
  resetStanding();
  const meta = async (id: string) => await (await handleMetadata(id, env)).json() as Record<string, unknown>;
  const says = "FAO's file of 2025-11-20 has no numbers for this series.";
  const old = await meta("fao_ic:FAO_IC:6109.2.23018");
  assert.deepEqual([old.last_updated, old.new_ids], ["2024-10-01", ["fao_ic:FAO_IC:6224.2.23018"]]);
  assert.ok(String(old.data_note).startsWith(says));
  assert.equal((await meta("fao_ic:FAO_IC:6109.1.23018")).last_updated, null, "never the last pass of the source");
  const moves = await meta("fao_ic:FAO_IC:6224.1.23018");
  assert.deepEqual([moves.last_updated, moves.data_note, "new_ids" in moves],
    ["2026-08-15T21:54:04+00:00", "The numbers for years after 2025 are projections by FAO.", false]);
  const head = async (id: string) => (await (await handleSeriesCsv(id, new URL("https://x/v1/series/x.csv"), env)).text()).replace(/\n# +/g, " ");
  assert.ok((await head("fao_ic:FAO_IC:6109.1.23018")).includes(says));
  const csv = await head("fao_ic:FAO_IC:6224.1.23018");
  assert.ok(csv.includes("projections by FAO") && !csv.includes(says));
});
