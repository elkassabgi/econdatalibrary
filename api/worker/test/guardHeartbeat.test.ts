// /v1/guard-heartbeat (src/guardHeartbeat.ts): the watchdog's beat for an off-machine reader, reduced to a
// timestamp and counts - no host, crawler or source name crosses (the beat names all three).
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { cachedGuardHeartbeat, handleGuardHeartbeat } from "../src/guardHeartbeat.ts";

const BEAT = {
  utc: "2026-09-24T14:00:00+00:00",
  host: "WORKSTATION-NAME",
  jobs_alive: ["ingest_a.py", "ingest_b.py"],
  jobs_detail: [{ name: "ingest_a.py", pid: 1, age_s: 10 }],
  table_ok: true,
  tracked: ["ingest_a.py", "ingest_b.py", "ingest_c.py"],
  emptiness: { ran: true, fetch_without_write: 0, detail: { some_source: ["unit"] } },
};

function envWith(obj: unknown) {
  return {
    SERIES_BUCKET: {
      async get(key: string) {
        assert.equal(key, "_aqueduct/guard_heartbeat.json");
        return obj === undefined ? null : { json: async () => obj };
      },
    },
  } as never;
}

test("the beat is served as a timestamp and counts only", async () => {
  const r = await handleGuardHeartbeat(envWith(BEAT));
  assert.equal(r.status, 200);
  assert.equal(r.headers.get("cache-control"), "no-store");
  const body = await r.json() as Record<string, unknown>;
  assert.deepEqual(body, { utc: BEAT.utc, table_ok: true, jobs_alive: 2, jobs_tracked: 3,
                           emptiness_ran: true, fetch_without_write: 0, sec_edgar_local_ok: null,
                           statcan_lane_ok: null, desktop_pass_ok: null });
  const text = JSON.stringify(body);
  for (const secret of ["WORKSTATION-NAME", "ingest_a", "ingest_c", "some_source"]) {
    assert.equal(text.includes(secret), false, secret);
  }
});

test("every field is the beat's own, not a constant (R1226: fixed true/0 mutants survived)", async () => {
  const r = await handleGuardHeartbeat(envWith({ ...BEAT, table_ok: false,
    emptiness: { ran: false, fetch_without_write: 3 } }));
  assert.deepEqual(await r.json(), { utc: BEAT.utc, table_ok: false, jobs_alive: 2, jobs_tracked: 3,
                                     emptiness_ran: false, fetch_without_write: 3, sec_edgar_local_ok: null,
                                     statcan_lane_ok: null, desktop_pass_ok: null });
});

test("the sec_edgar local run crosses as a verdict only: ok, not ok, or an older publisher", async () => {
  const problem = "the last run (started 2026-10-04T08:00:00Z) exited 1 - read logs/sec_edgar_local_x.log";
  const bad = await (await handleGuardHeartbeat(envWith({ ...BEAT, sec_edgar_local: { pid: 4242 },
    sec_edgar_local_problem: problem }))).json() as Record<string, unknown>;
  assert.equal(bad.sec_edgar_local_ok, false);
  assert.equal(JSON.stringify(bad).includes("sec_edgar_local_x"), false, "the problem text stays on the machine");
  assert.equal(JSON.stringify(bad).includes("4242"), false, "and so does the record");
  const good = await (await handleGuardHeartbeat(envWith({ ...BEAT, sec_edgar_local_problem: null }))).json() as Record<string, unknown>;
  assert.equal(good.sec_edgar_local_ok, true);
});

test("the statcan lane crosses as a verdict only: ok, not ok, or an older publisher (T0 item B3)", async () => {
  const problem = "the progress file is not jobs/statcan_selfhost_lane.py's (lane None, last beat X)";
  const bad = await (await handleGuardHeartbeat(envWith({ ...BEAT, statcan_lane: { pid: 5151, owed: { merge: 3 } },
    statcan_lane_problem: problem }))).json() as Record<string, unknown>;
  assert.equal(bad.statcan_lane_ok, false);
  for (const secret of ["selfhost_lane", "5151", "owed"]) {
    assert.equal(JSON.stringify(bad).includes(secret), false, secret);
  }
  const good = await (await handleGuardHeartbeat(envWith({ ...BEAT, statcan_lane_problem: null }))).json() as Record<string, unknown>;
  assert.equal(good.statcan_lane_ok, true);
  const old = await (await handleGuardHeartbeat(envWith(BEAT))).json() as Record<string, unknown>;
  assert.equal(old.statcan_lane_ok, null, "a publisher older than B3 is unreported, never ok");
});

test("the desktop pass crosses as a verdict only: ok, not ok, or an older publisher (T0 item B36)", async () => {
  const problem = "3 passes in a row advanced nothing";
  const bad = await (await handleGuardHeartbeat(envWith({ ...BEAT, desktop_pass: { empty_passes: 3, last_ok_utc: "2026-09-20T01:02:03Z" },
    desktop_pass_problem: problem }))).json() as Record<string, unknown>;
  assert.equal(bad.desktop_pass_ok, false);
  for (const secret of ["in a row", "empty_passes", "01:02:03"]) {
    assert.equal(JSON.stringify(bad).includes(secret), false, secret);
  }
  const good = await (await handleGuardHeartbeat(envWith({ ...BEAT, desktop_pass_problem: null }))).json() as Record<string, unknown>;
  assert.equal(good.desktop_pass_ok, true);
  const old = await (await handleGuardHeartbeat(envWith(BEAT))).json() as Record<string, unknown>;
  assert.equal(old.desktop_pass_ok, null, "a publisher older than B36 is unreported, never ok");
});

test("a beat carrying the release watch serves the SAME key set and none of its content (release watch B8.12)", async () => {
  const keys = Object.keys(await (await handleGuardHeartbeat(envWith(BEAT))).json() as object).sort();
  assert.deepEqual(keys, ["desktop_pass_ok", "emptiness_ran", "fetch_without_write", "jobs_alive", "jobs_tracked", "sec_edgar_local_ok",
                          "statcan_lane_ok",
                          "table_ok", "utc"]);
  const withWatch = { ...BEAT, release_watch: {
    schema: "ekd-release-watch/1",
    run: { started_utc: "2026-11-20T09:00:00Z", rc: 0, last_ok_started_utc: "2026-11-20T09:00:00Z" },
    units: { "unctad_biotrademerch/_all": { last_p: "10003|2026-07-15T11:40:26", last_probe_ok: true, cnc_days: 0,
      events: [{ to: "10003|2026-07-15T11:40:26", from: null, since_utc: "2026-11-20T09:00:00Z", initial: true }] } },
    pending: { "unctad_tradefoodcatbyproc/_all": { cnc_days: 2, last_error: "timeout: no answer" } } } };
  const body = await (await handleGuardHeartbeat(envWith(withWatch))).json() as Record<string, unknown>;
  assert.deepEqual(Object.keys(body).sort(), keys, "the key set is unchanged");
  assert.deepEqual(body, await (await handleGuardHeartbeat(envWith(BEAT))).json(), "and so is every value");
  const text = JSON.stringify(body);
  for (const secret of ["release", "unctad", "10003", "timeout"]) {
    assert.equal(text.includes(secret), false, secret);
  }
});

test("the router sends /v1/guard-heartbeat to this handler (R1226: deleting the line passed)", () => {
  const src = readFileSync(new URL("../src/index.ts", import.meta.url), "utf8");
  assert.match(src, /path === "\/v1\/guard-heartbeat"\) return await cachedGuardHeartbeat\(url, env, ctx, local\)/);
});

test("the edge keeps a 200 for 60 s under a fixed key; the origin never caches", async () => {
  const store = new Map<string, Response>();
  const puts: string[] = [];
  (globalThis as { caches?: unknown }).caches = {
    default: {
      async match(k: Request) { return store.get(k.url)?.clone(); },
      async put(k: Request, v: Response) { puts.push(k.url); store.set(k.url, v); },
    },
  };
  const waits: Promise<unknown>[] = [];
  const ctx = { waitUntil: (p: Promise<unknown>) => waits.push(p) } as never;
  try {
    const r1 = await cachedGuardHeartbeat(new URL("https://e.example/v1/guard-heartbeat?x=1"), envWith(BEAT), ctx, false);
    await Promise.all(waits);
    assert.equal(r1.headers.get("cache-control"), "public, max-age=0, s-maxage=60");
    assert.deepEqual(puts, ["https://e.example/v1/guard-heartbeat"], "the query string is not part of the key");
    const r2 = await cachedGuardHeartbeat(new URL("https://e.example/v1/guard-heartbeat?y=2"), envWith(undefined), ctx, false);
    assert.equal(r2.status, 200, "served from the cache, whatever the query");
    const absent = await cachedGuardHeartbeat(new URL("https://o.example/v1/guard-heartbeat"), envWith(undefined), ctx, false);
    assert.equal(absent.status, 503);
    assert.equal(puts.length, 1, "a 503 is never cached");
    const origin = await cachedGuardHeartbeat(new URL("https://e.example/v1/guard-heartbeat"), envWith(undefined), ctx, true);
    assert.equal(origin.status, 503, "local (the origin): no cache at all");
  } finally {
    delete (globalThis as { caches?: unknown }).caches;
  }
});

test("an absent beat is a 503, not a pass", async () => {
  const r = await handleGuardHeartbeat(envWith(undefined));
  assert.equal(r.status, 503);
  assert.equal((await r.json() as Record<string, unknown>).error, "heartbeat_absent");
});

test("an unreadable beat is a 503", async () => {
  const env = { SERIES_BUCKET: { async get() { return { json: async () => { throw new Error("bad"); } }; } } } as never;
  const r = await handleGuardHeartbeat(env);
  assert.equal(r.status, 503);
});
