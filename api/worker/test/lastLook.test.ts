// source_date_accessed = when we last LOOKED at the publisher; last_updated = when we last took its data.
// The updater's release check stamps last_attempt_utc alone when an annual publisher has no new release.
import assert from "node:assert/strict";
import test from "node:test";

import { handleLastUpdates } from "../src/lastUpdates.ts";
import type { Env } from "../src/types.ts";

const TOOK = "2026-09-26T05:00:00+00:00";
const LOOKED = "2026-12-20T05:00:00+00:00";

async function one(status: string, attempt: string | null, success: string | null = TOOK) {
  const row = {
    source_id: "wgi", unit_id: "_all", status, last_success_utc: success, upstream_vintage: "x", last_obs_date: "2025-12-31",
    obs_count: 1, cadence: "annual", source_status: "ok", source_last_success: success, last_error: null,
    last_attempt_utc: attempt,
  };
  const env = { CATALOG: { prepare: () => ({ all: async () => ({ results: [row] }) }) } } as unknown as Env;
  return (JSON.parse(await (await handleLastUpdates(env)).text()) as { datasets: Record<string, unknown>[] }).datasets[0];
}

for (const status of ["ok", "no_change"]) {
  test(`${status}: the last look is shown, and is not called an update`, async () => {
    const d = await one(status, LOOKED);
    assert.equal(d.source_date_accessed, LOOKED);
    assert.equal(d.last_updated, TOOK);
    assert.equal(d.next_update_expected, "2027-09-26", "the publisher's yearly rhythm counts from the data we took");
  });
}
for (const status of ["partial", "transient_fail"]) {
  test(`${status}: an attempt that may have failed is not shown as a look`, async () => {
    assert.equal((await one(status, LOOKED)).source_date_accessed, TOOK);
  });
}
test("no attempt stamp: the last success; nothing at all: null, never a made-up date", async () => {
  assert.equal((await one("ok", null)).source_date_accessed, TOOK);
  assert.equal((await one("transient_fail", LOOKED, null)).source_date_accessed, null);
});
