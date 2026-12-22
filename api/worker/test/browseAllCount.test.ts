// node --test test/browseAllCount.test.ts
//
// AN UNFILTERED /v1/catalog (no q, no source) MUST NOT COUNT THE WHOLE `series` TABLE.
//
// Until 2026-12-22 its `total` was a COUNT(*) over every row of both catalogue databases on each edge-cache miss,
// and every distinct offset is its own URL. The total now comes from source_counts. These cases run the REAL
// handler against real SQLite databases and compare the total with the number of rows the browse can list (the page
// query with no limit). There is no whole-table fallback: a database that gives no total means a 503, because the
// likeliest cause is an overloaded database. No gated id is spelled out: one is taken from the denylist at run time.
import assert from "node:assert/strict";
import { register } from "node:module";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

register(new URL("./tsResolveHooks.mjs", import.meta.url));
const { handleCatalog } = await import("../src/catalog.ts");
const { NON_REDISTRIBUTABLE, SERIES_CARVEOUTS } = await import("../src/denylist.ts");
const { BROWSE_ALL_COUNT_CACHED, SERVED_CARVEOUT_SOURCES, browseAllSql } = await import("../src/sql.ts");
const { SHARDED_SOURCES } = await import("../src/util.ts");

type Counts = "true" | "empty" | "none" | "overloaded";

function catalogue(ids: string[], counts: Counts): DatabaseSync {
  const db = new DatabaseSync(":memory:");
  db.exec("CREATE TABLE series(series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, frequency TEXT, unit TEXT, " +
          "geography TEXT, license_id TEXT, start_date TEXT, end_date TEXT, metadata TEXT)");
  const ins = db.prepare("INSERT INTO series(series_id, source_id, title) VALUES (?, ?, ?)");
  for (const id of ids) ins.run(id, id.split(":")[0], id);
  if (counts !== "none") db.exec("CREATE TABLE source_counts(source_id TEXT PRIMARY KEY, n INTEGER NOT NULL)");
  if (counts === "true" || counts === "overloaded") db.exec("INSERT INTO source_counts SELECT source_id, COUNT(*) FROM series GROUP BY source_id");
  return db;
}

function d1(db: DatabaseSync, calls: string[], fail: boolean) {
  return {
    prepare(sql: string) {
      const stmt = (b: unknown[]) => ({
        all: async () => { calls.push(sql); return { results: db.prepare(sql).all(...(b as never[])) }; },
        first: async () => {
          calls.push(sql);
          if (fail && sql === BROWSE_ALL_COUNT_CACHED) throw new Error("D1_ERROR: D1 DB is overloaded.");
          return db.prepare(sql).get(...(b as never[])) ?? null;
        },
      });
      return { bind: (...b: unknown[]) => stmt(b), ...stmt([]) };
    },
  };
}

const DENIED = [...NON_REDISTRIBUTABLE][0];
const SHARD = [...SHARDED_SOURCES][0];
const PRIMARY_IDS = [
  "bls:A", "bls:B", "bls:C", "ecb:X", "ecb:Y", `${DENIED}:1`, `${DENIED}:2`,
  // each served carve-out source: two visible rows, and every carved indicator in both id shapes
  ...SERVED_CARVEOUT_SOURCES.flatMap((s) => [`${s}:KEEP.ME:USA`, `${s}:KEEP.ME:FRA`,
    ...SERIES_CARVEOUTS[s].flatMap((i) => [`${s}:${i}:USA`, `${s}:${i}`])]),
];
const SHARD_IDS = [`${SHARD}:S1`, `${SHARD}:S2`, `${SHARD}:S3`];
const VISIBLE = 5 + 2 * SERVED_CARVEOUT_SOURCES.length + SHARD_IDS.length;

async function ask(counts: [Counts, Counts], withheld: string[] = [], qs = "limit=2") {
  const calls: string[] = [];
  const p = catalogue(PRIMARY_IDS, counts[0]);
  const c = catalogue(SHARD_IDS, counts[1]);
  const env = { CATALOG: d1(p, calls, counts[0] === "overloaded"), CATALOG_CLIMATE: d1(c, calls, counts[1] === "overloaded"), SUPPORTED_SOURCES: "bls,ecb" };
  const wh = { ids: new Set(withheld), etag: "t", from: "store", closed: new Set<string>() };
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  const res = await handleCatalog(new URL(`https://x/v1/catalog?${qs}`), env as any, wh as any);
  const body = JSON.parse(await res.text());
  const oracle = [p, c].reduce((n, db) => n + db.prepare(browseAllSql()).all(-1, 0).length, 0);
  return { status: res.status, body, calls, oracle };
}

/** Every COUNT over `series` must carry a primary-key range or list. */
function assertNoWholeTableCount(calls: string[]) {
  for (const sql of calls.filter((s) => s.includes("COUNT(") && /FROM series\b/.test(s))) {
    assert.match(sql.replace(/\s+/g, " "), /series_id >= \? AND series_id < \?|series_id IN \(/, `whole-table count:\n${sql}`);
  }
}

test("the fixture can tell the formulas apart: denied and carved rows are really there", () => {
  assert.ok(SERVED_CARVEOUT_SOURCES.length >= 2, "served carve-out sources exist");
  assert.ok(PRIMARY_IDS.length + SHARD_IDS.length > VISIBLE + 2, "a plain SUM(n) would be too high");
});

test("the total equals the rows the browse can list, and no whole-table count runs", async () => {
  const r = await ask(["true", "true"]);
  assert.equal(r.status, 200);
  assert.equal(r.oracle, VISIBLE);
  assert.equal(r.body.total, r.oracle);
  assertNoWholeTableCount(r.calls);
});

test("a deep page has the same total and runs no whole-table count either", async () => {
  const r = await ask(["true", "true"], [], "limit=2&offset=6");
  assert.equal(r.body.total, r.oracle);
  assertNoWholeTableCount(r.calls);
});

test("withheld rows are still subtracted, on both databases", async () => {
  const r = await ask(["true", "true"], ["bls:A", `${SHARD}:S1`, "bls:NOT_CATALOGUED"]);
  assert.equal(r.body.total, r.oracle - 2);
  // a withheld id of a carve-out source is counted by the PK-range count and subtracted ONCE
  const carved = await ask(["true", "true"], [`${SERVED_CARVEOUT_SOURCES[0]}:KEEP.ME:USA`]);
  assert.equal(carved.body.total, carved.oracle - 1);
});

test("no total from either database (missing, empty, overloaded) answers 503 and never starts a full count", async () => {
  for (const bad of ["none", "empty", "overloaded"] as Counts[]) {
    for (const counts of [[bad, "true"], ["true", bad]] as [Counts, Counts][]) {
      const r = await ask(counts);
      assert.equal(r.status, 503, counts.join("/"));
      assert.equal(r.body.error, "catalog_unavailable", counts.join("/"));
      assert.equal(r.body.total, undefined, "no guessed total");
      assertNoWholeTableCount(r.calls);
    }
  }
});

test("the page query walks the primary-key index in order: no full scan, no sort", () => {
  const db = catalogue(PRIMARY_IDS, "true");
  const plan = (sql: string) => (db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(2, 0) as { detail: string }[]).map((r) => r.detail).join(" | ");
  const p = plan(browseAllSql(["bls:A"]));
  assert.match(p, /SEARCH series USING INDEX \S+ \(series_id>\?\)/, p);
  assert.doesNotMatch(p, /SCAN series|TEMP B-TREE/, p);
  // control: the same check sees a scan when the order cannot come from the index
  assert.match(plan("SELECT * FROM series ORDER BY title LIMIT ? OFFSET ?"), /SCAN series.*TEMP B-TREE/);
});
