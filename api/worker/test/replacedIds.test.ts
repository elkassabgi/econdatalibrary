// Retired series ids (src/replacedIds.ts) through the REAL src/index.ts in workerd: 410 with the new ids only when the rule
// of the source is on, the old row is out of the catalogue and a new one is in it.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { test } from "node:test";

import { ORIGIN_CONFIG, execSql, newPersist, start, withBindings } from "./_harness.ts";
import { BEA_REGIONAL_TABLES, closingNote, replacedBy } from "../src/replacedIds.ts";

const MANY = BEA_REGIONAL_TABLES.filter((t) => !["SAINC4", "SQINC4"].includes(t));       // 103 tables: more than D1 takes as bound values
const W = (tid: string, week: string, place: string) => `ksh_stadat:KSH:${tid}:${week}:${place}`;
const LIVE_WEEK = W("nep0068", "2. 8 January 2018 14 January 2018", "Baranya county");
const ROWS = [
  "bea:1100:00000",                                                      // an old row that is still there
  "bea:SAINC5N:1100:00000", "bea:SQINC5N:1100:00000",                    // and its new ones
  "bea:SQINC4:50:01000", "bea:SAINC4:50:01000", "bea:CAINC5N:50:01000",  // the old row is out
  "bea:CAINC1:3:05001",                                                  // one new id
  "bea:CAINC1:4:05001x", "bea:NOTATABLE:5:05001",                        // no ids of the form, no table of ours
  ...MANY.map((t) => `bea:${t}:1:01000`),
  "bea:InputOutput:T258:21|21", "bea:InputOutput:T56:21|21", "bea:InputOutput:T99:21|21",                  // no table 99 of ours
  "bea:ITA:QNSA:BalGds:China", "bea:ITA:A:BalGds:China", "bea:ITA:A:BalGds:Canada",
  "bea:MNE:inward:Country:22:100:0000", "bea:MNE:inward:CountryofUBO:22:100:0000", "bea:MNE:inward:Country:22:1000:0000",
  "bea:MNE:inward:Country:22:100:3000", "bea:MNE:inward:CountrybyType:62:000:111:000", "bea:MNE:inward:CountrybyType:62:000:112:000",
  "bea:MNE:inward:CountrybyType:62:000:111:121", "bea:MNE:outward:Industry:27:5221-banks:000", "bea:MNE:outward:Industry:27:5221-depository:000",
  "bea:MNE:outward:Industry:27:addendum:000", "bea:MNE:outward:Industry:27:other-mining:000", "bea:MNE:outward:Industry:27:other-mining:001",
  "bea:MNE:inward:Country:27:other:000",                                 // a file without named rows
  "bea:GDPbyIndustry:T6:11:gross-operating-surplus:A", "bea:GDPbyIndustry:T6:11:total:A", "bea:GDPbyIndustry:T6:111CA:total:A",
  "bea:T1:11:A",                                                         // a table whose ids stay
  "bea:ITA:A:Alive:Here", "bea:Alive:Here",                              // an old id that is still there
  LIVE_WEEK,
  "ksh_stadat:KSH:nep0068:Baranya county", "ksh_stadat:KSH:nep0065:Total: men", "ksh_stadat:KSH:nep0070:Baranya county",
  "bls:3:05001",                                                         // a source without a rule
];

test("the BEA tables: 105, in order, each one once", () => {
  assert.equal(BEA_REGIONAL_TABLES.length, 105);
  assert.equal(new Set(BEA_REGIONAL_TABLES).size, 105);
  assert.deepEqual([...BEA_REGIONAL_TABLES].sort(), [...BEA_REGIONAL_TABLES]);
});

/** A catalogue that has every id except the ones in `out`. */
const catalogue = (out: string[]) => ({ REPLACED_IDS: "bea,ksh_stadat", CATALOG: { prepare: () => ({ bind: (list: string) =>
  ({ all: async () => ({ results: (JSON.parse(list) as string[]).filter((id) => !out.includes(id))
    .map((series_id) => ({ series_id, title: null, start_date: "2014-12-29", end_date: "2026-06-22" })) }) }) }) } }) as never;

test("ksh_stadat: the week in the id gives one new id and the Monday", async () => {
  const cases: [string, string][] = [
    ["1. 1 January 2018 7 January 2018", "2018-01-01"],
    ["1. 1 January 2015 4 January 2015", "2014-12-29"],                  // a Thursday: the week began in the year before
    ["53. 28 December 2020 3 January 2021", "2020-12-28"],
    ["52. 1 January 2017 1 January 2017", "2016-12-26"],                 // a Sunday: the last week of the year before
    ["20. 13 May 2024 20 May 2024", "2024-05-13"],                       // KSH writes 8 days: the number counts
    ["21. 21 May 2024 26 May 2024", "2024-05-20"],                       // and 6 days
    ["9. 26 Febuary 2018 4 March 2018", "2018-02-26"],
  ];
  for (const [week, monday] of cases) {
    const id = W("nep0068", week, "Baranya county");
    const r = await replacedBy(id, catalogue([id]));
    assert.deepEqual(r?.new_ids, ["ksh_stadat:KSH:nep0068:Baranya county"], week);
    assert.equal(r?.obs_date, monday, week);
  }
  for (const id of [
    W("nep0068", "2. 1 January 2018 7 January 2018", "Baranya county"),    // not the number of that week
    W("nep0068", "1. 32 January 2018 7 January 2018", "Baranya county"),   // no such day
    W("nep0068", "9. 30 February 2018 7 March 2018", "Baranya county"),
    W("nep0068", "1. 1 Januar 2018 7 January 2018", "Baranya county"),
    W("nep0068", "1. 1 January 1900 7 January 1900", "Baranya county"),    // a real week before the series begins
    W("nep0068", "27. 29 June 2026 5 July 2026", "Baranya county"),        // and one after its end
    W("nep0068", "1. 1 January 2018 99 Foo 1234", "Baranya county"),       // no such end
    W("nep0068", "1. 1 January 2018 9 January 2018", "Baranya county"),    // an end after the Monday of the next week
    W("nep0068", "1. 3 January 2018 2 January 2018", "Baranya county"),    // an end before the start
    W("nep0070", "1. 1 January 2018 7 January 2018", "Baranya county"),    // another table
    "ksh_stadat:KSH:nep0068:1. 1 January 2018 7 January 2018",             // no place
    "ksh_stadat:KSH:nep0068:Baranya county",                               // the new form
  ]) assert.equal(await replacedBy(id, catalogue([id])), null, id);
});

test("a living old id names the ids that take its place, with the same list as the later 410", async () => {
  const id = "bea:50:01000", others = BEA_REGIONAL_TABLES.filter((t) => !["SAINC4", "SQINC4"].includes(t)).map((t) => `bea:${t}:50:01000`);
  const now = await closingNote(id, catalogue(others)), later = await replacedBy(id, catalogue([id, ...others]));
  assert.deepEqual(now.new_ids, ["bea:SAINC4:50:01000", "bea:SQINC4:50:01000"]);
  assert.deepEqual(later?.new_ids, now.new_ids);
  assert.match(now.data_note!, /^This series number will close\. .*bea:SAINC4:50:01000; bea:SQINC4:50:01000\./);
  assert.match(later!.detail, /^This series number is closed\. /);
  assert.deepEqual(await closingNote(id, catalogue([id, ...others])), {}, "the row is out: this is the 410");
  assert.deepEqual(await closingNote(id, catalogue(BEA_REGIONAL_TABLES.map((t) => `bea:${t}:50:01000`))), {}, "no new row yet: nothing is said");
  const nobody = { CATALOG: { prepare: () => assert.fail("the catalogue was asked") } };
  assert.deepEqual(await closingNote(id, { ...nobody } as never), {}, "the rule is off");
  for (const x of ["bea:SAINC4:50:01000", "bls:3:05001"])
    assert.deepEqual(await closingNote(x, { REPLACED_IDS: "bea", ...nobody } as never), {}, "not an old id: no question to the catalogue");
});

test("an id that lives has no replacement, whoever asks", async () => {
  for (const id of ["bea:50:01000", W("nep0068", "1. 1 January 2018 7 January 2018", "Baranya county")]) {
    assert.ok(await replacedBy(id, catalogue([id])), id);
    assert.equal(await replacedBy(id, catalogue([])), null, id);
  }
});

test("both routes and the bundle, with the rules on, one on, and off", { timeout: 400_000 }, async (t) => {
  const server = createServer((req, res) => {
    const id = /series\/(.+)\.csv/.exec(decodeURIComponent(decodeURIComponent(String(req.url))))?.[1];
    if (!id || !ROWS.includes(id)) { res.writeHead(404); res.end(); return; }
    const body = Buffer.from("series_id,obs_date,value\nX,2020-12-31,7.5\n");
    res.writeHead(200, { "content-length": String(body.length), "x-blob-size": String(body.length), "x-blob-etag": "e1", etag: '"e1"',
                         "x-blob-content-type": "text/csv", "x-blob-custom-metadata": Buffer.from("{}").toString("base64") });
    res.end(body);
  });
  await new Promise<void>((ok) => server.listen(0, "127.0.0.1", () => ok()));
  t.after(() => server.close());
  const a = server.address();
  const persist = newPersist("econ-replaced-");
  await withBindings(ORIGIN_CONFIG, persist, async (env) => {
    await execSql(env.CATALOG, `
      CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, frequency TEXT, unit TEXT,
        geography TEXT, category TEXT, license_id TEXT, start_date TEXT, end_date TEXT, last_updated TEXT, metadata TEXT);
      CREATE TABLE source (source_id TEXT PRIMARY KEY, name TEXT, homepage TEXT, license_id TEXT, attribution TEXT, terms_url TEXT);
      CREATE TABLE license (license_id TEXT PRIMARY KEY, name TEXT, reservable INTEGER, commercial_ok INTEGER,
        attribution_required INTEGER, no_modify INTEGER, url TEXT);
      INSERT INTO license VALUES ('pd', 'Public domain', 1, 1, 0, 0, NULL);
      CREATE TABLE unit_state (source_id TEXT, unit_id TEXT, last_success_utc TEXT, status TEXT, last_obs_date TEXT)`);
    for (const s of ["bea", "ksh_stadat", "bls"])
      await env.CATALOG.prepare("INSERT INTO source VALUES (?, ?, 'https://example.org', 'pd', 'Source', NULL)").bind(s, s).run();
    for (const id of ROWS) {
      await env.CATALOG.prepare("INSERT INTO series (series_id, source_id, title, license_id, start_date, end_date, last_updated) " +
        "VALUES (?, ?, ?, 'pd', '2014-12-29', '2024-12-31', '2026-01-01')").bind(id, id.split(":")[0], `Title of ${id}`).run();
    }
  });
  type Gone = { error: string; series_id: string; detail: string; new_ids: string[]; obs_date?: string };
  const worker = async (vars: Record<string, string>) => {
    const w = await start(ORIGIN_CONFIG, { ORIGIN_SECRET: "replaced-ids-test",
      BLOB_SIDECAR_URL: `http://127.0.0.1:${typeof a === "object" && a ? a.port : 0}`, ...vars }, persist);
    const get = async (path: string) => {
      const r = await w.fetch(path, { headers: { "x-econ-origin-secret": "replaced-ids-test" } });
      return { status: r.status, text: await r.text() };
    };
    const both = async (id: string) => {
      const [c, m] = [await get(`/v1/series/${encodeURIComponent(id)}.csv`), await get(`/v1/series/${encodeURIComponent(id)}.metadata.json`)];
      assert.equal(c.status, m.status, `${id}: the CSV and the metadata must agree`);
      if (c.status !== 200) assert.equal(c.text, m.text);
      return { status: c.status, gone: () => JSON.parse(c.text) as Gone };
    };
    return { get, both, stop: () => w.stop() };
  };
  const WEEK = W("nep0068", "1. 1 January 2018 7 January 2018", "Baranya county");
  const unknown = async (w: Awaited<ReturnType<typeof worker>>, id: string, detail: string | RegExp = "unknown series id") => {
    const r = await w.both(id);
    assert.equal(r.status, 404, id);
    assert.equal(r.gone().error, "not_found", id);
    if (typeof detail === "string") assert.equal(r.gone().detail, detail, id);
    else assert.match(r.gone().detail, detail, id);
  };

  const on = await worker({ REPLACED_IDS: "bea, ksh_stadat" });
  try {
    for (const id of ["bea:1100:00000", LIVE_WEEK, "bea:SAINC4:50:01000", "ksh_stadat:KSH:nep0068:Baranya county"])
      assert.equal((await on.both(id)).status, 200, `${id} lives`);
    const says = async (id: string) => {
      const at = `/v1/series/${encodeURIComponent(id)}`, m = JSON.parse((await on.get(`${at}.metadata.json`)).text);
      return { ids: m.new_ids, note: m.data_note ?? "", csv: (await on.get(`${at}.csv`)).text };
    };
    const old = await says("bea:1100:00000");
    assert.deepEqual(old.ids, ["bea:SAINC5N:1100:00000", "bea:SQINC5N:1100:00000"], "a living old id names its new ones");
    assert.match(old.note, /This series number will close\. .*bea:SAINC5N:1100:00000 = Title of/);
    assert.match(old.csv, /^#  Note: +This series number will close\./m);
    const next = await says("bea:SAINC4:50:01000");
    assert.ok(next.ids === undefined && !/will close/.test(next.note + next.csv), "a new id does not");

    const three = await on.both("bea:50:01000");
    assert.equal(three.status, 410);
    assert.equal(three.gone().error, "id_replaced");
    assert.equal(three.gone().series_id, "bea:50:01000");
    assert.deepEqual(three.gone().new_ids, ["bea:CAINC5N:50:01000", "bea:SAINC4:50:01000", "bea:SQINC4:50:01000"]);
    assert.match(three.gone().detail, /more than one BEA table.*bea:SQINC4:50:01000 = Title of bea:SQINC4:50:01000\. Choose the table/);
    assert.ok(!("obs_date" in three.gone()));

    const one = await on.both("bea:3:05001");
    assert.equal(one.status, 410);
    assert.deepEqual(one.gone().new_ids, ["bea:CAINC1:3:05001"]);
    assert.doesNotMatch(one.gone().detail, /mixed/);

    const many = await on.both("bea:1:01000");
    assert.equal(many.status, 410);
    assert.deepEqual(many.gone().new_ids, MANY.map((x) => `bea:${x}:1:01000`), "all tables in one question");
    assert.match(many.gone().detail, /and 93 more, see new_ids/);
    assert.ok(many.gone().detail.length < 1500, `one text for a person: ${many.gone().detail.length}`);

    const week = await on.both(WEEK);
    assert.equal(week.status, 410);
    assert.deepEqual(week.gone().new_ids, ["ksh_stadat:KSH:nep0068:Baranya county"]);
    assert.equal(week.gone().obs_date, "2018-01-01");
    assert.match(week.gone().detail, /in the series ksh_stadat:KSH:nep0068:Baranya county = Title of .*, on the date 2018-01-01\.$/);
    const colon = await on.both(W("nep0065", "20. 13 May 2024 20 May 2024", "Total: men"));
    assert.deepEqual([colon.status, colon.gone().new_ids], [410, ["ksh_stadat:KSH:nep0065:Total: men"]], "a name with a colon");

    const four: [string, string[]][] = [
      ["bea:21|21", ["bea:InputOutput:T56:21|21", "bea:InputOutput:T258:21|21"]],
      ["bea:BalGds:China", ["bea:ITA:A:BalGds:China", "bea:ITA:QNSA:BalGds:China"]],
      ["bea:22:100:0000", ["bea:MNE:inward:Country:22:100:0000", "bea:MNE:inward:CountryofUBO:22:100:0000"]],
      ["bea:62:000:000", ["bea:MNE:inward:CountrybyType:62:000:111:000", "bea:MNE:inward:CountrybyType:62:000:112:000"]],
      ["bea:27:5221:000", ["bea:MNE:outward:Industry:27:5221-banks:000", "bea:MNE:outward:Industry:27:5221-depository:000"]],
      ["bea:27: :000", ["bea:MNE:outward:Industry:27:addendum:000", "bea:MNE:outward:Industry:27:other-mining:000"]],
      ["bea:T6:11:A", ["bea:GDPbyIndustry:T6:11:gross-operating-surplus:A", "bea:GDPbyIndustry:T6:11:total:A"]],
    ];
    for (const [id, ids] of four) {
      const r = await on.both(id);
      assert.equal(r.status, 410, id);
      assert.deepEqual(r.gone().new_ids, ids, id);
      assert.match(r.gone().detail, /more than one BEA series.*Choose the one/, id);
    }
    const alone = await on.both("bea:BalGds:Canada");
    assert.deepEqual([alone.status, alone.gone().new_ids], [410, ["bea:ITA:A:BalGds:Canada"]]);
    assert.match(alone.gone().detail, /did not name its BEA table/);
    for (const id of ["bea:T1:11:A", "bea:Alive:Here"]) assert.equal((await on.both(id)).status, 200, `${id} lives`);
    for (const id of ["bea:22:101:0000", "bea:22:100:9999", "bea:T1:12:A", "bea:T6:12:A", "bea:BalGds:Atlantis", "bea:21|99", "bea:27: :009"])
      await unknown(on, id);                                              // and no sentence about regional series

    for (const id of ["bea:4:05001", "bea:5:05001", "bea:99999:01000"]) await unknown(on, id, /BEA shows no number for this line and area/);
    for (const id of ["bea:50:0100", "bea:SAINC4:51:01000", "bea:NIPA:1", "bea:x50:01000", "bls:3:05002",
                      W("nep0068", "2. 1 January 2018 7 January 2018", "Baranya county"),
                      W("nep0070", "1. 1 January 2018 7 January 2018", "Baranya county"),
                      W("nep0068", "1. 1 January 1900 7 January 1900", "Baranya county"),
                      W("nep0068", "1. 1 January 2018 7 January 2018", "Atlantis county")]) await unknown(on, id);

    const bundle = JSON.parse((await on.get("/v1/bundle?ids=" +
      ["bea:50:01000", "bea:1100:00000", WEEK, "bea:NIPA:1"].map(encodeURIComponent).join(","))).text);
    assert.deepEqual(bundle.resources[0]["econdl:series_ids"], ["bea:1100:00000"]);
    const un = Object.fromEntries(bundle["econdl:unresolved"].map((x: { id: string; reason: string }) => [x.id, x.reason]));
    assert.match(un["bea:50:01000"], /^id_replaced: .*bea:SAINC4:50:01000/);
    assert.match(un[WEEK], /^id_replaced: .*on the date 2018-01-01/);
    assert.equal(un["bea:NIPA:1"], "not_found: unknown series id");
  } finally { await on.stop(); }

  const half = await worker({ REPLACED_IDS: "ksh_stadat" });
  try {
    assert.equal((await half.both(WEEK)).status, 410);
    await unknown(half, "bea:50:01000");
  } finally { await half.stop(); }

  const off = await worker({});
  try {
    for (const id of ["bea:50:01000", "bea:4:05001", WEEK]) await unknown(off, id);
    assert.equal((await off.both("bea:1100:00000")).status, 200);
    assert.ok(!/will close|new_ids/.test((await off.get("/v1/series/bea%3A1100%3A00000.metadata.json")).text), "with the rule off nothing is said");
    const b = JSON.parse((await off.get("/v1/bundle?ids=bea:50:01000,bea:1100:00000")).text);
    assert.equal(b["econdl:unresolved"][0].reason, "not_found: unknown series id");
  } finally { await off.stop(); }
});
