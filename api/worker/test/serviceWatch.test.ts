// src/serviceWatch.ts: the checks against planted faults, the mails, the state record. The worker's own
// scheduled() is driven, on a real SQLite database behind a D1 stand-in, so the handlers and their SQL are the
// ones a user's request runs. Nothing here opens a connection: fetch is replaced in every test.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { mock, test } from "node:test";
import { fileURLToPath } from "node:url";

import worker from "../src/index.ts";
import {
  BLIND_HOUR, DAILY_SOURCES, MAX_MAILS_DAY, SAMPLE_SERIES, WATCH_CRON, WATCH_KEY, type WatchState, decide, freshState,
  judgeCsv, judgeDate, mailText, parseState, sent,
} from "../src/serviceWatch.ts";
import { resetWithheldCache } from "../src/withheld.ts";

const MIN = 60_000;
const T0 = Date.parse("2026-11-02T03:00:00Z");
const DEFAULT_TO = "admin@hfdatalibrary.com";
const SECRET_TO = "someone.private@example.org";
const GOOD_CSV = "series_id,obs_date,value\n" + ["01", "02", "03"].map((m) => `${SAMPLE_SERIES},2026-${m}-01,3${m}.5\n`).join("");
const EMPTY_CSV = "series_id,obs_date,value\n" + ["01", "02", "03"].map((m) => `${SAMPLE_SERIES},2026-${m}-01,\n`).join("");
const iso = (ms: number) => new Date(ms).toISOString().replace(".000Z", "+00:00");

type Mail = { to: string; from: unknown; subject: string; text: string };

function rig(vars: Record<string, string> = {}) {
  const db = new DatabaseSync(":memory:");
  db.exec(`CREATE TABLE series(series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, frequency TEXT, unit TEXT,
             geography TEXT, category TEXT, license_id TEXT, start_date TEXT, end_date TEXT, last_updated TEXT, metadata TEXT);
           CREATE INDEX series_source ON series(source_id);
           CREATE TABLE source(source_id TEXT PRIMARY KEY, name TEXT, homepage TEXT, license_id TEXT, attribution TEXT, terms_url TEXT);
           CREATE TABLE license(license_id TEXT PRIMARY KEY, name TEXT, url TEXT, reservable INT, commercial_ok INT,
             attribution_required INT, no_modify INT);
           CREATE TABLE source_counts(source_id TEXT PRIMARY KEY, n INT);
           CREATE TABLE source_state(source_id TEXT PRIMARY KEY, cadence TEXT, status TEXT, last_success_utc TEXT);
           INSERT INTO series(series_id, source_id, title, license_id) VALUES ('${SAMPLE_SERIES}', 'bls', 'CPI', 'pd'), ('boc:X', 'boc', 'x', 'pd');
           INSERT INTO source(source_id, name) VALUES ('bls', 'BLS');
           INSERT INTO source_counts VALUES ('bls', 1);`);
  const r = {
    db, now: T0, csv: GOOD_CSV as string | null, d1Error: null as string | null, stateError: false, writeError: false,
    mailError: null as null | { code?: string; message: string }, hang: false, stateHang: false, mailHang: false,
    turns: 0, order: [] as string[], failPut: null as null | (() => boolean), lost: 0,
    mails: [] as Mail[], sql: [] as string[], store: new Map<string, string>(), usersSql: [] as string[],
    usersRow: null as string | null, usersTable: true, puts: 0,
    origin: null as null | ((path: string, req: Request) => Response | Promise<Response>), urls: [] as string[],
    logs: [] as string[],
  };
  const stmt = (sql: string, args: unknown[] = []): Record<string, unknown> => {
    const run = () => {
      r.sql.push(sql);
      if (r.d1Error) throw new Error(r.d1Error);
      return db.prepare(sql).all(...(args as never[]));
    };
    return { bind: (...a: unknown[]) => stmt(sql, a), all: async () => ({ results: run() }),
             first: async () => (r.hang ? new Promise(() => {}) : run()[0] ?? null) };
  };
  const catalog = { prepare: (s: string) => stmt(s) };
  const ustmt = (sql: string, args: unknown[] = []): Record<string, unknown> => ({
    sql, args, bind: (...a: unknown[]) => ustmt(sql, a),
    first: async () => {
      r.usersSql.push(sql);
      if (r.stateError) throw new Error("D1_ERROR: database is locked");
      if (!r.usersTable) throw new Error("D1_ERROR: no such table: econ_ops_status: SQLITE_ERROR");
      return r.usersRow === null ? null : { body: r.usersRow };
    },
  });
  const users = {
    prepare: (s: string) => ustmt(s),
    batch: async (b: { sql: string; args: unknown[] }[]) => {
      r.usersSql.push(...b.map((x) => x.sql));
      if (r.writeError) throw new Error("D1_ERROR: read only");
      if (r.failPut?.()) { r.lost += 1; throw new Error("D1_ERROR: locked"); }
      r.usersTable = true;
      assert.equal(b[1].args[0], WATCH_KEY);
      r.usersRow = String(b[1].args[1]);
    },
  };
  const bucket = {
    get: async (key: string) => {
      if (key === WATCH_KEY) {
        if (r.stateError) throw new Error("R2 is down");
        if (r.stateHang) return new Promise(() => {});
        const v = r.store.get(key);
        return v === undefined ? null : { text: async () => v };
      }
      if (key === `series/${encodeURIComponent(SAMPLE_SERIES)}.csv`) {
        return r.csv === null ? null : { size: r.csv.length, httpEtag: '"e"', text: async () => r.csv };
      }
      const text = JSON.stringify({ version: 1, ids: {} });
      return key.includes("withheld") ? { text: async () => text, etag: "w" } : null;
    },
    put: async (key: string, text: string) => {
      if (r.writeError) throw new Error("R2 is down");
      r.puts += 1;
      if (r.failPut?.()) { r.lost += 1; throw new Error("R2: 10058 too many requests"); }
      r.order.push(`put told=${(JSON.parse(text) as WatchState).told}`);
      r.store.set(key, text);
    },
  };
  const email = {
    send: async (m: Mail) => {
      if (r.mailError) throw Object.assign(new Error(r.mailError.message), { code: r.mailError.code });
      if (r.mailHang) return new Promise(() => {});
      r.order.push("mail");
      r.mails.push(m);
      return { messageId: "x" };
    },
  };
  const env: Record<string, unknown> = { SERVICE_WATCH: "on", ...vars, CATALOG: catalog, CATALOG_CLIMATE: catalog, USERS: users,
                                         SERIES_BUCKET: bucket, EMAIL: email };
  return { ...r, r, env, setFresh: (ms: number) => {
    for (const s of DAILY_SOURCES) db.prepare("INSERT OR REPLACE INTO source_state VALUES (?, 'daily', 'ok', ?)").run(s, iso(ms));
  } };
}
type Rig = ReturnType<typeof rig>;

/** One cron event through the worker's scheduled(). Returns the error that Cloudflare would record, or null. */
async function tick(g: Rig, at: number, cron = WATCH_CRON): Promise<string | null> {
  resetWithheldCache();
  const pending: Promise<unknown>[] = [];
  const ctx = { waitUntil: (p: Promise<unknown>) => { p.catch(() => undefined); pending.push(p); }, passThroughOnException: () => {} };
  const f = mock.method(globalThis, "fetch", async (q: Request | string) => {
    const req = q instanceof Request ? q : new Request(q);
    g.r.urls.push(req.url);
    if (!g.r.origin) throw new Error("an unexpected connection");
    return g.r.origin(new URL(req.url).pathname, req);
  });
  const logs = (["log", "error", "warn", "info"] as const).map((k) =>
    mock.method(console, k, (...a: unknown[]) => { g.r.logs.push(a.map(String).join(" ")); }));
  mock.timers.enable({ apis: ["setTimeout"] });
  try {
    await worker.scheduled({ cron, scheduledTime: at } as never, g.env as never, ctx as never);
    // Real turns for the work, and a minute of the clock when nothing else can end it.
    let done = false;
    const all = Promise.allSettled(pending).then((x) => { done = true; return x; });
    for (let i = 0; !done; i++) {
      assert.ok(i < 4000, "the tick ends");
      await new Promise((ok) => setImmediate(ok));
      if (i % 50 === 49) { mock.timers.tick(60_000); g.r.turns += 1; }
    }
    const out = await all;
    const bad = out.find((x) => x.status === "rejected") as PromiseRejectedResult | undefined;
    return bad ? String(bad.reason) : null;
  } finally {
    mock.timers.reset();
    f.mock.restore();
    logs.forEach((l) => l.mock.restore());
  }
}

const subjects = (g: Rig) => g.r.mails.map((m) => m.subject.replace("Econ data service: ", ""));
const ticks = async (g: Rig, from: number, n: number) => {
  for (let i = 0; i < n; i++) await tick(g, from + i * 10 * MIN);
  return from + n * 10 * MIN;
};

test("a healthy service: no mail, no error, one record written by key", async () => {
  const g = rig();
  g.setFresh(T0 - 60 * MIN);
  assert.equal(await tick(g, T0), null);
  assert.deepEqual(g.r.mails, []);
  assert.deepEqual([...g.r.store.keys()], [WATCH_KEY]);
  assert.equal(g.r.puts, 1);
  assert.deepEqual(g.r.usersSql, [], "before the edge's state moves, the users database is not touched");
  assert.deepEqual(g.r.urls, [], "no connection");
});

test("no table scan: every catalogue statement of a tick is a search by key, never a scan", async () => {
  const g = rig();
  g.setFresh(T0);
  await tick(g, T0);
  assert.ok(g.r.sql.length >= 4, "the tick ran its statements");
  const plan = (sql: string) => (g.db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all() as { detail: string }[]).map((x) => x.detail);
  for (const s of g.r.sql) for (const d of plan(s)) assert.ok(!/^SCAN/.test(d), `${d} <- ${s}`);
  assert.ok(plan("SELECT COUNT(*) FROM series WHERE title = 'x'").some((d) => /^SCAN/.test(d)), "control: a scan is seen");
});

const FAULTS: [string, (g: Rig) => void, RegExp][] = [
  ["the catalogue database is overloaded", (g) => { g.r.d1Error = "D1_ERROR: D1 DB is overloaded. Requests queued for too long."; }, /catalogue: .*(overloaded|HTTP 503)/],
  ["the catalogue database does not answer", (g) => { g.r.hang = true; }, /no answer in 60 s/],
  ["the listing is empty", (g) => { g.db.exec("DELETE FROM series WHERE source_id = 'bls'; UPDATE source_counts SET n = 0"); }, /catalogue: total is 0/],
  ["the CSV object is gone", (g) => { g.r.csv = null; }, /csv: HTTP 502 data_unavailable/],
  ["the CSV has only empty cells", (g) => { g.r.csv = EMPTY_CSV; }, /csv: empty values: 0 of 3/],
  ["the CSV has no rows", (g) => { g.r.csv = "series_id,obs_date,value\n"; }, /csv: HTTP 502 resolver_empty/],
  ["the updates stopped", (g) => { g.setFresh(T0 - 50 * 60 * MIN); }, /date: the newest update is 50 h old/],
  ["the update table is empty", (g) => { g.db.exec("DELETE FROM source_state"); }, /date: no date/],
];
for (const [name, plant, want] of FAULTS) {
  test(`planted fault: ${name}: one failure is silent, the second mails`, async () => {
    const g = rig();
    g.setFresh(T0 - 60 * MIN);
    plant(g);
    assert.match(String(await tick(g, T0)), want);
    assert.deepEqual(g.r.mails, [], "no mail after one failure");
    await tick(g, T0 + 10 * MIN);
    assert.deepEqual(subjects(g), ["not working"]);
    assert.match(g.r.mails[0].text, want);
    assert.match(g.r.mails[0].text, /First failure: 2026-11-02 03:00 UTC/);
  });
}

test("one stopped publisher of the five does not raise the alarm", async () => {
  const g = rig();
  g.setFresh(T0 - 900 * 60 * MIN);
  g.db.prepare("UPDATE source_state SET last_success_utc = ? WHERE source_id = ?").run(iso(T0 - MIN), DAILY_SOURCES[2]);
  assert.equal(await tick(g, T0), null);
});

test("a rare single failure never mails; one bad tick of every two does, and stays bad until it is steady", async () => {
  const g = rig();
  const run = async (from: number, n: number, bad: (i: number) => boolean) => {
    for (let i = 0; i < n; i++) {
      g.setFresh(from + i * 10 * MIN);
      g.r.csv = bad(i) ? null : GOOD_CSV;
      await tick(g, from + i * 10 * MIN);
    }
    return from + n * 10 * MIN;
  };
  let t = await run(T0, 60, (i) => i % 4 === 3);                 // 5 of 18 at most
  assert.deepEqual(g.r.mails, []);
  t = await run(t, 3, () => false);
  t = await run(t, 40, (i) => i % 2 === 1);
  assert.deepEqual(subjects(g), ["not working"]);
  t = await run(t, 3, () => false);
  assert.deepEqual(subjects(g), ["not working", "working again"]);
  await run(t, 5, (i) => i === 0);
  assert.equal(g.r.mails.length, 2, "the bad ticks before the recovery do not count again");
});

test("the switch: only SERVICE_WATCH = on runs the watch, with FORWARD off too", async () => {
  for (const v of ["", "off", "1", "ON", undefined]) {
    const g = rig({ SERVICE_WATCH: v as string });
    g.r.csv = null;
    assert.equal(await tick(g, T0), null);
    assert.equal(g.r.sql.length + g.r.puts + g.r.mails.length, 0, String(v));
  }
});

test("SERVICE_WATCH_TEST: the down mail and the up mail on a healthy service", async () => {
  const g = rig({ SERVICE_WATCH_TEST: "1" });
  g.setFresh(T0);
  let t = await ticks(g, T0, 2);
  assert.deepEqual(subjects(g), ["not working"]);
  assert.match(g.r.mails[0].text, /test: SERVICE_WATCH_TEST is set, so this mail is a test/);
  delete g.env.SERVICE_WATCH_TEST;
  t = await ticks(g, t, 3);
  assert.deepEqual(subjects(g), ["not working", "working again"]);
});

test("the mail goes first, then the word told; one or two lost second writes change nothing", async () => {
  const g = rig();
  g.setFresh(T0);
  g.r.csv = null;
  await ticks(g, T0, 2);
  assert.deepEqual(g.r.order, ["put told=ok", "put told=ok", "mail", "put told=down"]);
  const h = rig();
  h.setFresh(T0);
  h.r.csv = null;
  h.r.failPut = () => h.r.order.at(-1) === "mail" && h.r.lost < 2;
  await ticks(h, T0, 12);
  assert.equal(h.r.lost, 2, "control: two writes were lost");
  assert.deepEqual(subjects(h), ["not working"]);
});

for (const [name, vars] of [["the R2 object", {}], ["the row", { EDGE_STATE: "users" }]] as const) {
  test(`every second write of ${name} fails for a day: at most ${MAX_MAILS_DAY} mails, and the status shows the tries`, async () => {
    const g = rig(vars as Record<string, string>);
    g.r.csv = null;
    g.r.failPut = () => g.r.order.at(-1) === "mail";
    let t = T0;
    for (let i = 0; i < 144; i++, t += 10 * MIN) {
      g.setFresh(t);
      g.r.order.length = 0;                                        // a new tick: its first write works
      await tick(g, t);
    }
    assert.equal(g.r.mails.length, MAX_MAILS_DAY);
    assert.equal(g.r.lost, 3 * MAX_MAILS_DAY, "control: each second write was tried three times and lost");
    assert.equal((await status(g)).body.mail_tries, MAX_MAILS_DAY);
  });
}

test("the number of failed tries stays after the service works again, until a mail goes out", async () => {
  const g = rig();
  g.setFresh(T0);
  g.r.csv = null;
  g.r.mailError = { code: "E_SENDER_NOT_VERIFIED", message: "x" };
  let t = await ticks(g, T0, 5);
  g.r.csv = GOOD_CSV;
  t = await ticks(g, t, 6);
  const s = (await status(g)).body;
  assert.deepEqual([s.state, s.mail_owed, s.mail_tries], ["ok", false, 3], "nobody was told of that outage");
  g.r.mailError = null;
  g.env.SERVICE_WATCH_TEST = "1";                                  // the way to prove the repair
  await ticks(g, t, 2);
  assert.equal((await status(g)).body.mail_tries, 0);
});

test("a record or a mail service that never answers does not make the watch silent", async () => {
  const g = rig();
  g.setFresh(T0);
  g.r.csv = null;
  g.r.stateHang = true;
  assert.match(String(await tick(g, T0)), /record: no answer in 60 s/);
  assert.deepEqual(subjects(g), ["not working, and the watch cannot keep its record"]);
  const h = rig();
  h.setFresh(T0);
  h.r.csv = null;
  h.r.mailHang = true;
  await tick(h, T0);
  assert.match(String(await tick(h, T0 + 10 * MIN)), /mail: no answer in 60 s/);
  h.r.mailHang = false;
  await tick(h, T0 + 20 * MIN);
  assert.deepEqual(subjects(h), ["not working"]);
});

test("a mail that fails for a day is tried at three ticks, then once an hour, and then arrives", async () => {
  const g = rig();
  g.r.csv = null;
  g.r.mailError = { code: "E_X", message: "x" };
  let tries = 0;
  let t = T0;
  for (let i = 0; i < 144; i++, t += 10 * MIN) {
    g.setFresh(t);
    if (/mail not sent/.test(String(await tick(g, t)))) tries += 1;
  }
  assert.ok(tries >= 24 && tries <= 27, String(tries));
  g.r.mailError = null;
  await ticks(g, t, 6);
  assert.deepEqual(subjects(g), ["not working"]);
});

test("two days down: one mail at the change, one a day, one when it works again", async () => {
  const g = rig();
  g.r.csv = null;
  const fresh = (t: number) => g.setFresh(t);
  let t = T0;
  for (let i = 0; i < 6 * 24 * 2 + 3; i++, t += 10 * MIN) { fresh(t); await tick(g, t); }
  assert.deepEqual(subjects(g), ["not working", "still not working", "still not working"]);
  g.r.csv = GOOD_CSV;
  fresh(t);
  t = await ticks(g, t, 2);
  assert.equal(g.r.mails.length, 3, "two good ticks are not yet a recovery");
  t = await ticks(g, t, 1);
  assert.equal(subjects(g).at(-1), "working again");
  await ticks(g, t, 20);
  assert.equal(g.r.mails.length, 4, "and then silence");
});

test("a service that goes up and down sends at most the day's limit, and what is owed goes out the next day", () => {
  let s = freshState();
  const days = new Map<string, number>();
  let last = "";
  for (let i = 0; i < 6 * 24 * 3; i++) {
    const now = T0 + i * 10 * MIN;
    const down = i < 6 * 24 * 2 ? i % 6 < 3 : true;              // 30 min down, 30 min up, then down for good
    const d = decide(s, now, down ? ["csv: x"] : []);
    s = d.mail ? sent(d.next, now) : d.next;
    if (d.mail) { const k = iso(now).slice(0, 10); days.set(k, (days.get(k) ?? 0) + 1); last = d.mail; }
  }
  assert.ok(Math.max(...days.values()) <= MAX_MAILS_DAY, JSON.stringify([...days]));
  assert.equal(Math.max(...days.values()), MAX_MAILS_DAY, "control: the limit was reached");
  assert.equal(s.told, "down", `the last word is true (${last})`);
});

test("the last mail of a day says that it is the last, and no other mail does", async () => {
  const g = rig();
  let t = T0;
  for (let i = 0; i < 60; i++, t += 10 * MIN) {                    // 30 minutes down, 30 minutes up
    g.setFresh(t);
    g.r.csv = i % 6 < 3 ? null : GOOD_CSV;
    await tick(g, t);
  }
  assert.equal(g.r.mails.length, MAX_MAILS_DAY);
  assert.deepEqual(g.r.mails.map((m) => /last mail for up to 24 hours/.test(m.text)), [false, false, false, false, false, true]);
  assert.equal(subjects(g).at(-1), "working again", "the kind that would mislead most");
  assert.ok(!/The next mail comes/.test(g.r.mails[5].text));
  for (const kind of ["down", "still_down", "recovered"] as const) {
    const say = (last: boolean) => mailText(kind, { since: T0, failures: ["csv: x"] }, T0, last).text;
    assert.match(say(true), /last mail for up to 24 hours/, kind);
    assert.doesNotMatch(say(true), /The next mail comes/, kind);
    assert.doesNotMatch(say(false), /last mail for up to 24 hours/, `control: ${kind}`);
  }
});

test("the same cron event delivered twice counts once", async () => {
  const g = rig();
  g.setFresh(T0);
  g.r.csv = null;
  await tick(g, T0);
  await tick(g, T0);
  assert.deepEqual(g.r.mails, []);
});

test("a mail that is not sent is tried again, and its error does not carry the address", async () => {
  const g = rig({ ALERT_TO: SECRET_TO });
  g.setFresh(T0);
  g.r.csv = null;
  g.r.mailError = { code: "E_RATE_LIMIT_EXCEEDED", message: `cannot send to ${SECRET_TO}` };
  await tick(g, T0);
  const e2 = String(await tick(g, T0 + 10 * MIN));
  assert.match(e2, /mail not sent: E_RATE_LIMIT_EXCEEDED/);
  g.r.mailError = { message: `free text ${SECRET_TO}` };
  const e3 = String(await tick(g, T0 + 20 * MIN));
  assert.match(e3, /mail not sent: no code/);
  g.r.mailError = null;
  await tick(g, T0 + 30 * MIN);
  await tick(g, T0 + 40 * MIN);
  assert.deepEqual(subjects(g), ["not working"]);
  const seen = [e2, e3, ...g.r.logs, ...g.r.store.values(), ...g.r.urls].join("\n");
  assert.ok(!seen.includes(SECRET_TO) && !seen.includes(DEFAULT_TO), "the address is in no error, log, record or request");
});

test("no EMAIL binding is an error, not silence", async () => {
  const g = rig();
  g.setFresh(T0);
  g.r.csv = null;
  delete g.env.EMAIL;
  await tick(g, T0);
  assert.match(String(await tick(g, T0 + 10 * MIN)), /mail not sent: no EMAIL binding/);
});

test("the mailbox: the default of the status mails, or ALERT_TO; only through the binding", async () => {
  for (const [vars, want] of [[{}, DEFAULT_TO], [{ ALERT_TO: " " }, DEFAULT_TO], [{ ALERT_TO: SECRET_TO }, SECRET_TO]] as const) {
    const g = rig(vars as Record<string, string>);
    g.setFresh(T0);
    g.r.csv = null;
    await ticks(g, T0, 2);
    assert.equal(g.r.mails.length, 1);
    assert.equal(g.r.mails[0].to, want);
    assert.ok(!(g.r.mails[0].subject + g.r.mails[0].text).includes("@"));
    assert.deepEqual(g.r.urls, [], "no request to any host");
  }
  const guard = readFileSync(fileURLToPath(new URL("../../../tools/billing_guard.py", import.meta.url)), "utf8");
  assert.ok(guard.includes(`"${DEFAULT_TO}"`), "the same default as the other status mails");
});

for (const broken of ["stateError", "writeError"] as const) {
  test(`the record does not work (${broken}): a bad service mails at once an hour, a good one once a day`, async () => {
    const g = rig();
    g.r[broken] = true;
    g.r.csv = null;
    let t = T0;
    const run = async (n: number) => {
      for (let i = 0; i < n; i++, t += 10 * MIN) {
        g.setFresh(t);
        assert.match(String(await tick(g, t)), /record: /, "every tick is an error in the cron's history");
      }
    };
    await run(1);
    assert.deepEqual(subjects(g), ["not working, and the watch cannot keep its record"], "the first tick of an hour");
    assert.match(g.r.mails[0].text, /failed two times, one minute apart:\n  - csv: HTTP 502/);
    await run(17);
    assert.equal(g.r.mails.length, 3);
    g.r.mails.length = 0;
    g.r.csv = GOOD_CSV;
    await run(144);
    assert.deepEqual(subjects(g), ["the watch cannot keep its record"]);
    assert.match(g.r.mails[0].text, new RegExp(`${BLIND_HOUR}:00 UTC`));
  });
}

test("no record, and a failure that is gone a minute later: no mail", async () => {
  const g = rig();
  g.setFresh(T0);
  g.r.stateError = true;
  g.r.csv = null;
  const get = (g.env.SERIES_BUCKET as { get: (k: string) => Promise<unknown> });
  const real = get.get;
  let reads = 0;
  get.get = async (k) => { if (k.startsWith("series/") && ++reads > 1) g.r.csv = GOOD_CSV; return real(k); };
  assert.match(String(await tick(g, T0)), /record: R2 is down/);
  assert.equal(reads, 2, "control: it looked two times");
  assert.deepEqual(g.r.mails, []);
});

test("a damaged record starts again and does not stop the watch", async () => {
  for (const bad of ["", "{", "null", "[]", '{"v":1}', JSON.stringify({ ...freshState(), state: "?" })]) {
    assert.equal(parseState(bad), null, bad);
    const g = rig();
    g.setFresh(T0);
    g.r.store.set(WATCH_KEY, bad);
    assert.equal(await tick(g, T0), null);
    assert.ok(parseState(String(g.r.store.get(WATCH_KEY))));
  }
});

// ---- the self-hosted origin (FORWARD = "on") -------------------------------------------------------------------
const FORWARDING = { FORWARD: "on", ORIGIN_URL: "https://origin.example", ORIGIN_SECRET: "s" };
const mark = { "x-econ-origin": "1" };
function originOf(over: Record<string, () => Response | Promise<Response>> = {}) {
  return (path: string, req: Request) => {
    assert.equal(req.headers.get("x-econ-origin-secret"), "s");
    if (over[path]) return over[path]();
    if (path === "/v1/withheld") return Response.json({ version: 1, ids: {} }, { headers: mark });
    if (path === "/v1/catalog") return Response.json({ total: 9, results: [{ series_id: "bls:A" }] }, { headers: mark });
    if (path === "/v1/last-updates") {
      return Response.json({ datasets: [{ source: "zz", last_updated: "2099-01-01T00:00:00Z" },
                                        { source: "boc", last_updated: iso(T0 - MIN) }, { source: "ofr", last_updated: null }] },
                           { headers: mark });
    }
    if (path === `/v1/series/${encodeURIComponent(SAMPLE_SERIES)}.csv`) return new Response(`# head\n${GOOD_CSV}`, { headers: mark });
    return new Response("no", { status: 404, headers: mark });
  };
}

function forwardRig() {
  const g = rig(FORWARDING);
  const poison = new Proxy({}, { get: () => { throw new Error("econ storage used"); } });
  Object.assign(g.env, { CATALOG: poison, CATALOG_CLIMATE: poison, SERIES_BUCKET: poison });
  g.r.usersTable = false;                                        // the first write creates it
  g.r.origin = originOf();
  return g;
}

test("FORWARD on: the origin is asked, no econ D1 or R2, the record is the row in the users database", async () => {
  const g = forwardRig();
  assert.equal(await tick(g, T0), null);
  assert.equal(g.r.urls.length, 4);
  assert.ok(g.r.urls.every((u) => u.startsWith("https://origin.example/")));
  assert.equal(parseState(String(g.r.usersRow))?.state, "ok");
  assert.ok(g.r.usersSql.every((s) => /econ_ops_status/.test(s)), "no download log, no rate limit, no account");
});

const CSV = `/v1/series/${encodeURIComponent(SAMPLE_SERIES)}.csv`;
const ORIGIN_FAULTS: [string, (g: Rig) => void, RegExp][] = [
  ["the origin is off", (g) => { g.r.origin = () => { throw new TypeError("connect"); }; }, /catalogue: HTTP 502 origin_unreachable.*csv: .*date: /],
  ["a tunnel page answers", (g) => { g.r.origin = () => new Response("<html>", { status: 200 }); }, /origin_bad_answer/],
  ["the CSV has only empty cells", (g) => { g.r.origin = originOf({ [CSV]: () => new Response(EMPTY_CSV, { headers: mark }) }); }, /service watch: csv: empty values/],
  ["the generation is old", (g) => { g.r.origin = originOf({ "/v1/last-updates": () =>
    Response.json({ datasets: [{ source: "boc", last_updated: iso(T0 - 72 * 60 * MIN) }] }, { headers: mark }) }); }, /date: the newest update is 72 h old/],
  ["the list of hidden series fails", (g) => { g.r.origin = originOf({ "/v1/withheld": () => new Response("{}", { status: 503, headers: mark }) }); }, /service watch: csv: HTTP 503/],
  ["the origin is not configured", (g) => { delete g.env.ORIGIN_SECRET; }, /origin_not_configured/],
];
for (const [name, plant, want] of ORIGIN_FAULTS) {
  test(`FORWARD on, planted fault: ${name}`, async () => {
    const g = forwardRig();
    plant(g);
    assert.match(String(await tick(g, T0)), want);
    assert.deepEqual(g.r.mails, []);
    await tick(g, T0 + 10 * MIN);
    assert.deepEqual(subjects(g), ["not working"]);
  });
}

test("EDGE_STATE = users before the switch: the record moves to the row, R2 is not written", async () => {
  const g = rig({ EDGE_STATE: "users" });
  g.setFresh(T0);
  assert.equal(await tick(g, T0), null);
  assert.equal(g.r.puts, 0);
  assert.ok(g.r.usersRow);
});

// ---- where it runs ---------------------------------------------------------------------------------------------
test("nothing on the origin or on a soak worker; the other schedule still runs the cost guard", async () => {
  for (const vars of [{ LOCAL: "1" }, { SOAK: "1" }]) {
    const g = rig(vars);
    g.r.csv = null;
    assert.equal(await tick(g, T0), null);
    assert.equal(g.r.sql.length + g.r.puts + g.r.usersSql.length + g.r.mails.length + g.r.urls.length, 0);
  }
  const g = rig();
  assert.match(String(await tick(g, T0, "*/30 * * * *")), /CF_ANALYTICS_TOKEN|blind/i);
  assert.deepEqual([...g.r.store.keys()], ["_aqueduct/cost_status.json"]);
});

test("a schedule that nobody knows is an error and starts nothing", async () => {
  for (const cron of ["*/15 * * * *", "", "*/10 * * * * "]) {
    const g = rig();
    await assert.rejects(tick(g, T0, cron), /no work is known for the schedule/);
    assert.equal(g.r.sql.length + g.r.puts + g.r.urls.length, 0);
  }
});

// ---- /v1/watch-status -------------------------------------------------------------------------------------------
async function status(g: Rig, query = "", kept = new Map<string, Response>()) {
  const old = (globalThis as { caches?: unknown }).caches;
  (globalThis as { caches?: unknown }).caches = { default: {
    match: async (k: Request) => kept.get(k.url)?.clone(), put: async (k: Request, v: Response) => { kept.set(k.url, v); } } };
  const pending: Promise<unknown>[] = [];
  try {
    const r = await worker.fetch(new Request(`https://api.example/v1/watch-status${query}`) as never, g.env as never,
                                 { waitUntil: (p: Promise<unknown>) => { pending.push(p); }, passThroughOnException: () => {} } as never);
    await Promise.all(pending);
    return { code: r.status, cc: r.headers.get("cache-control"), body: await r.json() as Record<string, unknown>, kept };
  } finally {
    (globalThis as { caches?: unknown }).caches = old;
  }
}

test("/v1/watch-status: the last tick, the state, and nothing about the failure or the mailbox", async () => {
  const g = rig({ ALERT_TO: SECRET_TO });
  assert.deepEqual((await status(g)).body, { watch: "on", test: false, record: "absent", last_tick: null, state: null, mail_owed: null, mail_tries: null });
  g.setFresh(T0);
  g.r.csv = null;
  await ticks(g, T0, 2);
  const a = await status(g);
  assert.equal(a.code, 200);
  assert.deepEqual(a.body, { watch: "on", test: false, record: "ok", last_tick: "2026-11-02T03:10:00.000Z", state: "down", mail_owed: false, mail_tries: 0 });
  assert.equal(g.r.sql.length > 0, true);
  const before = g.r.sql.length;
  g.r.stateError = true;                                          // a second request, with any query, reads nothing
  assert.deepEqual((await status(g, "?x=1", a.kept)).body, a.body);
  assert.equal(g.r.sql.length, before, "no catalogue statement");
  assert.equal((await status(g)).body.record, "unreadable");
  const f = forwardRig();
  await tick(f, T0);
  assert.equal((await status(f)).body.last_tick, "2026-11-02T03:00:00.000Z", "after the switch: from the row, on the edge");
  assert.equal(f.r.urls.length, 4, "and not from the origin");
  assert.equal((await status(rig({ SOAK: "1", FORWARD: "on", ORIGIN_URL: "https://origin.example", ORIGIN_SECRET: "s" }))).code, 404);
});

test("wrangler.toml: both schedules, the binding, no address; the soak and origin configs have neither", () => {
  const cfg = (n: string) => readFileSync(fileURLToPath(new URL(`../${n}`, import.meta.url)), "utf8");
  const live = (s: string) => s.split(/\r?\n/).filter((l) => !l.trimStart().startsWith("#")).join("\n");
  const prod = live(cfg("wrangler.toml"));
  assert.match(prod, /^crons = \["\*\/30 \* \* \* \*", "\*\/10 \* \* \* \*"\]$/m);
  assert.equal(WATCH_CRON, "*/10 * * * *");
  assert.match(prod, /\[vars\]\s*SERVICE_WATCH = "on"\n/);
  assert.match(prod, /\[\[send_email\]\]\nname = "EMAIL"/);
  assert.ok(!prod.includes("@"));
  for (const n of ["wrangler.soak.toml", "wrangler.origin.toml"]) assert.ok(!/send_email|\*\/10|SERVICE_WATCH/.test(live(cfg(n))), n);
});

test("the daily sources are daily and are not gated", () => {
  const reg = readFileSync(fileURLToPath(new URL("../../../updater/registry.yaml", import.meta.url)), "utf8").replace(/\r/g, "");
  for (const s of DAILY_SOURCES) {
    const m = new RegExp(`^- (?:source_id|id|source): ${s}\\n((?:  .*\\n)+)`, "m").exec(reg);
    assert.ok(m, `${s} is in the registry`);
    assert.match(m[1], /^ {2}cadence: daily$/m, s);
  }
});

test("judgeCsv and judgeDate: the edges", () => {
  const row = (v: string) => `${SAMPLE_SERIES},2026-01-01,${v}\n`;
  const h = "series_id,obs_date,value\n";
  judgeCsv(h + row("1") + row(""), SAMPLE_SERIES);
  for (const bad of ["", "<html>", h, h + row("") + row("") + row("1"), h + row("NaN"), h + row("null"), `${h}bls:OTHER,2026-01-01,1\n`]) {
    assert.throws(() => judgeCsv(bad, SAMPLE_SERIES), undefined, JSON.stringify(bad));
  }
  judgeDate(iso(T0 - 47 * 60 * MIN), T0);
  judgeDate("2026-11-02 02:00:00", T0);
  for (const bad of [null, "", "yesterday", iso(T0 - 49 * 60 * MIN), iso(T0 + 120 * MIN)]) assert.throws(() => judgeDate(bad, T0));
});
