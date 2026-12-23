// ---------------------------------------------------------------------------
// src/serviceWatch.ts -- the service watch: every 10 minutes, does the API still give a user what a user needs?
//
// Three checks per tick, each a FAILURE when it cannot measure:
//   catalogue  one catalogue answer: the first series of one small source, with a total above 0;
//   csv        one series as CSV with numbers in it. An answer with empty value cells is a failure;
//   date       the newest successful update among five sources that update every day is under FRESH_HOURS old.
//
// WHICH PATH. FORWARD = "on": the self-hosted origin, with the edge's own request (src/edge.ts). Otherwise: the
// same handlers a user's request reaches, on D1 and R2. Never through the edge cache: a kept answer would hide a
// service that has stopped for up to 6 h. Never as a user: no account, no download-log row.
//
// NO TABLE SCAN. Every statement here is a primary-key read or a page of one row; the state is ONE record read and
// written by its key. The source of the catalogue check is small on purpose, so that even the handler's fallback
// count stays small.
//
// THE SWITCH is SERVICE_WATCH = "on" in wrangler.toml [vars], and nothing else: it does not depend on FORWARD, so
// the mails can be seen to arrive before the origin serves anybody. SERVICE_WATCH_TEST = "1" adds one check that
// always fails: the way to see the "not working" mail (set it) and the "working again" mail (delete it).
//
// WHEN IT MAILS. "Not working": two failed ticks in a row, or SHAKY_BAD bad ones of the last SHAKY_TICKS (a service
// that is bad every second time never fails twice in a row). "Working again": three good ticks in a row. One mail at
// each change, and one mail a day while it stays bad. At most MAX_MAILS_DAY mails in 24 hours, so a service that
// goes up and down cannot fill the mailbox; a mail that is held back goes out later if it is still true.
//
// SEND FIRST, THEN "TOLD". The record is written before the mail, with the mail COUNTED: so the limit of a day holds
// also when every later write is lost. The word "told" is written only after the mail went out (R2 takes one write a
// second for one key, so this write waits and tries again). A mail that the mail service refuses is owed and is not
// counted: it is tried again at each of the next ticks, then each hour. The number of tries without a known good end
// (`tries`) goes back to 0 only when a mail goes out; the daily check fails at 3, because this mail cannot say it.
//
// WITHOUT THE RECORD (it cannot be read or written) no tick can be counted. When the checks fail, they run a second
// time after SECOND_LOOK_MS, and a mail goes out when they fail again: at the first tick of each hour, so at most
// one an hour and at most an hour late. When the checks pass, one mail a day (BLIND_HOUR) says that the record fails.
//
// WHO WATCHES THE WATCH. /v1/watch-status says when the last tick wrote its record; the daily check outside
// (tools/selfhost/watch_edge.py) fails when that is old.
//
// THE MAIL ROUTE is the EMAIL binding (Cloudflare Email Service, the family's sending domain) and nothing else.
// There is no second mail service here. The recipient goes only into that call: never into a log line, an error,
// the state record or a request. ALERT_TO (a secret) changes the mailbox.
//
// WHAT IT CANNOT SEE. It runs in the worker that it watches: when the worker itself or its public name is down, no
// tick runs or the tick sees nothing wrong. The daily check in .github/workflows/selfhost-watch.yml covers that.
// ---------------------------------------------------------------------------

import type { Env } from "./types.ts";
import { handleCatalog } from "./catalog.ts";
import { OPS_STATUS_DDL } from "./costGuard.ts";
import { edgeStateInUsers, fetchOrigin, isForward, originRequest } from "./edge.ts";
import { isGated } from "./denylist.ts";
import { handleSeriesCsv } from "./series.ts";
import { json } from "./util.ts";
import { WITHHELD_ROUTE, bucketReader, isWithheld, loadWithheld } from "./withheld.ts";

/** Must equal the entry in wrangler.toml [triggers], character for character (test/serviceWatch.test.ts). */
export const WATCH_CRON = "*/10 * * * *";
export const WATCH_KEY = "_aqueduct/service_watch.json";

export const SAMPLE_SOURCE = "bls";
export const SAMPLE_SERIES = "bls:CUUR0000SA0";
/** Sources with `cadence: daily` in updater/registry.yaml. The newest of them is judged, so one publisher that
 *  stops does not raise the alarm; all of them together stop only when the updates stop. */
export const DAILY_SOURCES: readonly string[] = ["boc", "fed_board", "frankfurter", "ofr", "riksbank"];
export const FRESH_HOURS = 48;               // the same limit as tools/selfhost/watch_edge.py
export const FAILS_TO_ALARM = 2;
export const GOODS_TO_RECOVER = 3;
export const SHAKY_TICKS = 18;               // 3 hours
export const SHAKY_BAD = 6;
export const MAX_MAILS_DAY = 6;
export const BLIND_HOUR = 14;                // UTC; used only while the state record cannot be read or written
const TRIES_AT_ONCE = 3;                     // ticks in a row that try to send a mail; then one try an hour
const TRY_AGAIN_MS = 55 * 60_000;
const SECOND_LOOK_MS = 60_000;
const AFTER_WRITE_MS = 2_000;                // before each try of the second write of one tick
const AFTER_WRITE_TRIES = 3;
const DAY_MS = 24 * 3_600_000;
const REPEAT_MS = 24 * 3_600_000 - 5 * 60_000;   // a day, less half a tick, so the repeat does not slide
const TIMEOUT_MS = 60_000;                   // each check, each use of the record, each mail
const MAX_BODY_BYTES = 4 * 1024 * 1024;

const MAIL_FROM = { email: "noreply@mail.hfdatalibrary.com", name: "Econ Data Library" };
const MAIL_TO = "admin@hfdatalibrary.com";   // the default of the other status mails (tools/billing_guard.py)

const NEWEST_DAILY = "SELECT MAX(last_success_utc) AS newest FROM source_state WHERE source_id IN (" +
  DAILY_SOURCES.map((_, i) => `?${i + 1}`).join(", ") + ")";

export interface WatchState {
  v: 1;
  /** scheduledTime of the last tick; the same cron event delivered twice is counted once */
  tick: number;
  state: "ok" | "down";
  bad: number;
  good: number;
  /** the last SHAKY_TICKS ticks since it was last "ok" again, oldest first: "1" = bad */
  recent: string;
  /** when the run of failures that made it "down" began (ms), or when it came back */
  since: number;
  /** the state the mailbox was last told */
  told: "ok" | "down";
  toldAt: number;
  /** the times (ms) of the mails of the last 24 hours */
  mailAt: number[];
  /** tries to send a mail since the last one that is known to have gone out, and the time of the last try */
  tries: number;
  triedAt: number;
  failures: string[];
}

export type MailKind = "down" | "still_down" | "recovered";

export function freshState(): WatchState {
  return { v: 1, tick: 0, state: "ok", bad: 0, good: 0, recent: "", since: 0, told: "ok", toldAt: 0, mailAt: [],
           tries: 0, triedAt: 0, failures: [] };
}

/** One tick: the next state, and the mail to send now (null = none). Pure. `next` counts the mail and
 *  does not say "told": see sent() and refused(). */
export function decide(prev: WatchState, now: number, failures: string[]): { next: WatchState; mail: MailKind | null } {
  const next: WatchState = { ...prev, tick: now, failures,
                             recent: (prev.recent + (failures.length > 0 ? "1" : "0")).slice(-SHAKY_TICKS) };
  if (failures.length > 0) {
    next.good = 0;
    next.bad = prev.bad + 1;
    if (prev.bad === 0 && prev.state === "ok") next.since = now;
    if (next.bad >= FAILS_TO_ALARM || next.recent.split("1").length - 1 >= SHAKY_BAD) next.state = "down";
  } else {
    next.bad = 0;
    next.good = prev.good + 1;
    if (prev.state === "down" && next.good >= GOODS_TO_RECOVER) {
      next.state = "ok";
      next.since = now;
      next.recent = "";
    }
  }
  let mail: MailKind | null = null;
  if (next.state !== next.told) mail = next.state === "down" ? "down" : "recovered";
  else if (next.state === "down" && failures.length > 0 && now - next.toldAt >= REPEAT_MS) mail = "still_down";
  next.mailAt = prev.mailAt.filter((t) => now - t < DAY_MS);
  if (mail === null) return { next, mail };
  // Still owed, but not now: too many today, or a send that fails again and again.
  if (next.mailAt.length >= MAX_MAILS_DAY) return { next, mail: null };
  if (next.tries >= TRIES_AT_ONCE && now - next.triedAt < TRY_AGAIN_MS) return { next, mail: null };
  next.mailAt.push(now);
  next.tries += 1;
  next.triedAt = now;
  return { next, mail };
}

/** The state after the mail of this tick went out. */
export function sent(s: WatchState, now: number): WatchState {
  return { ...s, told: s.state, toldAt: now, tries: 0 };
}

/** The state after the mail service refused the mail of this tick: no mail went out, so none is counted. */
export function refused(s: WatchState): WatchState {
  return { ...s, mailAt: s.mailAt.slice(0, -1) };
}

/** A stored record, or null when it is not one (then the watch starts again; the cost is one repeated mail). */
export function parseState(text: string): WatchState | null {
  let o: unknown;
  try {
    o = JSON.parse(text);
  } catch {
    return null;
  }
  if (!o || typeof o !== "object") return null;
  const s = o as Record<string, unknown>;
  const num = (k: string) => typeof s[k] === "number" && Number.isFinite(s[k]);
  const two = (k: string) => s[k] === "ok" || s[k] === "down";
  if (s.v !== 1 || !two("state") || !two("told") || !Array.isArray(s.mailAt) || typeof s.recent !== "string"
      || !Array.isArray(s.failures)
      || !["tick", "bad", "good", "since", "toldAt", "tries", "triedAt"].every(num)) return null;
  return s as unknown as WatchState;
}

/** The stored record, or null when there is none (or not one). Throws when the store does not answer. */
async function readState(env: Env): Promise<WatchState | null> {
  let text: string | null;
  if (edgeStateInUsers(env)) {
    try {
      const row = await env.USERS.prepare("SELECT body FROM econ_ops_status WHERE key = ?1").bind(WATCH_KEY)
        .first<{ body: string }>();
      text = row?.body ?? null;
    } catch (e) {
      if (!/no such table/i.test(String(e))) throw e;
      text = null;                                               // the first write creates it (src/costGuard.ts)
    }
  } else {
    const obj = await env.SERIES_BUCKET.get(WATCH_KEY);
    text = obj ? await obj.text() : null;
  }
  return text === null ? null : parseState(text);
}

/** The same place as the cost guard's record: R2 today, the econ_ops_status row once the edge's state is in USERS. */
async function writeState(env: Env, s: WatchState): Promise<void> {
  const text = JSON.stringify(s);
  if (edgeStateInUsers(env)) {
    await env.USERS.batch([
      env.USERS.prepare(OPS_STATUS_DDL),
      env.USERS.prepare(
        "INSERT INTO econ_ops_status (key, body, updated_at) VALUES (?1, ?2, datetime('now')) " +
        "ON CONFLICT(key) DO UPDATE SET body = excluded.body, updated_at = excluded.updated_at",
      ).bind(WATCH_KEY, text),
    ]);
    return;
  }
  await env.SERIES_BUCKET.put(WATCH_KEY, text, { httpMetadata: { contentType: "application/json" } });
}

/** One line, plain characters, short: these texts go into a mail and the state record. */
function clean(v: unknown, max = 160): string {
  const s = v instanceof Error ? v.message : String(v);
  return s.replace(/[^\x20-\x7e]+/g, " ").slice(0, max);
}

/** The body as text, or an error past MAX_BODY_BYTES. */
async function bodyText(r: Response): Promise<string> {
  if (!r.body) return "";
  const reader = r.body.getReader();
  const dec = new TextDecoder();
  let out = "";
  let n = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return out + dec.decode();
    n += value.byteLength;
    if (n > MAX_BODY_BYTES) {
      await reader.cancel().catch(() => undefined);
      throw new Error("the answer is larger than expected");
    }
    out += dec.decode(value, { stream: true });
  }
}

async function okBody(r: Response): Promise<string> {
  const text = await bodyText(r);
  if (r.status === 200) return text;
  let code = "";
  try {
    code = String((JSON.parse(text) as { error?: unknown }).error ?? "");
  } catch { /* not JSON: the status says enough */ }
  throw new Error(`HTTP ${r.status}${code ? ` ${code}` : ""}`);
}

async function fromOrigin(env: Env, path: string): Promise<string> {
  const req = originRequest(new Request(`https://edge.invalid${path}`, { headers: { "user-agent": "econ-service-watch" } }), env);
  if (!req) throw new Error("origin_not_configured");
  return okBody(await fetchOrigin(req, env));
}

const CATALOG_PATH = `/v1/catalog?source=${SAMPLE_SOURCE}&limit=1`;
const CSV_PATH = `/v1/series/${encodeURIComponent(SAMPLE_SERIES)}.csv`;
const local = (path: string) => new URL(`https://edge.invalid${path}`);
const withheld = (env: Env) => loadWithheld(bucketReader(env.SERIES_BUCKET), "store");

/** The origin's list of hidden series: without it the edge refuses every data answer. Read here with no cache. */
async function checkOriginList(env: Env): Promise<void> {
  const b = JSON.parse(await fromOrigin(env, WITHHELD_ROUTE)) as { ids?: Record<string, unknown> };
  if (!b || typeof b.ids !== "object" || b.ids === null) throw new Error("the withheld list is not readable");
  if (Object.prototype.hasOwnProperty.call(b.ids, SAMPLE_SERIES)) throw new Error("withheld");
}

async function checkCatalogue(env: Env): Promise<void> {
  const text = isForward(env) ? await fromOrigin(env, CATALOG_PATH)
    : await okBody(await handleCatalog(local(CATALOG_PATH), env, await withheld(env)));
  const b = JSON.parse(text) as { total?: unknown; results?: { series_id?: unknown }[] };
  if (typeof b.total !== "number" || b.total < 1) throw new Error(`total is ${clean(b.total, 20)}`);
  const id = Array.isArray(b.results) ? b.results[0]?.series_id : undefined;
  if (typeof id !== "string" || !id.startsWith(`${SAMPLE_SOURCE}:`)) throw new Error("the listing is empty");
}

/** Throws unless the CSV has the contract header and numbers in at least half of its rows. */
export function judgeCsv(text: string, seriesId: string): void {
  const lines = text.split(/\r?\n/).filter((l) => l !== "" && !l.startsWith("#"));
  if (lines[0] !== "series_id,obs_date,value") throw new Error("no CSV header");
  const rows = lines.slice(1);
  if (rows.length === 0) throw new Error("the CSV has no rows");
  let numbers = 0;
  for (const l of rows) {
    const cut = l.lastIndexOf(",");
    const value = l.slice(cut + 1).trim();
    if (!l.startsWith(`${seriesId},`)) throw new Error("a row of another series");
    if (value !== "" && Number.isFinite(Number(value))) numbers += 1;
  }
  if (numbers * 2 < rows.length) throw new Error(`empty values: ${numbers} of ${rows.length} rows have a number`);
}

async function checkCsv(env: Env, ctx: ExecutionContext): Promise<void> {
  if (isGated(SAMPLE_SERIES)) throw new Error("not_redistributable");
  let text: string;
  if (isForward(env)) {
    await checkOriginList(env);
    text = await fromOrigin(env, CSV_PATH);
  } else {
    if (isWithheld(await withheld(env), SAMPLE_SERIES)) throw new Error("withheld");
    text = await okBody(await handleSeriesCsv(SAMPLE_SERIES, local(CSV_PATH), env, ctx, async () => {}));
  }
  judgeCsv(text, SAMPLE_SERIES);
}

export function judgeDate(newest: string | null, now: number): void {
  const t = newest ? Date.parse(/(Z|[+-]\d\d:\d\d)$/.test(newest) ? newest : `${newest.replace(" ", "T")}Z`) : NaN;
  if (!Number.isFinite(t)) throw new Error("no date of a successful update");
  const h = (now - t) / 3_600_000;
  if (h > FRESH_HOURS) throw new Error(`the newest update is ${Math.floor(h)} h old (${clean(newest, 32)})`);
  if (h < -1) throw new Error(`the newest update is in the future (${clean(newest, 32)})`);
}

async function checkDate(env: Env, now: number): Promise<void> {
  let newest: string | null = null;
  if (isForward(env)) {
    const b = JSON.parse(await fromOrigin(env, "/v1/last-updates")) as
      { datasets?: { source?: string; last_updated?: string | null }[] };
    for (const d of b.datasets ?? []) {
      if (!d.source || !DAILY_SOURCES.includes(d.source) || !d.last_updated) continue;
      if (newest === null || d.last_updated > newest) newest = d.last_updated;
    }
  } else {
    const row = await env.CATALOG.prepare(NEWEST_DAILY).bind(...DAILY_SOURCES).first<{ newest: string | null }>();
    newest = row?.newest ?? null;
  }
  judgeDate(newest, now);
}

class NoAnswer extends Error {}

/** What `run` gives, or an error after TIMEOUT_MS: a store that never answers must not make the watch silent. */
async function within<T>(run: () => Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | null = null;
  const late = new Promise<never>((_, no) => {
    timer = setTimeout(() => no(new NoAnswer(`no answer in ${TIMEOUT_MS / 1000} s`)), TIMEOUT_MS);
  });
  try {
    return await Promise.race([run(), late]);
  } finally {
    if (timer !== null) clearTimeout(timer);
  }
}

async function bounded(name: string, run: () => Promise<void>): Promise<string | null> {
  try {
    await within(run);
    return null;
  } catch (e) {
    return `${name}: ${clean(e)}`;
  }
}

/** The failures of one round of checks; [] = a user is served. */
export async function runChecks(env: Env, ctx: ExecutionContext, now: number): Promise<string[]> {
  const out = await Promise.all([
    bounded("catalogue", () => checkCatalogue(env)),
    bounded("csv", () => checkCsv(env, ctx)),
    bounded("date", () => checkDate(env, now)),
    env.SERVICE_WATCH_TEST === "1" ? "test: SERVICE_WATCH_TEST is set, so this mail is a test" : null,
  ]);
  return out.filter((f): f is string => f !== null);
}

const utc = (ms: number) => `${new Date(ms).toISOString().slice(0, 16).replace("T", " ")} UTC`;

/** `last` = this mail reaches MAX_MAILS_DAY: it says that silence after it means nothing. */
export function mailText(kind: MailKind | "blind", s: { since: number; failures: string[] }, now: number, last = false):
    { subject: string; text: string } {
  const limit = `This is the last mail for up to 24 hours: the limit is ${MAX_MAILS_DAY} mails a day. ` +
                "Only a mail that says that the watch cannot keep its record can still come. " +
                "Silence does not mean that the service works: look at the service itself.";
  const list = s.failures.map((f) => `  - ${f}`).join("\n");
  const checked = "Checked every 10 minutes: one catalogue answer, one CSV with numbers, the date of the newest update.";
  if (kind === "recovered") {
    return { subject: "Econ data service: working again",
             text: `The econ data service works again since ${utc(s.since)}.\n\n${last ? `${limit}\n\n` : ""}${checked}\n` };
  }
  if (kind === "blind") {
    return { subject: list ? "Econ data service: not working, and the watch cannot keep its record"
                           : "Econ data service: the watch cannot keep its record",
             text: `At ${utc(now)} the service watch could not read or write its own record.\n` +
                   `It cannot count failures now.\n\n` +
                   `${list ? `These checks failed two times, one minute apart:\n${list}\n\nThe next mail comes in one hour if they still fail.`
                     : "The checks of the service pass. The next mail comes in one day if the record still fails."}\n\n${checked}\n` };
  }
  const still = kind === "still_down";
  return { subject: `Econ data service: ${still ? "still not working" : "not working"}`,
           text: `The econ data service ${still ? "still does" : "does"} not give correct answers. ` +
                 `First failure: ${utc(s.since)}.\n\nThese checks fail:\n${list || "  - (none in this tick)"}\n\n` +
                 `${last ? limit : "The next mail comes when it works again, or after one day."}\n\n${checked}\n` };
}

/** Send through the EMAIL binding. An error names only the binding's own code: its text can hold the address. A
 *  NoAnswer goes through as it is: that mail may have gone out. */
async function send(env: Env, m: { subject: string; text: string }): Promise<void> {
  const mail = env.EMAIL;
  if (!mail) throw new Error("mail not sent: no EMAIL binding");
  try {
    await within(async () => mail.send({ from: MAIL_FROM, to: env.ALERT_TO?.trim() || MAIL_TO, subject: m.subject, text: m.text }));
  } catch (e) {
    if (e instanceof NoAnswer) throw new NoAnswer(`mail: ${e.message}`);
    const code = String((e as { code?: unknown })?.code ?? "");
    throw new Error(`mail not sent: ${/^E_[A-Z0-9_]{1,58}$/.test(code) ? code : "no code"}`);
  }
}

/** The second write of a tick. When it is lost, the first one stands: the mail is counted and not "told", so it goes out
 *  again, at most at three ticks, then once an hour, and never over the limit of a day. */
async function writeAgain(env: Env, s: WatchState): Promise<void> {
  for (let i = 1; ; i++) {
    await new Promise((ok) => setTimeout(ok, AFTER_WRITE_MS));
    try {
      return await within(() => writeState(env, s));
    } catch (e) {
      if (i >= AFTER_WRITE_TRIES) throw e;
    }
  }
}

export const isWatchOn = (env: { SERVICE_WATCH?: string }): boolean => env.SERVICE_WATCH === "on";

/** One tick. Throws when a check fails, the record does not work or a mail is not sent, so that the cron's own
 *  history shows an error too. */
export async function runServiceWatch(env: Env, ctx: ExecutionContext, now: number): Promise<void> {
  if (!isWatchOn(env)) return;
  let failures = await runChecks(env, ctx, now);
  const problems: string[] = [];
  try {
    const prev = await within(() => readState(env)) ?? freshState();
    if (prev.tick === now) return;                               // the same event, delivered twice
    const { next, mail } = decide(prev, now, failures);
    await within(() => writeState(env, next));
    if (mail) {
      let after: WatchState;
      try {
        await send(env, mailText(mail, next, now, next.mailAt.length >= MAX_MAILS_DAY));
        after = sent(next, now);
      } catch (e) {
        problems.push(clean(e));
        after = e instanceof NoAnswer ? next : refused(next);
      }
      await writeAgain(env, after).catch((e) => { problems.push(`record: ${clean(e)}`); });
    }
  } catch (e) {
    problems.push(`record: ${clean(e)}`);
    const at = new Date(now);
    if (at.getUTCMinutes() < 10) {
      if (failures.length > 0) {
        await new Promise((ok) => setTimeout(ok, SECOND_LOOK_MS));
        failures = await runChecks(env, ctx, now);
      }
      if (failures.length > 0 || at.getUTCHours() === BLIND_HOUR) {
        await send(env, mailText("blind", { since: now, failures }, now)).catch((x) => { problems.push(clean(x)); });
      }
    }
  }
  const all = [...failures, ...problems];
  if (all.length > 0) throw new Error(`service watch: ${all.join(" | ")}`);
}

/** /v1/watch-status, for the daily check outside (tools/selfhost/watch_edge.py): the switch, the time of the last
 *  tick that wrote its record, and the state. One read by key; no failure text, no address. Kept 60 s at the edge
 *  under one fixed key, so a client cannot turn it into a read per request. Only the edge has it (src/index.ts). */
export async function cachedWatchStatus(url: URL, env: Env, ctx: ExecutionContext): Promise<Response> {
  const cache = caches.default;
  const key = new Request(`${url.origin}/v1/watch-status`, { method: "GET" });
  const hit = await cache.match(key);
  if (hit) return hit;
  let last: WatchState | null = null;
  let record = "ok";
  try {
    last = await within(() => readState(env));
    if (last === null) record = "absent";
  } catch {
    record = "unreadable";
  }
  const resp = json({ watch: env.SERVICE_WATCH ?? "", test: env.SERVICE_WATCH_TEST === "1", record,
                      last_tick: last && last.tick > 0 ? new Date(last.tick).toISOString() : null,
                      state: last?.state ?? null, mail_owed: last ? last.state !== last.told : null, mail_tries: last?.tries ?? null },
                    200, { "cache-control": "public, max-age=0, s-maxage=60" });
  ctx.waitUntil(cache.put(key, resp.clone()));
  return resp;
}
