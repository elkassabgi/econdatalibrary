// node --test test/downloadPageLink.test.ts
//
// A LINK TO A SEARCH MUST ARRIVE AS THAT SEARCH, AND A PHONE MUST SHOW THE DOWNLOAD BUTTON (2026-12-23).
//
// Every source page links to `download.html?source=<id>`. On a first visit the sign-in check left for the
// auth server, which returns to origin + path only: the visitor came back to `/download`, with an empty search.
// This runs the REAL catalog/site/assets/sso.js with a small fake page.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

const site = (p: string) => readFileSync(new URL(`../../../catalog/site/${p}`, import.meta.url), "utf8");

/** One page view of a visitor with no key, for whom the family resume is already done. */
function visit(src: string, search: string, hash: string, session: Record<string, string>): { to: string | null; shown: string | null } {
  let to: string | null = null, shown: string | null = null;
  const store = (init: Record<string, string>) => ({
    getItem: (k: string) => (k in init ? init[k] : null),
    setItem: (k: string, v: string) => { init[k] = String(v); },
    removeItem: (k: string) => { delete init[k]; },
  });
  const el = () => ({ style: {}, classList: { add() {}, remove() {}, contains: () => false }, appendChild() {}, setAttribute() {}, getAttribute: () => null });
  const document = {
    readyState: "complete", title: "", referrer: "", head: el(), body: el(), documentElement: el(),
    addEventListener() {}, getElementById: () => null, querySelector: () => null, querySelectorAll: () => [], createElement: el,
  };
  const location = { origin: "https://econdatalibrary.com", hostname: "econdatalibrary.com", pathname: "/download", search, hash,
                     href: `https://econdatalibrary.com/download${search}`, replace: (u: string) => { to = u; } };
  const ctx: Record<string, unknown> = {
    document, location, localStorage: store({}), sessionStorage: store(session),
    history: { replaceState: (_s: unknown, _t: string, u: string) => { shown = u; } }, navigator: { userAgent: "Mozilla/5.0" }, URLSearchParams, URL, Date, JSON, console,
    fetch: () => new Promise(() => {}), setTimeout: () => 0, setInterval: () => 0, clearTimeout() {}, clearInterval() {}, addEventListener() {},
  };
  ctx.window = ctx;
  vm.runInNewContext(src, ctx);
  return { to, shown };
}
const SSO = site("assets/sso.js");

test("after the sign-in check the page has its query again", () => {
  const session: Record<string, string> = { ekd_silent_done: "1" };
  const out = visit(SSO, "?source=ecb", "", session);
  assert.equal(new URL(out.to!).searchParams.get("return"), "https://econdatalibrary.com/download", "control: sent to the check");
  const back = visit(SSO, "", "#sso_key=none", session); // the auth server drops the query and adds the fragment
  assert.equal(back.to, null);
  assert.equal(back.shown, "/download?source=ecb");
  assert.ok(!("edl_sso_query" in session), "used once");
});

test("a page without a query gets none, and an old one is not reused", () => {
  const session: Record<string, string> = { ekd_silent_done: "1", edl_sso_query: '["/download","?source=old"]' };
  assert.ok(visit(SSO, "", "", session).to);
  assert.equal(visit(SSO, "", "#sso_key=none", session).shown, "/download");
  assert.equal(visit(SSO, "", "#sso_key=none", { edl_sso_query: '["/catalog","?q=x"]' }).shown, "/download", "another page's query");
});

test("on a phone each result is stacked, so the button is inside the screen", () => {
  const css = /@media \(max-width:640px\)\{([\s\S]*?)\n\}/.exec(site("download.html"))?.[1] ?? "";
  assert.match(css, /#tbl tbody tr\{display:grid;grid-template-columns:30px minmax\(0,1fr\)/);
  assert.match(css, /#tbl tbody td:not\(:first-child\)\{grid-column:2/);
  assert.equal((site("download.html").match(/class="dlbtn" data-id/g) ?? []).length, 1, "control: the button is still in the row");
});
