// The standing texts: one version number everywhere, the charter equal to its copy, and the hf wording rules.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { HONESTY_CHARTER, LANDING, VERSION } from "../src/texts.ts";

const at = (p: string) => new URL(p, import.meta.url);
const read = (p: string) => readFileSync(at(p), "utf8").replaceAll("\r\n", "\n");

test("one version number", () => {
  assert.equal(JSON.parse(read("../package.json")).version, VERSION);
  const lock = JSON.parse(read("../package-lock.json"));
  assert.deepEqual([lock.version, lock.packages[""].version], [VERSION, VERSION]);
});

test("the assistant's copy of the charter is the same, but for the two differences it states", (t) => {
  let src: string;
  try { src = read("../../assistant/src/prompt.ts"); } catch { t.skip("not in this repository (the public copy of the server)"); return; }
  const copy = /export const HONESTY_CHARTER = `([\s\S]*?)`;/.exec(src)![1];
  const but = (c: string) => c.split("\n").filter((l) => !/^• (?:IP measures|Freshness)/.test(l)).join("\n");
  assert.equal(but(copy), but(HONESTY_CHARTER));
  // the assistant's freshness tool returns raw ledger rows: its line may not promise what only the MCP tool does
  const line = copy.split("\n").find((l) => l.startsWith("• Freshness"))!;
  assert.doesNotMatch(line, /is shown as such|flags?\b/);
  assert.match(line, /returns no row for a source, its update state is not known/);
});

// The hf texts state what the data IS. These forms say or imply something else, so none may be in the source.
const NOT_IN_HF_TEXT = /\b(?:paused downloads|restructur\w*|onwards?|whole history|no longer offered|now contains only|segment only|earlier (?:data|history|coverage)|withdrawn|backtest\w*|formerly|previously (?:offered|covered))\b/i;
test("hf wording: no form that says or implies another offering", () => {
  assert.match("bars from 2022 onward", NOT_IN_HF_TEXT, "the check must be able to fail");
  for (const f of ["../src/texts.ts", "../src/tools.ts", "../src/index.ts"]) {
    const m = NOT_IN_HF_TEXT.exec(read(f));
    assert.equal(m, null, `${f}: ${m?.[0]}`);
  }
  // the only coverage start that is named
  const years = [...(read("../src/texts.ts") + read("../src/tools.ts")).matchAll(/\b(20\d\d)-\d\d-\d\d(?: to the present|→present)/g)].map((x) => x[0].slice(0, 10));
  assert.ok(years.length >= 5);
  assert.deepEqual([...new Set(years)], ["2022-03-07"]);
});

test("the landing page names the endpoint and the account page", () => {
  assert.ok(LANDING.includes("https://elkassabgidata-mcp.elkassabgi.workers.dev/mcp"));
  assert.ok(LANDING.includes("https://econdatalibrary.com/account"));
});
