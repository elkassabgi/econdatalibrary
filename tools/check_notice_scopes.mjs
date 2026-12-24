// node tools/check_notice_scopes.mjs --db <catalogue, SQLite> [--withheld <current list, JSON>] [--file <notices, JSON>] [--live <API address>]
//
// Does the scope of each data warning (catalog/source_notices.json) still say what the catalogue holds? Not in CI: CI has no catalogue.
// Run it before the merge of a notice with a scope, after a source gets new ids, and in the daily maintenance: when the ids of
// a source change, a good scope takes nothing and nobody sees an error.
//   --db    is opened read-only; ids and prefixes are looked up on the primary key.
//   --live  asks the API for one series inside and one outside of each scope (four small requests for each notice at most).
// Exit 0 = every scope is right. 1 = a scope is wrong. 2 = NOT MEASURED (something could not be read); that is never "right".
// A series that the library withholds is counted, never named.
import { readFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { parseArgs } from "node:util";
import { faults, hiddenBy, scopeIds } from "../catalog/sync_notices.mjs";

const here = (p) => new URL(p, import.meta.url);
const { values: a } = parseArgs({ options: { db: { type: "string" }, withheld: { type: "string" }, file: { type: "string" }, live: { type: "string" } } });
let wrong = 0, blind = 0;
const say = (kind, line) => { if (kind === "WRONG") wrong++; if (kind === "NOT MEASURED") blind++; console.log(`${kind.padEnd(12)} ${line}`); };

async function asked(id) {
  const r = await fetch(`${a.live}/v1/series/${encodeURIComponent(id)}.metadata.json`, { signal: AbortSignal.timeout(30_000) });
  if (!r.ok) throw new Error(`HTTP ${r.status}`);
  const m = await r.json();
  return `${m.data_warning ?? ""} ${m.data_note ?? ""}`;
}

async function main() {
  const file = JSON.parse(readFileSync(a.file ?? here("../catalog/source_notices.json"), "utf8"));
  const hidden = await hiddenBy(readFileSync(a.withheld ?? here("../api/worker/withheld.json"), "utf8"));
  console.log(`list of withheld series: ${a.withheld ?? "api/worker/withheld.json of this checkout (the list in use can be newer: --withheld)"}`);
  for (const f of faults(file, hidden)) say("WRONG", f);
  if (wrong) return;
  if (!a.db) throw new Error("--db is missing");
  const db = new DatabaseSync(a.db, { readOnly: true });
  const has = db.prepare("SELECT 1 FROM series WHERE series_id = ?");
  const range = db.prepare("SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?");
  const scoped = Object.entries(file).flatMap(([source, e]) => [e].flat().map((n, i) => ({ source, n, name: `${source}, notice ${i + 1}` }))).filter((x) => x.n.scope);
  for (const { source, n, name } of scoped) {
    if (!range.get(`${source}:`, `${source};`)) { say("NOT MEASURED", `${name}: this catalogue file has no series of the source`); continue; }
    const ids = scopeIds(n.scope), lost = ids.filter((id) => !has.get(id));
    const found = new Set(ids.filter((id) => !lost.includes(id)));
    for (const id of lost.slice(0, 20)) say("WRONG", `${name}: ${id} is not in the catalogue`);
    if (lost.length > 20) say("WRONG", `${name}: ${lost.length - 20} more ids are not in the catalogue`);
    for (const p of n.scope.prefixes ?? []) {
      const all = range.all(p, p.slice(0, -1) + ";").map((r) => r.series_id), open = all.filter((id) => !hidden(id));
      if (!open.length) say("WRONG", `${name}: no series begins with ${p}`);
      if (all.length > open.length) console.log(`${"".padEnd(12)} ${name}: ${all.length - open.length} withheld series are not counted`);
      for (const id of open) found.add(id);
    }
    if (found.size === n.series) say("right", `${name}: ${found.size} series`);
    else say("WRONG", `${name}: 'series' is ${n.series}, the catalogue has ${found.size}`);
    if (!a.live || !found.size) continue;
    try {
      const inside = [...found][0], outside = range.all(`${source}:`, `${source};`).map((r) => r.series_id).find((id) => !found.has(id) && !hidden(id));
      const inn = (await asked(inside)).includes(n.title), out = outside !== undefined && (await asked(outside)).includes(n.title);
      say(inn && !out ? "right" : "WRONG", `${name}, live: ${inside} ${inn ? "has" : "has NOT"} the warning; ${outside === undefined ? "no series outside" : `${outside} ${out ? "HAS it too" : "has not"}`}`);
    } catch (e) { say("NOT MEASURED", `${name}, live: ${e.message}`); }
  }
  db.close();
  console.log(`${scoped.length} notice(s) with a scope`);
}

try { await main(); } catch (e) { say("NOT MEASURED", e.message); }
process.exitCode = blind ? 2 : wrong ? 1 : 0;
