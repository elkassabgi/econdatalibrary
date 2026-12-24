// node catalog/sync_notices.mjs [--check | --from <result of tools/check_part_notes.py> [--confirm <id>,<id>...]]
//
// catalog/source_notices.json is the one place where a data warning is written. This program checks it and writes the
// worker's copy, api/worker/src/sourceNoticesData.ts. With --check it writes nothing and fails when the copy is old.
// With --from it first corrects the notes that are false in the result, in source_notices.json itself; what needs a person it names and leaves.
// The store cannot say whether the series that came are ALL the other groups. So a note goes out, or says now "the other groups begin on ...",
// only for the ids after --confirm: look at the publisher's table first. When they are not all, write the words again with their number:
// "Up to <date> we hold only 2 series: ...".
//
// A source has one notice or a list of them. A notice: { title, text, action } for the whole source, and for a part of it also
//   "scope": { "ids": [full public ids], "prefixes": [full public ids up to and with a colon] },   one of the two is enough
//   "scope": { "ids": { id: [words, mark] } } with "own": the text for ONE series, in which {words} stands for the words of its id. "text" is
//   then what the source as a whole shows. Such a notice says which part of the publisher's
//   table we hold. It is no fault of the data: the API gives it as data_note and data_mark (the short text for lists), never as data_warning.
//   Its words must stay true when new dates come, so they name a date ("Up to <last date with one value> we hold only: ..."). tools/check_part_notes.py
//   reads the store and names each one that is not true any more; --from corrects them. Run both on the day of the merge.
//   "series": the number of series that the scope takes (tools/check_notice_scopes.mjs compares it with the catalogue).
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";

const ASCII = /^[\x20-\x7e]+$/;
const only = (o, names) => Object.keys(o).filter((k) => !names.includes(k));

/** Is a series closed to the public (licence, or withheld)? The file and its copy are public, so no such id may stand in them.
 *  `list` = the text of the list of withheld series; it must be readable, else this throws. */
export async function hiddenBy(list) {
  const { isGated } = await import("../api/worker/src/denylist.ts");
  const { parseWithheld } = await import("../api/worker/src/withheld.ts");
  const ids = parseWithheld(list);
  if (!ids) throw new Error("the list of withheld series cannot be read");
  return (id) => isGated(id) || ids.has(id);
}

/** The ids of a scope: a list, or the names of { id: [words, mark] }. */
export const scopeIds = (s) => (Array.isArray(s.ids) ? s.ids : Object.keys(s.ids ?? {}));

/** Every fault of the file as a line of text; [] when it is good. `hidden` = hiddenBy(...). */
export function faults(file, hidden) {
  const out = [];
  for (const [at, [source, entry]] of Object.entries(file).entries()) {
    // first, before any line that has the name: the log of CI is public
    if (hidden(source + ":")) { out.push(`entry ${at + 1} of the file: this source is not public; it is not named here`); continue; }
    const list = Array.isArray(entry) ? entry : [entry];
    if (!list.length) out.push(`${source}: an empty list`);
    if (list.filter((n) => !n.scope).length > 1) out.push(`${source}: more than one notice for the whole source`);
    list.forEach((n, i) => {
      const bad = (why) => out.push(`${source}, notice ${i + 1}: ${why}`);
      for (const k of ["title", "text", "action"]) if (typeof n[k] !== "string" || !ASCII.test(n[k]) || n[k] !== n[k].trim()) bad(`${k} must be plain ASCII text in one line`);
      for (const k of only(n, ["title", "text", "action", "scope", "series", "own"])) bad(`unknown field '${k}'`);
      if (!("scope" in n)) { if ("series" in n || "own" in n) bad("'series' or 'own' without a scope"); return; }
      const s = n.scope;
      if (typeof s !== "object" || s === null || Array.isArray(s)) return bad("scope must be an object");
      for (const k of only(s, ["ids", "prefixes"])) bad(`unknown field '${k}' in scope`);
      const words = typeof s.ids === "object" && s.ids !== null && !Array.isArray(s.ids) ? s.ids : null;
      if (("own" in n) !== (words !== null)) return bad("'own' and { id: [words, mark] } need each other");
      if (words) {
        if (typeof n.own !== "string" || !ASCII.test(n.own) || n.own.split("{words}").length !== 2) return bad("own must be plain ASCII text with {words} one time");
        if (!Object.keys(words).length) return bad("scope.ids has no id");
        if ("prefixes" in s) return bad("'own' needs ids, not prefixes");
        if (Object.values(words).some((v) => !Array.isArray(v) || v.length !== 2 || v.some((w, i) => typeof w !== "string" || !ASCII.test(w) || w !== w.trim() || w.length > [600, 200][i])))
          return bad("each id needs two plain ASCII texts, [words, mark], of 600 and 200 signs at most");
      }
      for (const k of words ? ["prefixes"] : ["ids", "prefixes"]) if (k in s && !(Array.isArray(s[k]) && s[k].length && s[k].every((x) => typeof x === "string"))) return bad(`scope.${k} must be a list with at least one text`);
      const ids = scopeIds(s), prefixes = s.prefixes ?? [];
      if ([...ids, ...prefixes].some(hidden)) return bad("the scope has a series that is not public; it is not named here");
      if (!ids.length && !prefixes.length) bad("an empty scope");
      for (const x of [...ids, ...prefixes]) if (!x.startsWith(source + ":") || x.length === source.length + 1 || !ASCII.test(x)) bad(`'${x}' is not in this source`);
      for (const x of prefixes) if (!x.endsWith(":")) bad(`the prefix '${x}' must end with a colon; give the ids when there is no such border`);
      if (new Set(ids).size !== ids.length || new Set(prefixes).size !== prefixes.length) bad("something is in the scope two times");
      for (const x of ids) if (prefixes.some((p) => x.startsWith(p))) bad(`'${x}' is in a prefix of the same notice`);
      if (!Number.isInteger(n.series) || n.series < 1) bad("'series' must say how many series the scope takes");
      else if (prefixes.length ? n.series < ids.length + prefixes.length : n.series !== ids.length) bad(`'series' is ${n.series}, the scope names ${ids.length} id(s) and ${prefixes.length} prefix(es)`);
    });
  }
  return out;
}

const WORDS = /^(?:Up to|Before) \d{4}-\d\d-\d\d we hold only((?: \d+ series)?: .+?)(?:\. The other groups begin (?:on that date|between that date and \d{4}-\d\d-\d\d))?$/;
const MARK = /^Part of a table (?:up to|before) \d{4}-\d\d-\d\d: (.+)$/;

/** Corrects the notes in `file` (changed in place) by the facts of a result: a new date, one series -> a late start or back, or no note
 *  when the table is loaded. Gives the lines to print. The held part and its mark stay as they are; only the dates change. */
export function correct(file, result, confirmed = []) {
  const out = [];
  // which notice is for which kind is read before anything is moved
  const kinds = Object.values(file).flat().filter((n) => n.own).map((n) => [n, Object.values(n.scope.ids)[0][0].startsWith("Before ")]);
  const all = [...result.false, ...result.old];
  for (const id of confirmed) if (!all.some((x) => x.id === id)) throw new Error(`--confirm ${id}: the result has nothing to correct for it`);
  for (const { id, fact, why, series } of all) {
    const mine = kinds.filter(([n]) => (file[id.split(":")[0]] ? [file[id.split(":")[0]]].flat() : []).includes(n));
    const from = mine.map(([n]) => n).find((n) => Object.hasOwn(n.scope.ids, id));
    if (!from) throw new Error(`${id}: no note in the file`);
    if (!fact) { out.push(`FOR A PERSON ${id}: ${why}`); continue; }
    if ((fact.loaded || (fact.before && from.scope.ids[id][0].startsWith("Up to "))) && !confirmed.includes(id)) {
      out.push(`NOT CONFIRMED ${id}: the last date has ${series} series. Is that the whole table? Then --confirm this id. If not, write its words again`); continue;
    }
    const [words, mark] = from.scope.ids[id].map((t, i) => [WORDS, MARK][i].exec(t)?.[1]);
    if (!words || !mark) throw new Error(`${id}: words of an unknown form`);
    const late = Boolean(fact.before), to = mine.find(([, l]) => l === late)?.[0];
    if (!fact.loaded && !to) throw new Error(`${id}: the file has no notice of the kind that it needs now`);
    if (fact.loaded || to !== from) delete from.scope.ids[id];
    if (fact.loaded) { out.push(`TAKEN OUT ${id}: the table is loaded`); continue; }
    to.scope.ids[id] = late
      ? [`Before ${fact.before} we hold only${words}. The other groups begin ${fact.steps ? `between that date and ${fact.steps}` : "on that date"}`, `Part of a table before ${fact.before}: ${mark}`]
      : [`Up to ${fact.until} we hold only${words}`, `Part of a table up to ${fact.until}: ${mark}`];
    out.push(`CORRECTED ${id}: ${to.scope.ids[id][0]}`);
  }
  for (const [n] of kinds) n.series = Object.keys(n.scope.ids).length;
  for (const [source, entry] of Object.entries(file)) {
    const left = [entry].flat().filter((n) => !n.own || n.series);
    if (!left.length) delete file[source];
    else if (Array.isArray(entry)) file[source] = left;
  }
  return out;
}

/** The text of sourceNoticesData.ts. The ids go in as one text for each notice: that costs nothing until a series of the source is asked for. */
export function render(file) {
  const ids = {};
  const notices = Object.fromEntries(Object.entries(file).map(([source, entry]) => {
    const one = (n, i) => {
      if (!n.scope?.ids) return n;
      const key = `${source}#${i + 1}`;
      ids[key] = Array.isArray(n.scope.ids) ? n.scope.ids.join("\n") : Object.entries(n.scope.ids).map(([id, v]) => [id, ...v].join("\t")).join("\n");
      return { ...n, scope: { ...n.scope, ids: key } };
    };
    return [source, Array.isArray(entry) ? entry.map(one) : one(entry, 0)];
  }));
  return "// Written by `node catalog/sync_notices.mjs` from catalog/source_notices.json. Do not change it by hand.\n" +
    'import type { SourceNotice } from "./sourceNotices.ts";\n\n' +
    `export const SOURCE_NOTICES: Record<string, SourceNotice | SourceNotice[]> = ${JSON.stringify(notices, null, 2)};\n\n` +
    "/** The ids of each notice whose scope has a list: one id in a line, and its own words and its mark after a tab each. */\n" +
    `export const NOTICE_IDS: Record<string, string> = ${JSON.stringify(ids, null, 2)};\n`;
}

const JSON_FILE = new URL("source_notices.json", import.meta.url);
const TS_FILE = new URL("../api/worker/src/sourceNoticesData.ts", import.meta.url);

if (process.argv[1] && fileURLToPath(import.meta.url).toLowerCase() === resolve(process.argv[1]).toLowerCase()) {
  const text = readFileSync(JSON_FILE, "utf8").replaceAll("\r\n", "\n"), file = JSON.parse(text);
  const at = process.argv.indexOf("--from"), yes = process.argv.indexOf("--confirm");
  if ((at > 0 && process.argv.includes("--check")) || (yes > 0 && at < 0)) { console.error("--from writes: not together with --check; --confirm only with --from"); process.exit(1); }
  if (at > 0) {
    const result = JSON.parse(readFileSync(process.argv[at + 1], "utf8"));
    if (result.file_sha256 !== createHash("sha256").update(text).digest("hex")) { console.error("the result is not of this source_notices.json: run tools/check_part_notes.py again"); process.exit(1); }
    console.log(correct(file, result, yes > 0 ? process.argv[yes + 1].split(",") : []).join("\n") || "no note is false");
  }
  const bad = faults(file, await hiddenBy(readFileSync(new URL("../api/worker/withheld.json", import.meta.url), "utf8")));
  if (bad.length) { console.error(bad.join("\n")); process.exit(1); }
  if (at > 0) writeFileSync(JSON_FILE, JSON.stringify(file, null, 2) + "\n");
  const want = render(file);
  let have = "";
  try { have = readFileSync(TS_FILE, "utf8").replaceAll("\r\n", "\n"); } catch { /* no copy yet */ }
  if (have === want) console.log("sourceNoticesData.ts is equal");
  else if (process.argv.includes("--check")) { console.error("sourceNoticesData.ts is not equal to source_notices.json: run node catalog/sync_notices.mjs"); process.exit(1); }
  else { writeFileSync(TS_FILE, want); console.log("sourceNoticesData.ts written"); }
}
