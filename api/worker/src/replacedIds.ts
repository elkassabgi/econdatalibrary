// ---------------------------------------------------------------------------
// src/replacedIds.ts  --  THE answer for a retired series id: 410 id_replaced, with the new ids.
//
// One rule for each source says which new ids an old id can have. Everything else is shared: the switch, the look into
// the catalogue, the 410, the sentence for a person. To add a source = one entry in RULES, and its tests.
//
// OFF UNTIL SWITCHED ON. A rule works only when its source is in the variable REPLACED_IDS (comma-separated, unset = none).
// With the rule off, the answer is the 404 as before.
//
// NEVER A 410 FOR A LIVING ID. The callers ask only after a miss in the catalogue, and the look here reads the old id
// again, in one statement with the new ones: if its row is there, there is no 410.
// NEVER A 410 WITHOUT A NEW SERIES. Only new ids that are in the catalogue are named; when there is none, 404. So an id
// that only looks like an old one stays unknown.
// No redirect: a new series is not the same thing as the old one (another set of rows, sometimes several series).
// WHILE THE OLD ROW IS STILL THERE beside its new ones, the old id answers as before, and data_note in metadata.json and the
// Note of the CSV say which ids take its place (closingNote). It is the same rule and the same look, so the sentence of today and the 410 of later name the same ids.
// ---------------------------------------------------------------------------
import type { Env } from "./types.ts";
import { json, dbForSeries, notFound, sourceOf } from "./util.ts";

interface Old {
  /** Every new id that the old one can have, in the order in which they are shown. */
  ids: string[];
  /** When the new ids have a part that the old id does not tell: the ranges of ids to look in, [from, to), and the test. */
  among?: { ranges: [string, string][]; is(id: string): boolean };
  /** The old id was one of a set with this name (the rule can choose its sentences by it). */
  set?: string;
  /** The date of the row in the new series, when the old id was one date only. The new series must reach over it. */
  obs_date?: string;
}
interface NewId { series_id: string; title: string | null; start_date: string | null; end_date: string | null }
interface Rule {
  /** What the old id says; null = not an old id of this source. */
  read(seriesId: string): Old | null;
  /** The sentence for a person. `list` = the new ids with their titles, `n` = how many there are. */
  say(list: string, n: number, old: Old): string;
  /** For an old id without a new one: a sentence behind "unknown series id". */
  none?(old: Old): string | undefined;
}

// ---- bea: bea:<line>:<area> held the rows of every BEA regional table with that line; now bea:<table>:<line>:<area>.
/** Every regional table of the store. */
export const BEA_REGIONAL_TABLES: readonly string[] = (
  "CAGDP1 CAGDP11 CAGDP2 CAGDP8 CAGDP9 CAINC1 CAINC30 CAINC4 CAINC5N CAINC5S CAINC6N CAINC6S CAINC91 MAIRPD MARPP PAIRPD " +
  "PARPP PRGDP1-1 PRGDP1-2 PRGDP1-3 PRGDP1-4 PRGDP2-1 PRGDP2-2 PRGDP2-3 PRGDP2-4 PRGDP3-1 PRGDP3-2 PRGDP3-3 PRGDP3-4 " +
  "PRGDP4-1-1 PRGDP4-1-2 PRGDP4-1-3 PRGDP4-2-1 PRGDP4-2-2 PRGDP4-2-3 PRGDP4-2-4 SAACArtsComp SAACArtsEmp SAACArtsVA " +
  "SAACCompLQ SAACCompRatio SAACVALQ SAACVARatio SAGDP1 SAGDP11 SAGDP2 SAGDP3 SAGDP4 SAGDP5 SAGDP6 SAGDP7 SAGDP8 SAGDP9 " +
  "SAINC1 SAINC11 SAINC12 SAINC30 SAINC35 SAINC4 SAINC40 SAINC50 SAINC51 SAINC5H SAINC5N SAINC5S SAINC6N SAINC6S SAINC70 " +
  "SAINC7H SAINC7N SAINC7S SAINC91 SAIRPD SAOACTVA SAOCOMP SAOEMP SAOVA SAPCE1 SAPCE2 SAPCE3 SAPCE4 SAPCE5 SARPI SARPP " +
  "SASUMMARY SQGDP1 SQGDP11 SQGDP2 SQGDP8 SQGDP9 SQINC1 SQINC11 SQINC12 SQINC35 SQINC4 SQINC5H SQINC5N SQINC5S SQINC6N " +
  "SQINC6S SQINC7H SQINC7N SQINC7S TASUMMARY1 TASUMMARY2"
).split(" ");
const BEA_OLD = /^bea:(\d+:\d{5})$/;

// Four more sets left a part out of the id (core/bea_four.py): the table, the frequency, the direction and the kind of
// table, or the name of the row. The new ids name it:
//    bea:21|21            bea:InputOutput:T56:21|21 ...            bea:22:100:0000   bea:MNE:inward:Country:22:100:0000 ...
//    bea:BalGds:China     bea:ITA:A:BalGds:China ...               bea:T6:11:A       bea:GDPbyIndustry:T6:11:<row>:A
export const BEA_IO_TABLES: readonly string[] = ["56", "57", "58", "59", "60", "61", "258", "259", "261", "262"];
export const BEA_ITA_FREQUENCIES: readonly string[] = ["A", "QSA", "QNSA"];
export const BEA_MNE_FILES: readonly string[] = [
  "inward:Country", "inward:CountryByIndustry", "inward:CountryofUBO", "inward:CountryofUBObyIndustry", "inward:CountrybyType",
  "inward:Industry", "inward:IndustrybyType", "inward:StatebyType", "inward:TypeofExpenditure",
  "outward:Country", "outward:CountryByIndustry", "outward:Industry"];
/** The files that have rows without a code: there the new id has the name of the row, and all rows of the series are looked at. */
const MNE_NAMED_ROWS = /:(Industry|IndustrybyType|StatebyType|TypeofExpenditure)$/;

function beaFour(id: string): Old | null {
  let m = /^bea:([^:|]+\|[^:|]+)$/.exec(id);
  if (m) return { set: "InputOutput", ids: BEA_IO_TABLES.map((t) => `bea:InputOutput:T${t}:${m![1]}`) };
  m = /^bea:([A-Za-z]+:[A-Za-z]+)$/.exec(id);
  if (m) return { set: "ITA", ids: BEA_ITA_FREQUENCIES.map((f) => `bea:ITA:${f}:${m![1]}`) };
  m = /^bea:(T(?:6|7|25|26|29|30):[^:]+):A$/.exec(id);
  if (m) {
    const at = `bea:GDPbyIndustry:${m[1]}`;
    return { set: "GDPbyIndustry", ids: [], among: { ranges: [[`${at}:`, `${at};`]], is: (x) => x.endsWith(":A") } };
  }
  m = /^bea:(\d+):([^:]*):([^:]*)$/.exec(id);
  if (!m) return null;
  const [series, row, column] = [m[1], m[2].trim(), m[3].trim()];
  const files = BEA_MNE_FILES.filter((f) => row !== "" || MNE_NAMED_ROWS.test(f)).map((f) => `bea:MNE:${f}:${series}:`);
  return { set: "MNE", ids: [], among: {
    ranges: files.map((f) => row === "" ? [f, `${f.slice(0, -1)};`] : [`${f}${row}`, `${f}${row};`]),       // ';' comes after ':' and '-'
    is(x) {                                                 // <row>:<column>, <row>-<its name>:<column>, and a group before the column
      const parts = x.slice(files.find((f) => x.startsWith(f))!.length).split(":");
      const at = parts[0];
      return parts[parts.length - 1] === column && (row === "" ? !/^[0-9]/.test(at) : at === row || at.startsWith(`${row}-`));
    } } };
}

const bea: Rule = {
  read(id) {
    const key = BEA_OLD.exec(id)?.[1];
    return key === undefined ? beaFour(id) : { ids: BEA_REGIONAL_TABLES.map((t) => `bea:${t}:${key}`) };
  },
  say: (list, n, old) => n > 1 && old.set
    ? "This series number is closed. It was used for more than one BEA series, so its numbers could be mixed. Each one now has " +
      `its own number: ${list}. Choose the one that you need, and check results that used the old number.`
    : n === 1
    ? `This series number is closed, because it did not name its BEA table. Its series is now ${list}. ` +
      "The unit can be another one: check it."
    : "This series number is closed. It was used for more than one BEA table, so its numbers could be mixed. Each table now " +
      `has its own series: ${list}. Choose the table that you need, and check results that used the old number.`,
  none: (old) => old.set ? undefined
    : "If this was the number of a BEA regional series: BEA shows no number for this line and area in any table.",
};

// ---- ksh_stadat: in two tables of deaths by week each week was a "series" with one value. The number, the start and the
// end of the week stand in the old id: ksh_stadat:KSH:nep0068:1. 1 January 2018 7 January 2018:Baranya county
// The same rule in Python: week_key() in jobs/ingest_ksh_stadat.py. The number of the week and the written start must
// belong together (ISO week); if they do not, nobody knows which week is meant, and there is no answer from here. The written
// end must be a day of that week or the Monday after it: KSH wrote week 20 of 2024 with 8 days.
const KSH_OLD = /^ksh_stadat:KSH:(nep0065|nep0068):(\d{1,2})\. (\d{1,2}) ([A-Za-z]+) (\d{4}) (\d{1,2}) ([A-Za-z]+) (\d{4}):(.+)$/;
const MONTHS = ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"];
const DAY = 86_400_000;

/** A written day as milliseconds; null = no such day. */
function written(day: string, month: string, year: string): number | null {
  const m = MONTHS.indexOf(month.toLowerCase().replace(/^febuary$/, "february"));          // KSH writes "Febuary" at places
  const at = new Date(Date.UTC(Number(year), m, Number(day)));
  return m >= 0 && Number(year) >= 1800 && at.getUTCMonth() === m && at.getUTCDate() === Number(day) ? at.getTime() : null;
}

/** The Monday of the ISO week of a written start, when that week has this number and the written end fits; else null. */
function mondayOfWeek(week: number, start: number | null, end: number | null): string | null {
  if (start === null || end === null) return null;
  const monday = start - ((new Date(start).getUTCDay() + 6) % 7) * DAY;
  if (end < start || end > monday + 7 * DAY) return null;
  const thursday = new Date(monday + 3 * DAY);                                             // the ISO year is that of the Thursday
  const n = Math.floor((thursday.getTime() - Date.UTC(thursday.getUTCFullYear(), 0, 1)) / DAY / 7) + 1;
  return n === week ? new Date(monday).toISOString().slice(0, 10) : null;
}
const ksh: Rule = {
  read(id) {
    const m = KSH_OLD.exec(id);
    const obs_date = m && mondayOfWeek(Number(m[2]), written(m[3], m[4], m[5]), written(m[6], m[7], m[8]));
    return obs_date ? { ids: [`ksh_stadat:KSH:${m[1]}:${m[9]}`], obs_date } : null;
  },
  say: (list, _n, old) => `This series number is closed. It was one week of a weekly series, with one value. That value is now ` +
    `in the series ${list}, on the date ${old.obs_date}.`,
};

const RULES: ReadonlyMap<string, Rule> = new Map([["bea", bea], ["ksh_stadat", ksh]]);

// ---- shared ----------------------------------------------------------------------------------------------------------
const NAMED = 10;                                            // `detail` is one text for a person; `new_ids` has all

/** The rule and what it reads in the id; null = the source has no rule, or it is off, or this is not an old id. */
function ruleFor(seriesId: string, env: Env): { rule: Rule; old: Old } | null {
  const source = sourceOf(seriesId);
  if (!(env.REPLACED_IDS ?? "").split(",").some((s) => s.trim() === source)) return null;
  const rule = RULES.get(source);
  const old = rule?.read(seriesId);
  return rule && old ? { rule, old } : null;
}

export interface Replaced { detail: string; new_ids: string[]; obs_date?: string }

/** The new ids of an old id that are in the catalogue, with the sentence, and if the old row is there too; null = no rule, or none. */
async function look(seriesId: string, env: Env): Promise<(Replaced & { alive: boolean }) | null> {
  const hit = ruleFor(seriesId, env);
  if (!hit) return null;
  const { rule, old } = hit;
  // one question for all ids, by primary key; the list is ONE bound value, because D1 takes at most 100 of them
  const db = dbForSeries(env, seriesId);
  const r = await db
    .prepare("SELECT series_id, title, start_date, end_date FROM series WHERE series_id IN (SELECT value FROM json_each(?))")
    .bind(JSON.stringify([seriesId, ...old.ids])).all<NewId>();
  const rows = new Map((r.results ?? []).map((x) => [x.series_id, x]));
  const alive = rows.has(seriesId);
  const found: string[] = [];
  if (old.among) {
    // CROSS JOIN = the ranges first, then the primary key for each: never a scan of the catalogue
    const more = await db.prepare("SELECT s.series_id, s.title, s.start_date, s.end_date FROM json_each(?) AS r CROSS JOIN series AS s " +
      "ON s.series_id >= json_extract(r.value, '$[0]') AND s.series_id < json_extract(r.value, '$[1]') ORDER BY s.series_id")
      .bind(JSON.stringify(old.among.ranges)).all<NewId>();
    for (const x of more.results ?? []) if (old.among.is(x.series_id)) { rows.set(x.series_id, x); found.push(x.series_id); }
  }
  const day = old.obs_date;
  const new_ids = [...old.ids, ...found].filter((id) => {
    const x = rows.get(id);
    return x && (day === undefined || !!x.start_date && !!x.end_date && x.start_date <= day && day <= x.end_date);
  });
  if (!new_ids.length) return null;
  const list = new_ids.slice(0, NAMED).map((id) => (rows.get(id)!.title ? `${id} = ${rows.get(id)!.title}` : id)).join("; ") +
    (new_ids.length > NAMED ? `; and ${new_ids.length - NAMED} more, see new_ids` : "");
  return { alive, detail: rule.say(list, new_ids.length, old), new_ids, ...(old.obs_date ? { obs_date: old.obs_date } : {}) };
}

/** For an id that a caller did not find in the catalogue: its new ids and the sentence, or null. Null also when the old id lives. */
export async function replacedBy(seriesId: string, env: Env): Promise<Replaced | null> {
  const r = await look(seriesId, env);
  if (!r || r.alive) return null;
  const { alive: _, ...said } = r;
  return said;
}

/** For a living old id whose new series are there: the sentence and the ids; {} for every other id. */
export async function closingNote(seriesId: string, env: Env): Promise<{ data_note?: string; new_ids?: string[] }> {
  const r = await look(seriesId, env);
  if (!r?.alive) return {};
  return { data_note: r.detail.replace("This series number is closed", "This series number will close"), new_ids: r.new_ids };
}

/** The answer for an id that is not in the catalogue: 410 with the new ids, or 404. */
export async function unknownOrReplaced(seriesId: string, env: Env): Promise<Response> {
  const r = await replacedBy(seriesId, env);
  if (r) return json({ error: "id_replaced", series_id: seriesId, ...r }, 410);
  const hit = ruleFor(seriesId, env);
  const none = hit?.rule.none?.(hit.old);
  return none ? json({ error: "not_found", series_id: seriesId, detail: `unknown series id. ${none}` }, 404) : notFound(seriesId);
}
