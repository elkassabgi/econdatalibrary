// ---------------------------------------------------------------------------
// src/standing.ts  --  a series that the publisher's file of today has no numbers for.
//
// THE LIST is one object for each source in the store, `_aqueduct/standing/<source>.json`. updater/standing.py says what is in
// it and when the loader writes it. No deploy and no catalogue write is needed when a series comes into it or leaves it.
//
// WHAT A SERIES OF THE LIST GETS: the sentence, in data_note of metadata.json and as a Note in the head of the CSV; and
// last_updated = the date of the publisher's last file that had it, null when we do not know it. Without this it was the last pass of
// the whole source. Every series of a listed source with numbers for years to come gets the sentence about projections.
//
// WHEN THE LIST IS NOT THERE OR CANNOT BE READ: no sentence, as before the list. It hides nothing and gates nothing, so a fault must not
// stop an answer. The last good copy of this isolate is used first.
// ---------------------------------------------------------------------------
import type { Env } from "./types.ts";
import { sourceOf } from "./util.ts";

/** The sources whose loader writes a list. */
const LISTED = /^fao_[a-z]{2,3}$/;
export const TTL_MS = 300_000;

interface Entry { last?: string; on?: string; times?: number }
interface List { source: string; publisher: string; file: string; projections_after: number | null; ids: Record<string, Entry> }
export interface Standing { data_note?: string; last_updated?: string | null; new_ids?: string[] }

const cache = new Map<string, { at: number; list: List | null }>();
/** Tests only. */
export const resetStanding = (): void => cache.clear();

function parse(text: string, source: string): List | null {
  try {
    const o = JSON.parse(text) as List & { version?: number };
    const ok = o && o.version === 1 && o.source === source && typeof o.publisher === "string" && /^\d{4}-\d\d-\d\d$/.test(o.file) &&
      o.ids && typeof o.ids === "object" && !Array.isArray(o.ids);
    return ok ? o : null;
  } catch {
    return null;
  }
}

async function listOf(source: string, env: Env, now: number): Promise<List | null> {
  const had = cache.get(source);
  if (had && now - had.at < TTL_MS) return had.list;
  let list: List | null = had?.list ?? null;
  try {
    const obj = await env.SERIES_BUCKET.get(`_aqueduct/standing/${source}.json`);
    list = obj ? parse(await obj.text(), source) ?? list : null;
  } catch {
    // the last good copy stays
  }
  cache.set(source, { at: now, list });
  return list;
}

/** What is to say about one series; {} for a series that moves, and for every source without a list. `end` = its last date. */
export async function standing(seriesId: string, end: string | null, env: Env, now: number = Date.now()): Promise<Standing> {
  const source = sourceOf(seriesId);
  if (!LISTED.test(source)) return {};
  const list = await listOf(source, env, now);
  if (!list) return {};
  const native = seriesId.slice(source.length + 1);
  const e = Object.prototype.hasOwnProperty.call(list.ids, native) ? list.ids[native] : null;
  const say: string[] = [];
  if (e) {
    say.push(`${list.publisher}'s file of ${list.file} has no numbers for this series.`);
    say.push(e.last ? `The last file with it is of ${e.last}.` : `Our numbers come from an older ${list.publisher} file; we do not have its date.`);
    if (e.on) {
      say.push(`The numbers go on in ${e.on}.`);
      say.push(e.times ? `The unit there is another one: a number of this series times ${e.times} gives about the number there.` : `Some numbers there can be revised.`);
    }
  }
  if (list.projections_after && end && Number(end.slice(0, 4)) > list.projections_after) {
    say.push(`The numbers for years after ${list.projections_after} are projections by ${list.publisher}.`);
  }
  return {
    ...(say.length ? { data_note: say.join(" ") } : {}),
    ...(e ? { last_updated: e.last ?? null } : {}),
    ...(e?.on ? { new_ids: [e.on] } : {}),
  };
}
