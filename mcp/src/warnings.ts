// ---------------------------------------------------------------------------
// warnings.ts - the API's warnings about the data of a source, or of some of its series.
//
// While data have a known fault, the API sends `data_warning` with the source or the series (api/CONTRACT.md). Every
// answer that names such a source or one of its series carries that text: word for word, once, in front, where no size
// limit can cut it off. A warning that is not for the whole source names the series of the answer that it is for.
// The texts live in the API only. Nothing here knows which sources have one.
// ---------------------------------------------------------------------------
import type { ToolResult } from "./upstream.ts";

export const DATA_WARNING_HEADER = "x-econdl-data-warning";
export const DATA_NOTE_HEADER = "x-econdl-data-note";   // a note (we hold a part of the table) is no warning and is not put in front
const NAMES = 10;   // so many series are named; the others are counted

interface Entry { source: string; text: string; whole: boolean; ids: Set<string>; series: number }

export class Warnings {
  private readonly all = new Map<string, Entry>();

  private entry(source: unknown, warning: unknown): Entry | null {
    if (typeof source !== "string" || !source || typeof warning !== "string" || !warning.trim()) return null;
    const text = warning.trim(), key = `${source} ${text}`;
    const e = this.all.get(key) ?? { source, text, whole: false, ids: new Set<string>(), series: 0 };
    this.all.set(key, e);
    return e;
  }

  /** A warning for the whole source. */
  add(source: unknown, warning: unknown): this {
    const e = this.entry(source, warning);
    if (e) e.whole = true;
    return this;
  }

  /** A warning for these series only. */
  addSeries(ids: readonly string[], warning: unknown): this {
    if (ids.length) { const e = this.entry(ids[0].split(":")[0], warning); for (const id of ids) e?.ids.add(id); }
    return this;
  }

  /** Rows as the API gives them: a search result, a source, the metadata of a series. */
  addRows(rows: ReadonlyArray<Record<string, any>> | null | undefined): this {
    for (const r of rows ?? []) {
      if (r.data_warning_scope && typeof r.series_id === "string") this.addSeries([r.series_id], r.data_warning);
      else this.add(r.source, r.data_warning);
      for (const w of Array.isArray(r.series_warnings) ? r.series_warnings : []) {
        const e = this.entry(r.source, w?.warning);
        if (e) e.series = Number(w.series) || 0;
      }
    }
    return this;
  }

  /** The same answer, with the warnings in front of its text. */
  on(r: ToolResult): ToolResult {
    if (!this.all.size) return r;
    const head = [...this.all.values()].map((e) => {
      const ids = [...e.ids], more = ids.length - NAMES;
      const who = e.whole ? `the source '${e.source}'`
        : ids.length ? `the series ${ids.slice(0, NAMES).join(", ")}${more > 0 ? ` and ${more.toLocaleString("en-US")} more in this answer` : ""}, not for all of '${e.source}'`
        : `${e.series ? e.series.toLocaleString("en-US") : "some"} series of the source '${e.source}', not for all of it (search and metadata show which)`;
      return `DATA WARNING for ${who}. Tell the user this before you give or use ${e.whole ? "its" : "their"} values:\n${e.text}\n\n`;
    }).join("");
    return { ...r, content: r.content.map((c, i) => i ? c : { ...c, text: head + c.text }) };
  }
}
