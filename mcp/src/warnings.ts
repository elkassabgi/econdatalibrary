// ---------------------------------------------------------------------------
// warnings.ts - the API's warnings about the data of a source.
//
// While the data of a source have a known fault, the API sends `data_warning` with the source
// (api/CONTRACT.md). Every answer that names such a source or one of its series carries that text:
// word for word, once for each source, in front, where no size limit can cut it off.
// The texts live in the API only. Nothing here knows which sources have one.
// ---------------------------------------------------------------------------
import type { ToolResult } from "./upstream.ts";

export const DATA_WARNING_HEADER = "x-econdl-data-warning";

export class Warnings {
  private readonly bySource = new Map<string, string>();

  add(source: unknown, warning: unknown): this {
    if (typeof source === "string" && source && typeof warning === "string" && warning.trim()) this.bySource.set(source, warning.trim());
    return this;
  }

  /** Rows as the API gives them: a search result, a source. */
  addRows(rows: ReadonlyArray<Record<string, any>> | null | undefined): this {
    for (const r of rows ?? []) this.add(r.source, r.data_warning);
    return this;
  }

  /** The same answer, with the warnings in front of its text. */
  on(r: ToolResult): ToolResult {
    if (!this.bySource.size) return r;
    const head = [...this.bySource].map(([s, w]) =>
      `DATA WARNING for the source '${s}'. Tell the user this before you give or use its values:\n${w}\n\n`).join("");
    return { ...r, content: r.content.map((c, i) => i ? c : { ...c, text: head + c.text }) };
  }
}
