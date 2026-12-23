// ---------------------------------------------------------------------------
// csvscan.ts - reads a series CSV as a STREAM, in bounded memory, and checks that
// the value cells hold real values.
//
// Why a stream: 1.1.0 held the whole body, so it had to refuse every stored object
// above 1 MiB (R615/R620: reading one whole costs the isolate its 128 MB limit, and
// the isolate is the McpAgent Durable Object - the user's session dies with it).
// Here only the header, some first and last rows, at most 10,000 series ids and counters
// are held, whatever the size of the object. What is held for long is COPIED: a slice of a
// chunk keeps the whole chunk alive in V8, so 10,000 short ids could hold 128 MB.
//
// Why the check: a series can be catalogued, served and "updated" and still hold
// empty cells. A row count does not show that. Every row read is looked at, and the
// caller reports the counts with the data.
// ---------------------------------------------------------------------------

import { LONG_HEADER, type ValueRule, looksLikeKey, valueRule } from "./layouts.ts";

/** Cells that mean "no value" in the files of the publishers. */
const EMPTY_RE = /^(?:|nan|null|none|na|n\/a|nat|\.{1,3}|-|:)$/i;
const ISO_DAY_RE = /^\d{4}-\d{2}-\d{2}/;
/** The date column of a file with its own columns: the first of these names that it has. */
const DATE_COLUMNS = ["obs_date", "record_date", "date", "time_period", "period", "time"];
const MARKER_RE = /^#\s*econdl-complete\s+rows=(\d+)\s*$/;
/** One line may not grow past this: a stray quote must not make the reader hold the whole file. */
const MAX_LINE_CHARS = 1024 * 1024;
/** A quoted field may hold line breaks, but a record that stays open this long is a stray quote. */
const MAX_OPEN_CHARS = 64 * 1024;
const MAX_SERIES_HELD = 10_000;
const MAX_COLUMNS = 400;
/** Text held from each end, whatever `keep` says: more than an answer can show. */
const MAX_HELD_CHARS = 128 * 1024;
const EXAMPLES = 5;

const enc = new TextEncoder();
const dec = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });
/** The same text in its own memory, not a slice of a chunk. */
const own = (x: string) => dec.decode(enc.encode(x));

export interface ScanOptions {
  /** Stop after this many bytes of decoded text. */
  maxBytes: number;
  /** Stop after this much wall time. */
  maxMs: number;
  /** Rows held from each end. */
  keep: number;
  /** The catalogue id: it says which column holds the value (layouts.ts). */
  id: string;
  /** YYYY-MM-DD; dates after it are counted apart. */
  today: string;
  /** Asked at the end of the body with the bytes received: true when the headers do not show that the body is whole. */
  unproved?: (bytes: number) => boolean;
}

export interface ColumnCheck {
  name: string;
  numbers: number;
  zeros: number;
  empty: number;
  text: number;
  min: number | null;
  max: number | null;
}

export interface Scan {
  header: string;
  columns: string[];
  /** "long" = series_id,obs_date,value (the contract header); "wide" = the publisher's own columns. */
  layout: "long" | "wide";
  rows: number;
  first: string[];
  /** The last rows READ (the last rows of the file only when `stopped` is null). */
  last: string[];
  /** `value` for the long layout, every column for the wide one. */
  checks: ColumnCheck[];
  /** Which of `checks` are the value (positions in `checks`), or that this is not known. */
  rule: ValueRule;
  /** 0 when the file has no series column. */
  series: number;
  seriesCapped: boolean;
  /** Series that hold no number at all; null when that could not be counted. The series at which a read stopped is not counted. */
  emptySeries: number | null;
  emptyExamples: string[];
  firstDate: string | null;
  lastDate: string | null;
  /** Rows dated after `today`, and the newest date on or before it with a number in a value column. */
  rowsAfterToday: number;
  lastNumberDate: string | null;
  /** Every row's date is the same as or after the date of the row before it; null = no date was found to check. */
  inDateOrder: boolean | null;
  dateColumn: string | null;
  bytes: number;
  /** null = the body was read to its end. */
  stopped: "size" | "time" | "line" | null;
  /** N of the `# econdl-complete rows=N` line, when it is the last line. */
  declaredRows: number | null;
  /** The body ended, but nothing shows that it is whole: rows can be missing, and a last line without a line end was left out. */
  notProved: boolean;
  /** Such a last line was there. It may hold a part of a number ("12" of "1234.5"), so it is in no row and no count. */
  cutLine: boolean;
}

/** True when a quoted field opened in `line` is not closed in it (RFC 4180: a quote opens only at a field start). */
export function quoteIsOpen(line: string): boolean {
  let i = 0;
  const n = line.length;
  while (i <= n) {
    if (line[i] === '"') {
      i++;
      for (;;) {
        const q = line.indexOf('"', i);
        if (q === -1) return true;
        if (line[q + 1] === '"') { i = q + 2; continue; }
        i = q + 1;
        break;
      }
    }
    const c = line.indexOf(",", i);
    if (c === -1) return false;
    i = c + 1;
  }
  return false;
}

/** The fields of one CSV record. */
export function splitCsv(line: string): string[] {
  if (line.indexOf('"') === -1) return line.split(",");
  const out: string[] = [];
  let i = 0;
  const n = line.length;
  for (;;) {
    let cell = "";
    if (line[i] === '"') {
      i++;
      for (;;) {
        const q = line.indexOf('"', i);
        if (q === -1) { cell += line.slice(i); i = n; break; }
        cell += line.slice(i, q);
        if (line[q + 1] === '"') { cell += '"'; i = q + 2; continue; }
        i = q + 1;
        break;
      }
    }
    const c = line.indexOf(",", i);
    if (c === -1) { out.push(cell + line.slice(i)); return out; }
    out.push(cell + line.slice(i, c));
    i = c + 1;
  }
}

class Collector {
  header: string | null = null;
  columns: string[] = [];
  layout: "long" | "wide" = "wide";
  rule: ValueRule = { kind: "unknown", reason: "the file has no header" };
  rows = 0;
  first: string[] = [];
  checks: ColumnCheck[] = [];
  firstDate: string | null = null;
  lastDate: string | null = null;
  rowsAfterToday = 0;
  lastNumberDate: string | null = null;
  declaredRows: number | null = null;
  lineTooLong = false;
  dateCol = -1;
  private firstChars = 0;
  private ring: string[] = [];
  private ringHead = 0;
  private ringChars = 0;
  // Series: counted by runs of one id. While the ids come in order, a run IS a series and no id has to be
  // held; when they do not, the ids held (at most MAX_SERIES_HELD) decide.
  private seriesCol = -1;
  private curId: string | null = null;
  private curHas = false;
  private runs = 0;
  private emptyRuns = 0;
  private ordered = true;
  private held = new Map<string, boolean>();
  private heldFull = false;
  private examples: string[] = [];
  private lastDay: string | null = null;
  private lastIso = "";
  private dayIsLater = false;
  private disordered = false;
  private open: string | null = null;
  private opt: ScanOptions;

  constructor(opt: ScanOptions) { this.opt = opt; }

  line(raw: string): void {
    let l = raw.endsWith("\r") ? raw.slice(0, -1) : raw;
    if (this.open !== null) {
      l = this.open + "\n" + l;
      this.open = null;
    }
    if (l.indexOf('"') !== -1 && quoteIsOpen(l)) {
      if (l.length > MAX_OPEN_CHARS) { this.lineTooLong = true; return; }
      this.open = l;
      return;
    }
    this.record(l);
  }

  /** A quoted field is open: the row that began is not finished. */
  inQuotes(): boolean { return this.open !== null; }

  /** `whole` = the body was read to its end; a series that is cut by a limit is not judged. */
  end(whole: boolean): void {
    if (whole && this.open !== null) { const l = this.open; this.open = null; this.record(l); }
    this.closeSeries(whole);
  }

  private record(l: string): void {
    if (l.charCodeAt(0) === 35 /* # */) {
      const m = MARKER_RE.exec(l);
      this.declaredRows = m ? Number(m[1]) : null;
      return;
    }
    if (l.length < 8 && l.trim() === "") return;
    this.declaredRows = null;   // the completeness line counts only as the LAST line
    if (this.header === null) { this.setHeader(own(l)); return; }
    this.rows++;
    this.hold(l);
    if (this.layout === "long") {
      // The hot path (millions of rows): cut at the last two commas instead of splitting. The date and the
      // value never hold a comma, so an id that holds one unquoted is still read right.
      const c2 = l.lastIndexOf(",");
      const c1 = c2 > 0 ? l.lastIndexOf(",", c2 - 1) : -1;
      if (this.curId === null || c1 !== this.curId.length || !l.startsWith(this.curId)) this.series(c1 < 0 ? l : l.slice(0, c1));
      const isNumber = this.check(this.checks[0], c1 < 0 ? "" : l.slice(c2 + 1));
      if (isNumber) this.curHas = true;
      this.date(c1 < 0 ? "" : l.slice(c1 + 1, c2), isNumber);
      return;
    }
    const cells = splitCsv(l);
    let isNumber = false;
    if (this.rule.kind === "known") {
      let next = 0;
      for (let i = 0; i < this.checks.length; i++) {
        const x = this.check(this.checks[i], cells[i]);
        if (i === this.valueCols[next]) { next++; if (x) isNumber = true; }
      }
    } else for (let i = 0; i < this.checks.length; i++) this.check(this.checks[i], cells[i]);
    if (this.seriesCol >= 0) {
      const id = cells[this.seriesCol] ?? "";
      if (id !== this.curId) this.series(id);
      if (isNumber) this.curHas = true;
    }
    if (this.dateCol >= 0) this.date(cells[this.dateCol] ?? "", isNumber);
  }
  private valueCols: number[] = [];

  /** Holds the row as one of the first (copied) and one of the last (always the newest, so few chunks stay alive). */
  private hold(l: string): void {
    if (this.first.length < this.opt.keep && (this.firstChars < MAX_HELD_CHARS || this.first.length === 0)) {
      this.first.push(own(l));
      this.firstChars += l.length;
    }
    this.ring.push(l);
    this.ringChars += l.length;
    while (this.ring.length - this.ringHead > this.opt.keep || (this.ringChars > MAX_HELD_CHARS && this.ring.length - this.ringHead > 1)) {
      this.ringChars -= this.ring[this.ringHead].length;
      this.ring[this.ringHead++] = "";
    }
    if (this.ringHead > 4096) { this.ring = this.ring.slice(this.ringHead); this.ringHead = 0; }
  }

  private setHeader(l: string): void {
    this.header = l;
    this.columns = splitCsv(l);
    this.layout = l === LONG_HEADER ? "long" : "wide";
    this.rule = valueRule(this.opt.id, l, this.columns);
    const names = this.layout === "long" ? ["value"] : this.columns.slice(0, MAX_COLUMNS);
    this.checks = names.map((name) => ({ name, numbers: 0, zeros: 0, empty: 0, text: 0, min: null, max: null }));
    if (this.layout === "long") { this.rule = { kind: "known", columns: [0] }; return; }
    if (this.rule.kind === "known" && this.rule.columns.some((i) => i >= MAX_COLUMNS)) {
      this.rule = { kind: "unknown", reason: "the value column is beyond the columns this tool checks" };
    }
    if (this.rule.kind === "known") this.valueCols = [...this.rule.columns].sort((a, b) => a - b);
    const lower = this.columns.map((c) => c.trim().toLowerCase());
    this.dateCol = DATE_COLUMNS.map((c) => lower.indexOf(c)).find((i) => i >= 0) ?? -1;
    this.seriesCol = lower.indexOf("series_key");
  }

  private series(id: string): void {
    const before = this.curId;
    this.closeSeries(true);
    if (before !== null && id < before) this.ordered = false;
    this.curId = id;
    this.curHas = false;
  }

  private closeSeries(whole: boolean): void {
    if (this.curId === null) return;
    this.runs++;
    if (whole || this.curHas) {
      if (!this.curHas) {
        this.emptyRuns++;
        if (this.examples.length < EXAMPLES) this.examples.push(own(this.curId));
      }
    }
    const h = this.held.get(this.curId);
    if (h !== undefined) { if (this.curHas && !h) this.held.set(this.curId, true); }
    // a series that is not judged is held as "has a number": it is never called empty
    else if (this.held.size < MAX_SERIES_HELD) this.held.set(own(this.curId), this.curHas || !whole);
    else this.heldFull = true;
    this.curId = null;
  }

  private date(d: string, isNumber: boolean): void {
    if (d !== this.lastDay) {
      this.lastDay = d;
      this.dayIsLater = false;
      if (ISO_DAY_RE.test(d)) {
        if (this.lastIso !== "" && d < this.lastIso) this.disordered = true;
        this.lastIso = d;
        if (this.firstDate === null || d < this.firstDate) this.firstDate = d;
        if (this.lastDate === null || d > this.lastDate) this.lastDate = d;
        this.dayIsLater = d.slice(0, 10) > this.opt.today;
      }
    }
    if (this.dayIsLater) this.rowsAfterToday++;
    else if (isNumber && d !== "" && (this.lastNumberDate === null || d > this.lastNumberDate)) this.lastNumberDate = d;
  }

  /** Counts one cell; true when it is a number. A cell the row does not have is empty. */
  private check(c: ColumnCheck, cell: string | undefined): boolean {
    const v = cell === undefined ? "" : cell;
    const x = v === "" ? NaN : Number(v);   // Number() ignores spaces at both ends
    if (x === x || v.trim() !== "") {
      if (Number.isFinite(x) && v.trim() !== "") {
        c.numbers++;
        if (x === 0) c.zeros++;
        if (c.min === null || x < c.min) c.min = x;
        if (c.max === null || x > c.max) c.max = x;
        return true;
      }
      if (!EMPTY_RE.test(v.trim())) { c.text++; return false; }
    }
    c.empty++;
    return false;
  }

  lastRows(): string[] { return this.ring.slice(this.ringHead); }
  inDateOrder(): boolean | null { return this.firstDate === null ? null : !this.disordered; }

  seriesFacts(): Pick<Scan, "series" | "seriesCapped" | "emptySeries" | "emptyExamples"> {
    if (this.ordered) return { series: this.runs, seriesCapped: false, emptySeries: this.emptyRuns, emptyExamples: this.examples };
    if (this.heldFull) return { series: this.held.size, seriesCapped: true, emptySeries: null, emptyExamples: [] };
    const empty = [...this.held].filter(([, has]) => !has).map(([id]) => id);
    return { series: this.held.size, seriesCapped: false, emptySeries: empty.length, emptyExamples: empty.slice(0, EXAMPLES) };
  }
}

/** Reads `body` until its end or a limit. The stream is cancelled when a limit stops the read. */
export async function scanCsv(body: ReadableStream<Uint8Array> | null, opt: ScanOptions): Promise<Scan> {
  const c = new Collector(opt);
  let bytes = 0;
  let stopped: Scan["stopped"] = null;
  let notProved = false, cutLine = false;
  if (body) {
    const reader = body.getReader();
    const dec = new TextDecoder();
    const deadline = Date.now() + opt.maxMs;
    let carry = "";
    try {
      for (;;) {
        const left = deadline - Date.now();
        // a stalled upstream must not hold the tool call: each read races the time that is left
        let timer: ReturnType<typeof setTimeout> | undefined;
        const step = left <= 0 ? null : await Promise.race([
          reader.read(),
          new Promise<null>((res) => { timer = setTimeout(() => res(null), left); }),
        ]).finally(() => { if (timer !== undefined) clearTimeout(timer); });
        if (step === null) { stopped = "time"; break; }
        if (step.done) break;
        // at the limit only the end of the body is accepted: a body that ends exactly there is complete
        if (bytes >= opt.maxBytes) { stopped = "size"; break; }
        bytes += step.value.byteLength;
        const text = carry + dec.decode(step.value, { stream: true });
        let from = 0;
        for (;;) {
          const nl = text.indexOf("\n", from);
          if (nl === -1) break;
          c.line(text.slice(from, nl));
          from = nl + 1;
        }
        carry = text.slice(from);
        if (c.lineTooLong || carry.length > MAX_LINE_CHARS) { stopped = "line"; break; }
      }
      if (stopped === null) {
        carry += dec.decode();
        notProved = opt.unproved?.(bytes) ?? false;
        if (notProved && carry !== "" && !carry.startsWith("#")) cutLine = true;
        else if (carry !== "") c.line(carry);
        if (c.declaredRows !== null) notProved = false;   // the completeness line is a proof of its own
        if (notProved && c.inQuotes()) cutLine = true;
      }
      // not proved: more rows of the last series may be missing, so it is not judged
      c.end(stopped === null && !notProved);
    } finally {
      // never awaited: a stalled stream may never settle its cancel
      if (stopped !== null) reader.cancel().catch(() => { /* already closed */ });
      else reader.releaseLock();
    }
  }
  return {
    header: c.header ?? "", columns: c.columns, layout: c.layout, rows: c.rows,
    first: c.first, last: c.lastRows(), checks: c.checks,
    rule: c.rule, ...c.seriesFacts(),
    firstDate: c.firstDate, lastDate: c.lastDate,
    rowsAfterToday: c.rowsAfterToday, lastNumberDate: c.lastNumberDate,
    inDateOrder: c.inDateOrder(), dateColumn: c.layout === "long" ? "obs_date" : c.dateCol >= 0 ? c.columns[c.dateCol] : null,
    bytes, stopped, declaredRows: stopped === null ? c.declaredRows : null, notProved, cutLine,
  };
}

const n = (x: number) => x.toLocaleString("en-US");

/** What the rows that were read stand for. A verdict on them is a verdict on the SERIES only for "series". */
export type Scope = "series" | "window" | "part";

export interface ValueVerdict {
  /** real = numbers in a value column; none = not one; unknown = no rule says which column is the value; entity = a table without values. */
  verdict: "real" | "none" | "unknown" | "entity";
  /** The verdict in capitals, for the first line of an answer. */
  head: string;
  /** No number was found where one could be a value: nothing may be built on this answer. */
  isError: boolean;
  lines: string[];
}

const some = (names: string[], max = 12) => names.slice(0, max).join(", ") + (names.length > max ? `, and ${names.length - max} more` : "");
const cellCount = (c: ColumnCheck) => `${n(c.numbers)} numbers, ${n(c.empty)} empty` + (c.text ? `, ${n(c.text)} not a number` : "") +
  (c.numbers ? `; ${n(c.zeros)} are zero; smallest ${c.min}, largest ${c.max}` : "");

const NOTHING: Record<Scope, [string, string]> = {
  series: ["NO REAL VALUES", "Do not analyse this series and do not report it as available data."],
  window: ["NO NUMBERS IN THIS WINDOW", "This says nothing about the rest of the series: other periods or places may hold numbers."],
  part: ["NO NUMBERS IN THE PART THAT WAS READ", "This says nothing about the rest of the series, which was not read."],
};

/** The value check in words. The first line says what was read; a WARNING line says what is wrong. */
export function describeValues(s: Scan, today: string, scope: Scope = s.stopped === null ? "series" : "part"): ValueVerdict {
  const lines: string[] = [];
  const read = scope === "part" ? (s.stopped === null ? `the ${n(s.rows)} rows that were received` : `only the first ${n(s.rows)} rows read`) : `all ${n(s.rows)} rows ${scope === "window" ? "of the window " : ""}read`;
  const where = scope === "part" ? " in the part that was read" : scope === "window" ? " in this window" : "";
  const dates = () => {
    if (s.firstDate) lines.push(`Dates: ${s.firstDate} to ${s.lastDate}.`);
    if (s.rowsAfterToday) {
      lines.push(`NOTE: ${n(s.rowsAfterToday)} rows are dated after today (${today}): projections, period-end labels or date ` +
        "errors. They do not show how fresh the data is." +
        (s.rule.kind !== "known" ? "" : s.lastNumberDate ? ` The newest number dated today or before is ${s.lastNumberDate}.` : " No number is dated today or before."));
    } else if (s.lastNumberDate && s.lastDate && s.lastNumberDate < s.lastDate) {
      lines.push(`NOTE: the newest rows are empty; the newest number is dated ${s.lastNumberDate}.`);
    }
  };

  if (s.rule.kind === "entity") {
    lines.push(`This is a table of facts about a company (${n(s.rows)} rows), not a time series: it has no value column, so there is no value to check.`);
    return { verdict: "entity", head: "NOT A TIME SERIES - there is no value column to check", isError: false, lines };
  }

  const emptyCols = s.checks.filter((c) => c.numbers === 0 && c.text === 0).map((c) => c.name);
  if (s.rule.kind === "unknown") {
    const all = s.checks.filter((c) => c.numbers > 0);
    const could = all.filter((c) => !looksLikeKey(c.name));
    lines.push(`Value check (${read}): THE VALUE COLUMN IS NOT KNOWN to this tool - ${s.rule.reason}. So it does not say that the values are real: look at the column you need.`);
    if (could.length) lines.push(`Columns that hold numbers and are not keys or dates by their name: ${some(could.map((c) => `${c.name} (${n(c.numbers)} numbers, ${n(c.empty)} empty)`))}.`);
    else lines.push(`WARNING: ${all.length ? `only columns that are keys or dates by their name hold numbers (${some(all.map((c) => c.name))})` : "no column holds a number"}${where}. Do not report this as available data.`);
    if (emptyCols.length) lines.push(`EMPTY in every row read: ${some(emptyCols)}.`);
    if (s.columns.length > s.checks.length) lines.push(`NOTE: ${s.columns.length - s.checks.length} more columns were not checked.`);
    dates();
    return {
      verdict: "unknown", isError: could.length === 0, lines,
      head: could.length ? `VALUE COLUMN NOT KNOWN - numbers${where} in ${some(could.map((c) => c.name), 6)}${emptyCols.length ? `; EMPTY COLUMNS: ${some(emptyCols, 6)}` : ""}`
        : `NO NUMBERS OUTSIDE KEY AND DATE COLUMNS${where.toUpperCase()}`,
    };
  }

  const value = s.rule.columns.map((i) => s.checks[i]);
  const filled = value.filter((c) => c.numbers > 0);
  const real = filled.length > 0;
  const wide = s.layout === "wide";
  if (wide) {
    lines.push(`Value check (${read}; this source keeps its own columns): ${some(value.map((c) => `${c.name}: ${cellCount(c)}`), 8)}.`);
    const other = s.checks.filter((c) => !value.includes(c) && c.numbers > 0 && !looksLikeKey(c.name)).map((c) => c.name);
    if (other.length) lines.push(`Other columns with numbers, which are not the value: ${some(other)}.`);
  } else lines.push(`Value check (${read}): ${cellCount(value[0])}.`);

  const noValue = value.filter((c) => c.numbers === 0).map((c) => c.name);
  let head: string;
  if (!real) {
    const words = value.reduce((a, c) => a + c.text, 0);
    head = NOTHING[scope][0] + (wide ? ` - the value column ${some(noValue, 6)} holds no number` : "");
    lines.push(`WARNING: ${NOTHING[scope][0]} - ` + (words ? `no value cell holds a number (${n(words)} hold text). ` : "every value cell is empty. ") + NOTHING[scope][1]);
  } else {
    head = (wide ? `NUMBERS IN THE VALUE COLUMN ${some(filled.map((c) => c.name), 6)}` : "REAL VALUES FOUND") + where +
      (noValue.length ? `; EMPTY VALUE COLUMNS: ${some(noValue, 6)}` : "");
    for (const c of filled) {
      const of = wide ? ` in ${c.name}` : "";
      if (c.zeros === c.numbers) lines.push(`WARNING: every number${of} is zero. Check the publisher's own table before you use this series.`);
      else if (c.numbers >= 10 && c.min === c.max) lines.push(`NOTE: every number${of} is the same value (${c.min}).`);
      if (c.empty >= c.numbers) lines.push(`WARNING: half or more of the value cells${of} are empty (${n(c.empty)} of ${n(s.rows)}).`);
    }
  }
  if (s.series > 1 && real) {
    if (s.emptySeries === null) lines.push("NOTE: this table has too many series in no order, so the series without any number were not counted.");
    else if (s.emptySeries > 0) {
      lines.push(`WARNING: ${n(s.emptySeries)} of the ${n(s.series)} series${where} hold no number at all, for example ${s.emptyExamples.join(" ; ")}.`);
      head += `, BUT ${n(s.emptySeries)} OF ${n(s.series)} SERIES HOLD NO NUMBER`;
    }
  }
  dates();
  return { verdict: real ? "real" : "none", head, isError: !real, lines };
}
