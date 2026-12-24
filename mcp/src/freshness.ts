// ---------------------------------------------------------------------------
// freshness.ts - how fresh a source is, in words that cannot mislead.
//
// Two different facts were printed as one in 1.1.0 ("data through 2070-12-31 ·
// checked 2026-07-14"):
//   * WHEN the updater last succeeded for the source  - this is freshness;
//   * the NEWEST DATE found in the data               - this is not. It can be a
//     projection, a period-end label or a date error (R267, R1941, R1942). It is
//     printed apart, and marked when it is after today; the reason is never guessed.
// A source with no update record gets "cannot say", never a reassuring reason.
// ---------------------------------------------------------------------------

export interface SourceRow {
  source: string;
  name?: string | null;
  /** The API's warning about the data of this source, when there is one (warnings.ts). */
  data_warning?: string | null;
  /** Those for a part of its series. */
  series_warnings?: Array<{ series: number; warning: string }>;
  license?: {
    id?: string | null; name?: string | null; url?: string | null;
    commercial_ok?: boolean | null; no_modify?: boolean | null;
  } | null;
  freshness?: {
    status?: string | null; last_updated?: string | null;
    cadence?: string | null; data_through?: string | null;
  } | null;
}

export interface UnitRow {
  source: string;
  unit?: string | null;
  status?: string | null;
  last_updated?: string | null;
  next_update_expected?: string | null;
}

const DAY_RE = /^\d{4}-\d{2}-\d{2}/;

export function todayUtc(now: Date = new Date()): string {
  return now.toISOString().slice(0, 10);
}

/** YYYY-MM-DD of an ISO date or time, else null. */
export function dayOf(v: unknown): string | null {
  if (typeof v !== "string" || !DAY_RE.test(v)) return null;
  const d = v.slice(0, 10);
  return Number.isNaN(Date.parse(d + "T00:00:00Z")) ? null : d;
}

export function daysBetween(from: string, to: string): number {
  return Math.round((Date.parse(to + "T00:00:00Z") - Date.parse(from + "T00:00:00Z")) / 86_400_000);
}

/** The newest date of a series or source, marked when it is after today. */
export function newestDate(v: unknown, today: string): string {
  const d = dayOf(v);
  if (d === null) return "not known";
  return d > today ? `${d} (AFTER TODAY - not a sign of freshness)` : d;
}

export const FUTURE_NOTE =
  "A date after today is a projection, a period-end label (an annual value dated 31 December) or a date error. " +
  "It does not show that the data is up to date.";

/** Labels that describe the source itself; they outrank the status of its latest run. */
const SOURCE_LABELS = new Set(["late", "paused", "retired", "discontinued"]);
export const NO_RECORD = "no update record";

const MEANING: Record<string, string> = {
  ok: "the latest run succeeded",
  no_change: "the latest run succeeded and the publisher had nothing new",
  partial: "the latest run did only part of the source",
  transient_fail: "the latest run failed",
  late: "the source is still run, but its last full success is older than twice its normal interval",
  paused: "updates are on hold",
  retired: "no automatic update refreshes this source now; the data stays as it is",
  discontinued: "a kept copy that is not updated any more",
  [NO_RECORD]: "there is no update record, so this tool cannot say when the source was last checked",
};
/** Most in need of the reader's attention first. */
const ORDER = ["late", "transient_fail", "partial", NO_RECORD, "paused", "retired", "discontinued", "ok", "no_change"];

export function labelOf(s: SourceRow, units: UnitRow[]): string {
  const own = s.freshness?.status ?? null;
  if (own && SOURCE_LABELS.has(own)) return own;
  const states = units.map((u) => u.status).filter((x): x is string => !!x);
  if (states.length) {
    const rank = (x: string) => { const i = ORDER.indexOf(x); return i === -1 ? ORDER.length : i; };
    return states.sort((a, b) => rank(a) - rank(b))[0];
  }
  return own ?? NO_RECORD;
}

export function describeSource(s: SourceRow, units: UnitRow[], today: string): string {
  const success = [s.freshness?.last_updated, ...units.map((u) => u.last_updated)]
    .map(dayOf).filter((x): x is string => x !== null).sort().pop() ?? null;
  const next = units.map((u) => dayOf(u.next_update_expected)).filter((x): x is string => x !== null).sort().pop() ?? null;
  const parts = [`${s.source} - ${labelOf(s, units)}`];
  parts.push(success
    ? `last full success ${success} (${daysBetween(success, today)} days ago)`
    : "no successful update is recorded");
  if (s.freshness?.cadence) parts.push(`normal interval ${s.freshness.cadence}`);
  if (next) parts.push(next >= today ? `next expected ${next}` : `next was expected ${next}`);
  parts.push(`newest date in the data: ${newestDate(s.freshness?.data_through, today)}`);
  return parts.join(" · ");
}

export interface Board {
  counts: Array<[string, number]>;
  rows: Array<{ source: string; label: string; line: string }>;
  legend: string[];
  anyFuture: boolean;
}

export function buildBoard(sources: SourceRow[], units: UnitRow[], today: string): Board {
  const by = new Map<string, UnitRow[]>();
  for (const u of units) {
    const l = by.get(u.source);
    if (l) l.push(u); else by.set(u.source, [u]);
  }
  const rank = (x: string) => { const i = ORDER.indexOf(x); return i === -1 ? ORDER.length : i; };
  const rows = sources.map((s) => {
    const us = by.get(s.source) ?? [];
    return { source: s.source, label: labelOf(s, us), line: describeSource(s, us, today) };
  }).sort((a, b) => rank(a.label) - rank(b.label) || (a.source < b.source ? -1 : 1));
  const c = new Map<string, number>();
  for (const r of rows) c.set(r.label, (c.get(r.label) ?? 0) + 1);
  const counts = [...c.entries()];
  return {
    counts, rows,
    legend: counts.map(([k]) => `${k} = ${MEANING[k] ?? "as the update ledger reports it"}`),
    anyFuture: sources.some((s) => (dayOf(s.freshness?.data_through) ?? "") > today),
  };
}
