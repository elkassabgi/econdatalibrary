// ---------------------------------------------------------------------------
// layouts.ts - which column of a series file holds the VALUE.
//
// Most series are `series_id,obs_date,value`. Four sources are served in their own columns
// (api/CONTRACT.md "Wide sources"). There a number in a year, period or code column proves
// nothing, so a check that counts any number says "real" for a file whose value column is empty.
//
// Each rule below is the one the updater itself uses to write or key that source:
//   fhfa      jobs/ingest_fhfa.py          annual files: hpi; hpi_master: index_nsa, index_sa;
//                                          3-digit ZIP: index_nsa. hpi_1990, hpi_2000, annual_change
//                                          and rstderr are further measures, not the value.
//   treasury  _resolve.py _resolve_treasury  avg_interest_rates: avg_interest_rate_amt;
//                                          debt_to_penny: the last part of the id NAMES the column.
//   census    ingest_census.py _MEASURE_COLS  economic indicators (eits): cell_value;
//             fetchers/census.py _MEASURE_SUFFIXES  foreign trade (intltrade): columns ending _MO, _YR.
//             The other census tables have no such rule: NOT KNOWN is the answer, never a guess.
//   wikidata  jobs/ingest_wikidata.py      a list of companies: it has no value column at all.
// ---------------------------------------------------------------------------

export type ValueRule =
  | { kind: "known"; columns: number[] }
  | { kind: "unknown"; reason: string }
  | { kind: "entity" };

export const LONG_HEADER = "series_id,obs_date,value";

export function valueRule(id: string, header: string, columns: string[]): ValueRule {
  if (header === LONG_HEADER) return { kind: "known", columns: [2] };
  const names = columns.map((c) => c.trim().toLowerCase());
  const known = (wanted: string[]): ValueRule => {
    const at = wanted.map((w) => names.indexOf(w)).filter((i) => i >= 0);
    return at.length ? { kind: "known", columns: at }
      : { kind: "unknown", reason: `the expected value column (${wanted.join(" or ")}) is not in the file` };
  };
  const part = id.split(":");
  switch (part[0]) {
    case "fhfa":
      return names.includes("hpi") || (part[1] ?? "").startsWith("annual_") ? known(["hpi"]) : known(["index_nsa", "index_sa"]);
    case "treasury":
      if (part[1] === "avg_interest_rates") return known(["avg_interest_rate_amt"]);
      if (part[1] === "debt_to_penny" && part[2]) return known([part[2].toLowerCase()]);
      break;
    case "census": {
      if (part.length === 5 || (part[1] ?? "").startsWith("eits__")) return known(["cell_value"]);
      if ((part[1] ?? "").startsWith("intltrade__")) {
        const at = names.flatMap((c, i) => (/_(?:mo|yr)$/.test(c) ? [i] : []));
        return at.length ? { kind: "known", columns: at } : { kind: "unknown", reason: "no column of this trade table ends in _MO or _YR" };
      }
      break;
    }
    case "wikidata": return { kind: "entity" };
  }
  return { kind: "unknown", reason: "this table has its own columns, and no rule says which one is the value" };
}

const KEY_WORDS = new Set(["series", "key", "dataset", "year", "yr", "years", "quarter", "qtr", "month", "period", "time", "date", "day",
  "slot", "code", "cd", "id", "nbr", "lvl", "level", "sumlevel", "fips", "zip", "cbsa", "tract", "state", "county", "us", "region",
  "division", "place", "nation", "geo", "geoid", "ucgid", "geocomp", "fiscal", "calendar", "seq", "flag", "vintage"]);

/** True when the NAME says key, code or date. Used only to say what a number cannot prove, never to say what it does. */
export function looksLikeKey(name: string): boolean {
  const c = name.trim().toLowerCase();
  return c.split(/[^a-z0-9]+/).some((w) => KEY_WORDS.has(w)) || /^(?:naics|sic|sitc)\d*/.test(c);
}
