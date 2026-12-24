// Pure helpers for the series CSV comment header.
//
// They live here rather than inside series.ts so they can be unit-tested: series.ts imports
// "./sql" extensionless, which `node --test` cannot resolve, so nothing in that file is
// reachable from a test. This module imports nothing.
//
// That matters more than tidiness here. Both functions were deployed and could NOT be verified
// live — series CSVs are auth-gated (`auth_required` for every source) and no token exists in
// the shell that shipped them — so a unit test against the exact code the worker runs is the
// only honest check of the rendered output.

// Dataset slugs IDB has RENAMED since we ingested them. The old name 404s at the publisher with
// no redirect, which breaks condition (3) of IDB's written permission (2026-07-15): "a clear,
// permanent link back to the original dataset page".
//
// Kept as a map rather than re-keying the affected series: a re-key would change public series
// ids and break every URL a user already holds, in order to repair a link in a comment header.
//
// Checked, not assumed — tools/cost/idb_backlink_check.py asks CKAN package_show whether every
// slug in the served catalogue still resolves, and names any that stop. As of 2026-09-02, 20 of
// 21 resolved and this was the one that did not.
export const IDB_RENAMED: Record<string, string> = {
  // -> cima-indicators, "Center of Information to Improve Learning (CIMA)", cc-by, 29 series
  "center-for-learning-improvement-information-cima-regional-indicators-2007-2": "cima-indicators",
};

// idb ids are shaped idb:IDB:<dataset-slug>:<indicator>:<country>, so the slug is segment 2.
export function idbDatasetUrl(seriesId: string): string {
  const slug = seriesId.split(":")[2] ?? "";
  return `https://data.iadb.org/dataset/${IDB_RENAMED[slug] ?? slug}`;
}

// Same gutter as the header's row(), but wrapped to its 78-column bar. A notice long enough to
// matter is long enough to need this: unwrapped it prints three bar-widths wide and reads as
// damage rather than as something to act on.
//
// A single token longer than the wrap width is emitted whole and allowed to overflow, because
// silently cutting a URL or an identifier is worse than a long line.
export function headerRows(label: string, val: string | null | undefined): string {
  if (!val) return "";
  const width = 64;                         // 78 minus "#  " and the 11-column label gutter
  const out: string[] = [];
  let line = "";
  for (const word of String(val).replace(/\s+/g, " ").trim().split(" ")) {
    if (line && line.length + 1 + word.length > width) { out.push(line); line = word; }
    else line = line ? line + " " + word : word;
  }
  if (line) out.push(line);
  return out.map((l, i) => `#  ${(i === 0 ? label + ":" : "").padEnd(11)}${l}\n`).join("");
}

// ETR (Ecological Threat Report). The 2025 edition has 172 countries and re-estimates every score; these 35 of our
// 207 are not in it and keep the one value of the 2024 edition. Over the 164 countries whose name is the same in both
// editions, the correlation of old and new 2024 scores is 0.94 overall, 0.73 for food and 0.41 for natural events
// (compared 2026-12-23). So a ranking for 2024 that mixes the two groups compares two methods, and each series says so.
// The other side of this list is COUNTRIES in updater/strategies/fetchers/etr.py.
export const ETR_2024_EDITION_ONLY: ReadonlySet<string> = new Set([
  "American Samoa", "Andorra", "Antigua and Barbuda", "Barbados", "Bermuda", "British Virgin Islands", "Cabo Verde",
  "Cayman Islands", "Dominica", "Faroe Islands", "French Polynesia", "Greenland", "Grenada", "Guam", "Isle of Man",
  "Liechtenstein", "Malta", "Marshall Islands", "Micronesia", "Nauru", "New Caledonia", "Northern Mariana Islands",
  "Palau", "Puerto Rico", "Saint Kitts and Nevis", "Saint Lucia", "Saint Vincent and the Grenadines", "Samoa",
  "San Marino", "Seychelles", "São Tomé and Príncipe", "Tonga", "Turks and Caicos Islands", "Tuvalu",
  "Virgin Islands, U.S.",
]);
export const ETR_ENDED_NOTE =
  "2024 edition, ended. This country is not in IEP's 2025 edition, which re-estimates every score with another " +
  "method. Do not compare or rank this value with countries that are in the 2025 edition. IEP's 2024 file states no " +
  "year: the date 2024 comes from its file name";
export const ETR_NOTE =
  "IEP re-estimates every score in each edition. 35 small states and territories are not in the 2025 edition and " +
  "keep their value of the 2024 edition, dated 2024. Do not rank them together with this series; their files say " +
  "\"2024 edition, ended\"";

// etr ids are shaped etr:ETR:<indicator>:<country name>.
export function etrNote(seriesId: string): string {
  return ETR_2024_EDITION_ONLY.has(seriesId.split(":").slice(3).join(":")) ? ETR_ENDED_NOTE : ETR_NOTE;
}

// The idb caveat itself, so the text the users see and the text the test checks are one string.
//
// MEASURED 2026-09-03 over the full store (tools/cost/idb_affected_series.py): 11,339 of 18,854
// idb series carry two or more DIFFERENT values on the same date, because the series key is
// indicator+country while the publisher also breaks the same indicator down by sex, area, age,
// quintile, education, ethnicity and survey. Those rows are different populations, not
// duplicates, and nothing in the CSV separates them.
export const IDB_CAVEAT =
  "rows are keyed by indicator and country only; the publisher also breaks these down by " +
  "sex, area, age, quintile, education and survey, so one date may carry several " +
  "different values that this file cannot tell apart";

// The bls note. A bls CSV has no period column. BLS puts averages beside the points of a series and gives them a period
// code (M13), no date; clients/python/econdl/_bls_ids.py keeps them out of a series that has finer values. A user who
// had them in an older download must be told. The page says the same (configs/series_metadata.yaml, bls). A table holds
// the averages under ids of their own, so it does not get this note.
export const BLS_NOTE =
  "BLS also publishes averages (period codes M13, Q05 and S01 to S03). They have no date at BLS, so a series with " +
  "monthly or quarterly values does not hold them here. bls:table:<survey>:other has them when the catalogue lists it.";

export function sourceCaveat(seriesId: string): string | null {
  const source = seriesId.split(":")[0];
  if (source === "idb") return IDB_CAVEAT;
  if (source === "etr") return etrNote(seriesId);
  if (source !== "bls" || seriesId.startsWith("bls:table:")) return null;
  return BLS_NOTE.replace("<survey>", seriesId.slice(4, 6).toLowerCase());        // the exact id, for example bls:table:cu:other
}
