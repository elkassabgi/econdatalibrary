// ---------------------------------------------------------------------------
// src/searchHints.ts  --  the usual series for a common question, shown above the search results.
//
// WHY (2026-12-23). The full-text index compares words and returns rows in catalogue order: no synonyms, no
// ranking, and most national series do not carry their country's name. Of 30 usual searches on the live site,
// "nonfarm payrolls", "UK house prices" and "Penn World Table TFP" found nothing, "Dutch inflation" found only
// Sint Maarten, and "M2 money supply" only Norway, although the library holds the usual series for most of them.
//
// This table answers only a query it knows WHOLE: once the country and filler words are taken away, the rest
// must be exactly one of the listed phrases. Anything else gets no suggestion. The ids are looked up by primary
// key (at most MAX_HINTS rows), so an id that the catalogue does not hold is simply not shown, and the
// ordinary results and their total are never changed.
// ---------------------------------------------------------------------------
import { words } from "./scopedSearch.ts";
import { COUNTRY_NAMES, FILLER, joinInitials } from "./searchQuery.ts";

export const MAX_HINTS = 5;

interface Hint {
  phrases: string[];
  /** ids for one named country; `*` is any other, with {c} = ISO3 */
  by?: Record<string, string[]>;
  /** ids when no country is named */
  none?: string[];
}
const WEO = (code: string) => `imf_weo:${code}:{c}`;
const FED_FUNDS = ["fed_board:H15:RIFSPFF_N.M", "fed_board:H15:RIFSPFF_N.D"];
const OIL = ["eia:PET.RBRTE.D", "eia:PET.RWTC.D"];
const M2 = ["fed_board:H6:M2.M"];
const PAYROLLS = ["bls:CES0000000001"];
const T10 = ["fed_board:H15:RIFLGFCY10_N.B", "fed_board:H15:RIFLGFCY10_N.M"];
const GAS = ["eia:NG.RNGWHHD.D"];
const FHFA = ["fhfa:hpi_master:traditional|purchase-only|monthly|USA"];
const IP = ["fed_board:G17:IP.B50001.S", "fed_board:G17:IP.B50001.N"];
const EXPORTS = ["worldbank_wdi:NE.EXP.GNFS.CD"];
const GINI = ["worldbank_wdi:SI.POV.GINI"];

/** Every id was read in the live catalogue on 2026-12-23. A template names a family of which one member was. */
export const HINTS: Hint[] = [
  { phrases: ["unemployment", "unemployed", "jobless"], by: { USA: ["bls:LNS14000000", WEO("LUR")], "*": [WEO("LUR")] } },
  { phrases: ["inflation", "cpi", "cpi inflation", "consumer price", "consumer prices", "consumer price index",
              "consumer price inflation", "price inflation"],
    by: { USA: ["bls:CUUR0000SA0", WEO("PCPIPCH")], NLD: ["cbs_nl:86141ENG", "cbs_nl:86144ENG", WEO("PCPIPCH")], "*": [WEO("PCPIPCH")] },
    none: ["worldbank_wdi:FP.CPI.TOTL"] },
  { phrases: ["gdp", "gross domestic product", "nominal gdp"],
    by: { "*": ["worldbank:NY.GDP.MKTP.CD:{c}", WEO("NGDPD")] }, none: ["worldbank_wdi:NY.GDP.MKTP.CD"] },
  { phrases: ["gdp growth", "real gdp growth", "economic growth"],
    by: { "*": [WEO("NGDP_RPCH")] }, none: ["worldbank_wdi:NY.GDP.MKTP.KD.ZG"] },
  { phrases: ["government debt", "public debt", "national debt", "government debt gdp", "public debt gdp", "debt gdp"],
    by: { "*": [WEO("GGXWDG_NGDP")] }, none: ["worldbank_wdi:GC.DOD.TOTL.GD.ZS"] },
  { phrases: ["population"], by: { "*": [WEO("LP")] }, none: ["worldbank_wdi:SP.POP.TOTL"] },
  { phrases: ["life expectancy", "life expectancy at birth"], by: { "*": ["undp_hdr:le:{c}"] }, none: ["worldbank_wdi:SP.DYN.LE00.IN"] },
  { phrases: ["co2 emissions", "co2", "carbon emissions"], by: { "*": ["edgar_jrc:EDGAR:CO2:{c}"] } },
  { phrases: ["tfp", "factor productivity", "penn world table tfp", "pwt tfp"],
    by: { "*": ["penn_world_table:rtfpna:{c}"] }, none: ["penn_world_table:rtfpna:USA"] },
  { phrases: ["gini", "gini index", "gini coefficient", "income inequality"], by: { "*": GINI }, none: GINI },
  { phrases: ["exports"], by: { "*": EXPORTS }, none: EXPORTS },
  { phrases: ["nonfarm payrolls", "nonfarm payroll", "nonfarm employment", "payrolls", "payroll employment"], by: { USA: PAYROLLS }, none: PAYROLLS },
  { phrases: ["m2", "m2 money supply", "m2 money stock", "money supply"], by: { USA: M2 }, none: M2 },
  { phrases: ["federal funds", "fed funds", "effective federal funds"], by: { USA: FED_FUNDS }, none: FED_FUNDS },
  { phrases: ["10 year treasury", "10 year treasury yield", "10 year treasury yields", "10 year yield",
              "10 year treasury constant maturity"], by: { USA: T10 }, none: T10 },
  { phrases: ["industrial production", "industrial production index"], by: { USA: IP } },
  { phrases: ["house price", "house prices", "house price index", "home prices"], by: { USA: FHFA } },
  { phrases: ["oil price", "oil prices", "crude oil price", "crude oil prices", "crude oil"], none: OIL },
  { phrases: ["brent", "brent oil price", "brent crude", "brent crude oil price"], none: ["eia:PET.RBRTE.D"] },
  { phrases: ["wti", "wti oil price", "wti crude", "wti crude oil price"], none: ["eia:PET.RWTC.D"] },
  { phrases: ["natural gas price", "natural gas prices", "henry hub", "henry hub natural gas price"], by: { USA: GAS }, none: GAS },
  { phrases: ["bank of england bank", "bank of england base", "bank of england interest", "bank of england policy"],
    by: { GBR: ["boe:IUDBEDR"] }, none: ["boe:IUDBEDR"] },
  { phrases: ["bank", "base"], by: { GBR: ["boe:IUDBEDR"] } },
];

const strip = (w: string[]) => w.filter((x) => !FILLER.has(x)).join(" ");
const BY_PHRASE = new Map<string, Hint>();
for (const h of HINTS) for (const p of h.phrases) BY_PHRASE.set(strip(words(p)), h);

/** The ids to suggest for q: [] unless q is, as a whole, a known phrase with at most one country. */
export function hintIds(q: string): string[] {
  let text = ` ${words(joinInitials(q)).join(" ")} `;
  const isos = new Set<string>();
  for (const [name, iso] of COUNTRY_NAMES) {
    if (text.includes(` ${name} `)) { isos.add(iso); text = text.replace(` ${name} `, " "); }
  }
  if (isos.size > 1) return []; // two countries: which one is a guess
  const hint = BY_PHRASE.get(strip(text.trim().split(/\s+/)));
  if (!hint) return [];
  const [iso] = isos;
  const ids = iso ? (hint.by?.[iso] ?? hint.by?.["*"] ?? []) : (hint.none ?? []);
  return ids.map((id) => id.replace("{c}", iso ?? "")).slice(0, MAX_HINTS);
}
