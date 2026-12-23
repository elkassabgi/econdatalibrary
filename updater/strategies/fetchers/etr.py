"""S1/S5 fetcher — IEP Ecological Threat Report (ETR).

CC BY-NC-SA 4.0 (Institute for Economics & Peace; granted to the Elkassabgi Data
Library for non-commercial re-hosting 2026-07-06). Single grouped parquet
clean_full/etr/etr.parquet, schema (series_key, obs_date, value),
series_key = "ETR:<indicator>:<country_name>" (annual, Dec-31).
Higher score = greater ecological threat, for every indicator (also the one IEP now calls "Food Security").

THE 2025 EDITION (published 2026-07-23, years 2019..2024) HAS ANOTHER SHAPE AND OTHER NAMES than the 2024 edition
(one value per country, with no year in the file), from which our ids were built. Compared on 2026-12-23:
  * shape: one long sheet 'ETR' with the columns geocode, sub_geocode, country, geoname, indicator, year, value.
    A national row has sub_geocode == geocode. The 93,750 subnational rows are left out: we publish countries;
  * 8 country names and 3 indicator names differ (COUNTRY_NAMES, INDICATOR_NAMES) and are mapped to our published
    names. "Demographic Presssure" (three s) is IEP's spelling;
  * it has 172 of our 207 countries. The other 35 (small states and territories) keep the one value that the 2024
    edition gave, which we date 2024. The two editions are not comparable, so every etr series says it to the user:
    etrNote in api/worker/src/seriesHeader.ts (CSV header and metadata). A new edition with another set of countries
    changes that list too (tests/test_etr_edition_2025.py compares them);
  * the scores are RE-ESTIMATED with another method: for the 164 same-name countries the mean absolute
    difference from the old value is 0.3 (overall) to 1.0 (natural events) on a scale of 1 to 5. No year of the
    new file reproduces the old values. So the new edition must replace, and an OLD edition must never be fetched
    after it (the merge lets the last file win): there is no fallback to an older file (_iep.update_newest).

A NAME THIS MODULE DOES NOT KNOW REFUSES THE PASS (ValueError -> structural; the store keeps its data): a country
that is missing, a country that is new, an indicator that is missing, or a repeated (series, year). An unknown
indicator is left out with a printed line.
"""
from __future__ import annotations
import html
import io
import re
from datetime import date

from ._iep import probe_newest, update_newest

SOURCE = "etr"
PINNED = "https://www.economicsandpeace.org/wp-content/uploads/2026/07/ETR-2025-Public-Release-Data.xlsx"
EDITION = r"ETR-(20\d{2})-Public-Release-Data(?:-\d+)?\.xlsx"

# publisher's name in the 2025 edition -> the name in our published ids
COUNTRY_NAMES = {
    "Bosnia & Herzegovina": "Bosnia and Herzegovina",
    "Congo - Brazzaville": "Republic of the Congo",
    "Congo - Kinshasa": "Democratic Republic of the Congo",
    "Côte d’Ivoire": "Côte d'Ivoire",
    "Myanmar (Burma)": "Myanmar",
    "Palestinian Territories": "Palestine",
    "Trinidad & Tobago": "Trinidad and Tobago",
    "Turkey": "Türkiye",
}
INDICATOR_NAMES = {
    "ETR_Score": "Overall_Score",
    "Food_Security": "Food_Insecurity",
    "Demographic_Presssure": "Demographic_Pressure",
}
INDICATORS = frozenset(("Overall_Score", "Food_Insecurity", "Impact_of_Natural_Events", "Demographic_Pressure",
                        "Water_Risk"))
# the 172 countries of the 2025 edition, under our published names
COUNTRIES = frozenset("""
Afghanistan|Albania|Algeria|Angola|Argentina|Armenia|Australia|Austria|Azerbaijan|Bahamas|Bahrain|Bangladesh|Belarus
Belgium|Belize|Benin|Bhutan|Bolivia|Bosnia and Herzegovina|Botswana|Brazil|Brunei|Bulgaria|Burkina Faso|Burundi
Cambodia|Cameroon|Canada|Central African Republic|Chad|Chile|China|Colombia|Comoros|Costa Rica|Croatia|Cuba|Cyprus
Czechia|Côte d'Ivoire|Democratic Republic of the Congo|Denmark|Djibouti|Dominican Republic|Ecuador|Egypt|El Salvador
Equatorial Guinea|Eritrea|Estonia|Eswatini|Ethiopia|Fiji|Finland|France|Gabon|Gambia|Georgia|Germany|Ghana|Greece
Guatemala|Guinea|Guinea-Bissau|Guyana|Haiti|Honduras|Hungary|Iceland|India|Indonesia|Iran|Iraq|Ireland|Israel|Italy
Jamaica|Japan|Jordan|Kazakhstan|Kenya|Kosovo|Kuwait|Kyrgyzstan|Laos|Latvia|Lebanon|Lesotho|Liberia|Libya|Lithuania
Luxembourg|Madagascar|Malawi|Malaysia|Mali|Mauritania|Mauritius|Mexico|Moldova|Mongolia|Montenegro|Morocco
Mozambique|Myanmar|Namibia|Nepal|Netherlands|New Zealand|Nicaragua|Niger|Nigeria|North Korea|North Macedonia|Norway
Oman|Pakistan|Palestine|Panama|Papua New Guinea|Paraguay|Peru|Philippines|Poland|Portugal|Qatar
Republic of the Congo|Romania|Russia|Rwanda|Saudi Arabia|Senegal|Serbia|Sierra Leone|Singapore|Slovakia|Slovenia
Solomon Islands|Somalia|South Africa|South Korea|South Sudan|Spain|Sri Lanka|Sudan|Suriname|Sweden|Switzerland|Syria
Taiwan|Tajikistan|Tanzania|Thailand|Timor-Leste|Togo|Trinidad and Tobago|Tunisia|Turkmenistan|Türkiye|Uganda|Ukraine
United Arab Emirates|United Kingdom|United States|Uruguay|Uzbekistan|Vanuatu|Venezuela|Vietnam|Yemen|Zambia|Zimbabwe
""".strip().replace("\n", "|").split("|"))


def _slug(text):
    return re.sub(r"[^A-Za-z0-9]+", "_", str(text).strip()).strip("_")


def parse(xlsx_bytes):
    """The national rows of the 'ETR' sheet (2025 edition) -> (keys, dates, vals) under our published names."""
    import openpyxl
    wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes), read_only=True, data_only=True)
    try:
        if "ETR" not in wb.sheetnames:
            raise ValueError(f"ETR: no 'ETR' sheet; sheets are {wb.sheetnames[:20]}")
        rows = wb["ETR"].iter_rows(values_only=True)
        want = ("geocode", "sub_geocode", "country", "indicator", "year", "value")
        cols = None
        for n, row in enumerate(rows):
            names = [str(c).strip().lower() if c is not None else "" for c in row]
            if all(w in names for w in want):
                cols = [names.index(w) for w in want]
                break
            if n > 50:
                break
        if cols is None:
            raise ValueError(f"ETR: no header row with the columns {want}")

        keys, dates, vals = [], [], []
        seen, countries, indicators, left_out = set(), set(), set(), {}
        for row in rows:
            geo, sub, country, name, year, v = (row[c] if c < len(row) else None for c in cols)
            if geo is None or geo != sub:
                continue                                    # a subnational row
            if country is None or year is None or name is None:
                continue
            if v is None or isinstance(v, bool) or not isinstance(v, (int, float)):
                continue
            ind = _slug(html.unescape(str(name)))
            ind = INDICATOR_NAMES.get(ind, ind)
            if ind not in INDICATORS:
                left_out[ind] = left_out.get(ind, 0) + 1
                continue
            country = html.unescape(str(country)).strip()
            country = COUNTRY_NAMES.get(country, country)
            key, day = f"ETR:{ind}:{country}", date(int(year), 12, 31)
            if (key, day) in seen:
                raise ValueError(f"ETR: {key} {day} is in the file twice")
            seen.add((key, day))
            countries.add(country)
            indicators.add(ind)
            keys.append(key)
            dates.append(day)
            vals.append(float(v))
    finally:
        wb.close()

    problems = [f"{what}: {sorted(names)[:8]}" for what, names in (
        ("countries not in the file", COUNTRIES - countries),
        ("countries not known", countries - COUNTRIES),
        ("indicators not in the file", INDICATORS - indicators)) if names]
    if problems:
        raise ValueError("ETR: the edition's names changed; map them first. " + "; ".join(problems))
    if left_out:
        print(f"[etr] left out, no catalogue row yet: {left_out}", flush=True)
    return keys, dates, vals


def current_vintage(unit):
    return probe_newest(EDITION, PINNED)


def update(unit, since):
    return update_newest(SOURCE, EDITION, PINNED, parse)
