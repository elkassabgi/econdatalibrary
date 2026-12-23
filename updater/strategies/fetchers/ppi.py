"""S1/S5 fetcher — IEP Positive Peace Index (PPI).

CC BY-NC-SA 4.0 (Institute for Economics & Peace; granted to the Elkassabgi Data
Library for non-commercial re-hosting 2026-07-06). Single grouped parquet
clean_full/ppi/ppi.parquet, schema (series_key, obs_date, value),
series_key = "PPI:<indicator>:<country_name>" (annual, Dec-31).
Lower score = stronger positive peace.

THE 2026 EDITION (published 2026-09-22, years 2009..2024) HAS ANOTHER SHAPE AND OTHER NAMES than the 2023 edition
(years 2009..2022), from which our ids were built. Compared on 2026-12-23, all 75,306 points of the old file:
  * shape: one long sheet 'Data' with the columns geocode, geoname, region, year, pillar, variablename, value
    (the old file had one sheet per year, one column per indicator);
  * 12 of the 163 countries have another name (COUNTRY_NAMES), 2 of the 33 indicators too (INDICATOR_NAMES).
    Both are mapped to OUR published names. Without the maps those series would stop at 2022, and new ids that
    the catalogue does not hold would appear next to them;
  * 3 aggregates are new (Attitudes, Institutions, Structures). They are left out, and the pass says so, until the
    catalogue has rows for them: a series with no catalogue row cannot be reached by a user;
  * the HISTORY IS RE-ESTIMATED: of the same-name points about 4,500 are equal and about 61,000 differ. The
    direction of every indicator is the same (correlation over countries in 2022: 0.63 to 1.00, all positive). So
    the new edition must replace every year, never be appended to the old one - and an OLD edition must never be
    fetched after it: the merge lets the last file win. There is therefore no fallback to an older file: when IEP's
    upload list cannot be read the pass is `partial` and fetches nothing, and a file that ends before the store does
    is refused.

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

SOURCE = "ppi"
PINNED = "https://www.economicsandpeace.org/wp-content/uploads/2026/09/PPI-Public-Release-Data-2026.xlsx"
EDITION = r"PPI-Public-Release-Data-(20\d{2})(?:-\d+)?\.xlsx"

# publisher's name in the 2026 edition -> the name in our published ids
COUNTRY_NAMES = {
    "Bosnia and Herzegovina": "Bosnia & Herzegovina",
    "Cote d' Ivoire": "Côte d’Ivoire",
    "Czech Republic": "Czechia",
    "Democratic Republic of the Congo": "Congo - Kinshasa",
    "Kyrgyz Republic": "Kyrgyzstan",
    "Myanmar": "Myanmar (Burma)",
    "Palestine": "Palestinian Territories",
    "Republic of the Congo": "Congo - Brazzaville",
    "The Gambia": "Gambia",
    "Trinidad and Tobago": "Trinidad & Tobago",
    "Turkiye": "Turkey",
    "United States of America": "United States",
}
INDICATOR_NAMES = {
    "Positive_Peace_Index": "PPI_Overall_Score",
    "Freedom_to_trade_internationally": "Freedom_to_Trade_Internationally",
}
# our 33 published indicators (31 have the same name in both editions)
INDICATORS = frozenset("""
Acceptance_of_the_Rights_of_Others Control_of_corruption Education_and_income_inequality Equality_of_opportunity
Equitable_Distribution_of_Resources Exclusion_by_socio_economic_group Factionalised_elites
Financial_institutions_index Free_Flow_of_Information Freedom_of_the_press Freedom_to_Trade_Internationally
GDP_per_capita Gender_inequality Good_Relations_with_Neighbours Government_effectiveness
Government_openness_and_transparency Group_grievance Healthy_life_expectancy_HALE High_Levels_of_Human_Capital
Inequality_adjusted_life_expectancy International_tourism Law_to_support_equal_treatment_of_population_segments
Low_Levels_of_Corruption PPI_Overall_Score Public_sector_theft Quality_of_information Regulatory_quality
Researchers_in_R_D Rule_of_law Sound_Business_Environment
Telecom_infrastructure_index_internet_mobile_broadband Well_Functioning_Government
Youth_not_in_employment_education_or_training_NEET
""".split())
# our 163 published country names
COUNTRIES = frozenset("""
Afghanistan|Albania|Algeria|Angola|Argentina|Armenia|Australia|Austria|Azerbaijan|Bahrain|Bangladesh|Belarus|Belgium
Benin|Bhutan|Bolivia|Bosnia & Herzegovina|Botswana|Brazil|Bulgaria|Burkina Faso|Burundi|Cambodia|Cameroon|Canada
Central African Republic|Chad|Chile|China|Colombia|Congo - Brazzaville|Congo - Kinshasa|Costa Rica|Croatia|Cuba
Cyprus|Czechia|Côte d’Ivoire|Denmark|Djibouti|Dominican Republic|Ecuador|Egypt|El Salvador|Equatorial Guinea|Eritrea
Estonia|Eswatini|Ethiopia|Finland|France|Gabon|Gambia|Georgia|Germany|Ghana|Greece|Guatemala|Guinea|Guinea-Bissau
Guyana|Haiti|Honduras|Hungary|Iceland|India|Indonesia|Iran|Iraq|Ireland|Israel|Italy|Jamaica|Japan|Jordan|Kazakhstan
Kenya|Kosovo|Kuwait|Kyrgyzstan|Laos|Latvia|Lebanon|Lesotho|Liberia|Libya|Lithuania|Madagascar|Malawi|Malaysia|Mali
Mauritania|Mauritius|Mexico|Moldova|Mongolia|Montenegro|Morocco|Mozambique|Myanmar (Burma)|Namibia|Nepal|Netherlands
New Zealand|Nicaragua|Niger|Nigeria|North Korea|North Macedonia|Norway|Oman|Pakistan|Palestinian Territories|Panama
Papua New Guinea|Paraguay|Peru|Philippines|Poland|Portugal|Qatar|Romania|Russia|Rwanda|Saudi Arabia|Senegal|Serbia
Sierra Leone|Singapore|Slovakia|Slovenia|Somalia|South Africa|South Korea|South Sudan|Spain|Sri Lanka|Sudan|Sweden
Switzerland|Syria|Taiwan|Tajikistan|Tanzania|Thailand|Timor-Leste|Togo|Trinidad & Tobago|Tunisia|Turkey|Turkmenistan
Uganda|Ukraine|United Arab Emirates|United Kingdom|United States|Uruguay|Uzbekistan|Venezuela|Vietnam|Yemen|Zambia
Zimbabwe
""".strip().replace("\n", "|").split("|"))


def _slug(text):
    return re.sub(r"[^A-Za-z0-9]+", "_", str(text).strip()).strip("_")


def parse(xlsx_bytes):
    """The 'Data' sheet of the 2026 edition -> (keys, dates, vals) under our published names."""
    import openpyxl
    wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes), read_only=True, data_only=True)
    try:
        if "Data" not in wb.sheetnames:
            raise ValueError(f"PPI: no 'Data' sheet; sheets are {wb.sheetnames[:20]}")
        rows = wb["Data"].iter_rows(values_only=True)
        want = ("geoname", "year", "variablename", "value")
        cols = None
        for n, row in enumerate(rows):
            names = [str(c).strip().lower() if c is not None else "" for c in row]
            if all(w in names for w in want):
                cols = [names.index(w) for w in want]
                break
            if n > 50:
                break
        if cols is None:
            raise ValueError(f"PPI: no header row with the columns {want}")

        keys, dates, vals = [], [], []
        seen, countries, indicators, left_out = set(), set(), set(), {}
        for row in rows:
            country, year, name, v = (row[c] if c < len(row) else None for c in cols)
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
            key, day = f"PPI:{ind}:{country}", date(int(year), 12, 31)
            if (key, day) in seen:
                raise ValueError(f"PPI: {key} {day} is in the file twice")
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
        ("countries we do not publish", countries - COUNTRIES),
        ("indicators not in the file", INDICATORS - indicators)) if names]
    if problems:
        raise ValueError("PPI: the edition's names changed; map them first. " + "; ".join(problems))
    if left_out:
        print(f"[ppi] left out, no catalogue row yet: {left_out}", flush=True)
    return keys, dates, vals


def current_vintage(unit):
    return probe_newest(EDITION, PINNED)


def update(unit, since):
    return update_newest(SOURCE, EDITION, PINNED, parse)
