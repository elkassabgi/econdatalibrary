"""Four BEA data sets whose old series key left something out: InputOutput, ITA, MNE and six yearly tables of GDPbyIndustry.
Turns BEA's answers into rows and names; no network and no disk here.

THE NEW KEYS. The first part is the data set, the next parts name the file, so one file has a series:

    InputOutput:T<table>:<row>|<column>                            InputOutput:T56:21|21           was  21|21
    ITA:<A, QSA or QNSA>:<indicator>:<area>                        ITA:A:BalGds:China              was  BalGds:China
    MNE:<direction>:<classification>:<series>:<row>:<column>       MNE:inward:Country:22:100:0000  was  22:100:0000
    MNE:inward:<...byType>:<series>:<row>:<group>:<column>         the group is ColumnGParentCode: first-year or planned, ...
    GDPbyIndustry:T<table>:<industry>:<row>:A                      ...:T6:11:gross-operating-surplus:A   was  T6:11:A

<row> of MNE is BEA's code. A row without a code has its name, 'other-chemicals'. A code that BEA gives to two rows of one
answer has both, '5221-banks': those codes are listed in NAMED, and a new one stops the table, because it would change ids.
The other tables of GDPbyIndustry have one row for an industry; their keys were right and stay.

TWELVE MNE FILES. BEA answered the direction "parent" with the outward tables, StatebyCountryofUBO with all tables of the
direction, and countryofUBObyType with CountrybyType (counted 2026-12-24: no row of these ten files is missing in the twelve).

A cell is read by jobs/ingest_bea_full.cell. A key without one number gives no series."""
from __future__ import annotations

import re
from typing import NamedTuple

import pyarrow as pa

from core.bea_regional import BadTable, clean


class File(NamedTuple):
    """One stored file of the four sets: clean_full/bea/<folder>/<stem>.parquet; its keys begin with <prefix>:"""
    folder: str
    stem: str
    prefix: str


IO_TABLES = ("56", "57", "58", "59", "60", "61", "258", "259", "261", "262")
ITA_FREQ = {"A": "yearly", "QSA": "quarterly, seasonally adjusted", "QNSA": "quarterly, not seasonally adjusted"}
MNE_FILES = (("inward", "Country"), ("inward", "CountryByIndustry"), ("inward", "CountryofUBO"), ("inward", "CountryofUBObyIndustry"),
             ("inward", "CountrybyType"), ("inward", "Industry"), ("inward", "IndustrybyType"), ("inward", "StatebyType"),
             ("inward", "TypeofExpenditure"), ("outward", "Country"), ("outward", "CountryByIndustry"), ("outward", "Industry"))
MNE_COPIES = ("inward_StatebyCountryofUBO", "inward_countryofUBObyType", "outward_StatebyCountryofUBO", "parent_Country",
              "parent_CountryByIndustry", "parent_CountryofUBO", "parent_CountryofUBObyIndustry", "parent_Industry",
              "parent_IndustryofSales", "parent_StatebyCountryofUBO")
GDP_TABLES = {"6": "Billions of dollars", "7": "Percent", "25": "Billions of dollars", "26": "Percent",
              "29": "Percentage points", "30": "Percentage points"}
FILES = {**{f"InputOutput.T{t}": File("InputOutput", f"T{t}", f"InputOutput:T{t}") for t in IO_TABLES},
         **{f"ITA.{f}": File("ITA", f"all_freq{f}", f"ITA:{f}") for f in ITA_FREQ},
         **{f"MNE.{d}_{c}": File("MNE", f"{d}_{c}", f"MNE:{d}:{c}") for d, c in MNE_FILES},
         "GDPbyIndustry.components_freqA": File("GDPbyIndustry", "components_freqA", "GDPbyIndustry")}
# {file: the codes that two rows of one answer have}: from the stored lines of all years and BEA's answer for 2023. See twice()
NAMED: dict = {"MNE.inward_Industry": ("4420", "4431", "5221", "5512", "5600"),
               "MNE.outward_Industry": ("5221", "5224", "5512", "5513", "5600")}

_CLASS = {"Country": "by country", "CountryByIndustry": "by country and industry", "CountryofUBO": "by country of the ultimate owner",
          "CountryofUBObyIndustry": "by country of the ultimate owner and industry", "CountrybyType": "new investment, by country and type",
          "Industry": "by industry", "IndustrybyType": "new investment, by industry and type",
          "StatebyType": "new investment, by state and type", "TypeofExpenditure": "new investment, by type of expenditure"}
_WAY = {"inward": "foreign direct investment in the United States", "outward": "U.S. direct investment abroad"}
_KEYS = [(re.compile(r"(InputOutput):(T[0-9]+):[^:]+"), "{0}/{1}"), (re.compile(r"(ITA):(A|QSA|QNSA):[^:]+:[^:]+"), "{0}/all_freq{1}"),
         (re.compile(r"(MNE):([a-z]+:[A-Za-z]+):.+"), "{0}/{1}"), (re.compile(r"(GDPbyIndustry):T[0-9]+:[^:]+:[^:]+:A"), "{0}/components_freqA")]


def file_of(key: str) -> "str | None":
    """'<folder>/<stem>' of the file that holds this new key; None when it is no key of these four."""
    for form, to in _KEYS:
        m = form.fullmatch(key)
        if m:
            return to.format(*(g.replace(":", "_") for g in m.groups()))
    return None


def slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", clean(name).lower()).strip("-")


def _text(row: dict, *fields) -> str:
    """The first of the fields that is not blank."""
    return next((s for s in (str(row.get(f) or "").strip() for f in fields) if s), "")


def _need(value: str, what: str) -> str:
    if not value or ":" in value:
        raise BadTable(f"{what} is {value!r}")
    return value


def twice(rows) -> list:
    """The codes that two rows with different names have in one series, column and year."""
    seen, out = {}, set()
    for r in rows:
        code = _text(r, "RowCode")
        k = (r.get("SeriesID"), code, _text(r, "ColumnGParentCode"), _text(r, "ColumnCode", "Column"), r.get("Year"))
        if code and seen.setdefault(k, clean(_text(r, "Row"))) != clean(_text(r, "Row")):
            out.add(code)
    return sorted(out)


def _inputoutput(name: str, r: dict, words: dict) -> tuple:
    t = name[len("InputOutput.T"):]
    if _text(r, "TableID") not in ("", t):
        raise BadTable(f"{name}: a row of table {r.get('TableID')!r}")
    a, b = (_need(_text(r, f"{x}Code", f"{x}Descr"), f"{name}: the {x}") for x in ("Row", "Col"))
    title = words["InputOutput"][t]
    return (f"{a}|{b}", f"{a}|{b}", f"{clean(_text(r, 'RowDescr', 'RowCode'))} × {clean(_text(r, 'ColDescr', 'ColCode'))} ({title}, T{t})",
            "Ratio" if "requirements" in title.lower() else "Millions of dollars", None, {"table": f"T{t}", "row": a, "column": b})


def _ita(name: str, r: dict, words: dict) -> tuple:
    f = name[len("ITA."):]
    if _text(r, "Frequency") not in ("", f):
        raise BadTable(f"{name}: a row with the frequency {r.get('Frequency')!r}")
    ind, area = _need(_text(r, "Indicator"), f"{name}: the indicator"), _need(_text(r, "AreaOrCountry"), f"{name}: the area")
    unit, mult = _text(r, "CL_UNIT"), _text(r, "UNIT_MULT")
    where = words["Area"].get(area, area)
    return (f"{ind}:{area}", f"{ind}:{area}", f"{words['Indicator'][ind]}, {where} ({ITA_FREQ[f]})",
            "Millions of dollars" if unit.upper() in ("USD", "US DOLLARS", "DOLLARS") and mult == "6" else f"{unit} x 10^{mult or '0'}" if unit else None,
            where, {"indicator": ind, "area": area, "frequency": f, **({"time_series_id": _text(r, "TimeSeriesId")} if _text(r, "TimeSeriesId") else {})})


def _mne(name: str, r: dict, words: dict) -> tuple:
    way, kind = name[len("MNE."):].split("_", 1)
    if _text(r, "DirectionOfInvestment").lower() not in ("", way) or _text(r, "Classification").lower() not in ("", kind.lower()):
        raise BadTable(f"{name}: a row of {r.get('DirectionOfInvestment')!r} {r.get('Classification')!r}")
    series, code, row = _need(_text(r, "SeriesID"), f"{name}: the series"), _text(r, "RowCode"), clean(_text(r, "Row"))
    at = _need("-".join(x for x in (code, slug(row) if not code or code in NAMED.get(name, ()) else "") if x), f"{name}: the row")
    col, group = _need(_text(r, "ColumnCode", "Column"), f"{name}: the column"), _text(r, "ColumnGParentCode")
    typed = kind.endswith("byType")
    if not typed and group not in ("", "0"):
        raise BadTable(f"{name}: a column with a group, {group!r}: the key has no place for it")
    tail = f"{_need(group, f'{name}: the group of the column')}:{col}" if typed else col
    over = [clean(_text(r, f)) for f in ("Column", "ColumnParent", "ColumnGParent")]
    says = ", ".join(x for i, x in enumerate(over) if x and x != "None" and x not in over[:i])
    unit = " ".join(_text(r, "TableScale").split()).capitalize() or None
    old = f"{r.get('SeriesID')}:{r.get('RowCode') or r.get('Row') or ''}:{r.get('ColumnCode') or r.get('Column') or ''}"
    return (f"{series}:{at}:{tail}", old, f"{clean(_text(r, 'SeriesName'))}: {row}; {says} ({_WAY[way]}, {_CLASS[kind]})", unit, None,
            {"direction": way, "classification": kind, "series": series, "row": at, "column": tail})


def _gdp(name: str, r: dict, words: dict) -> tuple:
    t, ind = _text(r, "TableID"), _need(_text(r, "Industry"), f"{name}: the industry")
    if t not in GDP_TABLES or _text(r, "Frequency") not in ("", "A"):
        raise BadTable(f"{name}: a row of table {t!r}, {r.get('Frequency')!r}")
    row, industry = clean(_text(r, "IndustrYDescription", "IndustryDescription")), clean(words["Industry"].get(ind, ""))
    at = "total" if row and row.lower() == industry.lower() else _need(slug(row), f"{name}: the row of {ind}")
    return (f"T{t}:{ind}:{at}:A", f"T{t}:{ind}:A", f"{industry or ind}: {'total' if at == 'total' else row} ({words['GDPbyIndustry'][t]}, yearly)",
            GDP_TABLES[t], None, {"table": f"T{t}", "industry": ind, "row": at})


_READ = {"InputOutput": _inputoutput, "ITA": _ita, "MNE": _mne, "GDPbyIndustry": _gdp}


def build(name: str, rows, cell, pdate, words: dict) -> dict:
    """{rows, names, old, renamed, only_marks} of one file.

    rows        series_key, obs_date, value, value_note, sorted
    names       series_key, title, unit, geography, metadata (a dict); one for each key in rows. Of two wordings the one of the newest year
    old         {new key: old key}
    renamed     the keys whose name changed from year to year
    only_marks  the keys without one number: no series"""
    x = FILES[name]
    rows = list(rows)
    if x.folder == "MNE":
        new = [c for c in twice(rows) if c not in NAMED.get(name, ())]
        if new:
            raise BadTable(f"{name}: two rows have the same code, and NAMED does not say so: {new}")
    read, got, called, old, renamed = _READ[x.folder], {}, {}, {}, set()
    for r in rows:
        key, was, title, unit, geography, meta = read(name, r, words)
        key = f"{x.prefix}:{key}"
        day = pdate(_text(r, "TimePeriod", "Year"))
        if day is None:
            raise BadTable(f"{key}: the period is {r.get('TimePeriod')!r} {r.get('Year')!r}")
        value, note = cell(r, "DataValueUnformatted") if x.folder == "MNE" else cell(r)
        if value is None and note is None:
            continue                                     # BEA printed nothing at all
        if got.setdefault((key, day), (value, note)) != (value, note):
            raise BadTable(f"{key} {day}: two values, {got[key, day]} and {(value, note)}")
        if old.setdefault(key, was) != was:
            raise BadTable(f"{key}: from two old names, {old[key]} and {was}")
        now = (title, unit, geography, meta)
        if key not in called or day >= called[key][0]:
            if key in called and called[key][1][:3] != now[:3]:
                renamed.add(key)
            called[key] = (day, now)
        elif called[key][1][:3] != now[:3]:
            renamed.add(key)
    shown = {k for (k, _), (v, _) in got.items() if v is not None}
    if not shown:
        raise BadTable(f"{name}: no number")
    out = [(k, d, v, n) for (k, d), (v, n) in sorted(got.items(), key=lambda i: i[0]) if k in shown]
    return {"rows": pa.table({"series_key": pa.array([r[0] for r in out], pa.string()), "obs_date": pa.array([r[1] for r in out], pa.date32()),
                              "value": pa.array([r[2] for r in out], pa.float64()), "value_note": pa.array([r[3] for r in out], pa.string())}),
            "names": [(k, *called[k][1]) for k in sorted(shown)], "old": {k: old[k] for k in shown}, "renamed": sorted(renamed & shown),
            "only_marks": sorted({k for k, _ in got} - shown)}
