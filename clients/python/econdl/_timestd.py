"""Standard time columns next to ``obs_date`` (opt-in; nothing calls this module by itself).

``obs_date`` is one date per observation. Some sources store the first day of the period and some the last, so
2020 is ``2020-01-01`` in one series and ``2020-12-31`` in another, and a join on ``obs_date`` finds no common
row. :func:`time_standard` adds the first and last day of the period; :func:`join_periods` joins on them.

A period that is not known stays empty and ``time_reason`` says why. The answer is per SERIES, never per source.
``time_basis`` says where it comes from:

``declared``  the publisher states the frequency of this series (in its key, or for the whole data set) and the
              place of the date in the period is in the reviewed table ``_timerules``; the dates fit both
``user``      the caller stated the rule or the frequency
``inferred``  the frequency was read from the gaps between the dates. Dates cannot show every fact (a quarterly
              series with first quarters only looks annual; a school year and a moving three-year average can have
              the dates of a calendar year), so :func:`join_periods` refuses this basis unless the caller asks for it.

``declared`` is about the frequency and the place of the date. Where the publisher's year is known to be a financial, a
school or a farm year for some of its series, an annual row gets no period (``year_can_be_a_..._year``) without a rule
of the caller.

A reason that starts with ``no_valid_period`` is stronger than "not known": the stored date itself is wrong, or it
is only a part of the time of the observation. No rule of the caller turns it into a period.
"""
from __future__ import annotations

import datetime as dt
import json
import math
import re
import warnings
from calendar import monthrange
from dataclasses import dataclass
from functools import lru_cache
from typing import Iterable, Mapping

import pandas as pd

from ._timerules import (DECLARED, END, ID_FREQUENCY, KEY_FREQUENCY, KEY_MONTH, KEY_QUARTER, KEY_YEAR,
                         OTHER_YEAR_TABLES, OTHER_YEARS, PERIOD_NOT_STATED, SERIES_FREQUENCY, SERIES_KEYS,
                         SHARED_YEAR_END, SOURCE_FREQUENCY, START, SEVERAL_YEAR_TABLES, TWELVE_MONTH_TABLES,
                         YEAR_END_SUB_START)
from ._wrongdates import DATE_RULE, WRONG_DATES

TIME_COLUMNS = ["period_start", "period_end", "frequency", "time_stamp", "time_basis", "time_reason", "future",
                "not_ended"]
BASES = ("declared", "user", "inferred")

MONTHS = {"monthly": 1, "quarterly": 3, "half-yearly": 6, "annual": 12}
_BY_MONTHS = {v: k for k, v in MONTHS.items()}
FREQUENCIES = ("daily", "weekly", *MONTHS)
_ALIASES = {"D": "daily", "B": "daily", "W": "weekly", "M": "monthly", "Q": "quarterly", "S": "half-yearly",
            "H": "half-yearly", "A": "annual", "Y": "annual"}
# Real projections run to 2150; 9998, 9999 and 3001 are publisher codes, not years.
_MAX_YEAR = 2200
_DAY = dt.timedelta(days=1)
_SOURCES = frozenset(DECLARED) | frozenset(WRONG_DATES)
_WRONG = {s: frozenset(map(str.lower, names)) for s, names in WRONG_DATES.items()}
_WRONG_ANY = frozenset().union(*_WRONG.values())
_LISTED = {s: {i: code for code, ids in d.items() for i in ids.split()} for s, d in SERIES_FREQUENCY.items()}
_KNOWN_WRONG = f"no_valid_period_known_wrong_date (list of {DATE_RULE})"


class TimeStandardError(ValueError):
    """A join on periods was refused. The message names the series and the reason."""


@dataclass(frozen=True)
class TimeRule:
    """A rule the caller states for a series or a source.

    ``stamp``: ``"start"`` = obs_date is the first day of the period; ``"end"`` = the last day;
    ``"within"`` = the period is the CALENDAR period (year, quarter, month, ISO week) that contains obs_date.
    A fiscal year that ends on 30 June and is stored as 30 June is ``TimeRule("annual", "end")``.
    A mid-year population stored as 1 July is ``TimeRule("annual", "within")``.
    """
    frequency: str
    stamp: str

    def __post_init__(self):
        object.__setattr__(self, "frequency", _freq_word(self.frequency))
        if self.stamp not in ("start", "end", "within"):
            raise ValueError(f"stamp must be 'start', 'end' or 'within', not {self.stamp!r}")


def _freq_word(f) -> str:
    """The word for a frequency that the user states."""
    if str(f).strip().upper() == "B":
        raise ValueError("the letter B is a business day for some publishers and two months for others (INSEE); write "
                         "\"daily\" when the values are daily. There is no word for two-monthly series")
    w = _ALIASES.get(str(f).strip().upper(), str(f).strip().lower())
    if w not in FREQUENCIES:
        raise ValueError(f"unknown frequency {f!r}; use one of {', '.join(FREQUENCIES)}")
    return w


# --- spans -------------------------------------------------------------------------------------------------

def _add_months(d: dt.date, n: int) -> dt.date:
    """``d`` must be day 1."""
    m = d.year * 12 + d.month - 1 + n
    return dt.date(m // 12, m % 12 + 1, 1)


def _is_month_end(d: dt.date) -> bool:
    return d.day == monthrange(d.year, d.month)[1]


def _span(d: dt.date, freq: str, stamp: str) -> tuple[dt.date, dt.date] | None:
    """(first day, last day) of the period, or None when the label does not fit the stamp."""
    if freq == "daily":
        return d, d
    if freq == "weekly":
        first = {"start": d, "end": d - 6 * _DAY, "within": d - d.weekday() * _DAY}[stamp]
        return first, first + 6 * _DAY
    u = MONTHS[freq]
    if stamp == "within":
        first = dt.date(d.year, (d.month - 1) // u * u + 1, 1)
    elif stamp == "start":
        if d.day != 1:
            return None
        first = d
    else:
        if not _is_month_end(d):
            return None
        first = _add_months(d.replace(day=1), 1 - u)
    return first, _add_months(first, u) - _DAY


# --- the catalogue id of a downloaded row ------------------------------------------------------------------

_TAG = "econdl_row_tables"
# Their rows do not name the table (cbs_nl, eurostat) or do not state the frequency (ilostat).
_TAGGED = ("cbs_nl", "eurostat", "ilostat")
# "cbs_nl:37450@2026-12-23b": the download said by which date rule its file was made.
_WITH_RULE = re.compile(r"(cbs_nl:.+)@([0-9]{4}-[0-9]{2}-[0-9]{2}[a-z]?)", re.S)


class _RowTables(dict):
    """{series_id of a row: the catalogue ids it was downloaded under}. pandas deep-copies ``attrs`` in every
    operation; this map never changes after it is made, so a copy is the map itself."""

    def __deepcopy__(self, memo):
        return self


def tag_rows(part: pd.DataFrame, catalog_ids, date_rules: Mapping[str, str] | None = None) -> pd.DataFrame:
    """Keep the catalogue id(s) that a downloaded part was asked for, where the rows alone do not say enough.

    ``date_rules``: {catalogue id: the date rule that made its file}, as the download said it."""
    ids = []
    for s in [catalog_ids] if isinstance(catalog_ids, str) else catalog_ids:
        if s.split(":", 1)[0] in _TAGGED:
            told = f"{s}@{(date_rules or {}).get(s)}"
            ids.append(told if _WITH_RULE.fullmatch(told) else s)
    if ids:
        part.attrs[_TAG] = _RowTables(dict.fromkeys(part["series_id"].unique(), tuple(ids)))
    return part


def date_rules(tidy: pd.DataFrame) -> dict[str, str]:
    """{catalogue id: date rule} for the downloads that said it. A bundle keeps it for ``pull()``."""
    found = (_WITH_RULE.fullmatch(c) for ids in set(tidy.attrs.get(_TAG, {}).values()) for c in ids)
    return {m.group(1): m.group(2) for m in found if m}


def merge_tags(tidy: pd.DataFrame, parts: Iterable[pd.DataFrame]) -> pd.DataFrame:
    """Put the tags of the parts on the frame made of them (pandas drops them when the parts differ)."""
    seen: dict = {}
    for p in parts:
        for row, ids in p.attrs.get(_TAG, {}).items():
            seen[row] = tuple(dict.fromkeys(seen.get(row, ()) + ids))
    tidy.attrs.pop(_TAG, None)
    if seen:
        tidy.attrs[_TAG] = _RowTables(seen)
    return tidy


# --- what the key says -------------------------------------------------------------------------------------

_CBS_TABLE = re.compile(r"\d{4,5}[A-Za-z]*(:|$)")
_YEAR_VALUE = re.compile(r"(\d{4})([MQKHW\-]?\d{1,2})?", re.I)
_ID_SUFFIX = re.compile(r"_([A-Z])$")


@lru_cache(maxsize=64)
def _split_ids(catalog_ids: tuple) -> tuple[tuple, tuple]:
    """(the ids without the date rule, for each id (its pieces in lower case, was it made by the repaired rule?))."""
    bare, facts = [], []
    for c in catalog_ids:
        m = _WITH_RULE.fullmatch(c)
        bare.append(m.group(1) if m else c)
        facts.append((frozenset(bare[-1].split("@")[0].lower().split(":")), bool(m) and m.group(2) >= DATE_RULE))
    return tuple(bare), tuple(facts)


@lru_cache(maxsize=64)
def _id_codes(source: str, ids: tuple) -> frozenset:
    """The frequency letter at the end of the indicator: ilostat:CPI_NCYR_COI_RT_M#x -> M."""
    stems = (c.removeprefix(f"{source}:").split(":", 1)[0].split("#", 1)[0] for c in ids)
    return frozenset(m.group(1) for m in map(_ID_SUFFIX.search, stems) if m)


def _known_wrong(source: str | None, series_id: str, id_facts: tuple) -> str:
    """"all", "some" (the row is in several tables and not all are wrong), "table?" (the table is not named, so no date
    is safe) or "". A table of the list is right when its file was made by the date rule that repairs it."""
    names = _WRONG.get(source, frozenset()) if source else _WRONG_ANY
    wrong = [not repaired and not names.isdisjoint(pieces) for pieces, repaired in id_facts]
    if any(wrong):
        return "all" if all(wrong) else "some"
    if not any(repaired for _, repaired in id_facts) and not names.isdisjoint(series_id.lower().split(":")):
        return "all"
    if source == "cbs_nl" and not id_facts and not _CBS_TABLE.match(series_id.removeprefix("cbs_nl:")):
        return "table?"
    return ""


@lru_cache(maxsize=256)
def _table_names(source: str, ids: tuple) -> frozenset:
    """eurostat:educ_uoe_enra02 -> educ_uoe_enra02. An id that names no table gives nothing."""
    cut = [c.removeprefix(f"{source}:").split(":", 1)[0].lower() for c in ids if c.startswith(f"{source}:")]
    return frozenset(c for c in cut if c and "=" not in c)


def _other_year(source: str | None, series_id: str, catalog_ids: tuple) -> str:
    """Why an annual row of this series is not surely January to December, or ""."""
    if source in OTHER_YEARS:
        return f"year_can_be_a_{OTHER_YEARS[source]}_year"
    if source not in OTHER_YEAR_TABLES:
        return ""
    names = _table_names(source, catalog_ids or (series_id,))
    if not names:
        return "table_not_named_year_can_be_another_year"
    kinds = {next((k for k, p in OTHER_YEAR_TABLES[source].items() if re.search(p, name)), "") for name in names}
    if len(kinds) > 1:
        return "table_not_certain"
    kind = kinds.pop()
    return f"year_can_be_a_{kind}_year" if kind else ""


def _key_axes(series_id: str) -> tuple[set[int], str]:
    """(years of a time dimension inside the key, "month" or "quarter" when the key holds a part of the year)."""
    years, part = set(), ""
    if "=" in series_id:
        for piece in series_id.split(":"):
            name, eq, val = piece.partition("=")
            name = name.strip().lower()
            if not eq:
                continue
            if name in KEY_YEAR:
                m = _YEAR_VALUE.fullmatch(val.strip())
                if m and 1000 <= int(m.group(1)) < _MAX_YEAR:
                    years.add(int(m.group(1)))
            elif name in KEY_MONTH:
                part = "month"
            elif name in KEY_QUARTER:
                part = part or "quarter"
    return years, part


def _listed_codes(source: str, series_id: str, catalog_ids: tuple) -> set:
    """The frequency codes of the list for one row. The row's own id or key decides. Only when it says nothing do the ids
    of the download count, and then every one must be in the list: the row can be from any of them."""
    codes, own = _LISTED[source], series_id.removeprefix(f"{source}:")
    for name, key in SERIES_KEYS.get(source, {}).items():
        before, after = key.split("*")
        if own.startswith(before) and own.endswith(after) and len(own) > len(before) + len(after):
            own = f"{name}:{own[len(before):len(own) - len(after)]}"
            return {codes[own]} if own in codes else set()
    if own in codes:
        return {codes[own]}
    told = {codes.get(c.removeprefix(f"{source}:")) for c in catalog_ids}
    return set() if None in told else told


def _stated(source: str | None, series_id: str, catalog_ids: tuple) -> str | None:
    """The frequency that the publisher states for this series: a word, "?" when it cannot be used, or None."""
    if source in SOURCE_FREQUENCY:
        return SOURCE_FREQUENCY[source]
    codes = set()
    if source in ID_FREQUENCY:
        codes = _id_codes(source, (series_id,)) | _id_codes(source, catalog_ids)
    elif source in SERIES_FREQUENCY:
        codes = _listed_codes(source, series_id, catalog_ids)
    elif source in KEY_FREQUENCY:
        place = KEY_FREQUENCY[source]
        text = series_id.removeprefix(f"{source}:")
        if place == "freq":
            codes = {p[5:].strip().upper() for p in text.split(":") if p[:5].lower() == "freq="}
        else:
            parts = re.split(r"[:.]", text)
            if -len(parts) <= place < len(parts) and re.fullmatch("[A-Z]", parts[place]):
                codes = {parts[place]}
    if not codes:
        return None
    words = {_ALIASES.get(c, "?") for c in codes}
    return words.pop() if len(words) == 1 else "?"


# --- one series --------------------------------------------------------------------------------------------

def _month_index(dates: list[dt.date]) -> list[int]:
    return [d.year * 12 + d.month - 1 for d in dates]


def _looks_daily(gaps: list[int]) -> bool:
    n = len(gaps)
    return n >= 5 and sorted(gaps)[n // 2] == 1 and sum(g <= 5 for g in gaps) >= 0.9 * n


def _has_run(gaps: list[int], unit: int) -> bool:
    """Three or more equal gaps in a row that are longer than the unit: part of the series is coarser."""
    run, prev = 0, None
    for g in gaps:
        run = run + 1 if g == prev else 1
        prev = g
        if g > unit and run >= 3:
            return True
    return False


def _week_stamp(dates: list[dt.date], family: str | None) -> str | None:
    if family in (YEAR_END_SUB_START, START, SHARED_YEAR_END) and dates[0].weekday() == 0:
        return "start"
    if family == END and dates[0].weekday() == 6:
        return "end"
    return None


def _check(dates: list[dt.date], family: str | None, freq: str, basis: str) -> dict:
    """The frequency is stated. Every date must fit it, or the series gets no period."""
    def all_of(freq, stamp, basis, reason, ds=dates):
        return {d: (freq, stamp, basis, reason) for d in ds}

    if freq == "daily":
        return all_of("daily", "date", basis, "")
    if freq == "weekly":
        if any((b - a).days % 7 for a, b in zip(dates, dates[1:])):
            return all_of(None, None, None, "frequency_conflict")
        stamp = _week_stamp(dates, family)
        return all_of("weekly", stamp, basis, "" if stamp else "week_first_day_not_known")
    out: dict = {}
    if family in (YEAR_END_SUB_START, SHARED_YEAR_END):
        year_end = [d for d in dates if (d.month, d.day) == (12, 31)]
        if freq == "annual":
            if len(year_end) != len(dates):
                return all_of(None, None, None, "date_does_not_fit_the_declared_rule")
            if family == SHARED_YEAR_END:
                return all_of("annual", None, basis, "school_year_has_the_same_date")
            return all_of("annual", "end", basis, "")
        if year_end and basis == "user":
            # The caller stated months; a yearly average in the same series (bls) is not one of them.
            out = all_of(None, None, None, "date_does_not_fit_the_declared_rule", year_end)
            dates = [d for d in dates if d not in out]
            if not dates:
                return out
        stamp = "start"
    elif family:
        stamp = "start" if family == START else "end"
    elif all(d.day == 1 for d in dates):
        stamp = "start"
    elif all(map(_is_month_end, dates)):
        stamp = "end"
    else:
        return all_of(None, None, None, "frequency_conflict")
    if not all(d.day == 1 if stamp == "start" else _is_month_end(d) for d in dates):
        reason = "date_does_not_fit_the_declared_rule"
    elif any((i if stamp == "start" else i + 1) % MONTHS[freq] for i in _month_index(dates)):
        reason = "frequency_conflict" if family else "not_a_calendar_period"
    else:
        reason = ""
    out.update(all_of(None, None, None, reason, dates) if reason else all_of(freq, stamp, basis, "", dates))
    return out


def _infer(dates: list[dt.date], family: str | None) -> dict:
    """The frequency is not stated: read it from the gaps. The basis is "inferred", and a doubt gives no period."""
    def all_of(freq, stamp, reason):
        return {d: (freq, stamp, "inferred" if freq else None, reason) for d in dates}

    gaps = [(b - a).days for a, b in zip(dates, dates[1:])]
    if _looks_daily(gaps):
        if _has_run([7 if g >= 7 else 1 for g in gaps], 1):
            return all_of(None, None, "mixed_frequency")
        return all_of("daily", "date", "")
    if gaps.count(7) >= 3 and all(g % 7 == 0 for g in gaps):
        if any(g != 7 for g in gaps):
            return all_of(None, None, "mixed_frequency")
        stamp = _week_stamp(dates, family)
        return all_of("weekly", stamp, "" if stamp else "week_first_day_not_known")

    year_end = sum((d.month, d.day) == (12, 31) for d in dates)
    ends_year = family in (YEAR_END_SUB_START, SHARED_YEAR_END)
    if ends_year and year_end:
        # With other dates beside it, 31 December can be a year, a day or the Monday of a week.
        if year_end != len(dates):
            return all_of(None, None, "31_december_can_be_a_year_or_a_day")
        if family == SHARED_YEAR_END:
            return all_of("annual", None, "school_year_has_the_same_date")
    if all(d.day == 1 for d in dates):
        stamp = "start"
    elif all(map(_is_month_end, dates)):
        stamp = "end"
    else:
        return all_of(None, None, "too_few_dates" if len(dates) < 5 else "irregular")
    if (family == END and stamp == "start") or (family == START and stamp == "end") or (
            ends_year and stamp == "end" and not year_end):
        return all_of(None, None, "date_does_not_fit_the_declared_rule")
    idx = _month_index(dates)
    if len(idx) < 3:
        return all_of(None, None, "too_few_dates")
    gaps = [b - a for a, b in zip(idx, idx[1:])]
    u = min(gaps)
    if u not in _BY_MONTHS:
        return all_of(None, None, f"step_of_{u}_months")
    if gaps.count(u) < (2 if u == 12 else 3):
        return all_of(None, None, "too_few_dates")
    if _has_run(gaps, u) or (u < 12 and any(g != u for g in gaps)):
        return all_of(None, None, "mixed_frequency")
    if any(g % u for g in gaps):
        return all_of(None, None, "irregular")
    if (idx[0] if stamp == "start" else idx[0] + 1) % u:
        # A year from July or to June, a quarter from March: a fiscal period, a survey month or a mid-point.
        return all_of(None, None, "not_a_calendar_period")
    if ends_year and u == 12 and stamp == "start":
        return all_of(None, None, "date_does_not_fit_the_declared_rule")
    return all_of(_BY_MONTHS[u], stamp, "")


def _source_rule_fits(dates: list[dt.date], rule: TimeRule) -> bool:
    """A rule for a whole source must agree with the gaps of each series: the smallest step is one period."""
    if rule.frequency == "daily":
        return _looks_daily([(b - a).days for a, b in zip(dates, dates[1:])])
    if rule.frequency == "weekly":
        unit = 7
        at = [d.toordinal() - (d.weekday() if rule.stamp == "within" else 0) for d in dates]
    else:
        unit = MONTHS[rule.frequency]
        at = [i // unit * unit if rule.stamp == "within" else i for i in _month_index(dates)]
    gaps = [b - a for a, b in zip(at, at[1:])]
    return gaps.count(unit) >= 2 and all(g and g % unit == 0 for g in gaps)


_DATE_TEXT = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2})([T ].*)?", re.S)


def _is_missing(v) -> bool:
    return v is None or v is pd.NaT or v is pd.NA or (isinstance(v, float) and math.isnan(v))


def _to_date(v):
    """A date, None (missing) or False (unreadable). Never through a nanosecond timestamp: year 1 occurs."""
    if _is_missing(v):
        return None
    if isinstance(v, dt.datetime):
        return v.date()
    if isinstance(v, dt.date):
        return v
    m = _DATE_TEXT.fullmatch(str(v))
    try:
        return dt.date.fromisoformat(m.group(1)) if m else False
    except ValueError:
        return False


def _series(raw: list, source: str | None, series_id: str, rule: TimeRule | None, own_rule: bool,
            known: str | None, as_of: dt.date, catalog_ids: tuple = ()) -> list[tuple]:
    """``own_rule``: the caller stated the rule for this series, not for its source or its table."""
    ds = [_to_date(v) for v in raw]
    catalog_ids, id_facts = _split_ids(catalog_ids)
    wrong = _known_wrong(source, series_id, id_facts)
    tables = _table_names(source, catalog_ids or (series_id,)) if source in SEVERAL_YEAR_TABLES else frozenset()
    twelve = any(re.search(TWELVE_MONTH_TABLES[source], t) for t in tables)
    several = any(re.search(SEVERAL_YEAR_TABLES[source], t) for t in tables)
    other_year = _other_year(source, series_id, catalog_ids)
    key_years, key_part = _key_axes(series_id)
    key = f":{series_id}"

    def bad(d: dt.date) -> str:
        """Why the stored date is not a period. It comes before every rule, also a rule of the caller."""
        if wrong == "all":
            return _KNOWN_WRONG
        if wrong == "some":
            return "no_valid_period_table_not_certain"
        if wrong == "table?":
            return "no_valid_period_table_not_named"
        if source in PERIOD_NOT_STATED:
            return "no_valid_period_row_does_not_state_the_period"
        if twelve:
            return "no_valid_period_value_covers_twelve_months"
        if several:
            return "no_valid_period_value_covers_several_years"
        if ":period_undated=" in key:
            return "no_valid_period_publisher_gives_no_date"
        if "|SPAN=" in key or ":period_span=" in key:
            return "no_valid_period_several_years_or_part_of_a_year"
        if key_years and d.year not in key_years:
            return "no_valid_period_other_year_in_the_key"
        return ""

    why = {d: bad(d) for d in set(ds) if d}
    ok = [d for d in ds if d and d.year < _MAX_YEAR and not why[d]]
    uniq = sorted(set(ok))
    stated = _stated(source, series_id, catalog_ids)

    def none(reason):
        return {d: (None, None, None, reason) for d in uniq}

    said = rule.frequency if rule else known
    if stated == "?":
        table = none("table_not_certain" if len(catalog_ids) > 1 else "frequency_code_not_read")
    elif stated and said and stated != said:
        table = none("frequency_conflict")
    elif rule:
        table = {d: (rule.frequency, rule.stamp, "user", "") for d in uniq}
        if not own_rule and len(uniq) != len(ok):
            table = none("same_date_more_than_once")
        elif not own_rule and not stated and not _source_rule_fits(uniq, rule):
            table = none("source_rule_does_not_fit_the_dates")
        else:
            spans = [_span(d, rule.frequency, rule.stamp) for d in uniq]
            if None not in spans and any(b[0] <= a[1] for a, b in zip(spans, spans[1:])):
                table = none("stated_rule_gives_periods_that_overlap")
    elif len(uniq) != len(ok):
        table = none("same_date_more_than_once")
    elif other_year and "annual" in (stated, known):
        table = none(other_year)
    elif not uniq:
        table = {}
    elif stated or known:
        table = _check(uniq, DECLARED.get(source), stated or known, "declared" if stated else "user")
    else:
        table = _infer(uniq, DECLARED.get(source))
        if other_year:
            table = {d: (None, None, None, other_year) if v[0] == "annual" else v for d, v in table.items()}

    longer = {"month": ("quarterly", "half-yearly", "annual"), "quarter": ("half-yearly", "annual")}
    out = []
    for d in ds:
        reason = ("no_date" if d is None else "unreadable_date" if d is False else
                  "not_a_real_year" if d.year >= _MAX_YEAR else why[d])
        if reason:
            out.append((None, None, None, None, None, reason, None, None))
            continue
        freq, stamp, basis, reason = table[d]
        if freq in longer.get(key_part, ()):
            freq = stamp = basis = None
            reason = "no_valid_period_part_of_the_year_in_the_key"
        span = None
        if freq and stamp:
            span = _span(d, freq, "start" if stamp == "date" else stamp)
            if span is None:
                freq = stamp = basis = None
                reason = "date_does_not_fit_the_stated_rule"
        first, last = span or (None, None)
        out.append((first, last, freq, stamp, basis, reason, (first or d) > as_of, last >= as_of if last else None))
    return out


# --- public ------------------------------------------------------------------------------------------------

def _group(tidy: pd.DataFrame, catalog_id) -> dict:
    """{name: (source, series_id, catalogue ids, row numbers)}. The same inner key in two sources is two series."""
    ids = tidy["series_id"].tolist()
    src = tidy["source"].tolist() if "source" in tidy.columns else [None] * len(ids)
    tags = tidy.attrs.get(_TAG, {})
    rows: dict = {}
    for i, (sid, s) in enumerate(zip(ids, src)):
        rows.setdefault((None if _is_missing(s) or not str(s).strip() else str(s).strip(), sid), []).append(i)
    out: dict = {}
    for (source, sid), ix in rows.items():
        text = str(sid)
        cid = catalog_id if isinstance(catalog_id, str) else (catalog_id or {}).get(sid)
        cids = (cid,) if cid else tuple(tags.get(sid, ()))
        if source is None:
            first = text.split(":", 1)[0]
            source = first if first in _SOURCES else cids[0].split(":", 1)[0] if cids else None
        elif not cid:
            cids = tuple(c for c in cids if c.split(":", 1)[0] == source)
        # The name holds the source; a served key often does not.
        name = text if source is None or text.startswith(f"{source}:") else f"{source}:{text}"
        out.setdefault(name, (source, sid, cids, []))[3].extend(ix)
    return out


def _some(names: list, n: int) -> str:
    return ", ".join(names[:n]) + (f" and {len(names) - n} more" if len(names) > n else "")


def time_standard(tidy: pd.DataFrame, *, rules: Mapping[str, TimeRule] | None = None,
                  frequencies: Mapping[str, str] | None = None, as_of: dt.date | None = None,
                  catalog_id: str | Mapping[str, str] | None = None) -> pd.DataFrame:
    """A copy of a tidy frame with the standard time columns added. ``obs_date`` and ``value`` do not change.

    Parameters
    ----------
    tidy        : a frame with ``series_id`` and ``obs_date`` (and ``source``, when present), as ``pull()``,
                  ``fetch()`` or a downloaded CSV give it.
    rules       : {series_id or source: TimeRule}. A series_id is stronger than a source. A rule for a source is
                  used only for the series whose dates fit it.
    frequencies : {series_id: "A"/"S"/"Q"/"M"/"W"/"D" or the full word}, when you know it from the publisher.
    as_of       : the day that ``future`` and ``not_ended`` are measured against (today when absent).
    catalog_id  : the id you downloaded, such as ``"cbs_nl:85071NED"``: one text for the whole frame, or
                  {series_id: id}. A frame from ``bundle()``, ``pull()`` or ``fetch()`` knows it already. Pass it
                  for a CSV that you read yourself, or after your own ``concat`` of frames: in many tables the rows
                  carry only the key INSIDE the table, and then the table cannot be seen.

    Added columns
    -------------
    period_start, period_end : first and LAST day of the period (dates), empty when not known
    frequency                : daily, weekly, monthly, quarterly, half-yearly or annual, empty when not known
    time_stamp               : where obs_date sits in the period: start, end, within, or date (daily)
    time_basis               : declared, user or inferred (see the module text)
    time_reason              : why the period is empty; "" when it is not
    future                   : the period starts after ``as_of``: a projection, not an observation
    not_ended                : the period ends on ``as_of`` or later: the value can be incomplete
    """
    missing = {"series_id", "obs_date"} - set(tidy.columns)
    if missing:
        raise ValueError(f"time_standard needs the columns series_id and obs_date; missing: {sorted(missing)}")
    clash = [c for c in TIME_COLUMNS if c in tidy.columns]
    if clash:
        raise ValueError(f"the frame already has the column(s) {clash}")
    rules = dict(rules or {})
    for k, r in rules.items():
        if not isinstance(r, TimeRule):
            raise TypeError(f"rules[{k!r}] must be a TimeRule")
    known = {k: _freq_word(v) for k, v in (frequencies or {}).items()}
    today = as_of or dt.date.today()

    raw = tidy["obs_date"].tolist()
    rows: list = [None] * len(raw)
    no_source, inferred = [], []
    for name, (source, sid, cids, ix) in _group(tidy, catalog_id).items():
        own = rules.get(sid) or rules.get(name)
        rule = own or (rules.get(_split_ids(cids)[0][0]) if len(cids) == 1 else None) or rules.get(
            source or str(sid).split(":", 1)[0])
        got = _series([raw[i] for i in ix], source, str(sid), rule, own is not None,
                      known.get(sid) or known.get(name), today, cids)
        if source is None:
            no_source.append(name)
        if any(r[4] == "inferred" for r in got):
            inferred.append(name)
        for i, r in zip(ix, got):
            rows[i] = r
    out = tidy.copy()
    for j, c in enumerate(TIME_COLUMNS):
        out[c] = pd.Series([r[j] for r in rows], index=out.index, dtype=object)
    out.attrs.update(tidy.attrs)
    if rules or known:
        out.attrs["econdl_time_rules"] = {**{k: f"{f} (frequency only)" for k, f in known.items()},
                                          **{k: f"{r.frequency}, {r.stamp}" for k, r in rules.items()}}
    if no_source:
        warnings.warn(f"econdl.time_standard: the source of {len(no_source)} series is not known, so tables with known "
                      f"wrong dates cannot be seen. Pass catalog_id= or a source column: {_some(no_source, 5)}",
                      stacklevel=2)
    if inferred:
        warnings.warn(f"econdl.time_standard: the frequency of {len(inferred)} series was read from the gaps between "
                      f"the dates (time_basis 'inferred') and can be wrong: {_some(inferred, 5)}", stacklevel=2)
    return out


def _rule_line(dropped: dict, guessed: dict, mixed: set) -> str:
    """One rule that the reader can copy, for the first series that a rule can help; "" when none can. It is a statement
    of the reader about the publisher, so the text says what to check first. ``mixed``: sources with other series in
    the frame; a rule for the whole source would meet those too."""
    for name, why in dropped.items():
        source = name.split(":", 1)[0]
        if any(w.startswith("year_can_be_a_") for w in why):
            key = source if source in OTHER_YEARS and source not in mixed else name
            check, rule = "uses the calendar year", ("annual", "start" if DECLARED.get(source) == START else "end")
        elif name in guessed and guessed[name][1] in ("start", "end"):
            key, check, rule = name, "gives this frequency", guessed[name]
        else:
            continue
        key = json.dumps(key, ensure_ascii=False)
        return f'\nIf the publisher {check}, say it: rules={{{key}: TimeRule("{rule[0]}", "{rule[1]}")}}'
    return ""


def _phase(first: dt.date, freq: str):
    """What must be equal for two series to share a calendar."""
    if freq == "daily":
        return 0
    if freq == "weekly":
        return first.weekday()
    return (first.month - 1) % MONTHS[freq]


def join_periods(tidy: pd.DataFrame, *, frequency: str | None = None, basis: Iterable[str] = ("declared", "user"),
                 on_unknown: str = "raise", rules: Mapping[str, TimeRule] | None = None,
                 frequencies: Mapping[str, str] | None = None, as_of: dt.date | None = None,
                 catalog_id: str | Mapping[str, str] | None = None) -> pd.DataFrame:
    """One row per PERIOD and one column per series. The join uses the period, never the equal date.

    An annual series stored as 1 January and one stored as 31 December meet in the same row.

    The join is refused (:class:`TimeStandardError`) when a series has a period that is not known, when the
    series have different frequencies and ``frequency`` does not choose one, when two series use different
    calendars (a fiscal and a calendar year), or when a series has two values for one period. Nothing is
    filled, averaged or moved.

    The columns are ``period_start``, ``period_end``, ``frequency``, ``future``, ``not_ended`` and one column per
    series, named ``source:series_id``.

    A row holds the values OF a period, not the values that were known IN it: publishers release later and revise.
    A test of a trading or forecasting rule on this frame therefore looks ahead.

    basis      : which answers to accept. Add ``"inferred"`` to accept a frequency read from the dates.
    frequency  : keep the series of this frequency. The others are left out with a warning.
    on_unknown : ``"raise"``, or ``"drop"`` to leave out the rows with no accepted period, with a warning.

    Every series that is left out, whole or in part, is in ``.attrs["econdl_time_dropped"]`` with its reason and its
    number of rows; the rules that were used are in ``.attrs["econdl_time_rules"]``.
    """
    if on_unknown not in ("raise", "drop"):
        raise ValueError("on_unknown must be 'raise' or 'drop'")
    if "value" not in tidy.columns:
        raise ValueError("join_periods needs the column value")
    accept = {basis} if isinstance(basis, str) else set(basis)
    if accept - set(BASES):
        raise ValueError(f"unknown basis {sorted(accept - set(BASES))}; use {', '.join(BASES)}")
    want = _freq_word(frequency) if frequency else None
    if set(TIME_COLUMNS) <= set(tidy.columns):
        if rules or frequencies or catalog_id or as_of:
            raise ValueError("the frame already has the time columns, so rules, frequencies, catalog_id and as_of "
                             "would change nothing; pass them to time_standard, or remove these columns")
        t = tidy
    else:
        t = time_standard(tidy, rules=rules, frequencies=frequencies, as_of=as_of, catalog_id=catalog_id)

    names: list = [None] * len(t)
    for name, (_source, _sid, _cids, ix) in _group(t, catalog_id).items():
        for i in ix:
            names[i] = name
    good, dropped, other, guessed = {}, {}, {}, {}

    def drop(where, sid, why):
        where.setdefault(sid, {}).setdefault(why, 0)
        where[sid][why] += 1

    cols = zip(names, t["period_start"], t["period_end"], t["frequency"], t["time_basis"], t["time_reason"],
               t["future"], t["not_ended"], t["value"])
    flags: dict = {}
    for (sid, first, last, freq, bas, reason, future, not_ended, value), stamp in zip(cols, t["time_stamp"]):
        if _is_missing(first) or bas not in accept:
            if bas == "inferred":
                guessed[sid] = (freq, stamp)
            drop(dropped, sid, reason or f"basis_{bas}_not_accepted")
        elif want and freq != want:
            drop(other, sid, f"frequency_is_{freq}")
        else:
            period = (first, last, freq)
            good.setdefault(sid, []).append((period, value))
            f = flags.setdefault(period, [False, False])
            f[0], f[1] = f[0] or bool(future), f[1] or bool(not_ended)

    def text(where):
        return _some([f"{s}: " + ", ".join(f"{w} ({k} rows)" for w, k in r.items()) for s, r in where.items()], 20)

    if dropped:
        msg = f"{len(dropped)} series have rows with no accepted period: {text(dropped)}"
        if on_unknown == "raise":
            raise TimeStandardError(msg + ". State a rule with rules= or a frequency with frequencies=, accept basis "
                                          "'inferred', or use on_unknown='drop'."
                                    + _rule_line(dropped, guessed, {s.split(":", 1)[0] for s in (*good, *other)}))
        warnings.warn("econdl.join_periods left out rows: " + msg, stacklevel=2)
    if other:
        warnings.warn(f"econdl.join_periods left out {len(other)} series that are not {want}: {text(other)}",
                      stacklevel=2)

    freqs = sorted({p[2] for rows in good.values() for p, _v in rows})
    if len(freqs) > 1:
        raise TimeStandardError(f"the series have different frequencies ({', '.join(freqs)}); choose one with "
                                f"frequency=")
    phases: dict = {}
    for sid, rows in good.items():
        for p, _v in rows:
            phases.setdefault(_phase(p[0], p[2]), sid)
    if len(phases) > 1:
        raise TimeStandardError("the series use different calendars, so their periods overlap but are not equal: "
                                + ", ".join(phases.values()))
    table: dict = {}
    for sid, rows in good.items():
        for p, value in rows:
            row = table.setdefault(p, {})
            if sid in row:
                raise TimeStandardError(f"{sid} has two values for the period {p[0]} to {p[1]}")
            row[sid] = value
    keys = sorted(table)
    out = pd.DataFrame({"period_start": [k[0] for k in keys], "period_end": [k[1] for k in keys],
                        "frequency": [k[2] for k in keys], "future": [flags[k][0] for k in keys],
                        "not_ended": [flags[k][1] for k in keys],
                        **{s: [table[k].get(s, float("nan")) for k in keys] for s in good}})
    out.attrs.update({k: v for k, v in t.attrs.items() if k != _TAG})
    if dropped or other:
        out.attrs["econdl_time_dropped"] = {s: {**dropped.get(s, {}), **other.get(s, {})}
                                            for s in dict.fromkeys([*dropped, *other])}
    return out
