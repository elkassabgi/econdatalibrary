"""Standard time columns next to ``obs_date`` (opt-in; nothing calls this module by itself).

``obs_date`` is one date per observation. Some sources store the first day of the period and some the last, so
2020 is ``2020-01-01`` in one series and ``2020-12-31`` in another, and a join on ``obs_date`` finds no common
row. :func:`time_standard` adds the first and last day of the period; :func:`join_periods` joins on them.

A period that is not known stays empty and ``time_reason`` says why. The answer is per SERIES, never per source.
``time_basis`` says where it comes from:

``declared``  the source's loader was read and its rule is in ``_timerules``, or the caller gave the frequency
``user``      the caller stated the rule
``dates``     read from the dates of the series alone. Dates cannot show every fact (a school year and a
              moving three-year average can have the same dates as a calendar year), so
              :func:`join_periods` does not use this basis unless the caller asks for it.

A reason that starts with ``no_valid_period`` is stronger than "not known": the stored date itself is wrong, or it
is only a part of the time of the observation. No rule of the caller turns it into a period.
"""
from __future__ import annotations

import datetime as dt
import math
import re
import warnings
from calendar import monthrange
from dataclasses import dataclass
from typing import Iterable, Mapping

import pandas as pd

from ._timerules import (DECLARED, END, KEY_MONTH, KEY_QUARTER, KEY_YEAR, SHARED_YEAR_END, START, WRONG_DATES,
                         YEAR_END_SUB_START)

TIME_COLUMNS = ["period_start", "period_end", "frequency", "time_stamp", "time_basis", "time_reason", "future"]

MONTHS = {"monthly": 1, "quarterly": 3, "half-yearly": 6, "annual": 12}
_BY_MONTHS = {v: k for k, v in MONTHS.items()}
FREQUENCIES = ("daily", "weekly", *MONTHS)
_ALIASES = {"D": "daily", "B": "daily", "W": "weekly", "M": "monthly", "Q": "quarterly", "S": "half-yearly",
            "H": "half-yearly", "A": "annual", "Y": "annual"}
# Real projections run to 2150; 9998, 9999 and 3001 are publisher codes, not years.
_MAX_YEAR = 2200
_DAY = dt.timedelta(days=1)
_SOURCES = frozenset(DECLARED) | frozenset(WRONG_DATES)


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
    w = _ALIASES.get(str(f).strip().upper(), str(f).strip().lower())
    if w not in FREQUENCIES:
        raise ValueError(f"unknown frequency {f!r}; use one of {', '.join(FREQUENCIES)}")
    return w


# --- spans -------------------------------------------------------------------------------------------------

def _add_months(d: dt.date, n: int) -> dt.date:
    """``d`` must be day 1."""
    m = d.year * 12 + d.month - 1 + n
    return dt.date(m // 12, m % 12 + 1, 1)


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
        if d.day != monthrange(d.year, d.month)[1]:
            return None
        first = _add_months(d.replace(day=1), 1 - u)
    return first, _add_months(first, u) - _DAY


# --- stored dates that are wrong ---------------------------------------------------------------------------

_CBS_TABLE = re.compile(r"\d{4,5}[A-Za-z]*(:|$)")
_YEAR_VALUE = re.compile(r"(\d{4})([MQKHW\-]?\d{1,2})?", re.I)


def _known_wrong(source: str | None, series_id: str, catalog_id: str | None) -> str:
    """"all", "07-31", "table?" (a row of 31 July is not safe: the table is not named) or ""."""
    path = f":{series_id}:{catalog_id or ''}:"
    lists = [WRONG_DATES[source]] if source in WRONG_DATES else [] if source else list(WRONG_DATES.values())
    for tables in lists:
        for name, rows in tables.items():
            if f":{name}:" in path:
                return rows
    key = series_id[len("cbs_nl:"):] if series_id.startswith("cbs_nl:") else series_id
    if source == "cbs_nl" and not catalog_id and not _CBS_TABLE.match(key):
        return "table?"
    return ""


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


# --- one series --------------------------------------------------------------------------------------------

def _has_run(gaps: list[int], unit: int) -> bool:
    """Three or more equal gaps in a row that are longer than the unit: part of the series is coarser."""
    run, prev = 0, None
    for g in gaps:
        run = run + 1 if g == prev else 1
        prev = g
        if g > unit and run >= 3:
            return True
    return False


def _months_shape(dates: list[dt.date], stamp: str, known: str | None):
    """Frequency of labels that are all month starts, or all month ends -> (frequency, reason)."""
    idx = [d.year * 12 + d.month - 1 for d in dates]
    # Work with the FIRST month of the period, so that starts and ends use the same positions.
    if known:
        u = MONTHS[known]
    else:
        if len(idx) < 3:
            return None, "too_few_dates"
        gaps = [b - a for a, b in zip(idx, idx[1:])]
        u = min(gaps)
        if u not in _BY_MONTHS:
            return None, f"step_of_{u}_months"
        if gaps.count(u) < (2 if u == 12 else 3):
            return None, "too_few_dates"
        if _has_run(gaps, u):
            return None, "mixed_frequency"
    if any((i - idx[0]) % u for i in idx):
        return None, "frequency_conflict" if known else "irregular"
    first = idx[0] if stamp == "start" else idx[0] + 1 - u
    if first % u:
        # A year from July or to June, a quarter from March: a fiscal period, a survey month or a mid-point.
        return None, "not_a_calendar_period"
    return _BY_MONTHS[u], ""


def _classify(dates: list[dt.date], family: str | None, known: str | None) -> dict:
    """dates: sorted, distinct -> {date: (frequency, stamp, basis, reason)}."""
    def all_of(freq, stamp, basis, reason, ds=dates):
        return {d: (freq, stamp, basis, reason) for d in ds}

    basis = "declared" if known or family else "dates"
    gaps = [(b - a).days for a, b in zip(dates, dates[1:])]
    n = len(gaps)

    # Days and weeks first: a daily series also holds month starts and 31 December.
    if known == "daily" or (not known and n >= 5 and sorted(gaps)[n // 2] == 1
                            and sum(g <= 5 for g in gaps) >= 0.9 * n):
        if not known and _has_run([7 if g >= 7 else 1 for g in gaps], 1):
            return all_of(None, None, None, "mixed_frequency")
        return all_of("daily", "date", basis if known else "dates", "")
    if known == "weekly" or (not known and n >= 3 and min(gaps) == 7 and all(g % 7 == 0 for g in gaps)
                             and gaps.count(7) >= 3):
        if any(g % 7 for g in gaps):
            return all_of(None, None, None, "frequency_conflict")
        day = dates[0].weekday()
        if family in (YEAR_END_SUB_START, START, SHARED_YEAR_END) and day == 0:
            return all_of("weekly", "start", "declared", "")
        if family == END and day == 6:
            return all_of("weekly", "end", "declared", "")
        return all_of("weekly", None, basis if known else "dates", "week_first_day_not_known")

    out: dict = {}
    rest = dates
    # Under these loaders 31 December can only be a year, also when the series holds months too.
    if family in (YEAR_END_SUB_START, SHARED_YEAR_END):
        years = [d for d in dates if (d.month, d.day) == (12, 31)]
        rest = [d for d in dates if (d.month, d.day) != (12, 31)]
        if years and known not in (None, "annual"):
            return all_of(None, None, None, "frequency_conflict")
        if family == SHARED_YEAR_END:
            out.update(all_of("annual", None, "declared", "school_year_has_the_same_date", years))
        elif len(years) >= 2 and min(b.year - a.year for a, b in zip(years, years[1:])) > 1:
            out.update(all_of("annual", None, "declared", "years_with_gaps", years))
        else:
            out.update(all_of("annual", "end", "declared", "", years))
        if not rest:
            return out

    def put(freq, stamp, reason):
        out.update(all_of(freq, stamp, basis if freq else None, reason, rest))
        return out

    if all(d.day == 1 for d in rest):
        stamp = "start"
    elif all(d.day == monthrange(d.year, d.month)[1] for d in rest):
        stamp = "end"
    else:
        return put(None, None, "frequency_conflict" if known else "too_few_dates" if n < 5 else "irregular")
    if (family == END and stamp == "start") or (family in (START, YEAR_END_SUB_START, SHARED_YEAR_END)
                                                and stamp == "end"):
        return put(None, None, "date_does_not_fit_the_declared_rule")
    if known == "annual" and family in (YEAR_END_SUB_START, SHARED_YEAR_END):
        return put(None, None, "date_does_not_fit_the_declared_rule")
    freq, reason = _months_shape(rest, stamp, known)
    if freq == "annual" and family in (YEAR_END_SUB_START, SHARED_YEAR_END):
        return put(None, None, "date_does_not_fit_the_declared_rule")   # 1 January is never a year here
    return put(freq, stamp if freq else None, reason)


def _to_date(v):
    """A date, None (missing) or False (unreadable). Never through a nanosecond timestamp: year 1 occurs."""
    if v is None or v is pd.NaT or (isinstance(v, float) and math.isnan(v)):
        return None
    if isinstance(v, dt.datetime):
        return v.date()
    if isinstance(v, dt.date):
        return v
    try:
        return dt.date.fromisoformat(str(v)[:10])
    except ValueError:
        return False


def _series(raw: list, source: str | None, series_id: str, rule: TimeRule | None, known: str | None,
            as_of: dt.date, catalog_id: str | None = None) -> list[tuple]:
    ds = [_to_date(v) for v in raw]
    wrong = _known_wrong(source, series_id, catalog_id)
    key_years, key_part = _key_axes(series_id)

    def bad(d: dt.date) -> str:
        """Why the stored date is not a period. It comes before every rule, also a rule of the caller."""
        july = (d.month, d.day) == (7, 31)
        if wrong == "all" or (wrong == "07-31" and july):
            return "no_valid_period_known_wrong_date"
        if wrong == "table?" and july:
            return "no_valid_period_table_not_named"
        if key_years and d.year not in key_years:
            return "no_valid_period_other_year_in_the_key"
        return ""

    why = {d: bad(d) for d in set(ds) if d}
    ok = [d for d in ds if d and d.year < _MAX_YEAR and not why[d]]
    uniq = sorted(set(ok))
    family = DECLARED.get(source or "")
    if rule:
        table = {d: (rule.frequency, rule.stamp, "user", "") for d in uniq}
    elif len(uniq) != len(ok):
        table = {d: (None, None, None, "same_date_more_than_once") for d in uniq}
    elif "|SPAN=" in series_id:
        table = {d: (None, None, None, "average_over_several_years") for d in uniq}
    else:
        table = _classify(uniq, family, known)
    out = []
    for d in ds:
        if not d:
            out.append((None, None, None, None, None, "no_date" if d is None else "unreadable_date", None))
            continue
        if d.year >= _MAX_YEAR:
            out.append((None, None, None, None, None, "not_a_real_year", None))
            continue
        if why[d]:
            out.append((None, None, None, None, None, why[d], None))
            continue
        freq, stamp, basis, reason = table[d]
        longer = {"month": ("quarterly", "half-yearly", "annual"), "quarter": ("half-yearly", "annual")}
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
        out.append((first, last, freq, stamp, basis, reason, (first or d) > as_of))
    return out


# --- public ------------------------------------------------------------------------------------------------

def time_standard(tidy: pd.DataFrame, *, rules: Mapping[str, TimeRule] | None = None,
                  frequencies: Mapping[str, str] | None = None, as_of: dt.date | None = None,
                  catalog_id: str | Mapping[str, str] | None = None) -> pd.DataFrame:
    """A copy of a tidy frame with the standard time columns added. ``obs_date`` and ``value`` do not change.

    Parameters
    ----------
    tidy        : a frame with ``series_id`` and ``obs_date`` (and ``source``, when present), as ``pull()``,
                  ``fetch()`` or a downloaded CSV give it.
    rules       : {series_id or source: TimeRule}. A series_id is stronger than a source.
    frequencies : {series_id: "A"/"S"/"Q"/"M"/"W"/"D" or the full word}, when you know it from the publisher.
    as_of       : the day that ``future`` is measured against (today when absent).
    catalog_id  : the id you downloaded, such as ``"cbs_nl:85071NED"``: one text for the whole frame, or
                  {series_id: id}. Pass it for a downloaded CSV: in many tables the rows carry only the key INSIDE
                  the table, and then neither the source nor a table with known wrong dates can be seen.

    Added columns
    -------------
    period_start, period_end : first and LAST day of the period (dates), empty when not known
    frequency                : daily, weekly, monthly, quarterly, half-yearly or annual, empty when not known
    time_stamp               : where obs_date sits in the period: start, end, within, or date (daily)
    time_basis               : declared, user or dates (see the module text)
    time_reason              : why the period is empty; "" when it is not
    future                   : the period starts after ``as_of``: a projection, not an observation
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

    ids = tidy["series_id"].tolist()
    raw = tidy["obs_date"].tolist()
    src = tidy["source"].tolist() if "source" in tidy.columns else [None] * len(ids)
    where: dict = {}
    for i, sid in enumerate(ids):
        where.setdefault(sid, []).append(i)
    rows: list = [None] * len(ids)
    for sid, ix in where.items():
        text = str(sid)
        cid = catalog_id if isinstance(catalog_id, str) else (catalog_id or {}).get(sid)
        first_part = text.split(":", 1)[0]
        source = src[ix[0]] or (cid.split(":", 1)[0] if cid else first_part if first_part in _SOURCES else None)
        rule = rules.get(sid) or rules.get(cid) or rules.get(source or first_part)
        got = _series([raw[i] for i in ix], source, text, rule, known.get(sid), today, cid)
        for i, r in zip(ix, got):
            rows[i] = r
    out = tidy.copy()
    for j, c in enumerate(TIME_COLUMNS):
        out[c] = pd.Series([r[j] for r in rows], index=out.index, dtype=object)
    out.attrs.update(tidy.attrs)
    if rules:
        out.attrs["econdl_time_rules"] = {k: f"{r.frequency}, {r.stamp}" for k, r in rules.items()}
    return out


def _phase(first: dt.date, freq: str):
    """What must be equal for two series to share a calendar."""
    if freq == "daily":
        return 0
    if freq == "weekly":
        return first.weekday()
    return (first.month - 1) % MONTHS[freq]


def join_periods(tidy: pd.DataFrame, *, frequency: str | None = None, basis: Iterable[str] = ("declared", "user"),
                 on_unknown: str = "raise", rules: Mapping[str, TimeRule] | None = None,
                 frequencies: Mapping[str, str] | None = None,
                 catalog_id: str | Mapping[str, str] | None = None) -> pd.DataFrame:
    """One row per PERIOD and one column per series. The join uses the period, never the equal date.

    An annual series stored as 1 January and one stored as 31 December meet in the same row.

    The join is refused (:class:`TimeStandardError`) when a series has a period that is not known, when the
    series have different frequencies and ``frequency`` does not choose one, when two series use different
    calendars (a fiscal and a calendar year), or when a series has two values for one period. Nothing is
    filled, averaged or moved.

    basis      : which answers to accept. Add ``"dates"`` to accept periods read from the dates alone.
    on_unknown : ``"raise"``, or ``"drop"`` to leave out the rows with no accepted period. What was left out is
                 in ``.attrs["econdl_time_dropped"]`` and in a warning.
    """
    if on_unknown not in ("raise", "drop"):
        raise ValueError("on_unknown must be 'raise' or 'drop'")
    if "value" not in tidy.columns:
        raise ValueError("join_periods needs the column value")
    t = tidy if set(TIME_COLUMNS) <= set(tidy.columns) else time_standard(
        tidy, rules=rules, frequencies=frequencies, catalog_id=catalog_id)
    accept = {basis} if isinstance(basis, str) else set(basis)
    bad_basis = accept - {"declared", "user", "dates"}
    if bad_basis:
        raise ValueError(f"unknown basis {sorted(bad_basis)}")

    want = _freq_word(frequency) if frequency else None
    good, dropped = {}, {}
    cols = zip(t["series_id"], t["period_start"], t["period_end"], t["frequency"], t["time_basis"],
               t["time_reason"], t["value"])
    for sid, first, last, freq, bas, reason, value in cols:
        if first is None or bas not in accept:
            why = reason or "period_read_from_dates_only"
            dropped.setdefault(sid, {}).setdefault(why, 0)
            dropped[sid][why] += 1
        elif want is None or freq == want:
            good.setdefault(sid, []).append((first, last, freq, value))
        else:
            good.setdefault(sid, [])
    if dropped:
        text = "; ".join(f"{s}: " + ", ".join(f"{w} ({n} rows)" for w, n in r.items())
                         for s, r in list(dropped.items())[:5])
        text = f"{len(dropped)} series have rows with no accepted period: {text}"
        if on_unknown == "raise":
            raise TimeStandardError(text + ". State a rule with rules=, accept basis 'dates', or use "
                                           "on_unknown='drop'.")
        warnings.warn("econdl.join_periods left out rows: " + text, stacklevel=2)

    freqs = sorted({r[2] for rows in good.values() for r in rows})
    if len(freqs) > 1:
        raise TimeStandardError(f"the series have different frequencies ({', '.join(freqs)}); choose one with "
                                f"frequency=")
    phases: dict = {}
    for sid, rows in good.items():
        for first, _last, freq, _v in rows:
            phases.setdefault(_phase(first, freq), sid)
    if len(phases) > 1:
        raise TimeStandardError("the series use different calendars, so their periods overlap but are not equal: "
                                + ", ".join(map(str, phases.values())))
    table: dict = {}
    for sid, rows in good.items():
        for first, last, freq, value in rows:
            row = table.setdefault((first, last, freq), {})
            if sid in row:
                raise TimeStandardError(f"{sid} has two values for the period {first} to {last}")
            row[sid] = value
    names = [s for s in good if good[s]]
    keys = sorted(table)
    out = pd.DataFrame({"period_start": [k[0] for k in keys], "period_end": [k[1] for k in keys],
                        "frequency": [k[2] for k in keys],
                        **{s: [table[k].get(s, float("nan")) for k in keys] for s in names}})
    out.attrs.update(t.attrs)
    if dropped:
        out.attrs["econdl_time_dropped"] = dropped
    return out
