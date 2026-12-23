"""The opt-in time columns of the Python client (econdl.time_standard, econdl.join_periods).

The same year is stored as 1 January by some sources and as 31 December by others, so a join on obs_date is
empty. These tests pin what the client may say from a declared rule, what it may say from the dates alone, and
what it must leave empty with a reason.
"""
import datetime as dt
import os
import sys

import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "clients", "python"))

import econdl  # noqa: E402
from econdl import TimeRule, TimeStandardError, join_periods, time_standard  # noqa: E402
from econdl._timerules import DECLARED, _FAMILIES  # noqa: E402
from econdl._timestd import TIME_COLUMNS  # noqa: E402

D = dt.date
NOW = D(2026, 12, 23)


def frame(sid, dates, source=None):
    return pd.DataFrame({"series_id": sid, "source": source or sid.split(":")[0], "obs_date": list(dates),
                         "value": [float(i) for i in range(len(dates))]})


def std(sid, dates, **kw):
    return time_standard(frame(sid, dates), as_of=NOW, **kw)


def one(t, col):
    """The single value of a column; a test that gets two values must fail."""
    got = {None if v is None else v for v in t[col]}
    assert len(got) == 1, (col, got)
    return got.pop()


def years(a, b, m=12, d=31):
    return [D(y, m, d) for y in range(a, b + 1)]


def months(a, n, step=1, end=False):
    out = []
    for i in range(n):
        k = a.year * 12 + a.month - 1 + i * step
        x = D(k // 12, k % 12 + 1, 1)
        out.append((D((k + 1) // 12, (k + 1) % 12 + 1, 1) - dt.timedelta(1)) if end else x)
    return out


# ---- the case the owner asked for -----------------------------------------------------------------------

def test_a_year_stored_on_1_january_joins_the_same_year_stored_on_31_december():
    a = frame("ilostat:X", years(2018, 2020, 1, 1))
    b = frame("eurostat:Y", years(2019, 2021))
    both = pd.concat([a, b], ignore_index=True)
    # Control: on obs_date they share nothing. If they did, this test would prove nothing.
    assert not set(a["obs_date"]) & set(b["obs_date"])
    j = join_periods(both)
    assert list(j["period_end"]) == years(2018, 2021)
    assert list(j["period_start"]) == years(2018, 2021, 1, 1)
    row = j[j["period_end"] == D(2019, 12, 31)].iloc[0]
    assert (row["ilostat:X"], row["eurostat:Y"]) == (1.0, 0.0)      # 2019 is row 1 of a and row 0 of b
    assert j[["ilostat:X", "eurostat:Y"]].notna().all(axis=1).sum() == 2


def test_a_series_joined_with_itself_keeps_every_row():
    a = frame("ecb:X", years(2000, 2020))
    j = join_periods(pd.concat([a, a.assign(series_id="ecb:Z")]))
    assert len(j) == 21 and (j["ecb:X"] == j["ecb:Z"]).all()


def test_the_input_does_not_change():
    a = frame("ilostat:X", years(2018, 2020, 1, 1))
    a.index = [7, 3, 9]
    a.attrs["econdl_unresolved"] = ["q"]
    before = a.copy(deep=True)
    t = time_standard(a)
    pd.testing.assert_frame_equal(a, before)
    pd.testing.assert_frame_equal(t[list(a.columns)], before)
    assert list(t.columns) == list(a.columns) + TIME_COLUMNS and t.attrs["econdl_unresolved"] == ["q"]


# ---- shapes read from the dates alone (a source with no declared rule) ----------------------------------

@pytest.mark.parametrize("dates, freq, stamp, first, last", [
    (years(2015, 2020, 1, 1), "annual", "start", D(2015, 1, 1), D(2015, 12, 31)),
    (years(2015, 2020), "annual", "end", D(2015, 1, 1), D(2015, 12, 31)),
    (months(D(2019, 1, 1), 8, 6), "half-yearly", "start", D(2019, 1, 1), D(2019, 6, 30)),
    (months(D(2019, 6, 1), 8, 6, True), "half-yearly", "end", D(2019, 1, 1), D(2019, 6, 30)),
    (months(D(2019, 4, 1), 8, 3), "quarterly", "start", D(2019, 4, 1), D(2019, 6, 30)),
    (months(D(2019, 3, 1), 8, 3, True), "quarterly", "end", D(2019, 1, 1), D(2019, 3, 31)),
    (months(D(2020, 2, 1), 14), "monthly", "start", D(2020, 2, 1), D(2020, 2, 29)),
    (months(D(2020, 2, 1), 14, 1, True), "monthly", "end", D(2020, 2, 1), D(2020, 2, 29)),
])
def test_calendar_periods(dates, freq, stamp, first, last):
    t = std("nosuch:A", dates)
    assert (one(t, "frequency"), one(t, "time_stamp"), one(t, "time_basis"), one(t, "time_reason")) == (
        freq, stamp, "dates", "")
    assert (t["period_start"].iloc[0], t["period_end"].iloc[0]) == (first, last)
    assert all(s <= o <= e for s, o, e in zip(t["period_start"], t["obs_date"], t["period_end"]))


def test_daily_with_weekends_and_holidays():
    days = [D(2024, 12, 2) + dt.timedelta(i) for i in range(60)]
    t = std("nosuch:A", [d for d in days if d.weekday() < 5 and d != D(2024, 12, 25)])
    assert (one(t, "frequency"), one(t, "time_stamp")) == ("daily", "date")
    assert (t["period_start"] == t["obs_date"]).all() and (t["period_end"] == t["obs_date"]).all()


@pytest.mark.parametrize("dates, reason", [
    (years(2015, 2020, 6, 30), "not_a_calendar_period"),            # a fiscal year, or a day in June
    (years(2015, 2020, 3, 31), "not_a_calendar_period"),
    (years(2015, 2020, 7, 1), "not_a_calendar_period"),             # mid-year, or a fiscal year from July
    (years(2015, 2020, 3, 1), "not_a_calendar_period"),
    (months(D(2019, 3, 1), 8, 3), "not_a_calendar_period"),         # the first day of a quarter's last month
    (years(2015, 2016), "too_few_dates"),
    ([D(2020, 12, 31)], "too_few_dates"),
    ([D(2000, 12, 31), D(2005, 12, 31), D(2010, 12, 31), D(2015, 12, 31)], "step_of_60_months"),
    (months(D(2010, 1, 1), 8, 3) + months(D(2012, 1, 1), 12), "mixed_frequency"),
    (months(D(2010, 1, 1), 8, 3) + years(2010, 2011), "irregular"),
    ([D(2020, 1, 1), D(2020, 2, 1), D(2020, 3, 5), D(2020, 4, 9), D(2020, 7, 1), D(2021, 9, 9)], "irregular"),
])
def test_what_the_dates_cannot_show_stays_empty(dates, reason):
    t = std("nosuch:A", sorted(dates))
    assert one(t, "time_reason") == reason
    assert t[["period_start", "period_end", "frequency", "time_basis"]].isna().all().all()


def test_missing_years_do_not_hide_an_annual_series():
    t = std("nosuch:A", years(2000, 2004) + years(2007, 2010))
    assert one(t, "frequency") == "annual"


# ---- weeks ----------------------------------------------------------------------------------------------

def test_iso_week_has_a_period_only_under_a_declared_rule():
    mondays = [D(2025, 12, 1) + dt.timedelta(7 * i) for i in range(8)]
    t = std("eurostat:W", mondays)
    assert (one(t, "frequency"), one(t, "time_stamp"), one(t, "time_basis")) == ("weekly", "start", "declared")
    assert t["period_end"].iloc[4] == D(2026, 1, 4)                 # ISO week 1 of 2026 starts in 2025
    u = std("nosuch:W", mondays)
    assert (one(u, "frequency"), one(u, "time_reason")) == ("weekly", "week_first_day_not_known")
    assert u["period_start"].isna().all()


def test_week_that_ends_on_sunday_under_the_end_rule():
    t = std("abs:W", [D(2025, 12, 7) + dt.timedelta(7 * i) for i in range(8)])
    assert (one(t, "time_stamp"), t["period_start"].iloc[0]) == ("end", D(2025, 12, 1))


# ---- declared rules -------------------------------------------------------------------------------------

def test_months_and_a_yearly_average_in_one_series_are_told_apart():
    t = std("bls:X", sorted(months(D(2019, 1, 1), 24) + years(2019, 2020)))
    y = t[t["frequency"] == "annual"]
    assert list(y["obs_date"]) == years(2019, 2020) and list(y["period_start"]) == years(2019, 2020, 1, 1)
    assert (t["frequency"] == "monthly").sum() == 24 and one(t, "time_basis") == "declared"
    # The same dates with no declared rule are not explained.
    assert one(std("nosuch:X", sorted(months(D(2019, 1, 1), 24) + years(2019, 2020))), "time_reason") == "irregular"


def test_one_year_is_enough_under_a_declared_rule_and_one_month_is_not():
    assert one(std("ecb:X", [D(2020, 12, 31)]), "frequency") == "annual"
    assert one(std("ecb:X", [D(2020, 4, 1)]), "time_reason") == "too_few_dates"


def test_years_far_apart_can_be_long_periods():
    t = std("ecb:X", [D(2000, 12, 31), D(2005, 12, 31)])
    assert one(t, "time_reason") == "years_with_gaps" and t["period_start"].isna().all()


def test_school_years_share_the_date_of_the_calendar_year():
    t = std("cso:X", years(2010, 2020))                            # "2010-2011" is stored as 2010-12-31
    assert (one(t, "frequency"), one(t, "time_reason")) == ("annual", "school_year_has_the_same_date")
    assert t["period_start"].isna().all()
    u = std("cso:X", years(2010, 2020), rules={"cso:X": TimeRule("annual", "within")})
    assert (one(u, "time_basis"), u["period_start"].iloc[0]) == ("user", D(2010, 1, 1))
    assert one(std("cso:X", months(D(2020, 1, 1), 12)), "frequency") == "monthly"


def test_dates_against_the_declared_rule_are_not_used():
    assert one(std("ilostat:X", years(2010, 2020)), "time_reason") == "date_does_not_fit_the_declared_rule"
    assert one(std("eurostat:X", years(2010, 2020, 1, 1)), "time_reason") == "date_does_not_fit_the_declared_rule"
    assert one(std("abs:X", months(D(2020, 1, 1), 12)), "time_reason") == "date_does_not_fit_the_declared_rule"


def test_average_over_several_years():
    assert one(std("unctad_tradeservict:X|SPAN=5Y", years(2010, 2020)), "time_reason") == "average_over_several_years"


def test_each_source_has_one_family():
    assert sum(len(n.split()) for n in _FAMILIES.values()) == len(DECLARED)
    assert "un_wpp" not in DECLARED and "cbs_nl" not in DECLARED


# ---- rules and frequencies from the caller --------------------------------------------------------------

def test_fiscal_year_and_mid_year_by_a_stated_rule():
    t = std("rba:X", years(2015, 2020, 6, 30), rules={"rba": TimeRule("A", "end")})
    assert (t["period_start"].iloc[0], t["period_end"].iloc[0]) == (D(2014, 7, 1), D(2015, 6, 30))
    assert t.attrs["econdl_time_rules"] == {"rba": "annual, end"}
    u = std("un_wpp:X", years(2015, 2020, 7, 1), rules={"un_wpp": TimeRule("annual", "within")})
    assert (u["period_start"].iloc[0], u["period_end"].iloc[0]) == (D(2015, 1, 1), D(2015, 12, 31))


def test_school_year_by_a_stated_rule():
    t = std("cbs_nl:X", years(2015, 2020, 7, 31), rules={"cbs_nl:X": TimeRule("annual", "end")})
    assert (t["period_start"].iloc[0], t["period_end"].iloc[0]) == (D(2014, 8, 1), D(2015, 7, 31))


def test_a_series_rule_is_stronger_than_a_source_rule():
    t = std("rba:X", years(2015, 2020, 7, 1),
            rules={"rba": TimeRule("annual", "start"), "rba:X": TimeRule("annual", "within")})
    assert t["period_start"].iloc[0] == D(2015, 1, 1)


def test_a_stated_rule_that_does_not_fit_gives_no_period():
    t = std("x:X", years(2015, 2020, 6, 30), rules={"x": TimeRule("annual", "start")})
    assert one(t, "time_reason") == "date_does_not_fit_the_stated_rule" and t["frequency"].isna().all()


def test_a_known_frequency_settles_a_short_series_and_a_conflict_is_reported():
    assert one(std("x:X", [D(2020, 4, 1)], frequencies={"x:X": "Q"}), "period_end") == D(2020, 6, 30)
    assert one(std("x:X", [D(2020, 4, 1)], frequencies={"x:X": "M"}), "period_end") == D(2020, 4, 30)
    assert one(std("x:X", months(D(2020, 1, 1), 12), frequencies={"x:X": "Q"}), "time_reason") == "frequency_conflict"
    with pytest.raises(ValueError):
        std("x:X", [D(2020, 4, 1)], frequencies={"x:X": "fortnightly"})
    with pytest.raises(ValueError):
        TimeRule("annual", "middle")


# ---- stored dates that are known to be wrong ------------------------------------------------------------

ANNUAL_WITHIN = {s: TimeRule("annual", "within") for s in ("cbs_nl", "hagstofa", "scb", "x")}


@pytest.mark.parametrize("table", ["85071NED", "37450", "85011NED", "82810NED", "82811NED", "81976NED", "80066ned",
                                   "80066eng", "60046ned", "80004ned", "82926NED"])
def test_a_made_up_cbs_date_is_never_a_period(table):
    f = frame("Geslacht=1100:col_1", years(1990, 2000, 7, 31), "cbs_nl")
    t = time_standard(f, catalog_id=f"cbs_nl:{table}", rules=ANNUAL_WITHIN)      # the rule would give a clean year
    assert one(t, "time_reason") == "no_valid_period_known_wrong_date"
    assert t[["period_start", "period_end", "frequency", "time_basis"]].isna().all().all()
    # Control: the same rows from a school-year table, where the date is right.
    u = time_standard(f, catalog_id="cbs_nl:00000ned", rules={"cbs_nl": TimeRule("annual", "end")})
    assert one(u, "time_basis") == "user"


def test_only_the_31_july_rows_of_a_mixed_cbs_table_are_wrong():
    f = frame("k=1:c", sorted(years(1990, 2000) + [D(1998, 7, 31)]), "cbs_nl")
    for table in ("37117", "70895ned", "70895ENG", "7331", "CDIENST1"):
        t = time_standard(f, catalog_id=f"cbs_nl:{table}")
        assert list(t.loc[t["time_reason"] == "no_valid_period_known_wrong_date", "obs_date"]) == [D(1998, 7, 31)]
        assert (t["frequency"] == "annual").sum() == 11


def test_a_cbs_row_of_31_july_needs_the_name_of_the_table():
    """A served cbs_nl row carries only the key inside the table, so the table cannot be seen from it."""
    f = frame("Geslacht=1100:col_1", years(1990, 2000, 7, 31), "cbs_nl")
    assert one(time_standard(f, rules=ANNUAL_WITHIN), "time_reason") == "no_valid_period_table_not_named"


@pytest.mark.parametrize("source, key", [
    ("hagstofa", "ICE:Ibuar:mannfjoldi:2_byggdir:Byggdakjarnarhverfi:MAN02007.px:Kyn=0"),
    ("scb", "AA:AA0003:AA0003B:MotFlyktLanBAS:Kon=1"), ("scb", "BE:BE0101:BE0101K:AdopteradeCKM:Kon=1"),
])
def test_named_tables_with_a_wrong_time_axis(source, key):
    t = time_standard(frame(key, years(2000, 2010), source), rules=ANNUAL_WITHIN)
    assert one(t, "time_reason") == "no_valid_period_known_wrong_date"
    served = time_standard(frame(key, years(2000, 2010)).drop(columns="source"))      # a CSV has no source column
    assert one(served, "time_reason") == "no_valid_period_known_wrong_date"


def test_tables_with_nearly_the_same_name_are_not_marked():
    for source, key in (("hagstofa", "ICE:Ibuar:mannfjoldi:2_byggdir:Byggdakjarnarhverfi:MAN02008.px:Kyn=0"),
                        ("scb", "BE:BE0101:BE0101K:AdopteradeX:Kon=1")):
        t = time_standard(frame(key, years(2000, 2010), source), rules=ANNUAL_WITHIN)
        assert one(t, "time_basis") == "user"
    lists = econdl._timerules.WRONG_DATES
    assert {s: len(t) for s, t in lists.items()} == {"cbs_nl": 54 + 71, "hagstofa": 1, "scb": 5}


def test_the_real_year_inside_the_key_contradicts_the_date():
    t = time_standard(frame("T:Aldur=0:Ár=1998:Kyn=0", [D(2100, 12, 31)], "x"), rules=ANNUAL_WITHIN)
    assert one(t, "time_reason") == "no_valid_period_other_year_in_the_key"
    same = time_standard(frame("T:Aldur=0:Ár=1998:Kyn=0", [D(1998, 12, 31)], "x"), rules=ANNUAL_WITHIN)
    assert one(same, "time_basis") == "user"
    age = time_standard(frame("T:LeeftijdBeginPeriode=1998", [D(2001, 12, 31)], "x"), rules=ANNUAL_WITHIN)
    assert one(age, "time_basis") == "user"                         # an age or a birth year is not the time axis


def test_a_month_inside_the_key_is_not_a_whole_year():
    t = time_standard(frame("T:Mánuður=3:Kyn=0", years(2000, 2010), "x"))
    assert one(t, "time_reason") == "no_valid_period_part_of_the_year_in_the_key" and t["frequency"].isna().all()
    m = time_standard(frame("T:Month=3:Kyn=0", months(D(2020, 1, 1), 12), "x"))
    assert one(m, "frequency") == "monthly"


def test_the_join_refuses_a_date_that_is_not_a_period():
    a, b = frame("ecb:X", years(2000, 2010)), frame("T:Ár=1998", [D(2100, 12, 31)], "x")
    with pytest.raises(TimeStandardError, match="no_valid_period_other_year_in_the_key"):
        join_periods(pd.concat([a, b]), basis=("declared", "user", "dates"), rules=ANNUAL_WITHIN)


# ---- dates that break date code-------------------------------------------------------------------------

def test_projections_are_kept_and_marked():
    t = std("ecb:X", years(2020, 2150))
    assert one(t, "frequency") == "annual" and t["future"].sum() == 2150 - 2026
    assert not t.loc[t["obs_date"] == D(2026, 12, 31), "future"].any()     # this year has started


def test_publisher_codes_are_not_years():
    t = std("nosuch:X", years(2015, 2020) + [D(9998, 12, 31), D(9999, 12, 31)])
    assert list(t["time_reason"])[-2:] == ["not_a_real_year"] * 2 and one(t.iloc[:-2], "frequency") == "annual"


def test_old_dates_text_dates_timestamps_and_missing_dates():
    assert std("nosuch:X", years(1, 5))["period_start"].iloc[0] == D(1, 1, 1)
    assert one(std("nosuch:X", [d.isoformat() for d in years(1500, 1600)]), "frequency") == "annual"
    assert one(std("nosuch:X", [pd.Timestamp(d) for d in years(2000, 2010)]), "frequency") == "annual"
    t = std("nosuch:X", years(2015, 2020) + [None, float("nan"), "soon"])
    assert list(t["time_reason"])[-3:] == ["no_date", "no_date", "unreadable_date"]


def test_two_rows_on_one_date_give_no_period():
    t = std("cbs_nl:X", sorted(months(D(2020, 1, 1), 12) + [D(2020, 7, 1)]))
    assert one(t, "time_reason") == "same_date_more_than_once"


# ---- the join refuses -----------------------------------------------------------------------------------

def test_the_join_refuses_what_is_not_known_or_not_accepted():
    a, b = frame("ecb:X", years(2010, 2020)), frame("nosuch:Y", years(2010, 2020, 1, 1))
    both = pd.concat([a, b])
    with pytest.raises(TimeStandardError, match="nosuch:Y: period_read_from_dates_only"):
        join_periods(both)
    j = join_periods(both, basis=("declared", "user", "dates"))
    assert len(j) == 11 and j.notna().all().all()
    with pytest.warns(UserWarning, match="nosuch:Y"):
        k = join_periods(both, on_unknown="drop")
    assert "nosuch:Y" not in k.columns and k.attrs["econdl_time_dropped"] == {
        "nosuch:Y": {"period_read_from_dates_only": 11}}


def test_the_join_refuses_two_calendars_and_two_frequencies():
    a, f = frame("ecb:X", years(2010, 2020)), frame("rba:F", years(2010, 2020, 6, 30))
    with pytest.raises(TimeStandardError, match="different calendars"):
        join_periods(pd.concat([a, f]), rules={"rba": TimeRule("annual", "end")})
    m = frame("ecb:M", months(D(2019, 1, 1), 24))
    with pytest.raises(TimeStandardError, match="different frequencies"):
        join_periods(pd.concat([a, m]))
    assert len(join_periods(pd.concat([a, m]), frequency="annual")) == 11


def test_the_join_refuses_two_values_for_one_period():
    a = frame("x:X", [D(2020, 3, 1), D(2020, 9, 1)])
    with pytest.raises(TimeStandardError, match="two values"):
        join_periods(a, rules={"x": TimeRule("annual", "within")})


def test_empty_frame_and_wrong_input():
    e = pd.DataFrame(columns=["series_id", "source", "obs_date", "value"])
    assert list(time_standard(e).columns) == list(e.columns) + TIME_COLUMNS
    with pytest.raises(ValueError, match="obs_date"):
        time_standard(pd.DataFrame({"series_id": []}))
    with pytest.raises(ValueError, match="already has"):
        time_standard(time_standard(e))


def test_a_served_csv_body_works():
    """The CSV that the API sends has no source column and has text dates (R601: test the served form)."""
    from econdl._http import parse_series_csv
    rows = b"series_id,obs_date,value\n" + b"".join(b"ilostat:X,%d-01-01,1.5\n" % y for y in range(2010, 2021))
    t = time_standard(parse_series_csv(b"# citation\n" + rows, content_length=str(len(rows) + 11)))
    assert (one(t, "frequency"), one(t, "time_basis"), t["period_end"].iloc[0]) == (
        "annual", "declared", D(2010, 12, 31))


def test_the_r_client_has_the_same_rule_table_and_the_same_cases():
    """R is not installed in CI, so CI holds the two tables equal and holds Python to the shared case file.
    clients/r/econdatalibrary/tests/time_standard.R holds R to the same file."""
    import re
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    with open(os.path.join(root, "clients", "r", "econdatalibrary", "R", "time_standard.R"), encoding="utf-8") as f:
        block = f.read().split(".EDL_FAMILY <- list(", 1)[1].split("\n)\n", 1)[0]
    in_r = {s: fam for fam, names in re.findall(r'(\w+) = "([^"]*)"', block) for s in names.split()}
    assert in_r == DECLARED

    with open(os.path.join(root, "clients", "r", "econdatalibrary", "R", "time_standard.R"), encoding="utf-8") as f:
        r_text = f.read()
    rules_py = econdl._timerules
    wrong = {}
    for line in re.findall(r"(\w+) = list\((all = .*?)\)[,\n]", r_text.split(".EDL_WRONG <- list(", 1)[1]
                           .split("\n)\n", 1)[0] + "\n", re.S):
        for rows, names in re.findall(r'`?([\w-]+)`? = "([^"]*)"', line[1]):
            wrong.setdefault(line[0], {}).update(dict.fromkeys(names.split(), rows))
    assert wrong == rules_py.WRONG_DATES
    keys = r_text.split(".EDL_KEY <- list(", 1)[1].split("\n)\n", 1)[0]
    in_r = {k: frozenset(re.sub(r"\\u([0-9a-f]{4})", lambda m: chr(int(m.group(1), 16)), v).split())
            for k, v in re.findall(r'(\w+) = "([^"]*)"', keys)}
    assert in_r == {"year": rules_py.KEY_YEAR, "month": rules_py.KEY_MONTH, "quarter": rules_py.KEY_QUARTER}

    want = pd.read_csv(os.path.join(root, "tests", "fixtures", "time_standard_cases.tsv"), sep="\t", dtype=str,
                       keep_default_na=False)
    assert want["series_id"].nunique() > 30
    got = time_standard(want[["series_id", "obs_date"]], as_of=NOW)
    for c in TIME_COLUMNS:
        text = ["NA" if v is None else str(v).upper() if isinstance(v, bool) else str(v) for v in got[c]]
        assert text == list(want[c]), c


def test_nothing_changes_for_a_caller_who_does_not_ask():
    a = frame("ecb:X", years(2010, 2012))
    w = econdl.to_wide(a)
    assert list(w.columns) == ["ecb:X"] and w.index.name == "obs_date"
