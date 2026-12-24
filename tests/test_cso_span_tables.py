"""cso: tables whose time axis holds spans of time (owner's yes of 2026-12-24, number 13: 282 tables).

The date is the END of the span and the span stands in the series key. Only the tables of jobs/cso_span_tables.tsv."""
from __future__ import annotations

import collections
import datetime as dt
import json
import os
import sys

import pytest

pytest.importorskip("pyarrow")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater.strategies.fetchers import cso  # noqa: E402

ING = cso._ingester()
# kind, code, label, date, what stands in the key: each form that CSO wrote on 2026-12-24
FORMS = [
    ("months", "April-May2022", "April-May 2022", "2022-05-01", "April-May 2022"),
    ("months", "April-May 2022", "April-May 2022", "2022-05-01", "April-May 2022"),
    ("years", "2018-2025", "2018-2025", "2025-12-31", "2018-2025"),
    ("years", "20072009", "2007-2009", "2009-12-31", "2007-2009"),
    ("years", "2013/16", "2013-2016", "2016-12-31", "2013-2016"),
    ("years", "1999/01", "1999/01", "2001-12-31", "1999/01"),
    ("census", "2021/2022", "2021/2022", "2022-12-31", "2021/2022"),
    ("quarters", "Q32021 - Q32022", "Q32021 - Q32022", "2022-07-01", "Q32021 - Q32022"),
]


def one(kind):
    return min(m for m, k in ING.SPAN_TABLES.items() if k == kind)


def body(periods, axis="TLIST(A1)", values=None):
    return {"id": ["STATISTIC", axis, "C1"], "size": [1, len(periods), 2], "role": {"time": [axis]},
            "dimension": {"STATISTIC": {"category": {"index": ["S"], "label": {"S": "s"}}},
                          axis: {"category": {"index": [c for c, _ in periods], "label": dict(periods)}},
                          "C1": {"category": {"index": ["a", "b"], "label": {"a": "A", "b": "B"}}}},
            "value": values or [float(i) for i in range(2 * len(periods))]}


def test_the_list_is_the_one_that_the_owner_said_yes_to():
    n = collections.Counter(ING.SPAN_TABLES.values())
    assert n == {"months": 171, "years": 66, "census": 42, "quarters": 3, "school year": 5}
    assert sum(n.values()) - n["school year"] == 282
    with open(ING.SPAN_LIST, encoding="utf-8") as f:
        names = [ln.split("\t")[0] for ln in f if ln.strip() and not ln.startswith("#")][1:]
    assert names == sorted(set(names)), "a table stands two times"


@pytest.mark.parametrize("kind,code,label,day,text", FORMS, ids=[f[1] for f in FORMS])
def test_a_span_has_the_date_of_its_end_and_stands_in_the_key(kind, code, label, day, text):
    b, mtr = body([(code, label)]), one(kind)
    d = dt.date.fromisoformat(day)
    assert ING.parse_jsonstat2(b, f"CSO:{mtr}") == [(f"CSO:{mtr}:STATISTIC=S:C1=a:PERIOD={text}", d, 0.0),
                                                    (f"CSO:{mtr}:STATISTIC=S:C1=b:PERIOD={text}", d, 1.0)]
    assert ING.undated_codes(b, mtr) == []
    # the same body under another name is not dated by this rule
    assert not [r for r in ING.parse_jsonstat2(b, "CSO:ZZ99") if "PERIOD=" in r[0]]


@pytest.mark.parametrize("code,label", [("2021/2022", "2021/2022"), ("20212022", "2021/2022"), ("20212022", "20212022"),
                                        ("2021-2022", "2021-2022"), ("2021 - 2022", "2021 - 2022"), ("2021/22", "2021/22")])
def test_the_joint_census_is_2022_in_each_form_and_in_each_of_the_42_tables(code, label):
    census = [m for m, k in ING.SPAN_TABLES.items() if k == "census"]
    assert len(census) == 42
    for m in census:
        assert ING.span_period(m, code, label) == (dt.date(2022, 12, 31), label), m


@pytest.mark.parametrize("mtr,day,text", [("CPNI20", "2022-12-31", ":PERIOD=2021/2022"), ("EOSA01", "2017-12-31", ":PERIOD=2012-2017"),
                                          ("EAACC22", "2023-12-31", "")])
def test_the_real_answers_of_cso(mtr, day, text):
    """The whole bodies that CSO sent on 2026-10-18: each cell with a value is one row."""
    with open(os.path.join(ROOT, "tests", "fixtures", "cso", f"{mtr}.json"), encoding="utf-8") as f:
        b = json.load(f)
    rows = ING.parse_jsonstat2(b, f"CSO:{mtr}")
    vals = b["value"].values() if isinstance(b["value"], dict) else b["value"]
    assert rows and len(rows) == sum(v is not None for v in vals) == len({k for k, _, _ in rows})
    assert {str(d) for _, d, _ in rows} == {day} and all(k.endswith(text) for k, _, _ in rows)
    assert ING.undated_codes(b, mtr) == []


def test_a_school_year_keeps_the_date_of_its_begin():
    """As EDA21 ('2003-2004' stands on 2003-12-31): all school-year tables of CSO are dated in one way."""
    for m, code in (("HEA01", "2016 - 2017"), ("EAACC21", "2023/2024")):
        rows = ING.parse_jsonstat2(body([(code, code)]), f"CSO:{m}")
        assert rows == [(f"CSO:{m}:STATISTIC=S:C1={c}", dt.date(int(code[:4]), 12, 31), v) for c, v in (("a", 0.0), ("b", 1.0))]
    b = body([("2016 - 2017", "2016 - 2017"), ("2016 - 2019", "2016 - 2019")])
    assert len(ING.parse_jsonstat2(b, "CSO:HEA01")) == 2 and ING.undated_codes(b, "HEA01") == ["2016 - 2019"]


def test_spans_with_the_same_end_stay_apart():
    m = one("years")
    rows = ING.parse_jsonstat2(body([("2010-2015", "2010-2015"), ("2012-2015", "2012-2015")]), f"CSO:{m}")
    assert len(rows) == 4 == len({(k, d) for k, d, _ in rows}) and {d for _, d, _ in rows} == {dt.date(2015, 12, 31)}


def test_a_single_period_in_a_span_table_has_its_own_date_and_no_span():
    rows = ING.parse_jsonstat2(body([("2018", "2018"), ("2018-2021", "2018-2021")]), f"CSO:{one('years')}")
    assert [(k.split(":")[-1], str(d)) for k, d, _ in rows] == [("C1=a", "2018-12-31"), ("C1=b", "2018-12-31"),
                                                                 ("PERIOD=2018-2021", "2021-12-31"), ("PERIOD=2018-2021", "2021-12-31")]


@pytest.mark.parametrize("code,label", [("2021-2018", "2021-2018"), ("2018-2018", "2018-2018"), ("December-January 2023", "December-January 2023"),
                                        ("Aprl-May 2022", "Aprl-May 2022"), ("Q32022 - Q32021", "Q32022 - Q32021"), ("2018-2021", "2018-2022"),
                                        ("2020-2021", "2021-2022"), ("20202021", "2021/2022"), ("2020/2021", "2021-2022"),
                                        ("17001750", "1700-1750"), ("2095-2120", "2095-2120"), ("X", "Wave 3"), ("X-Y", "")])
@pytest.mark.parametrize("kind", ["years", "census", "school year"])
def test_what_is_not_a_clear_span_is_not_dated_and_is_named(kind, code, label):
    """Three pairs are consecutive years, which parse_date would read as a school year (reader aacb, 2026-12-24)."""
    m = one(kind)
    b = body([("2020", "2020"), (code, label)])
    assert len(ING.parse_jsonstat2(b, f"CSO:{m}")) == 2 and ING.undated_codes(b, m) == [code]


def test_the_search_for_old_copies_has_the_same_list():
    from updater.strategies.fetchers import _cso_copies
    assert set(_cso_copies.SPAN_TABLES) == set(ING.SPAN_TABLES) == cso.SPAN_TABLES
    m = one("years")
    assert _cso_copies.form_of(f"CSO:{m}:C1=a:PERIOD=2018-2021") == _cso_copies.form_of(f"CSO:{m}:C1=a") == f"CSO:{m}:C1="
    assert _cso_copies.form_of("CSO:ZZ99:C1=a:PERIOD=1") == "CSO:ZZ99:C1=:PERIOD=", "a dimension of any other table"
    assert _cso_copies.form_of(f"CSO:{m}:PERIOD=1:C1=a") == f"CSO:{m}:PERIOD=:C1=", "only at the end"


@pytest.mark.parametrize("code", ["2018-2023", "20182021", "April-May 2022"])
def test_a_table_that_is_not_in_the_list_is_as_before(code):
    assert "EDA21" not in ING.SPAN_TABLES
    b = body([("2020", "2020"), (code, code)])
    assert {d for _, d, _ in ING.parse_jsonstat2(b, "CSO:EDA21")} == {dt.date(2020, 12, 31)}
    assert ING.undated_codes(b, "EDA21") == [] == ING.undated_codes(b)


def test_the_loader_gives_the_name_of_the_table(monkeypatch):
    b, m = body([("2018-2021", "2018-2021"), ("2012-2015", "2012-2016")]), one("years")
    monkeypatch.setattr(ING, "get_json", lambda url: b)
    monkeypatch.setattr(ING, "RATE", 0)
    rows, outcome = ING.fetch_table_detailed(m)
    assert len(rows) == 2 and "2012-2015" in outcome, "a span of such a table that is not read is named, never left out in silence"
    assert ING.fetch_table_detailed("ZZ99")[0] == []
