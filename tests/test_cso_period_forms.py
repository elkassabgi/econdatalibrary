"""cso: each form that CSO writes a period in, as read from CSO on 2026-12-24 (code, label, axis, one table that has it).

Two of them were read wrongly: '2026M6' was dropped (HSPAE26: 24 of 58 months stored) and '20202' on a half-year axis
was the second quarter (HMAA01: 1 April for 1 July). '2021Q03' was dropped too (PWLB01: the whole table)."""
from __future__ import annotations

import datetime as dt
import os
import sys

import pytest

pytest.importorskip("pyarrow")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))

from test_cso_search import Pass, quick  # noqa: E402,F401
from updater.strategies.fetchers import cso  # noqa: E402

ING = cso._ingester()
FORMS = [
    ("TLIST(A1)", "1996", "1996", "1996-12-31", "A0101"),
    ("TLIST(A1)", "2023", "2023 (Wave 5)", "2023-12-31", "GUI06"),
    ("TLIST(A1)", "1918", "1st Dáil December 1918", "1918-12-31", "G0502"),
    ("TLIST(A1)", "20112012", "2011/12", "2011-12-31", "HSPAE136"),
    ("TLIST(A1)", "2025M01", "January 2025", "2025-01-01", "EAACC11"),
    ("TLIST(A1)", "2021M10", "October 2021", "2021-10-01", "HSPAE26"),
    ("TLIST(A1)", "2026M6", "June 2026", "2026-06-01", "HSPAE26"),
    ("TLIST(H1)", "20201", "2020H1", "2020-01-01", "HMAA01"),
    ("TLIST(H1)", "20202", "2020H2", "2020-07-01", "HMAA01"),
    ("TLIST(H1)", "2011", "2011", "2011-12-31", "EB022"),
    ("TLIST(Q1)", "20144", "2014 October-December", "2014-10-01", "PFSA03"),
    ("TLIST(Q1)", "20202", "2020Q2", "2020-04-01", "the same code on a quarter axis"),
    ("TLIST(Q1)", "2004Q4", "2004Q4", "2004-10-01", "EQQ17"),
    ("TLIST(Q1)", "2021Q03", "2021Q03", "2021-07-01", "PWLB01"),
    ("TLIST(M1)", "202609", "2026September", "2026-09-01", "EIA03"),
    ("TLIST(M1)", "1975M01", "1975M01", "1975-01-01", "HSM09"),
    ("TLIST(M1)", "2007MO4", "2007MO4", "2007-04-01", "HSM09"),
    ("TLIST(M1)", "2017", "2017", "2017-12-31", "HSPAE128"),
    ("TLIST(W1)", "2020W12", "22/03/2020", "2020-03-16", "LRW20"),
    ("TLIST(W1)", "2020W01", "2020W01", "2019-12-30", "RIP01"),
    ("TLIST(W1)", "2019", "2019", "2019-12-31", "THA21"),
    ("TLIST(D1)", "2019M12D30", "2019 December 30", "2019-12-30", "RIP02"),
]
FORMS.append(("TLIST(A1)", "0", "2019", "2019-12-31", "a code that is only a position (PxWeb style)"))
# Left out on purpose: the date of a window is the owner's call.
WINDOWS = [("2021/2022", "2021/2022"), ("2018-2023", "2018-2023"), ("20182021", "2018-2021"), ("2012/17", "2012/17"),
           ("2011/12", "2011/12"), ("2009-10", "2009-10"), ("Q32021 - Q32022", "Q32021 - Q32022"), ("X", "April-May 2022")]


def body(axis, periods):
    return {"id": ["STATISTIC", axis], "size": [1, len(periods)], "role": {"time": [axis]},
            "dimension": {"STATISTIC": {"category": {"index": ["S"], "label": {"S": "s"}}},
                          axis: {"category": {"index": [c for c, _ in periods], "label": dict(periods)}}},
            "value": [float(i) for i in range(len(periods))]}


@pytest.mark.parametrize("axis,code,label,day,table", FORMS, ids=[f"{f[0]} {f[1]}" for f in FORMS])
def test_each_form_has_its_date(axis, code, label, day, table):
    b = body(axis, [(code, label)])
    assert ING.parse_jsonstat2(b, "CSO:T") == [("CSO:T:STATISTIC=S", dt.date.fromisoformat(day), 0.0)], table
    assert ING.undated_codes(b) == []


@pytest.mark.parametrize("code,label", WINDOWS)
def test_a_window_is_not_dated_and_not_named_as_our_fault(code, label):
    b = body("TLIST(A1)", [("2020", "2020"), (code, label)])
    assert [d for _, d, _ in ING.parse_jsonstat2(b, "CSO:T")] == [dt.date(2020, 12, 31)]
    assert ING.undated_codes(b) == []


@pytest.mark.parametrize("code", ["2021-05", "2021/05", "2021-12", "2011/01", "2019W53", "2021Q00", "2021Q05", "2021Q13", "2021M13", "2021M0"])
def test_a_period_that_does_not_exist_is_not_dated_and_is_named(code):
    b = body("TLIST(Q1)", [("2020", "2020"), (code, code)])
    assert len(ING.parse_jsonstat2(b, "CSO:T")) == 1 and ING.undated_codes(b) == [code]


def test_a_table_with_a_period_that_we_cannot_read_says_which(monkeypatch):
    b = body("TLIST(W1)", [("2020W01", "2020W01"), ("W02", "Week 2")])
    monkeypatch.setattr(ING, "get_json", lambda url: b)
    monkeypatch.setattr(ING, "RATE", 0)
    rows, outcome = ING.fetch_table_detailed("T")
    assert len(rows) == 1 and outcome == "1 period(s) not read: W02"
    b["dimension"]["TLIST(W1)"]["category"]["index"] = ["2020W01", "2020W02"]
    assert ING.fetch_table_detailed("T")[1] == "ok"


def test_such_a_table_is_stored_and_named_and_does_not_take_a_place_in_each_pass(tmp_path, monkeypatch):
    p = Pass(tmp_path, monkeypatch)
    p.outcome = {"LISTED1": "1 period(s) not read: W02"}
    res = p.run()
    assert res.status == "partial" and "LISTED1: 1 period(s) not read: W02" in res.error, res.error
    assert p.after == p.current(), "its release cursor moves too"
    assert any(":LISTED1:" in k for k in res.series_cursors), "what was read is stored and gets its CSV"
    p.held = p.pulled
    p.run()
    assert p.pulled == []


def test_a_list_that_cannot_be_kept_is_said(tmp_path, monkeypatch, capsys):
    p = Pass(tmp_path, monkeypatch)
    (p.dir / "_catalog.json").write_text("[]")

    def no(path, raw):
        raise OSError("full")
    monkeypatch.setattr(cso.blob, "write_bytes_atomic", no)
    from test_cso_search import row
    assert cso._matrix_subject_map({"T": row("T", 1)}) == {"T": "1_S1"}, "the pass goes on"
    assert "the table list was not kept (OSError)" in capsys.readouterr().out
