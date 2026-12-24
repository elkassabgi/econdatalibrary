"""ssb: the time codes that are not a plain period - a span of years, a "termin", and a period with a mark - in the pass and in the first load."""
import datetime as dt
import importlib.util
import os

import pyarrow as pa
import pytest

from core import pxweb
from updater.strategies.fetchers import ssb

_spec = importlib.util.spec_from_file_location("ingest_ssb_spans", os.path.join(os.path.dirname(__file__), "..", "jobs", "ingest_ssb.py"))
job = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(job)
BOTH = pytest.mark.parametrize("m", [ssb, job])


def table(times, values, regions=("0101", "1902")):
    def index(codes):
        return {"category": {"index": {c: i for i, c in enumerate(codes)}}}
    return {"id": ["Region", "ContentsCode", "Tid"], "size": [len(regions), 1, len(times)], "value": values,
            "dimension": {"Region": index(regions), "ContentsCode": index(["Felt"]), "Tid": index(times)}}


def key(region, mark=""):
    return f"SSB:T:Region={region}:ContentsCode=Felt" + (f":period_mark={mark}" if mark else "")


@BOTH
def test_dates(m):
    want = {"1986-1987": (dt.date(1986, 12, 31), ""), "2016-2020": (dt.date(2016, 12, 31), ""), "2011T3": (dt.date(2011, 5, 1), ""),
            "2011T6": (dt.date(2011, 11, 1), ""), "2003 Forel\u00f8pig": (dt.date(2003, 12, 31), "Forel\u00f8pig"), "2008K2 Ny": (dt.date(2008, 4, 1), "Ny"),
            "2023-01-05": (dt.date(2023, 1, 5), ""), "2023": (dt.date(2023, 12, 31), "")}
    want.update(dict.fromkeys(("2020-2016", "1000-1010", "2011T7", "2003 Other", "Ny", "0-17", ""), (None, "")))
    assert m.time_points(want) == want


@BOTH
def test_the_grammar_that_finds_the_time_axis_does_not_read_spans_or_marks(m):
    """A cohort "1990-2000" must not make its list the time axis of a table without a flag."""
    assert m.parse_date("1990-2000") is None and m.parse_date("2003 Ny") is None
    j = {"id": ["Cohort", "Tid"], "size": [2, 1], "value": [1, 2],
         "dimension": {"Cohort": {"category": {"index": {"1990-2000": 0, "2001-2010": 1}}}, "Tid": {"category": {"index": {"2020": 0}}}}}
    assert sorted(m.parse_jsonstat2(j, "T")) == [("SSB:T:Cohort=1990-2000", dt.date(2020, 12, 31), 1.0), ("SSB:T:Cohort=2001-2010", dt.date(2020, 12, 31), 2.0)]


@BOTH
def test_a_table_of_seasons(m):
    """FeltHjort: four-digit region codes beside seasons. The region stays in the key, the season gives the date."""
    assert sorted(m.parse_jsonstat2(table(["1986-1987", "1987-1988"], [1, 2, 3, None]), "T", "Tid")) == [
        (key("0101"), dt.date(1986, 12, 31), 1.0), (key("0101"), dt.date(1987, 12, 31), 2.0), (key("1902"), dt.date(1986, 12, 31), 3.0)]


@BOTH
def test_a_year_that_stands_twice_loses_no_number(m):
    rows = m.parse_jsonstat2(table(["2003", "2003 Forel\u00f8pig", "2004"], [1, 2, 3], ("0301",)), "T", "Tid")
    assert sorted(rows) == [(key("0301"), dt.date(2003, 12, 31), 1.0), (key("0301"), dt.date(2004, 12, 31), 3.0),
                            (key("0301", "Forel\u00f8pig"), dt.date(2003, 12, 31), 2.0)]
    assert pxweb.date_parse_rate(["2003 Forel\u00f8pig"], m.parse_date) == 0


@BOTH
def test_a_span_beside_its_first_year_loses_no_number(m):
    """The span has the date of another code: it gets a series of its own, also when the answer has only the span."""
    codes = ["2016", "2016-2020", "2017", "2018-2019", "2018-2022"]
    first, span = dt.date(2016, 12, 31), dt.date(2018, 12, 31)
    rows = m.parse_jsonstat2(table(codes, [1, 2, 3, 4, 5], ("0301",)), "T", "Tid")
    assert sorted(rows) == sorted([(key("0301"), first, 1.0), (key("0301", "2016-2020"), first, 2.0), (key("0301"), dt.date(2017, 12, 31), 3.0),
                                   (key("0301", "2018-2019"), span, 4.0), (key("0301", "2018-2022"), span, 5.0)])
    assert m.parse_jsonstat2(table(["2016-2020"], [2], ("0301",)), "T", "Tid", codes) == [(key("0301", "2016-2020"), first, 2.0)]


def test_the_pass_asks_for_a_new_season_and_a_new_marked_year():
    assert ssb._newer_codes(["2022-2023", "2023-2024", "2024 Ny"], dt.date(2022, 12, 31)) == ["2023-2024", "2024 Ny"]


@pytest.mark.parametrize("held, listed, asked", [
    ([(2023, ""), (2024, "Forel\u00f8pig")], ["2023", "2024"], ["2024"]),                    # provisional stored, then the final alone
    ([(2023, ""), (2024, "Forel\u00f8pig")], ["2023", "2024", "2024 Ny"], ["2024", "2024 Ny"]),
    ([(2023, ""), (2024, "")], ["2023", "2024 Ny"], ["2024 Ny"]),                            # the new form after the plain year
    ([(2023, ""), (2024, "")], ["2023", "2024", "2024 Ny"], ["2024", "2024 Ny"]),
    ([(2024, "Forel\u00f8pig")], ["2023", "2024"], ["2024"]),                                # marked rows only
    ([(2023, ""), (2024, "")], ["2023", "2024", "2024-2025"], ["2024", "2024-2025"]),        # a second code with one first year
    ([(2023, ""), (2024, "")], ["2023", "2024"], []),                                        # a quiet table stays quiet
])
def test_a_marked_period_does_not_hide_another_one_of_its_date(monkeypatch, held, listed, asked):
    rows = [(key("0301", m), dt.date(y, 12, 31)) for y, m in held]
    stored = pa.table({"series_key": [r[0] for r in rows], "obs_date": [r[1] for r in rows], "value": [1.0] * len(rows)})
    monkeypatch.setattr(ssb.blob, "exists", lambda p: True)
    monkeypatch.setattr(ssb.blob, "read_table", lambda p: stored)
    assert ssb._newer_codes(listed, ssb._per_table_max("x")["T"]) == asked


@pytest.mark.parametrize("marks, held", [(("", "Ny"), 3), (("Ny",), 3), (("",), 3)])
def test_the_width_of_a_table_does_not_count_a_marked_period_beside_the_plain_one(monkeypatch, marks, held):
    keys = [key(r, m) for r in ("0101", "0301", "1902") for m in marks]
    stored = pa.table({"series_key": keys, "obs_date": [dt.date(2024, 12, 31)] * len(keys), "value": [1.0] * len(keys)})
    monkeypatch.setattr(ssb.blob, "exists", lambda p: True)
    monkeypatch.setattr(ssb.blob, "read_table", lambda p: stored)
    ssb._per_table_max("x")
    assert ssb._WIDTH.held["T"] == held


def test_the_job_judges_the_labels_in_their_own_list():
    j = table(["1986-1987"], [1], ("0301",))
    j["dimension"]["Tid"]["category"]["label"] = {"1986-1987": "1986/1987"}
    assert job.parse_jsonstat2(j, "T", "Tid") == [(key("0301"), dt.date(1986, 12, 31), 1.0)]
