"""ssb: a time code that is a span of years is dated to the year in which it begins, in the pass and in the first load."""
import datetime as dt
import importlib.util
import os

import pytest

from updater.strategies.fetchers import ssb

_spec = importlib.util.spec_from_file_location("ingest_ssb_spans", os.path.join(os.path.dirname(__file__), "..", "jobs", "ingest_ssb.py"))
job = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(job)


@pytest.mark.parametrize("parse", [ssb.parse_date, job.parse_date])
def test_dates(parse):
    assert parse("1986-1987") == dt.date(1986, 12, 31)
    assert parse("2016-2020") == dt.date(2016, 12, 31)
    assert parse("2020-2016") is None
    assert parse("2008K1 Ny") is None and parse("2003 Foreløpig") is None and parse("2011T3") is None
    assert parse("2023-01-05") == dt.date(2023, 1, 5) and parse("2023") == dt.date(2023, 12, 31)


@pytest.mark.parametrize("parse", [ssb.parse_jsonstat2, job.parse_jsonstat2])
def test_a_table_of_seasons(parse):
    """FeltHjort: four-digit region codes beside seasons. The region stays in the key, the season gives the date."""
    j = {"id": ["Region", "ContentsCode", "Tid"], "size": [2, 1, 2], "value": [1, 2, 3, None],
         "dimension": {"Region": {"category": {"index": {"0101": 0, "1902": 1}}}, "ContentsCode": {"category": {"index": {"Felt": 0}}},
                       "Tid": {"category": {"index": {"1986-1987": 0, "1987-1988": 1}}}}}
    assert sorted(parse(j, "FeltHjort", "Tid")) == [
        ("SSB:FeltHjort:Region=0101:ContentsCode=Felt", dt.date(1986, 12, 31), 1.0),
        ("SSB:FeltHjort:Region=0101:ContentsCode=Felt", dt.date(1987, 12, 31), 2.0),
        ("SSB:FeltHjort:Region=1902:ContentsCode=Felt", dt.date(1986, 12, 31), 3.0)]
