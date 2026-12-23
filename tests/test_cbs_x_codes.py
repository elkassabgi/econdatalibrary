"""CBS's '<year>X<nnn>' codes are dated from CBS's Title, or not at all.

Every code and title below is CBS's own (opendata.cbs.nl/ODataApi, read 2026-12-23). Until that day X000..X099 were
stored as year + 2, 31 July, and X100..X999 were dropped."""
import datetime as dt
import os
import sys
import urllib.parse

import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jobs import ingest_cbs_nl as m  # noqa: E402

D = dt.date


@pytest.mark.parametrize("code,title,date,tag", [
    ("2016X000", "2016 - 2018", D(2016, 1, 1), "2y"),                                 # 85071NED
    ("1861X000", "1861 tot 1866", D(1861, 1, 1), "5y"),                               # 37450
    ("2011X000", "2008/2011", D(2008, 1, 1), "3y"),                                   # 81976NED: the code is the END
    ("1950X000", "1950-2005", D(1950, 1, 1), "55y"),                                  # 80004ned
    ("1971X000", "1971 week 0 (3 dagen)", D(1971, 1, 1), "week-0"),                   # 70895ned
    ("1982X000", "1982 week 0  (3 days)", D(1982, 1, 1), "week-0"),                   # 70895ENG
    ("2016X000", "2016 30 januari - 2016  5 februari", D(2016, 1, 30), "7d"),         # 37117
    ("2001X091", "2001 30 december - 5 januari", D(2001, 12, 30), "7d"),
    ("1996X000", "1996 Huurwaarde oude definitie", D(1996, 12, 31), "huurwaarde-oude-definitie"),    # 60046ned
    ("2001X011", "2001 januari 31-02", D(2001, 1, 31), "nr-02"),                      # 37137emi: day, issue
    ("2004X100", "2004 april 23-01", D(2004, 4, 23), "nr-01"),                        # X100 and up were dropped
    ("1989X001", "1989/1990 winterperiode", D(1989, 12, 31), "winterperiode"),        # 37282
    ("1992X001", "1992 1e-3e kwartaal", D(1992, 1, 1), "1e-3e-kwartaal"),             # 37488
    ("2005X004", "2005 week 49 - 52 (1)", D.fromisocalendar(2005, 49, 1), "week-49-52-1"),           # 37456
    ("2025X000", "2025 januari-september", D(2025, 1, 1), "januari-september"),       # 37448
    ("1989M302", "1988 december - 1989 februari", D(1988, 12, 1), "3m"),              # 37914: these were dropped
    ("2000M302", "1999 Dec./2000 Feb.", D(1999, 12, 1), "3m"),                        # 70173eng
    ("2001VS03", "2001 januari-maart", D(2001, 1, 1), "januari-maart"),               # 03716: dropped too
    ("1984XJ00", "1984", D(1984, 12, 31), "XJ00"),                                    # 7121shfo: dropped too
    ("2002X181", "2002 27 juli - 2 aug", D(2002, 7, 27), "7d"),
    ("2000X001", "24 september 1999 tot 29 september 2000", D(1999, 9, 24), "span"),  # 71020ned
    ("1995X001", "Totaal op zondag in 1995", D(1995, 12, 31), "totaal-op-zondag"),    # 70703ned
    ("1990X001", "Augustus-november 1990", D(1990, 8, 1), "augustus-november"),       # 70254NED
    ("1999X002", "1999 31 december nader voorlopig", D(1999, 12, 31), "nader-voorlopig"),            # 70742ned
    ("2011X001", "2011 januari na herberekening", D(2011, 1, 1), "na-herberekening"), # 71311ned
    ("2004X318", "2004 1 oktober", D(2004, 10, 1), "day"),                            # 37117
    ("1960X001", "Januari   1931/1960", D(1931, 1, 1), "januari-29y"),                # 7219WEER
    ("1971X000", "Climate 1971 to 2000", D(1971, 1, 1), "climate-29y"),               # 80370eng
    ("1999X002", "31-12-1999 nv, herzien", D(1999, 12, 31), "nv-herzien"),            # 7258BAAN
    ("2006X001", "2006 december", D(2006, 12, 1), "X001"),                            # 80339ned
    ("2008XW04", "2008 4e kwartaal voor revisie", D(2008, 10, 1), "quarter-voor-revisie"),           # 82824NED
    ("2008XJ00", "2008 voor revisie", D(2008, 12, 31), "voor-revisie"),
    ("1995X001", "1995", D(1995, 12, 31), "X001"),                                    # 03722GLD
    ("2000X001", "2000 (najaarsenquête 1999)", D(2000, 12, 31), "najaarsenquete-1y-earlier"),        # 37129
    ("2003X001", "2003/'04 naar 2004/'05", D(2005, 7, 31), None),                     # 71170ned, two school years: as before
    ("2005X001", "2003/'04 - 2004/'05", D(2005, 7, 31), "2-school-years"),            # 71772ned: here the code is the END
    ("2012X000", "2012/'13 Oude methode", D(2013, 7, 31), "oude-methode"),            # 71291ned
    ("2000X001", "1996-2000", D(1996, 1, 1), "4y"),                                   # 60009
    ("2006X002", "2006 december voorlopig", D(2006, 12, 1), "voorlopig"),             # 71813ned
])
def test_the_title_gives_the_date_and_the_mark(code, title, date, tag):
    assert m.resolve_period(code, {code: title}) == (date, tag)


@pytest.mark.parametrize("code,title", [
    ("2000X011", "Herfstperiode 2000"),                         # a season with no published dates
    ("2000X001", "1995/1996-1999/2000"),                        # 60010
    ("1985X001", "winter  1985"),                               # CDIENST1
    ("2006X000", "2006 januari-I"),                             # 70699ned
    ("2003M302", "2003 December - 2003 February"),              # 37948eng: CBS's typing error
    ("2016X974", "Totaal aantal vakantiedagen"),
    ("2011X680", "2010 1 oktober "),                            # the code and the title name different years
    ("2015X995", "2015 26 december - 2016  1 december"),        # CBS's typing error: not a week
    ("2001X005", "2001 februari 31-01"),                        # no such day
    ("2001X005", None),                                         # CBS lists no title
    ("2001X005", ""),
])
def test_a_title_that_gives_no_date_gives_no_date_and_keeps_the_code(code, title):
    before = dict(m.PERIOD_DISCARDS)
    assert m.resolve_period(code, {} if title is None else {code: title}) == (None, m.UNDATED + code)
    assert m.discards_since(before).get("X-no-date-kept") == 1


def test_no_x_code_is_ever_dated_by_its_shape():
    for code in ("1971X000", "1971x000", "2003X001", "2016X032", "2004X353"):
        assert m.parse_cbs_period(code) is None


def test_CONTROL_school_years_keep_31_july_and_need_no_title():
    class NoTitles:
        fetched = False

        def get(self, *_a):
            pytest.fail("a school year asked for titles")
    assert m.resolve_period("2005SJ00", NoTitles()) == (D(2006, 7, 31), None)


def test_failed_titles_conclude_nothing():
    class Failed(dict):
        failed = True
        fetched = True
    assert m.resolve_period("2016X000", Failed()) == (None, None)     # the caller rewinds the page


def _crawl(tmp_path, monkeypatch, column, kind, titles):
    """The REAL ingest_table on a table of one row for each code; only the HTTP boundary is replaced."""
    rows = [{"ID": i, column: c, "Peilmoment": "A041747", "V_1": float(i)} for i, c in enumerate(titles)]
    props = [{"Key": column, "Type": kind}, {"Key": "Peilmoment", "Type": "Dimension"},
             {"Key": "V_1", "Type": "Topic", "Datatype": "Double"}]

    def get_json(url):
        if "/DataProperties" in url:
            return {"value": props}
        if "TypedDataSet" not in url:
            return {"value": [{"Key": c, "Title": t} for c, t in titles.items()]}
        q = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        skip = int(q.get("$skip", ["0"])[0])
        return {"value": rows[skip:skip + int(q.get("$top", ["50"])[0])]}
    monkeypatch.setattr(m, "get_json", get_json)
    monkeypatch.setattr(m, "get_table_columns", lambda _t: ["ID", column, "Peilmoment", "V_1"])
    monkeypatch.setattr(m, "table_row_count", lambda _t: len(rows))
    m.ingest_table("T", "t", str(tmp_path), "2026-01-01T00:00:00")
    t = pq.read_table(tmp_path / "T.parquet").to_pylist()
    return sorted((r["series_key"], r["obs_date"], r["value"]) for r in t)


def test_a_crawl_loses_no_row_and_stores_no_made_up_date(tmp_path, monkeypatch):
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension",
                 {"2016JJ00": "2016", "2016X000": "2016 - 2018", "2000X011": "Herfstperiode 2000"})
    assert got == [("Peilmoment=A041747:V_1", D(2016, 12, 31), 0.0),
                   ("Peilmoment=A041747:period_span=2y:V_1", D(2016, 1, 1), 1.0),
                   ("Peilmoment=A041747:period_undated=2000X011:V_1", None, 2.0)]


def test_a_year_that_names_a_group_is_not_a_date(tmp_path, monkeypatch):
    got = _crawl(tmp_path, monkeypatch, "Startjaar", "Dimension", {"2008SJ00": "2008", "2010SJ00": "2010"})
    assert got == [("Peilmoment=A041747:Startjaar=2008SJ00:period_undated=no-time-axis:V_1", None, 0.0),
                   ("Peilmoment=A041747:Startjaar=2010SJ00:period_undated=no-time-axis:V_1", None, 1.0)]


@pytest.mark.parametrize("column,kind", [("Startjaar", "TimeDimension"), ("AllPeriods", "Dimension")])
def test_CONTROL_a_declared_or_plainly_named_time_axis_keeps_its_dates(tmp_path, monkeypatch, column, kind):
    got = _crawl(tmp_path, monkeypatch, column, kind, {"2008JJ00": "2008"})
    assert got == [("Peilmoment=A041747:V_1", D(2008, 12, 31), 0.0)]


def test_a_column_of_x_codes_only_is_still_the_period_column(monkeypatch):
    monkeypatch.setattr(m, "get_json", lambda *_a, **_k: {"value": [{"PeriodeX": "2016X000"}, {"PeriodeX": "2017X000"}]})
    assert m._find_period_col("t", ["PeriodeX", "Regio"]) == "PeriodeX"
    monkeypatch.setattr(m, "get_json", lambda *_a, **_k: {"value": [{"PeriodeX": "40 jaar"}, {"PeriodeX": "50 jaar"}]})
    assert m._find_period_col("t", ["PeriodeX", "Regio"]) is None
