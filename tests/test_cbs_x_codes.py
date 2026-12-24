"""CBS's '<year>X<nnn>' codes are dated from CBS's Title, or not at all.

Every code and title below is CBS's own (opendata.cbs.nl/ODataApi, read 2026-12-23). Until that day X000..X099 were
stored as year + 2, 31 July, and X100..X999 were dropped."""
import datetime as dt
import json
import os
import sys
import urllib.parse

import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jobs import ingest_cbs_nl as m  # noqa: E402
from tests.test_cbs_crawl_resume import cbs_stands_still  # noqa: E402,F401 - a fixture

D = dt.date


@pytest.mark.parametrize("code,title,date,tag", [
    ("2016X000", "2016 - 2018", D(2016, 1, 1), "3y"),                                 # 85071NED
    ("1861X000", "1861 tot 1866", D(1861, 1, 1), "5y"),                               # 37450
    ("2011X000", "2008/2011", D(2008, 1, 1), "4y"),                                   # 81976NED: the code is the END
    ("1950X000", "1950-2005", D(1950, 1, 1), "56y"),                                  # 80004ned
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
    ("1960X001", "Januari   1931/1960", D(1931, 1, 1), "januari-30y"),                # 7219WEER
    ("1971X000", "Climate 1971 to 2000", D(1971, 1, 1), "climate-30y"),               # 80370eng
    ("1971X000", "Langjarige gemiddelden 1971 tot 2000", D(1971, 1, 1), "langjarige-gemiddelden-30y"),   # 80182ned
    ("1997X001", "1997/2000", D(1997, 1, 1), "4y"),                                   # 71885ned
    ("2000X001", "Totaal 1996-2000", D(1996, 1, 1), "totaal-5y"),                     # 71540ned
    ("1999X002", "31-12-1999 nv, herzien", D(1999, 12, 31), "nv-herzien"),            # 7258BAAN
    ("2006X001", "2006 december", D(2006, 12, 1), "X001"),                            # 80339ned
    ("2008XW04", "2008 4e kwartaal voor revisie", D(2008, 10, 1), "quarter-voor-revisie"),           # 82824NED
    ("2008XJ00", "2008 voor revisie", D(2008, 12, 31), "voor-revisie"),
    ("1995X001", "1995", D(1995, 12, 31), "X001"),                                    # 03722GLD
    ("2000X001", "2000 (najaarsenquête 1999)", D(2000, 12, 31), "najaarsenquete-1y-earlier"),        # 37129
    ("2003X001", "2003/'04 naar 2004/'05", D(2005, 7, 31), None),                     # 71170ned, two school years: as before
    ("2005X001", "2003/'04 - 2004/'05", D(2005, 7, 31), "2-school-years"),            # 71772ned: here the code is the END
    ("2012X000", "2012/'13 Oude methode", D(2013, 7, 31), "oude-methode"),            # 71291ned
    ("2000X001", "1996-2000", D(1996, 1, 1), "5y"),                                   # 60009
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


@pytest.mark.parametrize("code,title,date,tag", [
    ("1993JJ00", "January 1st 1993", D(1993, 1, 1), "day"),                           # 07223ENG: was 31 December 1993
    ("2006JJ00", "2006, 1 januari", D(2006, 1, 1), "day"),                            # 80232ned
    ("2001JJ00", "2001, vrijdag 28 september", D(2001, 9, 28), "day"),                # 81560NED
    ("2013JJ00", "2013. vrijdag 27 september", D(2013, 9, 27), "day"),
    ("2015HJ02", "31 december 2015", D(2015, 12, 31), "day"),                         # 82967NED: was 1 July
    ("2015KW01", "31 maart 2015", D(2015, 3, 31), "day"),
    ("2002JJ00", "28 september 2001 tot 27 september 2002", D(2001, 9, 28), "span"),  # 81571NED
    ("2026JJ00", "2026 januari-juli*", D(2026, 7, 31), "year-to-date"),                # 85430NED: was a day in the future
    ("2026JJ00", "2026 januari-augustus*", D(2026, 8, 31), "year-to-date"),            # next month: the same series
    ("2022JJ00", "2022 January-October", D(2022, 10, 31), "year-to-date"),            # 70017eng
    ("2028JJ00", "2028 januari-februari", D(2028, 2, 29), "year-to-date"),
    ("2027JJ00", "2027 januari", D(2027, 1, 31), "year-to-date"),                      # such a table in its first month
    ("2027JJ00", "2027 mei", D(2027, 5, 1), "mei"),
    ("2026JJ00", "2026 t/m Q2", D(2026, 6, 30), "year-to-date"),                      # 85005NED: CBS's text says 30 June
    ("2026JJ00", "2026 t/m 3e kwartaal", D(2026, 9, 30), "year-to-date"),
    ("2026JJ00", "2026 1e halfjaar", None, "undated:2026JJ00"),                       # the guard: ends before 31 December
    ("2026JJ00", "2026 januari en februari", None, "undated:2026JJ00"),
    ("2026JJ00", "2026 t/m week 40", None, "undated:2026JJ00"),
    ("1995SJ00", "1995/'04", None, "undated:1995SJ00"),                               # 71206ned: was 31 July 1996
    ("2003JJ00", "2003/'04", None, "undated:2003JJ00"),                               # 80029ned
    ("2017JJ00", "2017/2018", None, "undated:2017JJ00"),                              # a table without a text about it
    ("1996SJ00", "1995/'96", D(1996, 7, 31), None),                                   # 80006eng: the code is the END year
    ("2008SJ00", "2008/'09 naar 2009/'10", D(2010, 7, 31), None),                     # 84553NED: two school years
])
def test_a_label_that_names_another_period_than_the_code_decides(code, title, date, tag):
    assert m.resolve_period(code, {code: title}) == (date, tag)


@pytest.mark.parametrize("code,title,date", [
    ("2005SJ00", "2005/'06", D(2006, 7, 31)), ("1989SJ00", "Cohort 1989", D(1990, 7, 31)),
    ("2012SJ00", "2012/'13 Nieuwe methode", D(2013, 7, 31)),
    ("1839JJ00", "1939", D(1839, 12, 31)),                                            # 71554eng: a typing error of CBS
    ("1994JJ00", "2015", D(1994, 12, 31)), ("2019KW01", "20189 1e kwartaal", D(2019, 1, 1)),
    ("2001JJ00", "2001 na revisie", D(2001, 12, 31)), ("1995JJ00", "1995 januari-1995 december", D(1995, 12, 31)),
    ("2003JJ00", "2003 januari-december", D(2003, 12, 31)), ("2010JJ00", "2010 december", D(2010, 12, 31)),
    ("2026JJ00", "2026 t/m Q4", D(2026, 12, 31)), ("1980JJ00", "1980-I", D(1980, 12, 31)),
    ("1997JJ00", "1997 jaargem. /jaartotaal", D(1997, 12, 31)),
    ("2022JJ00", "2022*", D(2022, 12, 31)), ("2022JJ00", None, D(2022, 12, 31)),
])
def test_CONTROL_every_other_label_leaves_the_code_alone(code, title, date):
    assert m.resolve_period(code, {} if title is None else {code: title}) == (date, None)


def test_the_one_table_where_the_code_is_wrong():
    class T(dict):
        table_id = "81482ned"
    assert m.resolve_period("2010JJ00", T({"2010JJ00": "2012"})) == (D(2012, 12, 31), None)
    assert m.resolve_period("2010JJ00", {"2010JJ00": "2012"}) == (D(2010, 12, 31), None)


@pytest.mark.parametrize("table,code,title,want", [
    ("37763", "1992SJ00", "1992/'94", (D(1994, 12, 31), "3y-ending")),                       # CBS: averages of three years
    ("37763", "1997SJ00", "1997/'99", (D(1999, 12, 31), "3y-ending")),
    ("82291NED", "2017JJ00", "2017/2018", (D(2018, 3, 31), None)),                    # CBS: the survey ended in March 2018
    ("86398ENG", "2017JJ00", "2017/2018", (D(2018, 3, 31), None)),
    ("82291NED", "2013JJ00", "2013", (D(2013, 12, 31), None))])
def test_a_label_of_two_years_has_a_date_only_where_CBS_states_the_period(table, code, title, want):
    class T(dict):
        table_id = table
    assert m.resolve_period(code, T({code: title})) == want


def test_one_kind_of_period_is_one_series_whatever_code_CBS_gave_it():
    t = {"2012X000": "2012 - 2014", "2014XX00": "2014 - 2016*"}                       # 80066ned
    assert [m.resolve_period(c, t) for c in t] == [(D(2012, 1, 1), "3y"), (D(2014, 1, 1), "3y")]
    assert m.resolve_period("2021XX23", {"2021XX23": "2021-2023"}) == (D(2021, 1, 1), "XX23"), "no X codes: as before"


def test_failed_titles_conclude_nothing():
    class Failed(dict):
        failed = True
        fetched = True
    for c in ("2016X000", "2016JJ00", "2016HJ01", "2016KW01", "2016SJ00"):
        assert m.resolve_period(c, Failed()) == (None, None)     # the caller rewinds the page


def _crawl(tmp_path, monkeypatch, column, kind, titles, period="", fail=(), dim="Peilmoment", wrap=lambda f: f):
    """The REAL ingest_table on a table of one row for each code; only the HTTP boundary is replaced."""
    rows = [{"ID": i, column: c, dim: "A041747", "V_1": float(i)} for i, c in enumerate(titles)]
    props = [{"Key": column, "Type": kind}, {"Key": dim, "Type": "Dimension"},
             {"Key": "V_1", "Type": "Topic", "Datatype": "Double"}]

    def get_json(url):
        if any(x in url for x in fail):
            return None
        if "/DataProperties" in url:
            return {"value": props}
        if "/TableInfos" in url:
            return {"value": [{"Title": "t", "Period": period}]}
        if "TypedDataSet" not in url:
            return {"value": [{"Key": c, "Title": t} for c, t in titles.items()]}
        q = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        skip = int(q.get("$skip", ["0"])[0])
        return {"value": rows[skip:skip + int(q.get("$top", ["50"])[0])]}
    monkeypatch.setattr(m, "get_json", wrap(get_json))
    monkeypatch.setattr(m, "get_table_columns", lambda _t: ["ID", column, dim, "V_1"])
    monkeypatch.setattr(m, "table_row_count", lambda _t: len(rows))
    m.ingest_table("T", "t", str(tmp_path), "2026-01-01T00:00:00")
    if not (tmp_path / "T.parquet").exists():
        return None
    t = pq.read_table(tmp_path / "T.parquet").to_pylist()
    return sorted((r["series_key"], r["obs_date"], r["value"]) for r in t)


def test_a_crawl_loses_no_row_and_stores_no_made_up_date(tmp_path, monkeypatch):
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension",
                 {"2016JJ00": "2016", "2016X000": "2016 - 2018", "2000X011": "Herfstperiode 2000"})
    assert got == [("Peilmoment=A041747:V_1", D(2016, 12, 31), 0.0),
                   ("Peilmoment=A041747:period_span=3y:V_1", D(2016, 1, 1), 1.0),
                   ("Peilmoment=A041747:period_undated=2000X011:V_1", None, 2.0)]
    assert pq.read_metadata(tmp_path / "T.parquet").metadata[b"cbs_date_rule"] == m.DATE_RULE.encode()


def test_a_year_that_names_a_group_is_not_a_date(tmp_path, monkeypatch):
    got = _crawl(tmp_path, monkeypatch, "Startjaar", "Dimension", {"2008SJ00": "2008", "2010SJ00": "2010"})
    assert got == [("Peilmoment=A041747:Startjaar=2008SJ00:period_undated=no-time-axis:V_1", None, 0.0),
                   ("Peilmoment=A041747:Startjaar=2010SJ00:period_undated=no-time-axis:V_1", None, 1.0)]


@pytest.mark.parametrize("period,date", [
    ("Per 1 januari 2003", D(2003, 1, 1)), ("1 januari 2005", D(2005, 1, 1)), ("2004", D(2004, 12, 31)),
    ("per december 2004", D(2004, 12, 1)), ("2008, 2010, 2012", None), ("1995-2007", None), ("", None), ("31 februari 2004", None)])
def test_a_table_without_a_time_axis_has_the_period_that_CBS_states(tmp_path, monkeypatch, period, date):
    got = _crawl(tmp_path, monkeypatch, "Huwelijksjaar", "Dimension", {"1998JJ00": "1998"}, period=period)
    mark = "" if date else ":period_undated=no-time-axis"
    assert got == [(f"Peilmoment=A041747:Huwelijksjaar=1998JJ00{mark}:V_1", date, 0.0)]


@pytest.mark.parametrize("what", ["/DataProperties", "/TableInfos"])
def test_a_failed_metadata_request_concludes_nothing(tmp_path, monkeypatch, what):
    codes = {"2008SJ00": "2008"}
    assert _crawl(tmp_path, monkeypatch, "Startjaar", "Dimension", codes, fail=(what,)) is None
    assert not m.load_modified(str(tmp_path)) and not m._load_registry(str(tmp_path), m.ZERO_FILE)
    assert not m.load_broken(str(tmp_path))
    got = _crawl(tmp_path, monkeypatch, "Startjaar", "Dimension", codes)
    assert got == [("Peilmoment=A041747:Startjaar=2008SJ00:period_undated=no-time-axis:V_1", None, 0.0)]


def test_a_failed_schema_keeps_the_open_request_and_a_fifth_failure_is_registered(tmp_path, monkeypatch):
    codes = {"2016X000": "2016 - 2018"}
    _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", codes)
    m.record_repull_requests(str(tmp_path), ["T"], "test")
    for i in range(5):
        assert not m.load_broken(str(tmp_path)), i
        _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", codes, fail=("/DataProperties",))
        assert "T" in m.load_repull_requests(str(tmp_path))
    assert "T" in m.load_broken(str(tmp_path))


def _old_half(tmp_path, rule):
    """One flushed part of an interrupted crawl: the first of two rows, by the rule before 2026-12-23."""
    pq.write_table(m.pa.table({"series_key": ["Peilmoment=A041747:V_1"], "obs_date": m.pa.array([D(2018, 7, 31)], m.pa.date32()),
                               "value": [0.0]}), tmp_path / "T.part0.parquet")
    (tmp_path / "T.ckpt.json").write_text(json.dumps({"skip": 1, "parts": 1, "written": 1, "pidx": 0, **rule}))


def test_a_half_finished_table_of_another_rule_starts_again(tmp_path, monkeypatch):
    _old_half(tmp_path, {})
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2016X000": "2016 - 2018", "2017X000": "2017 - 2019"})
    assert [r[1] for r in got] == [D(2016, 1, 1), D(2017, 1, 1)]


@pytest.mark.parametrize("rule,titles", [
    ({}, {"2016MM01": "2016 januari", "2017MM01": "2017 januari"}),                   # the rule does not touch this table
    ({"rule": m.DATE_RULE}, {"2016X000": "2016 - 2018", "2017X000": "2017 - 2019"})])
def test_CONTROL_a_checkpoint_that_is_good_is_used(tmp_path, monkeypatch, rule, titles):
    _old_half(tmp_path, rule)
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", titles)
    assert len(got) == 2 and D(2018, 7, 31) in [r[1] for r in got], "the flushed part was thrown away"


@pytest.mark.parametrize("column,kind", [("Startjaar", "TimeDimension"), ("AllPeriods", "Dimension")])
def test_CONTROL_a_declared_or_plainly_named_time_axis_keeps_its_dates(tmp_path, monkeypatch, column, kind):
    got = _crawl(tmp_path, monkeypatch, column, kind, {"2008JJ00": "2008"})
    assert got == [("Peilmoment=A041747:V_1", D(2008, 12, 31), 0.0)]


def test_a_column_of_x_codes_only_is_still_the_period_column(monkeypatch):
    monkeypatch.setattr(m, "get_json", lambda *_a, **_k: {"value": [{"PeriodeX": "2016X000"}, {"PeriodeX": "2017X000"}]})
    assert m._find_period_col("t", ["PeriodeX", "Regio"]) == "PeriodeX"
    monkeypatch.setattr(m, "get_json", lambda *_a, **_k: {"value": [{"PeriodeX": "40 jaar"}, {"PeriodeX": "50 jaar"}]})
    assert m._find_period_col("t", ["PeriodeX", "Regio"]) is None
