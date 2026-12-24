"""One series of cbs_nl holds one frequency: the marks of the crawler, their proof in the publish tool, and the tool for older files."""
import datetime as dt
import json
import os
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from jobs import ingest_cbs_nl as m
from tests.test_cbs_crawl_resume import cbs_stands_still  # noqa: F401 - a fixture
from tests.test_cbs_x_codes import _crawl
from tests.test_publish_local_crawl import by_rule, w  # noqa: F401 - w is a fixture
from tools import cbs_period_marks as marks
from tools import publish_local_crawl as p

D = dt.date
K = "Peilmoment=A041747"
STAMP = "2026-01-01T00:00:00"                  # that _crawl gives
NOW, PAGES, CLOCK = m.modified_now, m.pages_changed, m.dutch_now          # the real ones: the fixture puts others in their place
MIXED = {"2020MM01": "2020 januari", "2020KW01": "2020 1e kwartaal", "2020HJ01": "2020 1e halfjaar", "2020JJ00": "2020",
         "2020MM12": "2020 december", "2020X000": "2020 - 2022"}


@pytest.fixture(autouse=True)
def plain(monkeypatch):
    """No table of these tests is on the list of the held tables, unless a test puts it there."""
    known = {}
    monkeypatch.setattr(m, "_plain_list", lambda: known)
    return known


@pytest.fixture(autouse=True)
def no_real_stop(tmp_path, monkeypatch):
    """The locks and the hours of this computer do not end the test run."""
    monkeypatch.setattr(marks, "STOP_FILES", (str(tmp_path / "STOP"),))
    monkeypatch.setattr(marks, "watch_stop", lambda: None)
    monkeypatch.setattr(marks, "below_normal", lambda: None)
    monkeypatch.setattr(marks.pub, "in_backup_window", lambda _now: False)
    if os.name != "nt":                        # no drive letters there: each path would count as the disk of the live store
        monkeypatch.setattr(marks, "on_live_disk", lambda path: str(path).lower().startswith(p.LIVE_DATA[:2].lower()))


def _meta(tmp_path):
    return pq.read_metadata(tmp_path / "T.parquet").metadata


# ---------------------------------------------------------------- the crawler

def test_each_frequency_has_its_own_key_and_the_finest_has_no_mark(tmp_path, monkeypatch):
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", MIXED)
    assert got == sorted([(f"{K}:V_1", D(2020, 1, 1), 0.0), (f"{K}:period_type=KW:V_1", D(2020, 1, 1), 1.0),
                          (f"{K}:period_type=HJ:V_1", D(2020, 1, 1), 2.0), (f"{K}:period_type=JJ:V_1", D(2020, 12, 31), 3.0),
                          (f"{K}:V_1", D(2020, 12, 1), 4.0), (f"{K}:period_span=3y:V_1", D(2020, 1, 1), 5.0)])
    assert len({r[:2] for r in got}) == len(got), "two rows on one key and date"
    assert _meta(tmp_path)[b"cbs_plain_period"] == b"MM" and _meta(tmp_path)[b"cbs_date_rule"] == m.DATE_RULE.encode()


def test_a_dimension_with_the_name_of_a_technical_column_is_in_the_key(tmp_path, monkeypatch):
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020"}, dim="Status")
    assert got == [("Status=A041747:V_1", D(2020, 12, 31), 0.0)]


def test_a_table_of_one_frequency_has_no_mark(tmp_path, monkeypatch):
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020", "2021JJ00": "2021"})
    assert [r[0] for r in got] == [f"{K}:V_1"] * 2 and _meta(tmp_path)[b"cbs_plain_period"] == b"JJ"


@pytest.mark.parametrize("where", ["the held file", "the list", "nowhere"])
def test_the_old_key_keeps_its_meaning_when_CBS_adds_a_finer_frequency(tmp_path, monkeypatch, plain, where):
    years, with_quarters = {"2020JJ00": "2020"}, {"2020KW01": "2020 1e kwartaal", "2020JJ00": "2020"}
    if where == "the held file":
        _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", years)
        m.record_repull_requests(str(tmp_path), ["T"], "test")
        plain["T"] = "KW"                                             # the file knows it better than the list
    elif where == "the list":
        plain["T"] = "JJ"
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", with_quarters)
    year, quarter = (f"{K}:V_1", f"{K}:period_type=KW:V_1") if where != "nowhere" else (f"{K}:period_type=JJ:V_1", f"{K}:V_1")
    assert got == sorted([(quarter, D(2020, 1, 1), 0.0), (year, D(2020, 12, 31), 1.0)])


def test_no_period_list_concludes_nothing(tmp_path, monkeypatch):
    """A table of months did not need the list before: now nobody can say that it has months only."""
    assert _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020MM01": "2020 januari"}, fail=("/T/Perioden",)) is None
    assert not m._load_registry(str(tmp_path), m.ZERO_FILE) and not m.load_modified(str(tmp_path))
    assert not (tmp_path / "T.ckpt.json").exists()


def _half(tmp_path, **more):
    pq.write_table(pa.table({"series_key": [f"{K}:V_1"], "obs_date": pa.array([D(2019, 1, 1)], pa.date32()), "value": [9.0]}),
                   tmp_path / "T.part0.parquet")
    (tmp_path / "T.ckpt.json").write_text(json.dumps({"skip": 1, "parts": 1, "written": 1, "pidx": 0, **more}))


def test_a_half_finished_table_with_two_frequencies_starts_again(tmp_path, monkeypatch):
    _half(tmp_path, rule="2026-12-23b")
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020KW01": "2020 1e kwartaal", "2020JJ00": "2020"})
    assert len(got) == 2 and D(2019, 1, 1) not in [r[1] for r in got]


def test_a_checkpoint_keeps_the_frequency_without_a_mark(tmp_path, monkeypatch):
    """CBS added quarters to a NEW table between two passes: one file must not change its keys in the middle."""
    _half(tmp_path, rule=m.DATE_RULE, plain="JJ")
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020", "2020KW01": "2020 1e kwartaal"})
    assert (f"{K}:period_type=KW:V_1", D(2020, 1, 1), 1.0) in got and _meta(tmp_path)[b"cbs_plain_period"] == b"JJ"


@pytest.mark.parametrize("table,code,title,want", [
    ("T", "2003kw01", "2003 1e kwartaal", "KW"), ("T", "20011", "2001, 1e kwartaal", "KW"), ("T", "19300", "1993", "JJ"),
    ("T", "195701", "1957 January", "MM"), ("T", "1992", "1992", "JJ"), ("T", "20201231", "31 december 2020", "DAY"),
    ("T", "1971W101", "1971 week 1", "W1"), ("T", "1998W413", "1998 week 49 - 52", "W4"), ("T", "2004W414", "2004 week 49 - 53", "W4"),
    ("T", "1998W417", "1998 week 01 - 52 (gemiddelde)", "year-average"), ("T", "2004W415", "2004 week 01 - 52 (average)", "year-average"),
    ("T", "2010SJ00", "2010/'11", "SJ"), ("T", "2010X000", "2010/'11 - 2011/'12", "2SJ"), ("T", "2010X000", "2010 - 2012", None),
    ("T", "2010G300", "2010/2012", None), ("70087ned", "2006KW01", "2006", "JJ"), ("80904NED", "2010MM12", "2010", "JJ"),
    ("T", "2010MM12", "2010 december", "MM")])
def test_the_family_comes_from_the_same_place_as_the_date(table, code, title, want):
    titles = marks.Titles({code: title})
    titles.table_id = table
    d, tag = m.resolve_period(code, titles)
    assert m.period_family(code, d, tag, titles) == want
    if table != "T":
        assert d == D(int(title), 12, 31)


def test_a_look_at_the_list_counts_nothing():
    before = dict(m.PERIOD_DISCARDS)
    titles = marks.Titles({"2020X000": "2020 - 2022", "2020JJ00": "2020", "2020KW01": "2020 1e kwartaal"})
    assert m.period_families(titles) == ["KW", "JJ"] and m.PERIOD_DISCARDS == before


def test_the_list_of_the_repository_names_the_held_tables(monkeypatch):
    monkeypatch.undo()
    got = m._plain_list()
    assert len(got) > 5100 and got["82242NED"] == "MM" and got["70087ned"] == "JJ" and got["80709ned"] == "KW"
    doc = json.load(open(m.PLAIN_FILE, encoding="utf-8"))["tables"]
    assert sum(len(v) for v in doc.values()) == len(got), "a table stands in the list twice"


@pytest.mark.parametrize("utc,dutch", [("2026-12-24T05:30", "2026-12-24T06:30"), ("2026-03-29T00:59", "2026-03-29T01:59"),
                                       ("2026-03-29T01:00", "2026-03-29T03:00"), ("2026-10-25T00:59", "2026-10-25T02:59"),
                                       ("2026-10-25T01:00", "2026-10-25T02:00"), ("2027-07-01T12:00", "2027-07-01T14:00")])
def test_the_clock_of_CBS(monkeypatch, utc, dutch):
    class At(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return dt.datetime.fromisoformat(utc).replace(tzinfo=tz)
    monkeypatch.setattr(m.dt, "datetime", At)
    assert CLOCK() == dt.datetime.fromisoformat(dutch) == CLOCK(dt.datetime.fromisoformat(utc))


@pytest.mark.parametrize("held", [False, True])
def test_a_table_that_CBS_changes_during_the_crawl_is_not_kept(tmp_path, monkeypatch, held):
    if held:
        assert _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020"})
        m.record_repull_requests(str(tmp_path), ["T"], "test")
    before = {f: (tmp_path / f).read_bytes() for f in ("T.parquet", m.MODIFIED_FILE) if held}
    answers = [STAMP, "2026-02-01T00:00:00"]   # as in the list before the first page, another one after the last
    monkeypatch.setattr(m, "modified_now", lambda _t: answers.pop(0))
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020", "2021JJ00": "2021"})
    assert (got is None) is not held and {f: (tmp_path / f).read_bytes() for f in before} == before
    assert not [f for f in os.listdir(tmp_path) if "part" in f.replace(".parquet", "") or "ckpt" in f or f.endswith((".tmp", ".repull.json"))]
    assert not held or "T" in m.load_repull_requests(str(tmp_path)), "the request stays open"
    monkeypatch.setattr(m, "modified_now", lambda _t: STAMP)
    assert len(_crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020", "2021JJ00": "2021"})) == 2


def _paged(tmp_path, monkeypatch, pages_of, now="2026-03-01"):
    """The real crawl of three pages of one row, with the real second look. pages_of(skip, how often this page was asked) -> its row."""
    asked = {}

    def wrap(base):
        def get_json(url):
            if "TypedDataSet" not in url:
                return base(url)
            skip = int(url.split("$skip=")[1].split("&")[0])
            asked[skip] = asked.get(skip, 0) + 1
            row = pages_of(skip, asked[skip])
            return None if row is False else {"value": [row] if row else []}
        return get_json
    monkeypatch.setattr(m, "PAGE", 1)
    monkeypatch.setattr(m, "pages_changed", PAGES)
    monkeypatch.setattr(m, "dutch_now", lambda _at=None: dt.datetime.fromisoformat(now))
    return _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020", "2021JJ00": "2021", "2022JJ00": "2022"}, wrap=wrap), asked


def _row(skip, value=None, code=None):
    return skip < 3 and {"ID": skip, "Perioden": code or f"{2020 + skip}JJ00", "Peilmoment": "A041747", "V_1": float(skip if value is None else value)} or None


@pytest.mark.parametrize("bad,kept", [(None, True), (0, False), (1, False), (2, True)])
def test_the_first_and_a_middle_page_are_read_again(tmp_path, monkeypatch, bad, kept):
    """A planted fault that Modified does not show: the page comes back with the same figure beside another year. In the page that is
    not read again nobody sees it: that is the limit of this look."""
    got, asked = _paged(tmp_path, monkeypatch, lambda s, n: _row(s, code="2019JJ00" if s == bad and n == 1 else None))
    assert (got is not None) is kept and asked == {0: 2, 1: 1 if bad == 0 else 2, 2: 1, 3: 1}, asked
    assert (tmp_path / m.MODIFIED_FILE).exists() is kept
    assert not [f for f in os.listdir(tmp_path) if "ckpt" in f or ".part" in f]


def test_a_second_look_without_an_answer_keeps_the_checkpoint(tmp_path, monkeypatch):
    got, _ = _paged(tmp_path, monkeypatch, lambda s, n: False if n == 2 else _row(s))
    assert got is None and not (tmp_path / m.MODIFIED_FILE).exists() and (tmp_path / "T.ckpt.json").exists()


def test_a_table_that_never_stands_still_is_named(tmp_path, monkeypatch):
    n = [0]

    def always_other(s, _n):
        n[0] += 1
        return _row(s, value=n[0])
    for _ in range(m.TITLE_FAIL_LIMIT):
        with monkeypatch.context() as mp:
            assert _paged(tmp_path, mp, always_other)[0] is None
    assert "same page" in str(m.load_broken(str(tmp_path))["T"])


@pytest.mark.parametrize("hours,looks", [(1, 1), (23, 1), (25, 0)])
def test_a_table_of_one_page_is_read_twice_on_its_first_day(monkeypatch, hours, looks):
    asked, page = [], ["u", m.page_mark([{"a": 1}])]
    monkeypatch.setattr(m, "get_json", lambda u: asked.append(u) or {"value": [{"a": 1}]})
    monkeypatch.setattr(m, "dutch_now", lambda _at=None: dt.datetime(2026, 1, 1) + dt.timedelta(hours=hours))
    assert PAGES(page, [page], "2026-01-01T00:00:00") is False and len(asked) == looks
    asked.clear()
    assert PAGES(["v", page[1]], [page], "2026-01-01T00:00:00") is False and asked == ["v", "u"], "a crawl of two passes has two pages"
    assert PAGES(["v", "x"], [page], "2026-01-01T00:00:00") is True


def test_a_release_time_that_cannot_be_read_concludes_nothing(tmp_path, monkeypatch):
    asked = []

    def silent(_t):
        asked.append(1)
        if len(asked) == 2:
            raise m.MetadataFailed("x")
        return STAMP
    monkeypatch.setattr(m, "modified_now", silent)
    assert _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020"}) is None
    assert not (tmp_path / m.MODIFIED_FILE).exists()


def test_the_two_times_of_the_crawl_are_compared_and_not_the_list(tmp_path, monkeypatch):
    """The table changed after the list of the pass was read, and not during its crawl: it is kept, with the time of now."""
    monkeypatch.setattr(m, "modified_now", lambda _t: "2026-02-01T00:00:00")
    assert _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020"})
    assert m.load_modified(str(tmp_path)) == {"T": "2026-02-01T00:00:00"}


def test_a_table_is_left_before_the_first_page(tmp_path, monkeypatch):
    asked = []
    for old in (True, False):                 # CBS moved the release to a later time; CBS does not answer
        def answer(_t, old=old):
            asked.append(1)
            if old:
                return "2031-01-01T00:00:00"
            raise m.MetadataFailed("x")
        monkeypatch.setattr(m, "modified_now", answer)
        pages = []
        assert _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020"}, wrap=lambda f: lambda u: pages.append(u) or f(u)) is None
        assert pages == [] and os.listdir(tmp_path) == []
    assert len(asked) == 2


@pytest.mark.parametrize("stamp,want", [("2026-07-01T02:00:00", "2026-07-01T02:00"), ("2026-07-01T00:00:00Z", "2026-07-01T02:00"),
                                        ("2026-01-01T02:00:00+01:00", "2026-01-01T02:00"), ("soon", None), ("", None), (None, None)])
def test_an_odd_stamp_does_not_stop_the_crawler(tmp_path, monkeypatch, stamp, want):
    monkeypatch.setattr(m, "dutch_now", CLOCK)
    assert m.stamp_time(stamp) == (want and dt.datetime.fromisoformat(want))
    assert m.not_released(stamp) is False and PAGES(None, [], stamp) is False
    (tmp_path / m.MODIFIED_FILE).write_text(json.dumps({"T": "2020-01-01T02:00:00Z"}))
    (tmp_path / "x").write_bytes(b"")
    assert (m.repull_verdict(str(tmp_path), "T", stamp, str(tmp_path / "x"), 1) is None) is (want is None)


@pytest.mark.parametrize("held", [False, True])
def test_a_version_time_that_is_no_time_leaves_the_table(tmp_path, monkeypatch, capsys, held):
    if held:
        pq.write_table(pa.table({"series_key": ["old"], "obs_date": [D(2019, 12, 31)], "value": [1.0]}), tmp_path / "T.parquet")
    monkeypatch.setattr(m, "get_json", lambda _u: pytest.fail("it read a page"))
    assert m.ingest_table("T", "t", str(tmp_path), "soon") == int(held)
    assert "!! T" in capsys.readouterr().out and os.listdir(tmp_path) == (["T.parquet"] if held else [])


def test_the_question_for_the_release_time(monkeypatch):
    asked = []
    monkeypatch.setattr(m, "get_json", lambda url: asked.append(url) or {"value": [{"Identifier": "T", "Modified": "2026-01-01T02:00:00"}]})
    assert NOW("T") == "2026-01-01T02:00:00" and "Identifier eq 'T'" in asked[0]
    for answer in (None, {"value": []}, {"value": [{"Identifier": "T", "Modified": "soon"}]}, {"value": [{"Identifier": "T"}]}):
        monkeypatch.setattr(m, "get_json", lambda url, a=answer: a)
        with pytest.raises(m.MetadataFailed):
            NOW("T")


def test_a_checkpoint_of_another_version_is_not_continued(tmp_path, monkeypatch):
    pq.write_table(pa.table({"series_key": ["old:V_1"], "obs_date": [D(2019, 12, 31)], "value": [9.0]}), tmp_path / "T.part0.parquet")
    (tmp_path / "T.ckpt.json").write_text(json.dumps({"rule": m.DATE_RULE, "modified": "2025-01-01T00:00:00", "plain": "JJ",
                                                      "skip": 1, "parts": 1, "written": 1, "pidx": 0}))
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020", "2021JJ00": "2021"})
    assert [r[2] for r in got] == [0.0, 1.0], "rows of the older version are in the file"


def test_a_version_that_CBS_did_not_release_yet_is_not_taken(tmp_path, monkeypatch):
    clock = ["2025-12-31T23:00"]
    monkeypatch.setattr(m, "dutch_now", lambda _at=None: dt.datetime.fromisoformat(clock[0]))
    assert _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020"}) is None      # Modified: 2026-01-01T00:00
    assert os.listdir(tmp_path) == [], "no stamp, no marker"
    (tmp_path / "T.parquet").write_bytes(b""), pq.write_table(pa.table({"series_key": ["old"], "obs_date": [D(2019, 12, 31)], "value": [1.0]}), tmp_path / "T.parquet")
    m.record_repull_requests(str(tmp_path), ["T"], "a request does not open it either")
    assert _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020"})[0][0] == "old"
    clock[0] = "2026-01-01T00:29"
    assert _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020"})[0][0] == "old"
    clock[0] = "2026-01-01T00:30"
    assert _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020"})[0][0] == f"{K}:V_1"


# ---------------------------------------------------------------- the publish tool

SERVED = [("a:T", D(2020, 1, 1), 1.0), ("a:T", D(2020, 1, 1), 2.0), ("a:T", D(2020, 12, 31), 3.0)]
GOOD = [("a:T", D(2020, 1, 1), 1.0), ("a:period_type=KW:T", D(2020, 1, 1), 2.0), ("a:period_type=JJ:T", D(2020, 12, 31), 3.0)]


def marked(path, plain_fam="MM"):
    t = pq.read_table(path)
    pq.write_table(t.replace_schema_metadata({"cbs_date_rule": m.DATE_RULE, "cbs_plain_period": plain_fam}), path)
    os.utime(path, (p.time.time() - 3600,) * 2)
    return path


def test_a_file_with_two_rows_on_one_key_and_date_is_never_published(w, tmp_path):  # noqa: F811
    w.local("T", SERVED), w.catalogue("T"), w.served("T", SERVED[1:])
    why = tmp_path / "r.json"
    why.write_text(json.dumps({"cbs_nl": {"T": {"allow": {x: 99 for x in p.REASONS}, "why": "a test of the refusal"}}}))
    assert w.run("--apply", "--reasons", str(why)) == 1
    assert w.last("T")["why"][0].startswith("DOUBLED_KEY_DATE: 1 rows") and w.store.log == []


def test_a_table_that_got_its_marks_needs_no_permission(w):  # noqa: F811
    marked(w.local("T", GOOD)), w.catalogue("T"), w.served("T", SERVED)
    assert w.run("--apply") == 0
    r = w.last("T")
    assert r["state"] == "PUBLISHED" and r["versus_parquet"]["lost_rows"] == 2
    assert p.counted(r["versus_parquet"]) == (0, 0) == p.counted(r["versus_csv"])


@pytest.mark.parametrize("new,why", [
    (GOOD[:2], "lost_rows: 1"),                                                          # the year is really gone
    ([GOOD[0], ("a:period_type=KW:T", D(2020, 1, 1), None), GOOD[2]], "more_empty: 1")])
def test_a_real_loss_is_seen_through_the_marks(w, new, why):  # noqa: F811
    marked(w.local("T", new)), w.catalogue("T"), w.served("T", SERVED)
    assert w.run("--apply") == 1 and why in w.last("T")["why"]


def test_marks_that_are_lost_again_are_a_loss(w):  # noqa: F811
    w.catalogue("T"), w.served("T", GOOD)
    w.local("T", [("a:T", D(2020, 1, 1), 1.0), ("a:period_type=KW:T", D(2020, 1, 1), 2.0), ("a:T", D(2020, 12, 31), 3.0)])
    assert w.run("--apply") == 1
    marked(w.local("T", [GOOD[0], ("a:period_type=HJ:T", D(2020, 1, 1), 2.0), GOOD[2]]))       # and another mark is one too
    assert w.run("--apply") == 1 and w.last("T")["why"] == ["lost_rows: 1"]


@pytest.mark.parametrize("rows,plain_fam", [
    ([("a:T", D(2020, 1, 1), 1.0), ("a:period_type=KW:T", D(2020, 12, 31), 3.0)], "MM"),       # a year that is marked as a quarter
    ([("a:T", D(2020, 1, 1), 1.0), ("a:period_type=JJ:T", D(2020, 1, 1), 2.0)], "MM"),         # and the other way round
    ([("a:T", D(2020, 12, 31), 1.0), ("a:period_type=JJ:T", D(2019, 12, 31), 2.0)], "MM"),     # a year without its mark
    ([("a:T", D(2020, 1, 1), 1.0), ("a:period_type=QQ:T", D(2020, 1, 1), 2.0)], "MM"),         # a family that nobody knows
    ([("a:T", D(2020, 1, 1), 1.0), ("a:period_type=JJ:T", D(2020, 12, 31), 2.0)], "")])        # the file does not name the other one
def test_a_mark_that_does_not_fit_its_date_is_never_published(w, rows, plain_fam):  # noqa: F811
    marked(w.local("T", rows), plain_fam), w.catalogue("T", "Z"), w.served("Z", GOOD)
    assert w.run("--apply") == 1 and w.last("T")["why"][0].startswith("WRONG_MARKS:")


def test_CONTROL_the_other_marks_of_a_period_are_not_judged(w):  # noqa: F811
    rows = GOOD + [("a:period_span=3y:T", D(2016, 1, 1), 1.0), ("a:period_undated=2000X011:T", None, 1.0),
                   ("a:statistic=standard_error:T", D(1981, 1, 1), 1.0)]
    marked(w.local("T", rows)), w.catalogue("T", "Z"), w.served("Z", GOOD)
    assert w.run("--apply") == 0 and w.last("T")["state"] == "PUBLISHED"


def test_a_half_year_table_with_the_old_dates_is_refused_and_the_new_one_is_judged_without_the_date(w, tmp_path, monkeypatch):  # noqa: F811
    f = tmp_path / "list.json"
    f.write_text(json.dumps({"rule": "2026-12-23b", "tables": {"X": "x"}, "other_dates": {"both half-years on 1 July": ["T"]}}))
    monkeypatch.setattr(p, "MADE_UP_LIST", str(f))
    old = [("a:T", D(2020, 7, 1), 1.0), ("a:T", D(2020, 7, 1), 2.0), ("a:T", D(2020, 12, 31), 3.0)]
    w.catalogue("T"), w.served("T", old[:2]), w.local("T", old)
    assert w.run("--apply") == 1 and "MADE_UP_DATES" in w.last("T")["why"][0]
    marked(w.local("T", [("a:T", D(2020, 1, 1), 1.0), ("a:T", D(2020, 7, 1), 2.0), ("a:period_type=JJ:T", D(2020, 12, 31), 3.0)]), "HJ")
    assert w.run("--apply") == 0 and w.last("T")["state"] == "PUBLISHED"


def test_every_refused_table_stands_in_the_mail_by_its_name(tmp_path):
    from tools import guard_heartbeat as g
    from updater import send_digest as sd
    from updater import writer_lock
    refused = {f"T{i:02d}": "DOUBLED_KEY_DATE: 1 rows" for i in range(25)}
    for src in writer_lock.LOCAL_CRAWLS:
        (tmp_path / src).mkdir()
        (tmp_path / src / "status.json").write_text(json.dumps({"stamp": "s", "measured_utc": "2026-12-24T00:00:00+00:00", "refused": refused}))
    beat = g._local_publish_beat(str(tmp_path))
    text = "\n".join(sd.local_publish_lines({"local_publish": beat}, dt.datetime(2026, 12, 24, 1, tzinfo=dt.timezone.utc)))
    assert not [t for t in refused if t not in text], text


# ---------------------------------------------------------------- the tool for the older files

LIST = {"2020MM11": "2020 november", "2020MM12": "2020 december", "2020JJ00": "2020", "2020X000": "2020 - 2022"}
OLD = [("a:T_1", D(2020, 11, 1), 1.0), ("a:T_1", D(2020, 12, 1), None), ("a:T_1", D(2020, 12, 31), 3.0), ("a:T_2", D(2020, 12, 31), float("nan")),
       ("a:period_span=3y:T_1", D(2020, 1, 1), 5.0)]


def _old(tmp_path, rows=OLD, codes=LIST, meta=None):
    (tmp_path / "in").mkdir(exist_ok=True), (tmp_path / "lists").mkdir(exist_ok=True)
    k, d, v = zip(*rows)
    f = tmp_path / "in" / "T.parquet"
    pq.write_table(pa.table({"series_key": list(k), "obs_date": pa.array(d, pa.date32()), "value": pa.array(v, pa.float64())})
                   .replace_schema_metadata(meta), f)
    os.utime(f, (1_700_000_000,) * 2)
    (tmp_path / "lists" / "T.json").write_text(json.dumps({"value": [{"Key": c, "Title": t} for c, t in codes.items()]}))
    rc = marks.main(["mark", "--folder", str(tmp_path / "in"), "--lists", str(tmp_path / "lists"), "--out", str(tmp_path / "out")])
    assert rc == 0
    rep = tmp_path / "out" / "_marks.tsv"
    return (rep.read_text().strip() if rep.exists() else ""), tmp_path / "out" / "T.parquet"


def test_an_older_file_is_marked_from_its_dates_and_nothing_else_changes(tmp_path):
    line, f = _old(tmp_path, meta={"cbs_date_rule": "2026-09-01"})
    src = os.stat(tmp_path / "in" / "T.parquet")
    assert line.startswith(f"T\t{src.st_size}\t{src.st_mtime_ns}\tMARKED\t5\tMM")
    t = pq.read_table(f)
    assert t.column("series_key").to_pylist() == ["a:T_1", "a:T_1", "a:period_type=JJ:T_1", "a:period_type=JJ:T_2", "a:period_span=3y:T_1"]
    old = pq.read_table(tmp_path / "in" / "T.parquet")
    assert t.column("obs_date").equals(old.column("obs_date")) and str(t.column("value")) == str(old.column("value"))
    meta = pq.read_metadata(f).metadata
    assert meta[b"cbs_plain_period"] == b"MM" and meta[b"cbs_date_rule"] == b"2026-09-01", "the dates are of the old rule"
    assert os.path.getmtime(f) == 1_700_000_000, "the data are not newer"


@pytest.mark.parametrize("rows,codes,why", [
    (OLD + [("a:T_1", D(2021, 3, 31), 1.0)], LIST, "2021-03-31"),                             # a date that CBS's list does not give
    ([("a:T_1", D(2020, 12, 31), 1.0)] + [("a:T_1", D(2020, 11, 1), 1.0)], LIST, "last MM"),  # December may stand on 31 December
    ([("a:T_1", D(2020, 1, 1), 1.0), ("a:T_1", D(2020, 12, 31), 1.0)],
     {"2020MM01": "2020 januari", "2020KW01": "2020 1e kwartaal", "2020JJ00": "2020"}, "belongs to"),
    (OLD, {**LIST, "20201231": "31 december 2020"}, "belongs to"),
    (GOOD, LIST, "already")])
def test_a_table_whose_dates_do_not_prove_it_is_named_and_not_written(tmp_path, rows, codes, why):
    line, f = _old(tmp_path, rows, codes)
    assert "CRAWL AGAIN" in line and why in line and not f.exists()


def test_a_table_with_known_wrong_dates_or_one_frequency_is_not_marked(tmp_path, monkeypatch):
    line, f = _old(tmp_path, [("a:T_1", D(2020, 12, 31), 1.0)], {"2020JJ00": "2020"})
    assert line == "" and not f.exists()
    monkeypatch.setattr(p, "load_made_up", lambda *_a: {"rule": "2026-12-23b", "tables": {"T": "x"}})
    line, f = _old(tmp_path)
    assert "known wrong dates" in line and not f.exists()


def test_the_doubled_rows_of_a_folder_are_counted(tmp_path):
    _old(tmp_path, [*OLD, OLD[0]])
    out = tmp_path / "count.tsv"
    assert marks.main(["count", "--folder", str(tmp_path / "in"), "--out", str(out)]) == 0
    src = os.stat(tmp_path / "in" / "T.parquet")
    assert out.read_text() == f"T\t6\t1\t{src.st_size}\t{src.st_mtime_ns}\n"


def test_CONTROL_the_marker_writes_nothing_into_the_source_folder(tmp_path):
    _old(tmp_path)
    assert os.listdir(tmp_path / "in") == ["T.parquet"]
    with pytest.raises(SystemExit):
        marks.main(["mark", "--folder", str(tmp_path / "in"), "--lists", str(tmp_path / "lists"), "--out", str(tmp_path / "in")])


# ---------------------------------------------------------------- reading the live store

@pytest.mark.skipif(os.name != "nt", reason="the sharing rules of Windows")
def test_a_file_can_be_replaced_while_it_is_copied(tmp_path):
    assert marks.replace_works(str(tmp_path)) and os.listdir(tmp_path) == []
    a, b = tmp_path / "a", tmp_path / "b"
    a.write_bytes(b"1"), b.write_bytes(b"2")
    with open(a, "rb"), pytest.raises(PermissionError):               # CONTROL: an ordinary open does stop the crawler
        os.replace(b, a)
    with marks.open_shared(str(a)), pytest.raises(PermissionError):   # CONTROL: and so does FILE_SHARE_DELETE alone
        os.replace(b, a)
    with marks.YieldingFile(str(a)) as y:
        assert open(a, "rb").read() == b"1" and not y.wanted(), "another reader must not end our copy"


@pytest.mark.skipif(os.name != "nt", reason="the sharing rules of Windows")
def test_the_copy_gives_way_to_a_crawler_that_replaces_the_file(tmp_path):
    src, new, box = tmp_path / "s" / "T.parquet", tmp_path / "new", tmp_path / "box"
    src.parent.mkdir(), box.mkdir()
    src.write_bytes(b"o" * (64 << 20)), new.write_bytes(b"new")
    os.utime(src, (1, 1))
    code = f"import os; print('on', flush=True); os.replace({str(new)!r}, {str(src)!r}); print('replaced')"
    real, prs = marks.YieldingFile, []

    class Slow(real):
        """The crawler comes when the first part is read."""
        def wanted(self):
            if not prs:
                prs.append(subprocess.Popen([sys.executable, "-I", "-B", "-c", code], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True))
                assert prs[0].stdout.readline().strip() == "on"
                marks.time.sleep(1)
                assert prs[0].poll() is None, "it did not wait for us"
            return super().wanted()
    marks.YieldingFile = Slow
    try:
        with pytest.raises(marks.Skip, match="wanted to replace"), marks.one_copy(str(src), str(box)):
            pass
    finally:
        marks.YieldingFile = real
    assert prs[0].communicate(timeout=10)[0].strip() == "replaced" and src.read_bytes() == b"new" and os.listdir(box) == []


def _store(tmp_path, monkeypatch, *names, age=7 * 3600):
    s = tmp_path / "store"
    s.mkdir()
    for n in names:
        pq.write_table(pa.table({"series_key": ["a:T"] * 2, "obs_date": pa.array([D(2020, 1, 1)] * 2, pa.date32()), "value": [1.0, 2.0]}), s / n)
        os.utime(s / n, (marks.time.time() - age,) * 2)
    return s


def _count(tmp_path, s, *more):
    """(exit code, the counted tables without size and time, the tables that were left out)"""
    out = tmp_path / "c.tsv"
    rc = marks.main(["count", "--folder", str(s), "--out", str(out), "--copy-to", str(tmp_path / "one"), *more])
    skip = tmp_path / "c.tsv.skipped.tsv"
    got = [ln.split("\t") for ln in out.read_text().splitlines()] if out.exists() else []
    for t, _rows, _n, size, mtime in got:
        assert (int(size), int(mtime)) == ((s / f"{t}.parquet").stat().st_size, (s / f"{t}.parquet").stat().st_mtime_ns)
    return rc, "\n".join("\t".join(x[:3]) for x in got), skip.read_text() if skip.exists() else ""


@pytest.mark.skipif(os.name != "nt", reason="the sharing rules of Windows")
def test_a_reader_that_hangs_is_ended_and_the_crawler_goes_on(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    a.write_bytes(b"1"), b.write_bytes(b"2")
    code = (f"import sys, time; sys.path.insert(0, {p.ROOT!r}); from tools import cbs_period_marks as k; k.STOP_FILES = (); "
            f"k.pub.in_backup_window = lambda _n: False; k.watch_stop(); y = k.YieldingFile({str(a)!r}); time.sleep(3); "
            "print('on', flush=True); time.sleep(300)")
    with subprocess.Popen([sys.executable, "-B", "-c", code], stdout=subprocess.PIPE, text=True) as pr:
        try:
            assert pr.stdout.readline().strip() == "on", "it ended although nobody waited"
            t = marks.time.monotonic()
            os.replace(b, a)
            assert marks.time.monotonic() - t < 120 and a.read_bytes() == b"2"     # 2 s, and time for a busy disk (once 24 s); without the end: 300 s
            assert pr.wait(timeout=60) == marks.STOPPED and "another process waits" in pr.stdout.read()
        finally:
            pr.kill()


@pytest.mark.skipif(os.name != "nt", reason="the sharing rules of Windows")
def test_the_live_store_is_read_by_a_copy_and_the_busy_tables_are_named(tmp_path, monkeypatch):
    s = _store(tmp_path, monkeypatch, "OK.parquet", "CKPT.parquet", "REPULL.parquet", "PART.parquet", "ORPHAN.parquet", "YOUNG.parquet")
    (s / "CKPT.ckpt.json").write_text("{}"), (s / "REPULL.repull.json").write_text("{}"), (s / "PART.part0.parquet").write_text("x")
    (s / "ORPHAN.part0.parquet").write_text("x")
    os.utime(s / "ORPHAN.part0.parquet", (1, 1)), os.utime(s / "YOUNG.parquet")
    before = {e.name: (e.stat().st_size, e.stat().st_mtime_ns) for e in os.scandir(s)}
    seen, real = [], p.doubled
    monkeypatch.setattr(marks.pub, "doubled", lambda con, path: seen.append(path) or real(con, path))
    rc, got, skip = _count(tmp_path, s)
    assert rc == 0 and sorted(got.split("\n")) == ["OK\t2\t1", "ORPHAN\t2\t1"]
    assert {ln.split("\t")[0] for ln in skip.splitlines()} == {"CKPT", "REPULL", "PART", "YOUNG"}
    assert seen and all(str(s) not in x for x in seen), "it computed on the store and not on a copy"
    assert {e.name: (e.stat().st_size, e.stat().st_mtime_ns) for e in os.scandir(s)} == before
    assert os.listdir(tmp_path / "one" / "cbs_period_marks_one") == []


@pytest.mark.parametrize("why", ["a file", "the backup window"])
def test_a_stop_keeps_the_run_from_starting(tmp_path, monkeypatch, why):
    s = _store(tmp_path, monkeypatch, "OK.parquet")
    if why == "a file":
        (tmp_path / "STOP").write_text("")
    else:
        monkeypatch.setattr(marks.pub, "in_backup_window", lambda _now: True)
    assert _count(tmp_path, s) == (marks.STOPPED, "", "")


@pytest.mark.skipif(os.name != "nt", reason="the sharing rules of Windows")
def test_a_table_that_is_left_out_is_named_and_taken_by_the_next_run(tmp_path, monkeypatch):
    s = _store(tmp_path, monkeypatch, "OK.parquet")
    assert _count(tmp_path, s, "--max-mb", "0.0001") == (0, "", "OK\tover 0.0001 MB\n")
    assert _count(tmp_path, s, "--max-rows", "1") == (0, "", "OK\t2 rows, over the limit of 1\n")
    assert _count(tmp_path, s, "--max-hours", "-1") == (0, "", "OK\tno time left\n")
    with monkeypatch.context() as c:
        real = marks.open_shared

        def busy(path):
            if path.endswith("OK.parquet"):
                raise PermissionError(13, "in use")
            return real(path)
        c.setattr(marks, "open_shared", busy)
        assert _count(tmp_path, s) == (0, "", "OK\tit could not be opened (PermissionError)\n")
    with monkeypatch.context() as c:

        def ended(_con, _f):
            raise KeyboardInterrupt
        c.setattr(marks.pub, "doubled", ended)
        with pytest.raises(KeyboardInterrupt):
            _count(tmp_path, s)
        assert (tmp_path / "c.tsv.skipped.tsv").read_text() == "OK\tnot reached\n"
    assert _count(tmp_path, s) == (0, "OK\t2\t1", "")


def test_a_stop_file_ends_a_run_in_the_middle_of_a_calculation(tmp_path):
    stop = tmp_path / "STOP"
    code = (f"import sys, time; sys.path.insert(0, {marks.ROOT!r}); from tools import cbs_period_marks as k; "
            f"k.STOP_FILES = ({str(stop)!r},); k.pub.in_backup_window = lambda _n: False; k.watch_stop(); "
            "con, _s = k.pub._duck(sys.argv[1], 2, 2); print('on', flush=True); "
            "con.execute('SELECT count(DISTINCT hash(a.range, b.range)) FROM range(1000000) a, range(1000000) b').fetchall()")
    with subprocess.Popen([sys.executable, "-B", "-c", code, str(tmp_path)], stdout=subprocess.PIPE, text=True) as pr:
        try:
            assert pr.stdout.readline().strip() == "on"
            marks.time.sleep(2)
            assert pr.poll() is None, "the calculation ended by itself"
            stop.write_text("")
            assert pr.wait(timeout=60) == marks.STOPPED
        finally:
            pr.kill()


def test_the_live_store_is_refused_without_a_copy(tmp_path):
    for more in ([], ["--copy-to", p.LIVE_DATA]):
        with pytest.raises(SystemExit):
            marks.main(["count", "--folder", os.path.join(p.LIVE_DATA, "cbs_nl"), "--out", str(tmp_path / "c.tsv"), *more])
        with pytest.raises(SystemExit):
            marks.main(["selftest", *more])


def test_the_rule_of_the_file_is_not_older_than_the_list():
    assert by_rule and p.load_made_up()["rule"] <= m.DATE_RULE
