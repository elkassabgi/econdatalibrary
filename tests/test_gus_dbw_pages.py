"""gus_dbw: a crawl that lasts for days. After each page it can go on where it was, a page that times out is asked smaller, a page
that never comes is named and owed, and an answer 429 ends everything. main() runs here with a made-up Statistics Poland behind the HTTP call."""
import datetime as dt
import json
import os
import re
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jobs import gus_dbw_refresh as R            # noqa: E402
from jobs import ingest_gus_dbw as G             # noqa: E402
from updater import send_digest as sd            # noqa: E402

PERIODS = [{"id-okres": 282, "symbol": "R", "opis": "year", "id-czestotliwosc": 1, "nazwa-czestotliwosc": "Year"}]
UTC = dt.timezone.utc


class Killed(BaseException):
    """The process is gone: nothing of the program catches this."""


class Answer:
    def __init__(self, code, body=None, headers=None):
        self.status_code, self.body, self.headers = code, body, headers or {}

    def json(self):
        return self.body


class Office:
    """Two sections with the years 2024 to 2026; `n` rows in each year. Ten rows on a page, or five."""

    def __init__(self, tmp, mp):
        self.out, self.mp, self.asked, self.log = tmp / "gus_dbw", mp, [], []
        self.n, self.rule, self.last = {}, lambda q: None, "2026"
        parts = self.out / "parts"
        (self.out / "_cache").mkdir(parents=True)
        (tmp / "logs").mkdir()
        for k, v in (("ROOT", tmp), ("OUT", self.out), ("CACHE", self.out / "_cache"), ("PARTS", parts), ("REFRESH_PARTS", parts / "_refresh"),
                     ("CKPT", self.out / "_checkpoint.json"), ("REFUSED_PARTS", self.out / R.REFUSED_SUBDIR), ("GUARD_SPILL", self.out / "_tmp" / "s")):
            mp.setattr(G, k, str(v))
        for k, v in (("SLEEP", 0), ("PAGE_PAUSE_S", 0), ("PAGE_SIZE", 10), ("PAGE_TRIES", ((10, 1), (5, 2))), ("THIS_YEAR", 2026), ("_silent", [0]),
                     ("LISTS_NOT_RENEWED", {}), ("log", self.log.append), ("SESSION", self)):
            mp.setattr(G, k, v)
        mp.setattr(R, "tail_start_year", lambda *a, **k: 2025)
        mp.setattr(G.time, "sleep", lambda s: None)          # a run that asks again must fail a test, not wait for minutes
        rows = [(self.key(s, i), dt.date(y, 12, 31), 1.0 + i) for s in (1, 2) for y in range(2020, 2025) for i in range(23)]
        pq.write_table(pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()), "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                                 "value": pa.array([r[2] for r in rows], pa.float64())}), str(self.out / "area_5.parquet"))
        (self.out / "_checkpoint.json").write_text(json.dumps({"done_areas": [5], "done_sections": ["v7:s1", "v7:s2"]}))

    @staticmethod
    def key(sec, i):
        return f"GUSDBW:7:{sec}:{1000 + i}:m1"

    def get(self, url, timeout=None):
        q = {k: int(v) for k, v in re.findall(r"([a-z-]+)=(\d+)", url)}
        if "area-area" in url:
            return Answer(200, [{"id": 5, "nazwa": "five", "czy-zmienne": True}])
        if "periods-dictionary" in url:
            return Answer(200, {"data": PERIODS, "page-count": 0})
        if "area-variable" in url:
            return Answer(200, [{"id-zmienna": 7}])
        if "variable-meta" in url:
            return Answer(200, {"id-zmienna": 7, "przekroje": [{"id-przekroj": s, "id-czestotliwosc": 1, "nazwa-czestotliwosc": "Year",
                                                                "szereg-czasowy": f"2020-{self.last}"} for s in (1, 2)]})
        s, y, size, page = q["id-przekroj"], q["id-rok"], q["ile-na-stronie"], q["numer-strony"]
        self.asked.append((s, y, size, page))
        got = self.rule((s, y, size, page))
        if isinstance(got, BaseException):
            raise got
        if got is not None:
            return got
        n = self.n.get((s, y), 23)
        data = [{"rownumber": i + 1, "id-pozycja-1": 1000 + i, "id-sposob-prezentacji-miara": 1, "id-daty": y, "id-okres": 282, "wartosc": y + i / 7}
                for i in range(page * size, min(n, (page + 1) * size))]
        return Answer(200, {"page-number": page, "page-size": size, "page-count": n // size, "data": data}) if data else Answer(404)

    def run(self, *argv):
        """One start of the program. What it asked in this start."""
        self.asked = []
        G._silent[0] = 0
        try:
            G.main(list(argv))
        except Killed:
            pass
        return self.asked

    def rows(self):
        t = pq.read_table(str(self.out / "area_5.parquet"))
        return sorted(zip(t["series_key"].to_pylist(), t["obs_date"].to_pylist(), t["value"].to_pylist()))

    def want(self):
        return sorted((self.key(s, i), dt.date(y, 12, 31), y + i / 7) for s in (1, 2) for y in (2024, 2025, 2026) for i in range(self.n.get((s, y), 23)))

    def new(self):
        return [r for r in self.rows() if r[1].year >= 2024]

    def mail(self):
        return "\n".join(sd.gus_dbw_summary_lines(R.publish_summary(str(self.out)), dt.datetime.now(UTC)))

    def owed(self):
        return R.pages_owed(str(self.out))

    def later(self, hours):
        """The next tries of the owed pages come as if `hours` were over."""
        p = self.owed()
        for r in p.values():
            r["days"] = [(dt.date.fromisoformat(d) - dt.timedelta(days=hours // 24)).isoformat() for d in r["days"]]
            r["next_utc"] = (dt.datetime.fromisoformat(r["next_utc"]) - dt.timedelta(hours=hours)).isoformat()
        R._write_owed(str(self.out), p)


@pytest.fixture
def office(tmp_path, monkeypatch):
    return Office(tmp_path, monkeypatch)


SLOW = requests.exceptions.ReadTimeout("Read timed out.")
ALL = [(s, y, 10, p) for s in (1, 2) for y in (2024, 2025, 2026) for p in (0, 1, 2)]


def test_control_a_run_without_a_fault(office):
    assert office.run() == ALL
    assert office.new() == office.want() and office.owed() == {}
    assert not [f for f in os.listdir(office.out / "parts" / "_refresh" / "area_5") if f.startswith((R.OPEN_PREFIX, R.RESUME_FILE))]
    assert "crawler" not in office.mail()


@pytest.mark.parametrize("at", range(1, len(ALL)))
def test_a_run_that_is_killed_goes_on_after_the_last_page(office, at):
    """Killed at each of the requests: no page is asked twice, and the file is the same as without the kill."""
    office.rule = lambda q: Killed() if q == ALL[at] else None
    before = office.rows()
    assert office.run() == ALL[:at + 1]
    assert office.rows() == before, "nothing is replaced before the area is whole"
    office.rule = lambda q: None
    assert office.run() == ALL[at:]
    assert office.new() == office.want()


def test_a_line_that_was_cut_is_read_again_and_no_row_is_there_twice(office):
    office.rule = lambda q: Killed() if q == (1, 2025, 10, 2) else None
    office.run()
    f = office.out / "parts" / "_refresh" / "area_5" / f"{R.OPEN_PREFIX}v7_s1_y2025.jsonl"
    f.write_bytes(f.read_bytes()[:-30])
    office.rule = lambda q: None
    assert office.run()[:2] == [(1, 2025, 10, 1), (1, 2025, 10, 2)]
    assert office.new() == office.want()


def test_pages_of_yesterday_are_not_mixed_with_those_of_today(office):
    office.rule = lambda q: Killed() if q == (1, 2025, 10, 2) else None
    office.run()
    f = office.out / "parts" / "_refresh" / "area_5" / f"{R.OPEN_PREFIX}v7_s1_y2025.jsonl"
    head, rest = f.read_text().split("\n", 1)
    f.write_text(json.dumps({**json.loads(head), "time": json.loads(head)["time"] - (G.OPEN_YEAR_H + 1) * 3600}) + "\n" + rest)
    office.rule = lambda q: None
    assert office.run()[0] == (1, 2025, 10, 0)
    assert office.new() == office.want()


def test_a_page_that_times_out_is_asked_smaller(office):
    office.rule = lambda q: SLOW if q[:3] == (1, 2025, 10) and q[3] == 1 else None
    asked = [q for q in office.run() if q[:2] == (1, 2025)]
    assert asked == [(1, 2025, 10, 0), (1, 2025, 10, 1), (1, 2025, 5, 2), (1, 2025, 5, 3), (1, 2025, 5, 4)], "rows 11 to 23, five on a page"
    assert office.new() == office.want() and office.owed() == {}


@pytest.mark.parametrize("fault", [SLOW, requests.exceptions.ConnectionError("HTTPSConnectionPool: Read timed out."), Answer(504)],
                         ids=["timeout", "timeout in the body", "504"])
def test_a_page_that_never_comes_is_named_and_owed(office, fault):
    before = office.rows()
    office.rule = lambda q: fault if q[:2] == (1, 2025) and q[2] * q[3] >= 10 else None
    asked = office.run()
    assert [q for q in asked if q[:2] == (1, 2025)] == [(1, 2025, 10, 0), (1, 2025, 10, 1), (1, 2025, 5, 2), (1, 2025, 5, 2)], "a limit of tries"
    assert {q[:2] for q in asked} == {(s, y) for s in (1, 2) for y in (2024, 2025, 2026)}, "everything else is still read"
    (name, r), = office.owed().items()
    assert name == "7:1:2025:282" and r["first_row"] == 11 and r["area"] == "5" and r["asked"] == [10, 5, 5]
    assert office.rows() == before, "the area is not rebuilt with a hole"
    man = R.read_sweep_manifest(str(office.out / "parts" / "_refresh" / "area_5"))["years"]
    assert "v7:s1:y2025" not in man and len(man) == 5, "the year is not booked, not even as empty"
    assert "ATTENTION 1 page(s)" in office.mail() and "7:1:2025:282" in office.mail()

    assert office.run() == [], "before its next try nothing is asked: the rest is here"
    office.later(1)
    office.run()
    r = office.owed()[name]
    assert r["runs"] == 2 and dt.datetime.fromisoformat(r["next_utc"]) - dt.datetime.fromisoformat(r["last_utc"]) == dt.timedelta(hours=6)
    office.later(6)
    office.rule = lambda q: None
    assert {q[:2] for q in office.run()} == {(1, 2025)}
    assert office.new() == office.want() and office.owed() == {} and "page(s)" not in office.mail()


def three_days(office, dead):
    """The page of section 1, year `dead` does not come on three days. What each start asked."""
    office.rule = lambda q: SLOW if q[:2] == (1, dead) else None
    asked = [office.run()]
    for _ in range(2):
        office.later(24)
        asked.append(office.run())
    return asked


def test_a_year_without_an_answer_on_three_days_keeps_its_rows_and_lets_the_area_go(office):
    before = office.rows()
    office.rule = lambda q: SLOW if q[:2] == (1, 2024) else None
    office.run()
    office.later(1)
    office.run()
    office.later(6)
    office.run()
    assert office.rows() == before and office.owed()["7:1:2024:282"]["runs"] == 3, "three tries on one day are not three days"
    office.later(24)
    office.run()
    assert office.rows() == before, "two days"
    office.later(24)
    office.run()
    old = [r for r in before if r[1].year == 2024 and r[0].startswith("GUSDBW:7:1:")]
    assert len(old) == 23 and old == [r for r in office.rows() if r[1].year == 2024 and r[0].startswith("GUSDBW:7:1:")], "the old rows stay"
    assert [r for r in office.new() if r not in old] == [r for r in office.want() if not (r[1].year == 2024 and r[0].startswith("GUSDBW:7:1:"))]
    assert list(office.owed()) == ["7:1:2024:282"], "it stays named"
    assert "7:1:2024" in office.mail() and "old rows of these years stay" in office.mail() and "not rebuilt" not in office.mail()

    assert office.run() == [], "it waits"
    office.later(24)
    assert {q[:2] for q in office.run()} == {(1, 2024)}, "alone, never the whole area"
    assert old == [r for r in office.rows() if r[1].year == 2024 and r[0].startswith("GUSDBW:7:1:")] and list(office.owed())
    was = json.loads((office.out / R.STATE_FILE).read_text())["5"]["last_refresh"]
    office.later(24)
    office.rule = lambda q: None
    assert office.run() == [(1, 2024, 10, 0), (1, 2024, 10, 1), (1, 2024, 10, 2)]
    assert office.new() == office.want() and office.owed() == {} and "ATTENTION" not in office.mail()
    assert [r for r in office.rows() if r[1].year < 2024] == [r for r in before if r[1].year < 2024]
    assert json.loads((office.out / R.STATE_FILE).read_text())["5"]["last_refresh"] == was
    office.later(24)
    assert office.run() == []


def test_a_year_that_we_never_held_is_named_too(office):
    asked = three_days(office, 2026)
    assert [len({q[:2] for q in a}) for a in asked] == [6, 1, 1], "the years that are here are not asked again"
    assert not [r for r in office.rows() if r[1].year == 2026 and r[0].startswith("GUSDBW:7:1:")]
    assert len([r for r in office.rows() if r[1].year == 2026]) == 23 and list(office.owed()) == ["7:1:2026:282"]


def test_the_end_of_the_sweep_does_not_ask_everything_for_a_dead_year(office, monkeypatch):
    three_days(office, 2025)
    monkeypatch.setattr(R, "SWEEP_DAYS", -1)
    office.later(24)
    assert {q[:2] for q in office.run()} == {(1, 2025)}


def test_a_year_that_comes_alone_and_loses_series_is_refused_and_stays_owed(office):
    three_days(office, 2024)
    rows = office.rows()
    office.n[1, 2024] = 11                               # 12 of our 23 series are gone in the answer
    office.rule = lambda q: None
    office.later(24)
    office.run()
    assert office.rows() == rows and list(office.owed()) == ["7:1:2024:282"]
    assert office.run() == [], "not before a day is over"


def test_a_run_that_is_killed_before_the_rebuild_still_owes_the_year(office, monkeypatch):
    three_days(office, 2024)
    office.rule = lambda q: None
    office.later(24)

    at_the_kill = []

    def dead(*a, **k):
        at_the_kill.extend(office.owed())                # a real kill runs no "finally": this is what stays on the disk
        raise Killed()
    with monkeypatch.context() as m:
        m.setattr(R, "rebuild_with_tail", dead)
        office.run()
    assert at_the_kill == ["7:1:2024:282"] == list(office.owed())
    office.later(24)
    office.run()
    assert office.new() == office.want() and office.owed() == {}


def test_the_guard_finds_a_lost_row_of_a_silent_year(office, tmp_path):
    p = str(office.out / "area_5.parquet")
    t = pq.read_table(p)
    hurt = str(tmp_path / "hurt.parquet")
    mask = [not (k == "GUSDBW:7:1:1003:m1" and d.year == 2024) for k, d in zip(t["series_key"].to_pylist(), t["obs_date"].to_pylist())]
    pq.write_table(t.filter(pa.array(mask)), hurt)
    for kw in ({"silent": {(7, 1, 2024)}}, {"only": {(7, 2, 2024)}}):
        g = R.row_loss_guard(p, hurt, 2024, **kw)
        assert not g["ok"] and g["pre_lost"] == 1, kw
        assert R.row_loss_guard(p, p, 2024, **kw)["ok"]


def test_a_silent_publisher_ends_the_run(office):
    office.rule = lambda q: SLOW
    asked = office.run()
    assert len(asked) == G.SILENT_PAGES * 3 and len(office.owed()) == G.SILENT_PAGES
    assert any(x.startswith("THE RUN ENDS: NO ANSWER") for x in office.log)
    assert R.stopped(str(office.out)) is None, "the next start may ask again, page by page after its waiting time"


@pytest.mark.parametrize("where", ["a page", "a list"])
def test_429_ends_everything_until_a_person_allows_it(office, where, monkeypatch):
    real, n = office.get, []

    def get(url, timeout=None):
        n.append(url)
        if ("data-section" in url and "id-rok=2025" in url) if where == "a page" else "variable-meta" in url:
            return Answer(429, headers={"Retry-After": "120"})
        return real(url, timeout)
    monkeypatch.setattr(office, "get", get)
    office.run()
    assert "Retry-After 120" in R.stopped(str(office.out))["why"] and ("id-rok=2025" if where == "a page" else "variable-meta") in n[-1], "no request after it"
    assert "ATTENTION STOPPED" in office.mail() and "429" in office.mail()
    n.clear()
    office.run()
    office.run("--plan")
    assert n == [] and any("Nothing is asked" in x for x in office.log)
    with pytest.raises(SystemExit):
        G.main(["--go-on", "ok"])
    office.run("--go-on", "the publisher wrote that the limit is lifted")
    assert n == [] and R.stopped(str(office.out)) is None and "429" in (office.out / "_stopped_before.jsonl").read_text()
    monkeypatch.setattr(office, "get", real)
    office.run()
    assert office.new() == office.want()


@pytest.mark.parametrize("answer", [Answer(404), Answer(200, {"data": []}), Answer(200, {"page-count": 2, "data": [
    {"rownumber": 11, "id-pozycja-1": 1010, "id-sposob-prezentacji-miara": 1, "id-daty": 2025, "id-okres": 282, "wartosc": 1.0}]})], ids=["404", "empty", "short"])
def test_a_page_that_is_missing_in_the_middle_is_not_the_end(office, answer):
    before = office.rows()
    office.rule = lambda q: answer if q == (1, 2025, 10, 1) else None
    office.run()
    assert office.rows() == before and any("the publisher counts more than" in x for x in office.log)
    office.rule = lambda q: None
    assert (1, 2025, 10, 0) in office.run()
    assert office.new() == office.want()


def test_rows_that_moved_between_two_pages_are_read_again(office):
    moved = Answer(200, {"page-count": 2, "data": [{"rownumber": 9, "id-pozycja-1": 1, "id-daty": 2025, "id-okres": 282, "wartosc": 1.0}] * 10})
    office.rule = lambda q: moved if q == (1, 2025, 10, 1) else None
    office.run()
    assert any("begins with row number 9" in x for x in office.log)
    office.rule = lambda q: None
    assert office.run()[0] == (1, 2025, 10, 0) and office.new() == office.want()


@pytest.mark.parametrize("n", [10, 20, 0])
def test_full_last_pages_and_empty_years(office, n):
    office.n[1, 2025] = n
    office.run()
    assert office.new() == office.want()


def test_an_old_sweep_and_a_changed_list_begin_again(office, monkeypatch):
    d = office.out / "parts" / "_refresh" / "area_5"
    office.rule = lambda q: Killed() if q == (2, 2024, 10, 0) else None
    office.run()
    monkeypatch.setattr(R, "SWEEP_DAYS", -1)
    assert office.run()[0] == (1, 2024, 10, 0), "too old: asked from the beginning"
    monkeypatch.setattr(R, "SWEEP_DAYS", 14)
    (office.out / "_cache" / "meta_7.json").unlink()
    office.last, office.rule = "2025", lambda q: None
    was = R.read_sweep_manifest(str(d))["sweep"]
    assert office.run() == [] and any("changed v7:s1 since sweep" in x for x in office.log)
    assert office.run()[0] == (1, 2024, 10, 0)
    assert R.read_sweep_manifest(str(d))["sweep"] != was
    assert office.new() == [r for r in office.want() if r[1].year < 2026]


def test_a_sweep_that_could_not_be_written_is_not_asked_again(office, monkeypatch):
    real = R.replace_final

    def broken(*a, **k):
        raise PermissionError("open in another program")
    monkeypatch.setattr(R, "replace_final", broken)
    before = office.rows()
    office.run()
    assert office.rows() == before
    monkeypatch.setattr(R, "replace_final", real)
    assert office.run() == [] and office.new() == office.want()


def test_a_refused_sweep_is_read_again(office):
    office.n[1, 2024] = office.n[1, 2025] = office.n[1, 2026] = 0      # 23 series lose their last year: more than the floor
    office.run()
    assert R.publish_summary(str(office.out))["refused_areas"] == ["5"]
    assert office.run()[0] == (1, 2024, 10, 0)


def test_the_page_plan_of_the_program():
    assert G.PAGE_TRIES[0][0] == G.PAGE_SIZE == 5000 and all(G.PAGE_SIZE % n == 0 for n, _t in G.PAGE_TRIES)
    assert sum(t for _n, t in G.PAGE_TRIES) == 3
