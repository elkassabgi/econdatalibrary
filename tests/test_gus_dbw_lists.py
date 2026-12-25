"""gus_dbw: Statistics Poland's lists get old, and a section is read from the last year that our file holds.

A list from the disk does not show a year that Statistics Poland added later. And a fixed tail of two calendar years does not reach a
section whose rows end before it. main() runs here with a small Statistics Poland and a real store on the disk."""
import datetime as dt
import json
import os
import re
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jobs import gus_dbw_refresh as R            # noqa: E402
from jobs import ingest_gus_dbw as G             # noqa: E402
from updater import send_digest as sd            # noqa: E402

with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "gus_dbw_periods.json"), encoding="utf-8") as _f:
    PERIODS = json.load(_f)                      # Statistics Poland's own dictionary: 10 periods of the year, 13 of the quarter
YEAR, QUARTER = 1, 2


def sect(sec, freq, first, last):
    return {"id-przekroj": sec, "id-czestotliwosc": freq, "nazwa-czestotliwosc": {1: "Year", 2: "Quarter"}[freq], "szereg-czasowy": f"{first}-{last}"}


def key(var, sec, i):
    return f"GUSDBW:{var}:{sec}:{33617 + i}:m39"


class Office:
    """What Statistics Poland lists and answers, and every request that it gets."""

    def __init__(self, tmp, monkeypatch):
        self.out, self.cache = tmp / "gus_dbw", tmp / "gus_dbw" / "_cache"
        self.areas, self.metas, self.fail, self.empty, self.asked, self.log = {}, {}, set(), set(), [], []
        parts = self.out / "parts"
        self.cache.mkdir(parents=True)
        (tmp / "logs").mkdir()
        for n, v in (("ROOT", tmp), ("OUT", self.out), ("CACHE", self.cache), ("PARTS", parts), ("REFRESH_PARTS", parts / "_refresh"),
                     ("CKPT", self.out / "_ck.json"), ("REFUSED_PARTS", self.out / R.REFUSED_SUBDIR), ("GUARD_SPILL", self.out / "_tmp" / "s")):
            monkeypatch.setattr(G, n, str(v))
        monkeypatch.setattr(G, "LISTS_NOT_RENEWED", {})
        monkeypatch.setattr(G, "log", self.log.append)
        monkeypatch.setattr(G, "api_get", self.get)
        self.mp = monkeypatch

    def clock(self, day):
        """The day on which the program runs."""
        d = dt.date.fromisoformat(day)
        real = R.tail_start_year
        self.mp.setattr(R, "tail_start_year", lambda today=None, years=R.TAIL_YEARS: real(d, years))
        self.mp.setattr(G, "THIS_YEAR", d.year)

    def get(self, path, retries=6):
        self.asked.append(path)
        n = {k: int(v) for k, v in re.findall(r"([a-z-]+)=(\d+)", path)}
        what = ("areas" if "area-area" in path else "periods" if "periods-dictionary" in path else f"vars_{n['id-obszaru']}" if "area-variable" in path
                else f"meta_{n['id-zmiennej']}" if "variable-meta" in path else "data")
        if what in self.fail:
            raise G.TransientError(what)
        if what == "areas":
            return [{"id": a, "nazwa": str(a), "czy-zmienne": True} for a in self.areas]
        if what == "periods":
            return {"data": PERIODS, "page-count": 1}
        if what.startswith("vars_"):
            return [{"id-zmienna": v} for v in self.areas[n["id-obszaru"]]]
        if what.startswith("meta_"):
            v = n["id-zmiennej"]
            return {"id-zmienna": v, "przekroje": self.metas[v]}
        v, s, y, p = n["id-zmienna"], n["id-przekroj"], n["id-rok"], n["id-okres"]
        freq = 1 if p == 282 else 2 if 270 <= p <= 273 else None
        if n["numer-strony"] or (v, s, y) in self.empty or not any(
                z["id-przekroj"] == s and z["id-czestotliwosc"] == freq and int(z["szereg-czasowy"][:4]) <= y <= int(z["szereg-czasowy"][5:]) for z in self.metas[v]):
            return {"data": []}
        return {"data": [{"rownumber": i, "id-pozycja-1": 33617 + i, "id-sposob-prezentacji-miara": 39, "id-daty": y, "id-okres": p,
                          "wartosc": 1000.0 * y + p + i} for i in range(3)]}

    def store(self, area, rows):
        """rows: [(var, sec, date)], three series each. The area counts as crawled."""
        r = [(key(v, s, i), d, 1.0 + i) for v, s, d in rows for i in range(3)]
        pq.write_table(pa.table({"series_key": pa.array([x[0] for x in r], pa.string()), "obs_date": pa.array([x[1] for x in r], pa.date32()),
                                 "value": pa.array([x[2] for x in r], pa.float64())}), str(self.out / f"area_{area}.parquet"))
        ck = json.loads((self.out / "_ck.json").read_text()) if (self.out / "_ck.json").exists() else {"done_sections": [], "done_areas": []}
        ck["done_areas"].append(area)
        ck["done_sections"] = sorted(set(ck["done_sections"]) | {f"v{v}:s{s}" for v, s, _d in rows})
        (self.out / "_ck.json").write_text(json.dumps(ck))

    def old_list(self, name, j, days=60):
        f = self.cache / f"{name}.json"
        f.write_text(json.dumps(j))
        t = time.time() - days * 86400
        os.utime(f, (t, t))

    def rows(self, area=5):
        t = pq.read_table(str(self.out / f"area_{area}.parquet"))
        return sorted(zip(t["series_key"].to_pylist(), t["obs_date"].to_pylist(), t["value"].to_pylist()))

    def years(self, var, sec, area=5):
        return sorted({d.year for k, d, _v in self.rows(area) if k.startswith(f"GUSDBW:{var}:{sec}:")})

    def data_asked(self):
        return [p for p in self.asked if "variable-data-section" in p]

    def mail(self):
        return "\n".join(sd.gus_dbw_summary_lines(R.publish_summary(str(self.out)), dt.datetime.now(dt.timezone.utc)))


@pytest.fixture
def gus_dbw(tmp_path, monkeypatch):
    g = Office(tmp_path, monkeypatch)
    g.clock("2026-12-24")
    g.areas, g.metas = {5: [381]}, {381: [sect(102, YEAR, 2015, 2025)]}
    return g


def ends(y):
    return dt.date(y, 12, 31)


# ---------------------------------------------------------------- the lists
def test_a_year_that_gus_added_after_our_list_was_read_is_fetched(gus_dbw):
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2025)])
    old = {"id-zmienna": 381, "przekroje": [sect(102, YEAR, 2015, 2024)]}
    gus_dbw.old_list("meta_381", old)
    G.main()
    assert gus_dbw.years(381, 102) == list(range(2015, 2026))
    assert json.loads((gus_dbw.cache / "_previous" / "meta_381.json").read_text()) == old, "the list before is kept"
    assert json.loads((gus_dbw.cache / "meta_381.json").read_text())["przekroje"][0]["szereg-czasowy"] == "2015-2025"


def test_a_list_of_the_last_30_days_is_not_asked_for_again(gus_dbw):
    gus_dbw.old_list("x", [1], days=29)
    assert G.cached_get("x", "/area/area-area") == [1] and gus_dbw.asked == []


@pytest.mark.parametrize("name,old,new,why", [
    ("areas", [{"id": i} for i in range(10)], [{"id": 1}], "1 entries, 10 before"),
    ("areas", [{"id": 1}], [], "empty"),
    ("vars_5", [{"id-zmienna": 1}], {"error": "x"}, "empty"),
    ("vars_5", [{"id-zmienna": 1}], [{"nazwa": "x"}], "without id-zmienna"),
    ("meta_381", {"id-zmienna": 381, "przekroje": [{"id-przekroj": 1}]}, {"id-zmienna": 7, "przekroje": [{"id-przekroj": 1}]}, "another variable"),
    ("meta_381", {"id-zmienna": 381, "przekroje": [{"id-przekroj": 1}]}, None, "no answer"),
])
def test_a_new_list_that_is_not_whole_does_not_replace_the_old_one(gus_dbw, monkeypatch, name, old, new, why):
    gus_dbw.old_list(name, old)
    monkeypatch.setattr(G, "api_get", lambda path: new)
    assert G.cached_get(name, "/x") == old
    assert json.loads((gus_dbw.cache / f"{name}.json").read_text()) == old
    assert why in G.LISTS_NOT_RENEWED[name]


def test_gus_does_not_answer_the_old_list_is_used_and_the_mail_says_so(gus_dbw):
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2025)])
    gus_dbw.old_list("meta_381", {"id-zmienna": 381, "przekroje": [sect(102, YEAR, 2015, 2025)]})
    gus_dbw.fail = {"meta_381"}
    G.main()
    assert gus_dbw.years(381, 102)[-1] == 2025
    assert "ATTENTION 1 list(s) older than 30 days could not be read again" in gus_dbw.mail()


def test_half_a_periods_dictionary_is_not_stored(gus_dbw, monkeypatch):
    gus_dbw.old_list("periods", PERIODS)
    monkeypatch.setattr(G, "api_get", lambda path: {"data": PERIODS[:2], "page-count": 2} if path.endswith("=0") else None)
    assert G.fetch_periods() == PERIODS and "periods" in G.LISTS_NOT_RENEWED


# ---------------------------------------------------------------- the first year of a section
@pytest.mark.parametrize("day,last_at_gus", [("2027-01-02", 2025), ("2027-06-01", 2026)])
def test_2025_is_not_lost_after_new_year(gus_dbw, day, last_at_gus):
    """Our file ends in 2024 and the tail begins in 2026."""
    gus_dbw.clock(day)
    gus_dbw.metas[381] = [sect(102, YEAR, 2015, last_at_gus), sect(103, YEAR, 2015, 2020)]
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2025)] + [(381, 103, ends(y)) for y in range(2015, 2021)])
    before = gus_dbw.rows()
    G.main()
    assert gus_dbw.years(381, 102) == list(range(2015, last_at_gus + 1))
    after = gus_dbw.rows()
    assert [r for r in after if r[1].year < 2024] == [r for r in before if r[1].year < 2024], "nothing older changes, no row twice"
    assert {r[2] for r in after if r[1].year == 2024} == {2024282.0, 2024283.0, 2024284.0}, "our last year is read again"
    assert len(after) == len({r[:2] for r in after})
    assert not [p for p in gus_dbw.data_asked() if "id-przekroj=103&" in p], "Statistics Poland has nothing new for a section that ended"


def test_a_last_year_that_was_not_complete_is_completed(gus_dbw):
    """Quarters to April 2024 in our file; the tail begins in 2026."""
    gus_dbw.clock("2027-01-02")
    gus_dbw.metas[381] = [sect(102, QUARTER, 2023, 2025)]
    gus_dbw.store(5, [(381, 102, dt.date(2023, m, 1)) for m in (1, 4, 7, 10)] + [(381, 102, dt.date(2024, m, 1)) for m in (1, 4)])
    G.main()
    assert sorted({d for _k, d, _v in gus_dbw.rows()}) == [dt.date(y, m, 1) for y in (2023, 2024, 2025) for m in (1, 4, 7, 10)]


def test_a_section_that_is_new_at_gus_is_read_from_its_first_year(gus_dbw):
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2026)])
    gus_dbw.metas[381].append(sect(900, YEAR, 2018, 2025))
    G.main()
    assert gus_dbw.years(381, 900) == list(range(2018, 2026))
    assert "v381:s900" in json.loads((gus_dbw.out / "_ck.json").read_text())["done_sections"]


def test_the_guard_also_protects_the_years_before_the_tail(gus_dbw):
    """Our file holds 2024 of a section, Statistics Poland lists 2025 and gives no 2024 any more: 2024 is lost, and that is refused."""
    gus_dbw.clock("2027-01-02")
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2025)])
    before = gus_dbw.rows()
    gus_dbw.empty = {(381, 102, 2024), (381, 102, 2025)}
    G.main()
    assert gus_dbw.rows() == before
    assert any("REFUSED" in x for x in gus_dbw.log)


def test_a_history_that_ended_years_ago_gets_all_years_since(gus_dbw):
    """Statistics Poland ended the years of a section in 2020 and later went on to 2025."""
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2021)])
    before = [r for r in gus_dbw.rows() if r[1].year < 2020]
    G.main()
    assert gus_dbw.years(381, 102) == list(range(2015, 2026)) and [r for r in gus_dbw.rows() if r[1].year < 2020] == before


# ---------------------------------------------------------------- projections
def _proj(last, changed="2024-05-31"):
    return {**sect(102, YEAR, 2023, last), "aktualizacja-ostatnia": changed}


def _again(gus_dbw):
    """The area is due once more; returns the years that Statistics Poland was asked for."""
    (gus_dbw.out / R.STATE_FILE).unlink()
    gus_dbw.asked.clear()
    G.main()
    return sorted({int(re.search(r"id-rok=(\d+)", p).group(1)) for p in gus_dbw.data_asked()})


@pytest.fixture
def proj(gus_dbw):
    """Our file ends in 2027, Statistics Poland's projection in 2040. After the first refresh all years are here."""
    gus_dbw.metas[381] = [_proj(2040)]
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2023, 2028)])
    G.main()
    assert gus_dbw.years(381, 102) == list(range(2023, 2041))
    return gus_dbw


def test_later_years_that_did_not_change_are_kept_and_not_asked_for(proj):
    before = proj.rows()
    assert _again(proj) == [2025, 2026, 2027]
    assert proj.rows() == before


@pytest.mark.parametrize("now", [_proj(2040, "2026-12-01"), _proj(2045)])
def test_a_changed_list_or_date_brings_all_later_years_again(proj, now):
    proj.metas[381] = [now]
    for f in proj.cache.glob("meta_*.json"):
        f.unlink()
    asked = _again(proj)
    last = int(now["szereg-czasowy"][-4:])
    assert asked == list(range(2025, last + 1)) and proj.years(381, 102) == list(range(2023, last + 1))


def test_a_file_that_lost_its_later_years_gets_them_again(proj):
    """For example when an older copy of the file was put back."""
    proj.store(5, [(381, 102, ends(y)) for y in range(2023, 2028)])
    assert _again(proj)[-1] == 2040 and proj.years(381, 102)[-1] == 2040


def test_a_section_without_a_date_of_change_is_read_whole(gus_dbw):
    gus_dbw.metas[381] = [sect(102, YEAR, 2023, 2030)]
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2023, 2028)])
    G.main()
    assert _again(gus_dbw) == list(range(2025, 2031))


def test_a_hole_in_the_later_years_is_seen(proj):
    proj.store(5, [(381, 102, ends(y)) for y in [*range(2023, 2030), 2040]])
    assert _again(proj)[-1] == 2040 and proj.years(381, 102) == list(range(2023, 2041))


@pytest.mark.parametrize("years", ["2023 - 9999", "2023 - 2160", "", "since 2023"])
def test_a_list_without_a_usable_last_year_does_not_remove_the_later_years(proj, monkeypatch, years):
    """The limit of the guard is for a whole area. A small section is below it, so the guard is set aside here."""
    monkeypatch.setattr(R, "GUARD_TAIL_LOSS_BP", 10_000)
    good = proj.metas[381]
    bad = [{**good[0], "szereg-czasowy": years}]

    def get(path, retries=6):
        proj.metas[381] = good if "variable-data-section" in path else bad
        return proj.get(path, retries)
    monkeypatch.setattr(G, "api_get", get)
    for f in proj.cache.glob("meta_*.json"):
        f.unlink()
    assert max(_again(proj)) <= G.THIS_YEAR + 1
    assert proj.years(381, 102) == list(range(2023, 2041))


def test_a_list_that_ends_earlier_and_can_be_right_removes_the_later_years(proj, monkeypatch):
    monkeypatch.setattr(R, "GUARD_TAIL_LOSS_BP", 10_000)
    proj.metas[381] = [_proj(2030)]
    for f in proj.cache.glob("meta_*.json"):
        f.unlink()
    _again(proj)
    assert proj.years(381, 102)[-1] == 2030


def test_kept_later_years_are_those_of_the_named_section_only(proj):
    """Another section of the same variable whose later years Statistics Poland withdrew: they go, if the guard allows it."""
    old = str(proj.out / "area_5.parquet")
    new = str(proj.out / "x.parquet")
    n = R.rebuild_with_tail(old, [], 2025, out_path=new, ends={(381, 102): 2027})
    years = {d.year for d in pq.read_table(new)["obs_date"].to_pylist()}
    assert years == {2023, 2024, *range(2028, 2041)} and n["kept"] == 3 * 15
    R.rebuild_with_tail(old, [], 2025, out_path=new, ends={(381, 10): 2027})
    assert {d.year for d in pq.read_table(new)["obs_date"].to_pylist()} == {2023, 2024}


def test_a_year_that_cannot_be_right_is_not_read_to_the_end():
    this = dt.date.today().year
    assert G.year_range({"szereg-czasowy": "2010 - 9999"}) == (2010, G.THIS_YEAR + 1)
    assert G.year_range({"szereg-czasowy": "2023 - 2060"}) == (2023, 2060) and this < 2060
    assert G.year_range({"szereg-czasowy": "2023 - 2150"}) == (2023, 2150)
    assert G.year_range({"szereg-czasowy": "2023 - 2151"}) == (2023, G.THIS_YEAR + 1)


# ---------------------------------------------------------------- the order
def _order(gus_dbw):
    return [int(re.search(r"id-zmienna=(\d+)", p).group(1)) for p in gus_dbw.data_asked()]


def test_the_areas_named_by_hand_go_first_and_then_the_oldest_try(gus_dbw, monkeypatch):
    gus_dbw.areas, gus_dbw.metas = {a: [a] for a in (5, 6, 7, 8)}, {a: [sect(1, YEAR, 2015, 2025)] for a in (5, 6, 7, 8)}
    for a in gus_dbw.areas:
        gus_dbw.store(a, [(a, 1, ends(y)) for y in range(2015, 2025)])
    for a in (6, 5):
        R.note_lists(str(gus_dbw.out), {"areas_new": [], "areas_gone": [], "not_renewed": 0, "not_reached": 0}, a, {"tried": True})
    monkeypatch.setenv("GUS_REFRESH_FIRST", "8, 99")
    G.main()
    assert list(dict.fromkeys(_order(gus_dbw))) == [8, 7, 6, 5], "7 was never tried; 6 was tried before 5"


def test_an_area_that_always_fails_and_takes_the_whole_budget_does_not_stop_the_others(gus_dbw, monkeypatch):
    gus_dbw.areas, gus_dbw.metas = {a: [a] for a in (5, 6, 7, 8)}, {a: [sect(1, YEAR, 2015, 2025)] for a in (5, 6, 7, 8)}
    for a in gus_dbw.areas:
        gus_dbw.store(a, [(a, 1, ends(y)) for y in range(2015, 2025)])
    clock, real_time, real = [0.0], G.time, G.fetch_year

    class Clock:
        def __getattr__(self, n):
            return getattr(real_time, n)

        def time(self):
            return 1e9 + clock[0]

    def slow(var, *a, **k):
        if var == 5:                              # the first area of the publisher's order
            clock[0] += 7 * 3600
            raise G.TransientError("no answer")
        return real(var, *a, **k)

    monkeypatch.setattr(G, "time", Clock())
    monkeypatch.setattr(G, "fetch_year", slow)
    G.main()
    assert gus_dbw.years(6, 1, 6)[-1] == 2024, "the first pass had only time for area 5"
    G.main()
    assert [gus_dbw.years(a, 1, a)[-1] for a in (5, 6, 7, 8)] == [2024, 2025, 2025, 2025]


# ---------------------------------------------------------------- the periods of a year
def _absent(gus_dbw, gone):
    """Statistics Poland has no value for the (year, period) pairs in `gone`."""
    real = gus_dbw.get

    def get(path, retries=6):
        m = re.search(r"id-rok=(\d+)&id-okres=(\d+)", path)
        return {"data": []} if m and (int(m[1]), int(m[2])) in gone else real(path, retries)
    gus_dbw.mp.setattr(G, "api_get", get)


def _quarters(gus_dbw, sec, year):
    return sorted({d.month for k, d, _v in gus_dbw.rows() if k.startswith(f"GUSDBW:381:{sec}:") and d.year == year})


def test_a_section_that_begins_in_the_third_quarter_gets_all_quarters_later(gus_dbw):
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2026)])
    gus_dbw.metas[381].append(sect(900, QUARTER, 2018, 2025))
    _absent(gus_dbw, {(2018, 270), (2018, 271)})
    G.main()
    assert [_quarters(gus_dbw, 900, y) for y in (2018, 2019, 2025)] == [[7, 10], [1, 4, 7, 10], [1, 4, 7, 10]]


def test_the_families_hold_only_periods_of_the_frequency():
    assert G.with_family({270}, [270, 271, 272, 273, 341]) == {270, 271, 272, 273}
    assert G.with_family({282}, [282, 328]) == {282}
    assert G.with_family({258}, [247, 258]) == {247, 258}
    assert G.with_family(set(), [270]) == set()
    fs = G.PERIOD_FAMILIES
    assert len(set().union(*fs)) == sum(map(len, fs)) == 29 and not set().union(*fs) & G.HALF_YEAR_TOTALS


# ---------------------------------------------------------------- the mail
def test_a_skipped_area_is_not_counted_as_refreshed(gus_dbw, monkeypatch):
    gus_dbw.areas = {5: [381], 6: [400]}
    gus_dbw.metas[400] = [sect(1, YEAR, 2015, 2025)]
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2025)])
    gus_dbw.store(6, [(400, 1, ends(y)) for y in range(2015, 2025)])
    real = G.fetch_year

    def broken(var, *a, **k):
        if var == 400:
            raise G.TransientError("no answer")
        return real(var, *a, **k)

    monkeypatch.setattr(G, "fetch_year", broken)
    G.main()
    assert gus_dbw.years(381, 102)[-1] == 2025 and gus_dbw.years(400, 1, 6)[-1] == 2024
    assert "1 section(s) in 1 area(s) have newer years at Statistics Poland than our file and were NOT refreshed; 0 due" in gus_dbw.mail()
    monkeypatch.setattr(G, "fetch_year", real)
    G.main()
    assert "0 section(s) in 0 area(s) have newer years" in gus_dbw.mail()


def test_a_listed_year_without_a_value_is_named_apart(gus_dbw):
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2025)])
    gus_dbw.metas[381] = [sect(102, YEAR, 2015, 2026)]
    gus_dbw.empty = {(381, 102, 2025), (381, 102, 2026)}
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2025)] + [(381, 103, ends(2025))])
    gus_dbw.metas[381].append(sect(103, YEAR, 2025, 2025))
    G.main()
    assert "1 section(s) where Statistics Poland lists a newer year without a value" in gus_dbw.mail()


def test_new_and_gone_areas_are_named_and_a_new_one_that_fails_does_not_stop_the_others(gus_dbw):
    gus_dbw.areas = {5: [381], 1879: [500]}
    gus_dbw.fail = {"meta_500"}
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2025)])
    gus_dbw.store(34, [(7, 1, ends(2020))])
    kept = gus_dbw.rows(34)
    G.main()
    assert gus_dbw.rows(34) == kept
    assert gus_dbw.years(381, 102)[-1] == 2025, "the refresh runs although an area is missing"
    assert "areas new at Statistics Poland without a file here [1879]; files whose area Statistics Poland no longer lists [34]" in gus_dbw.mail()


def test_no_line_before_the_first_refresh_and_an_unreadable_note_is_an_error(gus_dbw):
    assert "gus_dbw lists" not in gus_dbw.mail()
    (gus_dbw.out / R.LISTS_FILE).write_text("{")
    with pytest.raises(ValueError):
        R.publish_summary(str(gus_dbw.out))


# ---------------------------------------------------------------- the dry run and the one run at a time
def test_the_dry_run_asks_for_lists_only_and_says_what_the_refresh_asks(gus_dbw):
    gus_dbw.store(5, [(381, 102, ends(y)) for y in range(2015, 2025)])
    file = (gus_dbw.out / "area_5.parquet").read_bytes()
    ck = (gus_dbw.out / "_ck.json").read_text()
    G.main(["--plan"])
    assert gus_dbw.data_asked() == [] and (gus_dbw.out / "area_5.parquet").read_bytes() == file and (gus_dbw.out / "_ck.json").read_text() == ck
    assert not (gus_dbw.out / "_refresh_state.json").exists() and not (gus_dbw.out / R.LISTS_FILE).exists()
    said = [x for x in gus_dbw.log if x.startswith("PLAN area 5")]
    assert said == ["PLAN area 5: 1 sections, 1 with newer years at Statistics Poland, about 11 requests, at most 20, about 6 rows; e.g. 381:102 2024->2025"]
    G.main()
    assert len(gus_dbw.data_asked()) == 11, "the plan says what the refresh then asks"


def test_the_dry_run_names_an_area_that_will_stop(gus_dbw):
    gus_dbw.metas[381] = [sect(102, YEAR, 2015, 2025), sect(102, QUARTER, 2015, 2026)]
    gus_dbw.store(5, [(381, 102, ends(2023)), (381, 102, dt.date(2024, 4, 1))])
    G.main(["--plan"])
    assert any("areas that will stop [5]" in x for x in gus_dbw.log)


def test_an_unknown_argument_does_not_start_a_real_run(gus_dbw):
    with pytest.raises(SystemExit):
        G.main(["--dry"])
    assert gus_dbw.asked == []


def test_a_second_run_beside_the_first_ends_without_a_request(gus_dbw):
    first = G.take_run_lock()
    G.main()
    assert gus_dbw.asked == [] and "Another run" in gus_dbw.log[-1]
    first.close()
    gus_dbw.store(5, [(381, 102, ends(2025))])
    G.main()
    assert gus_dbw.asked


# ---------------------------------------------------------------- the first crawl
def test_the_first_crawl_takes_one_frequency_and_a_period_free_one_does_not_close_the_section(gus_dbw):
    gus_dbw.areas = {7: [600, 601]}
    odd = {"id-przekroj": 2, "id-czestotliwosc": 99, "nazwa-czestotliwosc": "Decade", "szereg-czasowy": "2010-2020"}
    gus_dbw.metas.update({600: [sect(1, YEAR, 2023, 2024), sect(1, QUARTER, 2023, 2025)], 601: [odd, sect(2, QUARTER, 2024, 2024)]})
    G.main()
    assert {(d.month, d.day) for k, d, _v in gus_dbw.rows(7) if ":600:" in k} == {(12, 31)}
    assert {d.month for k, d, _v in gus_dbw.rows(7) if ":601:" in k} == {1, 4, 7, 10}
