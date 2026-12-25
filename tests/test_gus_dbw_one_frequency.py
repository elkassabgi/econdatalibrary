"""The refresh of gus_dbw must not write a second frequency, or a second period, under a key that already has one.

Statistics Poland lists a section once for each frequency: section 102 of variable 381 has years and quarters, and the two lists end in
different years. The whole refresh_pass runs here, with Statistics Poland's answers replaced."""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from jobs import gus_dbw_refresh as R          # noqa: E402
from jobs import ingest_gus_dbw as G           # noqa: E402

# Statistics Poland's own periods dictionary, all 82 entries (read 2026-07-25): its quarter also has the periods March, June,
# September and December, and its year also 1 March and 1 October. A made-up list hid that.
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "gus_dbw_periods.json"), encoding="utf-8") as _f:
    PERIODS = json.load(_f)
YEAR, QUARTER, MONTH, HALF, EVERY_TWO = 1, 2, 3, 4, 7
REAL_TAIL = R.tail_start_year


def _section(freq, first, last, sec=102):
    return {"id-przekroj": sec, "id-czestotliwosc": freq, "szereg-czasowy": f"{first} - {last}"}


@pytest.fixture
def gus_dbw(tmp_path, monkeypatch):
    """A store with one area (three series, years 2020 to 2024) and a Statistics Poland that answers from a dict."""
    out = tmp_path / "gus_dbw"
    parts = out / "parts"
    out.mkdir()
    for name, value in (("OUT", str(out)), ("REFRESH_PARTS", str(parts / "_refresh")), ("REFUSED_PARTS", str(out / R.REFUSED_SUBDIR)),
                        ("GUARD_SPILL", str(out / "_tmp" / "spill"))):
        monkeypatch.setattr(G, name, value)
    monkeypatch.setattr(G, "save_ckpt", lambda ck: None)
    monkeypatch.setattr(R, "tail_start_year", lambda *a, **k: 2025)
    lines: list = []
    monkeypatch.setattr(G, "log", lines.append)
    answers: dict = {}                                    # (var, sec, year, period) -> value
    asked: list = []
    periods = list(PERIODS)

    def api_get(path, retries=6):
        v, s, y, p, page = (int(re.search(rf"{k}=(\d+)", path).group(1))
                            for k in ("id-zmienna", "id-przekroj", "id-rok", "id-okres", "numer-strony"))
        asked.append((v, s, y, p))
        if page or (v, s, y, p) not in answers:
            return {"data": []}
        return {"data": [{"rownumber": i, "id-pozycja-1": 33617 + i, "id-sposob-prezentacji-miara": 39, "id-daty": y, "id-okres": p,
                          "wartosc": answers[v, s, y, p] + i} for i in range(3)]}

    monkeypatch.setattr(G, "api_get", api_get)

    def run(sections, stored_years=range(2020, 2025), var=381, sec=102, days=(1231,)):
        rows = [(f"GUSDBW:{var}:{sec}:{33617 + i}:m39", dt.date(y, d // 100, d % 100), 100.0 + i) for y in stored_years for d in days for i in range(3)]
        for y in stored_years:                        # Statistics Poland still gives what is stored: our last year is read again
            for d in days:
                p = 282 if d == 1231 else 246 + d // 100 if len(days) == 12 else {301: 332, 601: 333, 901: 334, 1201: 335}.get(d, 278)
                answers.setdefault((var, sec, y, p), 100.0)
        rows += me["extra"]
        final = str(out / "area_5.parquet")
        pq.write_table(pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()), "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                                 "value": pa.array([r[2] for r in rows], pa.float64())}), final)
        monkeypatch.setattr(G, "cached_get", lambda name, path: [{"id-zmienna": var}] if name.startswith("vars_") else {"przekroje": sections})
        G.refresh_pass([{"id": 5}], periods, G.build_period_map(periods), {})
        t = pq.read_table(final)
        return sorted(zip(t["series_key"].to_pylist(), t["obs_date"].to_pylist(), t["value"].to_pylist())), sorted(rows)

    me = {"run": run, "answers": answers, "asked": asked, "log": lines, "periods": periods, "extra": [], "out": str(out), "final": out / "area_5.parquet"}
    return me


def test_quarters_do_not_go_on_under_a_yearly_key(gus_dbw):
    """Section 102 of variable 381: years to 2024, quarters to 2026."""
    for y in (2025, 2026):
        for q in range(270, 274):
            gus_dbw["answers"][381, 102, y, q] = 27.7
    after, before = gus_dbw["run"]([_section(YEAR, 2020, 2024), _section(QUARTER, 2020, 2026)])
    assert after == before
    assert not [a for a in gus_dbw["asked"] if a[3] in range(270, 274)], "the quarters are not even asked for"
    assert any("frequency 2 left out" in x for x in gus_dbw["log"])


def test_the_first_frequency_is_still_refreshed(gus_dbw):
    """The guard must not stop the right update of the same section."""
    gus_dbw["answers"][381, 102, 2025, 282] = 130.0
    gus_dbw["answers"][381, 102, 2025, 270] = 27.7
    after, before = gus_dbw["run"]([_section(YEAR, 2020, 2025), _section(QUARTER, 2020, 2026)])
    assert set(before) < set(after)
    assert sorted(set(after) - set(before)) == [(f"GUSDBW:381:102:{33617 + i}:m39", dt.date(2025, 12, 31), 130.0 + i) for i in range(3)]


def test_two_sections_of_one_variable_keep_their_own_frequency(gus_dbw):
    gus_dbw["answers"][381, 102, 2025, 282] = 130.0
    gus_dbw["answers"][381, 103, 2025, 270] = 9.0
    after, _ = gus_dbw["run"]([_section(YEAR, 2020, 2025), _section(QUARTER, 2025, 2025, sec=103)])
    assert {(k.split(":")[2], d) for k, d, _v in after if d.year == 2025} == {("102", dt.date(2025, 12, 31)), ("103", dt.date(2025, 1, 1))}


@pytest.mark.parametrize("answers", [(280, 281), (280,), (281,)])
def test_a_half_year_total_stops_the_area_and_the_mail_can_say_so(gus_dbw, answers):
    """Section 709: periods 280 and 281 both get 31 December, and the key does not say which one it holds."""
    for p in answers:
        gus_dbw["answers"][381, 102, 2025, p] = 50.0
    gus_dbw["answers"][381, 103, 2025, 282] = 1.0
    after, before = gus_dbw["run"]([_section(HALF, 2020, 2026), _section(YEAR, 2020, 2025, sec=103)])
    assert after == before
    assert not [a for a in gus_dbw["asked"] if a[1] == 103], "nothing more is asked for an area that cannot be rebuilt"
    assert R.publish_summary(G.OUT)["refused_areas"] == ["5"]


def test_the_first_half_alone_on_2_january_2027(gus_dbw, monkeypatch):
    """The window is 2026 and 2027 then, and Statistics Poland can have only the first half of 2026. The stored years go to 2025."""
    monkeypatch.setattr(R, "tail_start_year", lambda *a, **k: REAL_TAIL(dt.date(2027, 1, 2)))
    monkeypatch.setattr(G, "THIS_YEAR", 2027)
    gus_dbw["answers"][381, 102, 2025, 281] = 110.0
    gus_dbw["answers"][381, 102, 2026, 280] = 50.0
    after, before = gus_dbw["run"]([_section(HALF, 2020, 2026)], stored_years=range(2020, 2026))
    assert gus_dbw["asked"] and not [a for a in gus_dbw["asked"] if a[2] < 2025], "from our last year on; its total already stops the area"
    assert after == before
    assert R.publish_summary(G.OUT)["refused_areas"] == ["5"]


def test_two_other_periods_on_one_date_stop_the_area_too(gus_dbw):
    """Not only 280 and 281: any two periods that give one key and date."""
    gus_dbw["answers"][381, 102, 2025, 282] = 110.0
    gus_dbw["answers"][381, 102, 2025, 354] = 90.0            # Statistics Poland's "accrued base data" of the year, also dated 31 December
    gus_dbw["answers"][381, 102, 2024, 354] = 80.0
    after, before = gus_dbw["run"]([_section(YEAR, 2020, 2025)])
    assert after == before
    assert any("both give" in x for x in gus_dbw["log"])


def test_the_first_crawl_is_as_before(gus_dbw):
    """The stop is for the refresh only: an area without a file would stop the refresh of ALL areas (all_complete)."""
    gus_dbw["answers"][381, 102, 2025, 280] = 50.0
    gus_dbw["answers"][381, 102, 2025, 281] = 110.0
    out: list = []
    G.fetch_year(381, 102, 2025, [280, 281], G.build_period_map(PERIODS), out, set())
    assert [v for _k, _d, v in out] == [50.0, 51.0, 52.0]


def test_a_repeated_row_inside_one_period_is_still_dropped(gus_dbw, monkeypatch):
    """Statistics Poland can send a row twice; that is not a second period."""
    row = {"id-pozycja-1": 1, "id-sposob-prezentacji-miara": 39, "id-daty": 2025, "id-okres": 282, "wartosc": 5.0}
    monkeypatch.setattr(G, "api_get", lambda path, retries=6: {"data": [row, row]})
    out: list = []
    assert G.fetch_year(381, 102, 2025, [282], G.build_period_map(PERIODS), out, set(), True) == {282: 1}
    assert len(out) == 1


# ---------------------------------------------------------------- the stored rows decide, not the order of Statistics Poland's list
MONTHS = tuple(range(101, 1202, 100))
# The days of the key, and Statistics Poland's list in its own order.
NAMED = [(220, 1144, MONTHS, [(YEAR, 2004, 2025), (MONTH, 2004, 2026)], MONTH),
         (592, 1193, (101,), [(YEAR, 2002, 2025), (HALF, 2002, 2026)], HALF),
         (28, 1215, (1231,), [(YEAR, 2002, 2025), (HALF, 2002, 2026)], YEAR),
         (640, 493, (1231,), [(YEAR, 2018, 2025), (EVERY_TWO, 2022, 2026)], YEAR)]          # areas 312, 313, 314; the last years moved to 2025


@pytest.mark.parametrize("var,sec,days,listed,holds", NAMED, ids=[f"{n[0]}:{n[1]}" for n in NAMED])
def test_a_section_whose_history_is_not_the_first_frequency_listed(gus_dbw, var, sec, days, listed, holds):
    of = {p["id-okres"]: p["id-czestotliwosc"] for p in PERIODS}
    for y in (2025, 2026):
        for p, f in of.items():
            if p in (282, 322) or 247 <= p <= 258 or 270 <= p <= 273 or p in (278, 279):      # one period for each day of a frequency
                gus_dbw["answers"][var, sec, y, p] = 1000.0 * f + p
    after, before = gus_dbw["run"]([_section(f, a, b, sec) for f, a, b in listed], var=var, sec=sec, days=days)
    new = [r for r in after if r not in before]
    assert new and {int(r[2] // 1000) for r in new} == {holds}, "only values of the stored frequency"
    assert {of[q[3]] for q in gus_dbw["asked"]} == {holds}, "Statistics Poland is not asked for the other one"
    assert [r for r in after if r[1].year < 2025] == before
    assert R.history_days(R.section_history(str(gus_dbw["final"]))[var, sec], 2025) == set(days)


@pytest.mark.parametrize("sec", [870, 1158, 1159, 1160])
def test_507_holds_the_quarter_that_gus_lists_first(gus_dbw, sec):
    """Area 135: March, June, September and December are quarters at Statistics Poland too. Its quarters end in 2020 and its months begin in 2021:
    the months are not mixed into the key, and nothing is asked for."""
    for p in range(247, 259):
        gus_dbw["answers"][507, sec, 2025, p] = 1.0
    after, before = gus_dbw["run"]([_section(QUARTER, 2010, 2020, sec), _section(MONTH, 2021, 2026, sec)], stored_years=range(2015, 2021), var=507,
                               sec=sec, days=(301, 601, 901, 1201))
    assert after == before and gus_dbw["asked"] == []


def test_months_that_became_quarters_do_not_go_on(gus_dbw):
    """Section 605 of variable 327: months 2010 to 2018, quarters from 2019 on."""
    gus_dbw["answers"][327, 605, 2025, 270] = 1.0
    after, before = gus_dbw["run"]([_section(MONTH, 2010, 2018, 605), _section(QUARTER, 2019, 2026, 605)], stored_years=range(2015, 2019), var=327,
                               sec=605, days=MONTHS)
    assert after == before and gus_dbw["asked"] == []


def test_gus_keeps_only_the_other_frequency(gus_dbw):
    """Statistics Poland drops the year from its list and keeps the quarter. One frequency is listed, and it is not that of the key."""
    gus_dbw["answers"][381, 102, 2025, 270] = 1.0
    after, before = gus_dbw["run"]([_section(QUARTER, 2020, 2026)])
    assert after == before and gus_dbw["asked"] == [] and any("no single frequency" in x for x in gus_dbw["log"])


def test_a_section_without_a_stored_row_takes_the_first_one_listed(gus_dbw):
    """The area has rows of another section only."""
    gus_dbw["answers"][381, 103, 2025, 282] = 1.0
    gus_dbw["answers"][381, 103, 2025, 270] = 2.0
    after, _before = gus_dbw["run"]([_section(YEAR, 2020, 2025, 103), _section(QUARTER, 2020, 2026, 103)])
    assert {r[1] for r in after if ":103:" in r[0]} == {dt.date(2025, 12, 31)}


def test_a_history_of_two_frequencies_stops_the_area_and_is_named(gus_dbw):
    gus_dbw["answers"][381, 102, 2025, 282] = 110.0
    after, before = gus_dbw["run"]([_section(YEAR, 2020, 2025), _section(QUARTER, 2020, 2026)], days=(101, 1231))
    assert after == before and gus_dbw["asked"] == []
    assert any("no single frequency" in x for x in gus_dbw["log"])
    assert R.publish_summary(gus_dbw["out"])["refused_areas"] == ["5"]


def test_rows_of_the_refreshed_years_do_not_decide(gus_dbw):
    """A yearly history with other days in the years that the refresh writes again."""
    gus_dbw["answers"][381, 102, 2025, 282] = 110.0
    gus_dbw["extra"] = [(f"GUSDBW:381:102:{33617 + i}:m39", dt.date(2025, 4, 1), 5.0) for i in range(3)]
    gus_dbw["run"]([_section(QUARTER, 2020, 2026), _section(YEAR, 2020, 2025)])
    of = {p["id-okres"]: p["id-czestotliwosc"] for p in PERIODS}
    assert {of[q[3]] for q in gus_dbw["asked"]} == {YEAR}


def test_the_first_one_that_fits_and_else_the_only_other_one():
    listed = {YEAR: {301, 1001, 1231}, EVERY_TWO: {1001, 1231}, HALF: {101, 601, 701, 1201, 1231}, QUARTER: {101, 401, 701, 1001}}
    assert G.choose_frequency(listed, {1231}) == YEAR
    assert G.choose_frequency(listed, {601}) == HALF
    assert G.choose_frequency(listed, {101}) is None, "two others fit"
    assert G.choose_frequency({YEAR: {1231}, 8: set()}, {101}) is None
