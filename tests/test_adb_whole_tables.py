"""adb reads ADB's 15 tables whole from /api/v5 (2026-12-24).

WHAT WAS WRONG. ADB moved its API. The old address answers 404, and the loader read a 404 as "no data for this indicator".
It also asked only the newest year, so a revision of an old year never came.

Nothing goes to the network; every path is under tmp_path."""
import datetime as dt
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater.errors import DefinitiveError  # noqa: E402
from updater.strategies.fetchers import adb  # noqa: E402

HEAD = "DATAFLOW,FREQ,INDICATOR,ECONOMY_CODE,TIME_PERIOD,OBS_VALUE,UNIT,UNIT_MULT,DECIMALS,BASE_YEAR,FOOTNOTE\n"
ERROR = '<?xml version="1.0"?>\n<message:Error><common:Text>Invalid indicator</common:Text></message:Error>'


class Reply:
    def __init__(self, status, text):
        self.status_code, self.text, self.content = status, text, text.encode()


class Adb:
    """The publisher: {table: {(indicator, economy): {year: value}}}; `bad` gives another answer for a table."""

    def __init__(self):
        self.t = {n: {(f"I_{n}", "PHI"): {2023: 1.0, 2024: 2.0}} for n in adb.TABLES}
        self.bad, self.asked, self.unit, self.mult, self.base = {}, [], {}, {}, {}

    def get(self, url, headers=None, timeout=None):
        assert url.startswith("https://kidb.adb.org/api/v5/") and url.endswith("/A..?format=sdmx-csv"), url
        name = url.split("ADB,DF_")[1].split("/")[0]
        self.asked.append(name)
        if name in self.bad:
            return Reply(*self.bad[name])
        return Reply(200, HEAD + "".join(f'ADB:DF_{name}(1.0),A,{i},{e},{y},{v},{self.unit.get(i, "USD")},{self.mult.get((i, e), 6)},1,{self.base.get((i, e, y), "")},"a note, with a comma"\n'
                                         for (i, e), s in self.t[name].items() for y, v in s.items()))


@pytest.fixture
def world(tmp_path, monkeypatch):
    p = Adb()
    monkeypatch.setattr(adb.requests, "Session", lambda: p)
    monkeypatch.setattr(adb.config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(adb.time, "sleep", lambda s: None)
    p.dir = tmp_path

    def put(flow, series):
        rows = [(f"ADB:{flow}:{i}:{e}", dt.date(y, 12, 31), v) for (i, e), s in series.items() for y, v in s.items()]
        pq.write_table(pa.table({"series_key": pa.array([r[0] for r in rows]), "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                                 "value": pa.array([r[2] for r in rows], pa.float64())}), tmp_path / f"{flow}.parquet")

    def got(flow):
        out = {}
        for r in pq.read_table(tmp_path / f"{flow}.parquet").to_pylist():
            out.setdefault(tuple(r["series_key"].split(":", 3)[2:]), {})[r["obs_date"].year] = r["value"]
        return out
    p.put, p.got = put, got
    return p


GDP = ("NGDP_XDC", "PHI")


def test_a_revision_of_an_old_year_arrives_in_every_flow_that_holds_the_series(world):
    world.put("EO_NA", {GDP: {2001: 10.0, 2002: 20.0, 2003: 30.0}})
    world.put("EO_NA_CURR", {GDP: {2001: 10.0, 2002: 20.0, 2003: 30.0}, ("NC", "PHI"): {2003: 5.0}})
    world.t["NA"] = {GDP: {2001: 10.5, 2002: 20.0, 2003: 30.0, 2004: 40.0}, ("NC", "PHI"): {2003: 5.0}, ("NEW", "PHI"): {2004: 1.0}}
    r = adb.update(None, None)
    assert r.status == "ok" and sorted(world.asked) == sorted(adb.TABLES)
    assert world.got("EO_NA") == {GDP: {2001: 10.5, 2002: 20.0, 2003: 30.0, 2004: 40.0}}
    assert world.got("EO_NA_CURR")[GDP][2001] == 10.5
    # only what changed is named; the series that we do not hold gets no row
    assert set(r.changed_keys) == {"ADB:EO_NA:NGDP_XDC:PHI", "ADB:EO_NA_CURR:NGDP_XDC:PHI"} == set(r.series_cursors)
    r = adb.update(None, None)
    assert r.status == "no_change" and r.changed_keys == {}


@pytest.mark.parametrize("answer", [(404, "<!DOCTYPE html>"), (422, '{"error":"Invalid input"}'), (200, ERROR), (200, "<html></html>")])
def test_a_wrong_address_or_form_is_an_error_and_never_no_data(world, answer):
    world.put("EO_NA", {GDP: {2003: 30.0}})
    world.bad = dict.fromkeys(adb.TABLES, answer)
    with pytest.raises(DefinitiveError, match="no table came; 15 answers"):
        adb.update(None, None)
    assert world.got("EO_NA") == {GDP: {2003: 30.0}}


@pytest.mark.parametrize("answer", [(404, "gone"), (500, "busy"), (200, ERROR)])
def test_one_table_that_does_not_come_is_named_and_the_others_are_used(world, answer):
    world.put("EO", {GDP: {2003: 30.0}, ("CPI", "PHI"): {2003: 100.0}})
    world.t["PRI"] = {("CPI", "PHI"): {2003: 101.0}}
    world.bad = {"NA": answer}
    r = adb.update(None, None)
    assert r.status == "partial" and "DF_NA" in r.error and "not in the publisher's list" not in r.error
    assert world.got("EO") == {GDP: {2003: 30.0}, ("CPI", "PHI"): {2003: 101.0}}


CPI, SLUM = ("PCPI_IX", "AUS"), ("EN_LND_SLUM", "MAL")
FIVE = {2001: 60.0, 2002: 70.0, 2003: 80.0, 2004: 90.0, 2005: 100.0}


def test_a_proved_new_base_with_fewer_years_leaves_the_series_as_it_was_and_names_it(world):
    before = {2000: 50.0, **FIVE}
    world.put("MFP_PR", {CPI: before})
    world.t["PRI"], world.unit = {CPI: {y: v * 0.7 for y, v in FIVE.items()}}, {"PCPI_IX": "INDEX"}
    r = adb.update(None, None)
    assert world.got("MFP_PR") == {CPI: before} and r.changed_keys == {}
    assert "1 series are on another level" in r.error
    assert json.load(open(world.dir / "_new_base.json")) == {
        "ADB:MFP_PR:PCPI_IX:AUS": {"new_to_old": 0.7, "unit": "INDEX", "years_only_here": ["2000-12-31"]}}


def _real(old, new):
    return tuple({dt.date(y, 12, 31): v for y, v in x.items()} for x in (old, new))


def test_real_series_of_2026_12_24():
    # consumer prices of Mongolia: the years were also revised, so there is not one exact ratio
    ratio = {2020: 0.735, 2021: 0.691, 2022: 0.705, 2023: 0.717, 2024: 0.696}
    old, new = _real({2019: 98.04, **dict.fromkeys(ratio, 100.0)}, {y: 100 * r for y, r in ratio.items()})
    assert adb._new_base("PCPI_IX", "INDEX", old, new) == pytest.approx(0.735)
    assert adb._new_base("PCPI_YY", "PCT", old, new) is None
    assert adb._new_base("NGDP_XDC", "MNT", old, new) is None
    # gross value added of the Maldives at constant prices: a step of 59 % between 2002 and 2003
    old, new = _real({2000: 24841.21, 2001: 23776.68, 2002: 25561.75, 2003: 23602.01, 2004: 24648.05, 2021: 72108.68, 2022: 82424.47},
                     {2003: 37522.49, 2004: 39745.66, 2021: 81257.87, 2022: 92492.66})
    assert adb._new_base("NGDPVA_R_XDC", "MVR", old, new) == pytest.approx(1.59, abs=0.01)
    # mining of Vanuatu at constant prices: no step at 2006, but the middle of all years moved by more than 5 %
    old, new = _real({2005: 0.0, 2006: 10.0, 2007: 125.0, 2014: 16.0, 2015: 12.0, 2016: 19.0, 2017: 24.0, 2018: 26.0},
                     {2006: 10.0, 2007: 125.0, 2014: 20.0, 2015: 14.0, 2016: 24.0, 2017: 30.0, 2018: 33.0})
    assert adb._new_base("NGDPVA_R_ISIC4_B_XDC", "VUV", old, new) > 1.05


def test_a_new_base_with_all_years_renews_the_whole_series(world):
    world.put("MFP_PR", {CPI: FIVE})
    world.t["PRI"], world.unit = {CPI: {y: v * 0.7 for y, v in FIVE.items()}}, {"PCPI_IX": "INDEX"}
    r = adb.update(None, None)
    assert world.got("MFP_PR") == {CPI: {y: v * 0.7 for y, v in FIVE.items()}} and "another level" not in (r.error or "")


@pytest.mark.parametrize("unit, new, kept", [
    ("PCT", {y: v * 0.7 for y, v in FIVE.items()}, True),                      # a percentage has no base year
    ("INDEX", {2001: 60.6, 2002: 70.0, 2003: 80.0, 2004: 91.0, 2005: 3.0}, True),   # the level did not move: revisions
    ("INDEX", {2001: 42.0, 2002: 70.0, 2003: 80.0, 2004: 91.0, 2005: 3.0}, False),  # a step of 30 % beside the year 2000
    ("USD", {y: v * 0.7 for y, v in FIVE.items()}, True),                      # current prices have no base year
    ("PCT", {y: v * 1000 for y, v in FIVE.items()}, False)])                   # another multiplier, whatever the unit is
def test_without_the_proof_old_years_stay_and_the_given_years_are_renewed(world, unit, new, kept):
    before = {1999: 55.0, 2000: 50.0, **FIVE}
    world.put("SDG_11", {SLUM: before})
    world.t["SDG"], world.unit = {SLUM: new}, {"EN_LND_SLUM": unit}
    adb.update(None, None)
    assert world.got("SDG_11")[SLUM] == ({**before, **new} if kept else before)


def test_a_file_that_fails_is_named_and_the_names_of_the_others_are_kept(world, monkeypatch):
    for f in ("A", "B", "C"):
        world.put(f, {GDP: {2003: 30.0}})
    world.t["NA"] = {GDP: {2003: 31.0}}
    write = adb.merge.merge_and_write

    def broken(path, *a, **k):
        if path.endswith("B.parquet"):
            raise OSError("disk")
        return write(path, *a, **k)
    monkeypatch.setattr(adb.merge, "merge_and_write", broken)
    r = adb.update(None, None)
    assert r.status == "partial" and "B.parquet: OSError" in r.error
    # B too: an error after the upload is possible, and one CSV made again does no harm
    assert set(r.changed_keys) == {f"ADB:{f}:NGDP_XDC:PHI" for f in "ABC"}


def test_a_stopped_pass_leaves_the_names_for_the_next_one(world, monkeypatch):
    for f in ("A", "B"):
        world.put(f, {GDP: {2003: 30.0}})
    world.t["NA"] = {GDP: {2003: 31.0}}
    write, stop = adb.merge.merge_and_write, type("UnitTimeout", (Exception,), {})

    def stopped(path, *a, **k):
        if path.endswith("B.parquet"):
            raise stop()
        return write(path, *a, **k)
    monkeypatch.setattr(adb.merge, "merge_and_write", stopped)
    with pytest.raises(stop):
        adb.update(None, None)
    assert set(json.load(open(world.dir / "_changed.json"))) == {"ADB:A:NGDP_XDC:PHI", "ADB:B:NGDP_XDC:PHI"}
    monkeypatch.setattr(adb.merge, "merge_and_write", write)
    world.t["NA"] = {GDP: {2003: 30.0}}                  # nothing to do for B; A goes back to 30
    r = adb.update(None, None)
    assert "ADB:A:NGDP_XDC:PHI" in r.changed_keys and json.load(open(world.dir / "_changed.json")) == {}
    (world.dir / "_changed.json").write_text(json.dumps({"ADB:A:NGDP_XDC:PHI": "2003-12-31"}))
    r = adb.update(None, None)
    assert r.status == "ok" and set(r.changed_keys) == {"ADB:A:NGDP_XDC:PHI"}


def test_a_write_that_would_lose_a_row_is_refused_although_new_rows_come(world, monkeypatch):
    world.put("A", {GDP: {y: 1.0 for y in range(2000, 2010)}})
    world.t["NA"] = {GDP: {y: 1.0 for y in range(2000, 2015)}}
    concat = adb.merge._concat
    monkeypatch.setattr(adb.merge, "_concat", lambda old, new: concat(old.slice(1), new))
    r = adb.update(None, None)
    assert "refusing shrink 10->14" in r.error and len(world.got("A")[GDP]) == 10


def test_the_cursor_is_the_last_year_and_the_changed_key_the_changed_year(world):
    world.put("A", {GDP: {2001: 1.0, 2002: 2.0, 2003: 3.0}})
    world.t["NA"] = {GDP: {2001: 1.5, 2002: 2.0, 2003: 3.0}}
    r = adb.update(None, None)
    assert r.changed_keys == {"ADB:A:NGDP_XDC:PHI": "2001-12-31"} and r.series_cursors == {"ADB:A:NGDP_XDC:PHI": "2003-12-31"}


def test_a_survey_with_a_new_year_only_keeps_the_old_one(world):
    world.put("SDG_03", {("SH_STA_AIRP", "ARM"): {2019: 75.0}})
    world.t["SDG"] = {("SH_STA_AIRP", "ARM"): {2021: 92.2}}
    adb.update(None, None)
    assert world.got("SDG_03") == {("SH_STA_AIRP", "ARM"): {2019: 75.0, 2021: 92.2}}


def test_a_sidecar_that_cannot_be_read_stops_the_pass_before_a_write(world):
    world.put("A", {GDP: {2003: 30.0}})
    world.t["NA"] = {GDP: {2003: 31.0}}
    (world.dir / "_changed.json").write_text("{half")
    with pytest.raises(DefinitiveError, match="cannot be read"):
        adb.update(None, None)
    assert world.got("A") == {GDP: {2003: 30.0}} and (world.dir / "_changed.json").read_text() == "{half"


def test_another_multiplier_replaces_the_whole_series(world):
    pop = ("LP_PE_NUM_MOP", "BHU")
    world.put("PPL", {pop: {2001: 0.601, 2002: 0.612, 2003: 0.623}})
    world.t["PPSI"] = {pop: {2001: 601.0, 2002: 612.0, 2003: 623.0}}
    adb.update(None, None)
    assert world.got("PPL")[pop] == {2001: 601.0, 2002: 612.0, 2003: 623.0}


def test_a_changed_code_with_one_new_code_is_followed_also_when_the_numbers_were_revised(world):
    old, new = "NGDP_R_PTX_RT_PS", "NGDP_R_PTX_PS"
    world.unit = {new: "PCT"}
    world.put("EO", {(old, "PHI"): {2001: 3.0, 2002: 4.0, 2003: 5.0}, (old, "JPN"): {2000: 1.0, 2001: 3.0, 2002: 4.0, 2003: 5.0},
                     (old, "W"): {2001: 3.0}, ("LP", "NAU"): {2003: 11.0}, ("GONE", "PHI"): {2003: 9.0}})
    world.t["NA"] = {(new, "PHI"): {2001: 3.0, 2002: 4.1, 2003: 5.0, 2004: 6.0}, (new, "JPN"): {2001: 3.3, 2002: 4.4, 2003: 5.5, 2004: 6.6},
                     ("LP", "NRO"): {2003: 11.0, 2004: 12.0}}
    r = adb.update(None, None)
    got = world.got("EO")
    assert got[old, "PHI"] == {2001: 3.0, 2002: 4.1, 2003: 5.0, 2004: 6.0}
    assert got[old, "JPN"] == {2000: 1.0, 2001: 3.3, 2002: 4.4, 2003: 5.5, 2004: 6.6}      # the year that only we have stays
    assert got[old, "W"] == {2001: 3.0} and got["GONE", "PHI"] == {2003: 9.0}              # ADB gives no numbers for these
    assert got["LP", "NAU"] == {2003: 11.0, 2004: 12.0}
    assert "1 held, not in the publisher's list" in r.error and "neither" not in r.error   # GONE only; W is not a wrong code


def test_of_two_new_codes_the_numbers_choose(world):
    old, general, central = "GR_G14_GG_XGDP_RT_PS", "GR_G14_GG_XGDP_PS", "GTRG_TR_G86_XGDP_PS"
    have = {2001: 20.0, 2002: 21.0, 2003: 22.0}
    world.put("EO", {(old, e): have for e in ("PHI", "UZB", "FIJ", "TON")})
    world.t["GOV"] = {
        (general, "PHI"): {y: v * 1.03 for y, v in have.items()}, (central, "PHI"): {**have, 2004: 23.0},     # the closer one wins
        (general, "UZB"): {y: v * 0.953 for y, v in have.items()},                                            # GDP was revised
        (central, "FIJ"): {**have, 2004: 24.0}, (general, "TON"): {y: v * 0.78 for y, v in have.items()}}
    r = adb.update(None, None)
    got = world.got("EO")
    assert got[old, "PHI"][2004] == 23.0 and got[old, "UZB"][2001] == pytest.approx(19.06) and got[old, "FIJ"][2004] == 24.0
    assert got[old, "TON"] == have and "1 series fit neither of the two new codes" in r.error


def test_a_change_of_the_multiplier_is_listed_and_named(world):
    world.put("EO_NA", {GDP: {2003: 1000.0}})
    world.t["NA"] = {GDP: {2003: 1000.0}, ("NGDP_XDC", "HKG"): {2003: 7.0}}
    r = adb.update(None, None)
    kept = json.load(open(world.dir / "_units.json"))
    assert (kept["NGDP_XDC:PHI"], kept["NGDP_XDC:HKG"]) == ("USD 6", "USD 6")            # also a series that is not in our store
    assert not (world.dir / "_unit_changes.json").exists() and "another unit" not in r.error       # the first time nothing is known
    world.t["NA"][GDP], world.mult = {2003: 1.0}, {GDP: 9}
    r = adb.update(None, None)
    assert "1 series of ADB have another unit" in r.error
    assert json.load(open(world.dir / "_unit_changes.json"))["NGDP_XDC:PHI"][:2] == ["USD 6", "USD 9"]
    assert json.load(open(world.dir / "_units.json"))["NGDP_XDC:PHI"] == "USD 9"
    del world.t["NA"][GDP]                               # a series without an answer keeps its last unit
    r = adb.update(None, None)
    assert "1 series of ADB have another unit" in r.error  # named until a person empties the list
    assert json.load(open(world.dir / "_units.json"))["NGDP_XDC:PHI"] == "USD 9"
    assert len(json.load(open(world.dir / "_unit_changes.json"))) == 1
    (world.dir / "_unit_changes.json").write_text("{}")
    assert "another unit" not in (adb.update(None, None).error or "")


def test_the_base_years_stand_beside_the_unit(world):
    world.put("EO_NA", {GDP: {2003: 1.0, 2004: 2.0}})
    world.t["NA"] = {GDP: {2003: 1.0, 2004: 2.0}}
    world.base = {(*GDP, 2003): "2015", (*GDP, 2004): "2010"}
    adb.update(None, None)
    assert json.load(open(world.dir / "_units.json"))["NGDP_XDC:PHI"] == "USD 6 2010; 2015"
    world.base = {(*GDP, 2003): "2020", (*GDP, 2004): "2020"}
    adb.update(None, None)
    world.base = {(*GDP, 2003): "2021", (*GDP, 2004): "2021"}
    adb.update(None, None)
    assert json.load(open(world.dir / "_unit_changes.json"))["NGDP_XDC:PHI"][:2] == ["USD 6 2010; 2015", "USD 6 2021"]     # what is public stays named


def test_a_pass_without_time_is_partial_and_names_the_tables(world, monkeypatch):
    world.put("EO_NA", {GDP: {2003: 1.0}})
    world.t["NA"] = {GDP: {2003: 2.0}}
    left = iter([False, False])
    monkeypatch.setattr(adb.Deadline, "spent", lambda _self: next(left, True))
    r = adb.update(None, None)
    assert len(world.asked) == 2 and r.status == "partial" and "13 deferred by budget" in r.error


def test_a_table_without_base_years_is_still_read():
    head, line = "INDICATOR,ECONOMY_CODE,TIME_PERIOD,OBS_VALUE,UNIT,UNIT_MULT\n", "NGDP_XDC,PHI,2003,5,USD,6\n"
    assert adb._parse(head + line) == ({GDP: {dt.date(2003, 12, 31): 5.0}}, {GDP: "USD 6"})


def test_a_short_answer_is_not_used(world):
    world.put("EO_NA", {GDP: {y: 1.0 for y in range(2000, 2011)}})
    world.t["NA"] = {GDP: {y: 1.0 for y in range(2000, 2011)}}
    adb.update(None, None)
    world.t["NA"] = {GDP: {2000: 7.0}}
    r = adb.update(None, None)
    assert r.status == "partial" and "not used" in r.error and world.got("EO_NA")[GDP][2000] == 1.0
    # the size is the largest one until now, so it cannot sink by a fifth in each pass
    for n in (24, 21):
        world.t["NA"] = {GDP: {2000 + i: 1.0 for i in range(n)}}
        r = adb.update(None, None)
    world.t["NA"] = {GDP: {2000 + i: 1.0 for i in range(18)}}
    assert adb.update(None, None).status == "partial"


def test_of_two_values_for_one_year_the_one_with_more_digits_is_taken():
    row = "x,A,SI_POV_DDAY,ARM,2001,{},PCT,0,1,\n"
    for order in (("24.1", "24.141234"), ("24.141234", "24.1")):
        assert adb._parse(HEAD + "".join(row.format(v) for v in order)) == (
            {("SI_POV_DDAY", "ARM"): {dt.date(2001, 12, 31): 24.141234}}, {("SI_POV_DDAY", "ARM"): "PCT 0"})
