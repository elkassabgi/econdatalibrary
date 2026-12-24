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

HEAD = "DATAFLOW,FREQ,INDICATOR,ECONOMY_CODE,TIME_PERIOD,OBS_VALUE,UNIT,UNIT_MULT,DECIMALS,FOOTNOTE\n"
ERROR = '<?xml version="1.0"?>\n<message:Error><common:Text>Invalid indicator</common:Text></message:Error>'


class Reply:
    def __init__(self, status, text):
        self.status_code, self.text, self.content = status, text, text.encode()


class Adb:
    """The publisher: {table: {(indicator, economy): {year: value}}}; `bad` gives another answer for a table."""

    def __init__(self):
        self.t = {n: {(f"I_{n}", "PHI"): {2023: 1.0, 2024: 2.0}} for n in adb.TABLES}
        self.bad, self.asked, self.headers = {}, [], {}

    def get(self, url, headers=None, timeout=None):
        assert url.startswith("https://kidb.adb.org/api/v5/") and url.endswith("/A..?format=sdmx-csv"), url
        name = url.split("ADB,DF_")[1].split("/")[0]
        self.asked.append(name)
        if name in self.bad:
            return Reply(*self.bad[name])
        return Reply(200, HEAD + "".join(f'ADB:DF_{name}(1.0),A,{i},{e},{y},{v},USD,6,1,"a note, with a comma"\n'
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


def test_a_new_base_year_replaces_the_series_and_the_old_years_go_to_the_sidecar(world):
    cpi = ("PCPI_IX", "AUS")
    world.put("MFP_PR", {cpi: {2000: 50.0, 2001: 60.0, 2002: 70.0, 2003: 80.0}, ("KEEP", "PHI"): {1999: 1.0, 2001: 2.0, 2002: 2.0, 2003: 3.0}})
    world.t["PRI"] = {cpi: {2001: 42.0, 2002: 49.0, 2003: 56.0}, ("KEEP", "PHI"): {2001: 2.0, 2002: 2.0, 2003: 3.1}}
    adb.update(None, None)
    # another base: 2000 must not stand beside it. The same base (one year revised): 1999 stays
    assert world.got("MFP_PR") == {cpi: {2001: 42.0, 2002: 49.0, 2003: 56.0}, ("KEEP", "PHI"): {1999: 1.0, 2001: 2.0, 2002: 2.0, 2003: 3.1}}
    assert json.load(open(world.dir / "_old_edition.json")) == {"ADB:MFP_PR:PCPI_IX:AUS": {"2000-12-31": 50.0}}


def test_a_survey_with_a_new_year_only_keeps_the_old_one(world):
    world.put("SDG_03", {("SH_STA_AIRP", "ARM"): {2019: 75.0}})
    world.t["SDG"] = {("SH_STA_AIRP", "ARM"): {2021: 92.2}}
    adb.update(None, None)
    assert world.got("SDG_03") == {("SH_STA_AIRP", "ARM"): {2019: 75.0, 2021: 92.2}}


def test_the_old_years_are_not_lost_when_the_sidecar_cannot_be_read(world):
    world.put("MFP_PR", {("CPI", "AUS"): {2000: 50.0, 2001: 60.0, 2002: 70.0}})
    world.t["PRI"] = {("CPI", "AUS"): {2001: 42.0, 2002: 49.0}}
    (world.dir / "_old_edition.json").write_text("{half")
    with pytest.raises(DefinitiveError, match="cannot be read"):
        adb.update(None, None)
    assert world.got("MFP_PR")["CPI", "AUS"][2000] == 50.0 and (world.dir / "_old_edition.json").read_text() == "{half"


def test_another_multiplier_replaces_the_whole_series(world):
    pop = ("LP_PE_NUM_MOP", "BHU")
    world.put("PPL", {pop: {2001: 0.601, 2002: 0.612, 2003: 0.623}})
    world.t["PPSI"] = {pop: {2001: 601.0, 2002: 612.0, 2003: 623.0}}
    adb.update(None, None)
    assert world.got("PPL")[pop] == {2001: 601.0, 2002: 612.0, 2003: 623.0}


def test_a_changed_code_is_followed_only_when_the_numbers_agree(world):
    old, same, other = "NGDP_R_PTX_RT_PS", "PHI", "JPN"
    world.put("EO", {(old, same): {2001: 3.0, 2002: 4.0, 2003: 5.0}, (old, other): {2001: 3.0, 2002: 4.0, 2003: 5.0},
                     ("LP", "NAU"): {2003: 11.0}, ("GONE", "PHI"): {2003: 9.0}})
    world.t["NA"] = {("NGDP_R_PTX_PS", same): {2001: 3.0, 2002: 4.1, 2003: 5.0, 2004: 6.0},
                     ("NGDP_R_PTX_PS", other): {2001: 30.0, 2002: 40.0, 2003: 50.0, 2004: 60.0}, ("LP", "NRO"): {2003: 11.0, 2004: 12.0}}
    r = adb.update(None, None)
    got = world.got("EO")
    assert got[old, same] == {2001: 3.0, 2002: 4.1, 2003: 5.0, 2004: 6.0}
    assert got[old, other] == {2001: 3.0, 2002: 4.0, 2003: 5.0} and got["GONE", "PHI"] == {2003: 9.0}
    assert got["LP", "NAU"] == {2003: 11.0, 2004: 12.0}
    assert "1 held, not in the publisher's list" in r.error       # GONE; the code of the other one is known


def test_a_short_answer_is_not_used(world):
    world.put("EO_NA", {GDP: {y: 1.0 for y in range(2000, 2011)}})
    world.t["NA"] = {GDP: {y: 1.0 for y in range(2000, 2011)}}
    adb.update(None, None)
    world.t["NA"] = {GDP: {2000: 7.0}}
    r = adb.update(None, None)
    assert r.status == "partial" and "not used" in r.error and world.got("EO_NA")[GDP][2000] == 1.0


def test_of_two_values_for_one_year_the_one_with_more_digits_is_taken():
    row = "x,A,SI_POV_DDAY,ARM,2001,{},PCT,0,1,\n"
    for order in (("24.1", "24.141234"), ("24.141234", "24.1")):
        assert adb._parse(HEAD + "".join(row.format(v) for v in order)) == {("SI_POV_DDAY", "ARM"): {dt.date(2001, 12, 31): 24.141234}}
