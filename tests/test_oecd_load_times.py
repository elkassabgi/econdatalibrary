"""oecd asks a flow again when OECD has LOADED DATA, and asks for the whole of it (2026-12-24).

WHAT WAS WRONG. The vintage was the version of the dataflow, which is the version of its STRUCTURE. A new data load does not
move it, so 746 of 1,443 flows were behind. And a flow that was asked again got its newest year only, so a revision of an old
year never came: all 26 public GDP growth series had other values than OECD, most of them years old.

Nothing goes to the network; every path is under tmp_path."""
import datetime as dt
import json
import os
import sys

import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from updater.errors import TransientError  # noqa: E402
from updater.strategies.fetchers import oecd  # noqa: E402

STR = "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure"
QNA = "DSD_NAMAIN1@DF_QNA_EXPENDITURE_GROWTH_OECD"
FLOW = f"OECD.SDD.NAD__{QNA}"
HEAD = "DATAFLOW,FREQ,REF_AREA,TIME_PERIOD,OBS_VALUE,OBS_STATUS\n"
LABELS = ("DATAFLOW,FREQ: Frequency of observation,REF_AREA: Reference area,TIME_PERIOD: Time period,OBS_VALUE,"
          "OBS_STATUS: Observation status\n")


class Oecd:
    """The publisher: flows with their load time and {period: value}."""

    def __init__(self):
        self.flows = {("A", "ZZ_FIRST_IN_LIST"): ["2026-08-01T00:00:00", {"2025": 1.0}],
                      ("OECD.SDD.NAD", QNA): ["2026-08-01T00:00:00", {"2019": 1.0, "2025": 2.0, "2026": 3.0}]}
        self.asked, self.labels, self.no_whole, self.no_times, self.dead = [], False, set(), False, set()

    def get(self, url, accept, timeout, **k):
        if "contentconstraint" in url:
            if self.no_times:
                raise TransientError("net")
            return (f'<m xmlns:s="{STR}">' + "".join(
                f'<s:ContentConstraint id="CR_A_{f}" agencyID="{a}" type="Actual" validFrom="{v[0]}.1234567Z"/>'
                f'<s:ContentConstraint id="CR_P_{f}" agencyID="{a}" type="Allowed" validFrom="2099-01-01T00:00:00"/>'
                for (a, f), v in self.flows.items()) + "</m>").encode()
        if "/dataflow/" in url:
            return (f'<m xmlns:s="{STR}">' + "".join(f'<s:Dataflow id="{f}" agencyID="{a}" version="1.1"/>'
                                                     for a, f in self.flows) + "</m>").encode()
        flow = tuple(url.split("/data/")[1].split(",")[:2])
        year = url.split("startPeriod=")[1] if "startPeriod" in url else None
        self.asked.append((flow[1], year))
        if flow in self.dead or (flow in self.no_whole and year is None):
            return None
        rows = [(p, v) for p, v in self.flows[flow][1].items() if year is None or p >= year]
        if self.labels:
            return (LABELS + "".join(f'x(1.1),A: Annual,"USA: United States, all",{p},{v},A: Normal value\n' for p, v in rows)).encode()
        return (HEAD + "".join(f"x(1.1),A,USA,{p},{v},A\n" for p, v in rows)).encode()


class Unit:
    source_id, unit_id = "oecd", "_all"

    def __init__(self, d):
        self.out_paths = [str(d)]


@pytest.fixture
def pub(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(oecd, "RATE", 0)
    p = Oecd()
    monkeypatch.setattr(oecd, "http_get", p.get)
    p.dir, p.path = tmp_path, tmp_path / f"OECD.SDD.NAD__{QNA}.parquet"
    p.run = lambda: (p.asked.clear(), oecd.update(Unit(tmp_path), None))[1]
    p.due = lambda: {f: d["vintage"] for f, d in json.loads((tmp_path / "_old_years_due.json").read_text()).items()}
    p.values = lambda: {(r["series_key"], r["obs_date"].year): r["value"] for r in pq.read_table(p.path).to_pylist()}
    return p


def test_a_revision_of_an_old_year_arrives_with_the_new_load(pub):
    pub.run()
    flow = pub.flows["OECD.SDD.NAD", QNA]
    flow[1]["2019"] = 1.5                                      # an old value is revised; the version stays 1.1
    pub.run()
    assert pub.asked == [], "no new load: nothing is asked"
    flow[0] = "2026-12-23T00:00:00"
    res = pub.run()
    assert pub.asked == [(QNA, None)], "only the flow with the new load, and the whole of it"
    assert pub.values() == {("A.USA", 2019): 1.5, ("A.USA", 2025): 2.0, ("A.USA", 2026): 3.0}
    assert list(res.changed_keys) == [f"OECD.SDD.NAD__{QNA}"]


def test_a_state_of_before_this_change_is_asked_once(pub):
    """The state rows of today hold the version alone. A flow with a load since LOADED_BEFORE is asked, an older one is not."""
    pub.flows["A", "ZZ_FIRST_IN_LIST"][0] = "2024-02-28T00:00:00"
    pub.run()
    state = oecd._giant.load_state(str(pub.dir))
    for st in state.values():
        st["vintage"] = "1.1"
    oecd._giant.save_state(str(pub.dir), state)
    pub.run()
    assert pub.asked == [(QNA, None)]
    pub.run()
    assert pub.asked == []


def test_the_labelled_form_gives_the_same_rows(pub):
    pub.run()
    plain = pq.read_table(pub.path).to_pylist()
    pub.labels = True
    pub.flows["OECD.SDD.NAD", QNA][0] = "2026-12-23T00:00:00"
    pub.run()
    assert pub.asked == [(QNA, None)] and pq.read_table(pub.path).to_pylist() == plain
    assert {(r["obs_status"], r["time_raw"]) for r in plain} == {("A", "2019"), ("A", "2025"), ("A", "2026")}


def test_a_flow_that_does_not_come_whole_gets_its_newest_year_and_stays_due(pub, capsys):
    pub.run()
    flow = pub.flows["OECD.SDD.NAD", QNA]
    flow[0], flow[1]["2019"], flow[1]["2026"] = "2026-12-23T00:00:00", 1.5, 3.5
    pub.no_whole = {("OECD.SDD.NAD", QNA)}
    pub.run()
    assert pub.asked == [(QNA, None), (QNA, "2026")]
    assert pub.values()["A.USA", 2026] == 3.5 and pub.values()["A.USA", 2019] == 1.0
    assert "newest year only, old years not renewed: 1" in capsys.readouterr().out
    assert pub.due() == {FLOW: "1.1 2026-12-23T00:00:00"}
    pub.no_whole = set()
    pub.run()
    assert pub.asked == [(QNA, None)] and pub.values()["A.USA", 2019] == 1.5
    pub.run()
    assert pub.asked == []


def test_a_flow_with_too_many_rows_is_asked_for_its_newest_year(pub, monkeypatch, capsys):
    pub.run()
    monkeypatch.setattr(oecd, "FULL_MAX_ROWS", 2)
    pub.flows["OECD.SDD.NAD", QNA][0] = "2026-12-23T00:00:00"
    pub.run()
    assert pub.asked == [(QNA, "2026")] and "(3 rows)" in capsys.readouterr().out
    for _ in range(2):                                 # no new load: nothing is asked, but the old years stay on record
        pub.run()
        assert pub.asked == [] and pub.due() == {FLOW: "1.1 2026-12-23T00:00:00"}
    lane = pub.dir / "_lane_whole.json"
    lane.write_text(json.dumps({FLOW: {"vintage": "1.1 2026-08-01T00:00:00"}}))
    pub.run()
    assert FLOW in pub.due(), "the lane read an older load"
    lane.write_text(json.dumps({FLOW: {"vintage": "1.1 2026-12-23T00:00:00"}}))
    pub.run()
    assert pub.due() == {}


def test_a_mark_goes_when_a_later_load_comes_whole(pub, monkeypatch):
    pub.run()
    monkeypatch.setattr(oecd, "FULL_MAX_ROWS", 2)
    pub.flows["OECD.SDD.NAD", QNA][0] = "2026-12-23T00:00:00"
    pub.run()
    monkeypatch.setattr(oecd, "FULL_MAX_ROWS", 100)
    pub.flows["OECD.SDD.NAD", QNA][0] = "2026-12-24T00:00:00"
    pub.run()
    assert pub.asked == [(QNA, None)] and pub.due() == {}


def test_a_whole_answer_that_is_much_shorter_than_our_file_stays_due(pub):
    pub.run()
    pub.flows["OECD.SDD.NAD", QNA] = ["2026-12-23T00:00:00", {"2026": 4.0}]
    pub.run()
    assert len(pub.values()) == 3 and pub.values()["A.USA", 2026] == 4.0 and list(pub.due()) == [FLOW]


def test_a_damaged_list_of_marks_is_not_replaced_by_an_empty_one(pub, monkeypatch, capsys):
    pub.run()
    (pub.dir / "_old_years_due.json").write_text("not json")
    monkeypatch.setattr(oecd, "FULL_MAX_ROWS", 2)
    pub.flows["OECD.SDD.NAD", QNA][0] = "2026-12-23T00:00:00"
    try:
        pub.run()
    except Exception:                                  # noqa: BLE001 - the flow or the pass may fail; the file must stay
        pass
    assert (pub.dir / "_old_years_due.json").read_text() == "not json"
    assert "not settled" in capsys.readouterr().out


def test_nothing_comes_at_all_the_flow_is_a_failure_as_before(pub):
    pub.run()
    pub.flows["OECD.SDD.NAD", QNA][0] = "2026-12-23T00:00:00"
    pub.dead = {("OECD.SDD.NAD", QNA)}
    assert pub.run().status == "partial"
    assert oecd._giant.load_state(str(pub.dir))[f"OECD.SDD.NAD__{QNA}"]["vintage"] == "1.1 2026-08-01T00:00:00"


def test_without_the_load_times_the_pass_does_nothing(pub):
    pub.run()
    pub.no_times = True
    with pytest.raises(TransientError):
        pub.run()
    assert pub.asked == []


def test_the_flows_of_the_public_series_come_first(pub):
    assert next(iter(oecd.fetch_catalog())) == f"OECD.SDD.NAD__{QNA}"
    assert oecd.fetch_catalog()[f"OECD.SDD.NAD__{QNA}"]["vintage"] == "1.1 2026-08-01T00:00:00"


def test_a_colon_in_a_plain_answer_is_not_cut():
    keys, dates, *_ = oecd._parse_csv((HEAD + "x,A,US: A,2025,1,A\n").encode())
    assert keys == ["A.US: A"] and dates == [dt.date(2025, 12, 31)]


def test_a_flow_that_did_not_come_whole_is_done_when_the_lane_has_read_it(pub):
    pub.run()
    pub.flows["OECD.SDD.NAD", QNA][0] = "2026-12-23T00:00:00"
    pub.no_whole = {("OECD.SDD.NAD", QNA)}
    pub.run()
    (pub.dir / "_lane_whole.json").write_text(json.dumps({FLOW: {"vintage": "1.1 2026-12-23T00:00:00"}}))
    pub.run()
    assert pub.asked == [] and pub.due() == {}


def test_a_csv_that_is_still_owed_is_made_after_the_lane_has_read_the_flow(pub):
    pub.run()
    state = oecd._giant.load_state(str(pub.dir))
    state[FLOW]["csv_owed"] = "2026-12-31"                    # a pass merged it and was killed before the CSV step
    oecd._giant.save_state(str(pub.dir), state)
    pub.flows["OECD.SDD.NAD", QNA][0] = "2026-12-23T00:00:00"
    (pub.dir / "_lane_whole.json").write_text(json.dumps({FLOW: {"vintage": "1.1 2026-12-23T00:00:00"}}))
    res = pub.run()
    assert pub.asked == [] and FLOW in res.changed_keys
