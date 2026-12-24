"""insee_bdm hands over the series whose stored value changed: all of them, no others, and none is lost.

Through the REAL run_once, the real update(), merge, owed mark and state store. Replaced: the HTTP GET (it returns an
SDMX message built from `data`), the id map (1:1), the CSV bytes and the PUT.
"""
from __future__ import annotations

import datetime as dt
import os
import xml.etree.ElementTree as ET

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from tests.test_drain_retry_on_no_change import SRC, _Strategy, rig  # noqa: E402,F401 - rig is a fixture
from updater import config, derive, orchestrate  # noqa: E402
from updater.strategies.fetchers import _owed_mark as O  # noqa: E402
from updater.strategies.fetchers import insee_bdm as M  # noqa: E402

BASE = {"F1": {"A": {"2026-08": 1.0, "2026-09": 1.0}, "B": {"2026-08": 1.0, "2026-09": 1.0}},
        "F2": {"C": {"2026-08": 1.0, "2026-09": 1.0}}}


class Insee:
    def __init__(self, rig, mp):  # noqa: F811
        self.rig, self.mp, self.asked = rig, mp, []
        self.data = {f: {k: dict(v) for k, v in s.items()} for f, s in BASE.items()}
        self.broken = set()
        mp.setattr(M, "SOURCE", SRC)
        mp.setattr(M, "RATE", 0)
        mp.setattr(M, "_get_xml", self._get)
        mp.setattr(orchestrate, "_map_changed", lambda s, changed, merge_measured: ([f"{s}:{k}" for k in changed], []))
        self.dir = config.source_dir(SRC)
        self.mark = os.path.join(self.dir, "_owed_keys.json")
        os.makedirs(self.dir, exist_ok=True)
        for f, series in BASE.items():
            rows = [(k, dt.date(int(p[:4]), int(p[5:]), 1), v) for k, s in series.items() for p, v in s.items()]
            pq.write_table(pa.table({"idbank": pa.array([r[0] for r in rows], pa.string()),
                                     "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                                     "value": pa.array([r[2] for r in rows], pa.float64()),
                                     "dataflow": pa.array([f] * len(rows), pa.string())}), self.file(f))

    def file(self, f):
        return os.path.join(self.dir, f"{f}.parquet")

    def _get(self, sess, url, *_):
        f = url.split("/data/")[1].split("?")[0]
        self.asked.append(f)
        if f in self.broken:
            return ("STRUCTURAL", "html")
        root = ET.Element("StructureSpecificData")
        for k, s in self.data[f].items():
            e = ET.SubElement(root, "Series", IDBANK=k)
            for p, v in s.items():
                ET.SubElement(e, "Obs", TIME_PERIOD=p, OBS_VALUE="" if v is None else repr(v))
        return root

    def turn(self):
        self.rig.derived.clear()
        s = _Strategy(vintage="v2")
        s.run = lambda unit, since=None: M.update(unit, since)
        ((_u, status),) = self.rig.run(strategy=s)
        return status, {i.split(":", 1)[1] for i in self.rig.derived}

    def rows(self):
        return sum(pq.read_metadata(self.file(f)).num_rows for f in BASE)

    def recorded(self, **kw):
        """The unit row that the code before this change left."""
        self.rig.state.upsert_unit(SRC, "_all", **{"strategy": "sdmx_delta", "status": "ok", "obs_count": self.rows(),
                                                   "last_error": "+6 new rows", **kw})


@pytest.fixture
def insee(rig, monkeypatch):  # noqa: F811
    x = Insee(rig, monkeypatch)
    x.recorded()
    assert x.turn() == ("ok", set()), "the same data again: the pass is ok and derives nothing"
    assert x.asked == ["F1", "F2"]
    return x


def _unit(d):
    d["F1"]["A_NEW_UNIT"] = d["F1"].pop("A")          # INSEE gives a series with another unit another idbank


CHANGES = {
    "an old value is revised": (lambda d: d["F1"]["A"].update({"2026-08": 2.0}), {"A"}),
    "a new period": (lambda d: d["F2"]["C"].update({"2026-10": 1.0}), {"C"}),
    "a new series": (lambda d: d["F1"].update({"N": {"2026-09": 1.0}}), {"N"}),
    "a series comes back under another idbank": (_unit, {"A_NEW_UNIT"}),
    "changes in two flows": (lambda d: (d["F1"]["B"].update({"2026-09": 3.0}), d["F2"]["C"].update({"2026-10": 1.0})),
                             {"B", "C"}),
}


@pytest.mark.parametrize("name", CHANGES)
def test_1_a_real_change_is_derived_and_nothing_else(insee, name):
    change, want = CHANGES[name]
    change(insee.data)
    assert insee.turn() == ("ok", want)
    assert insee.turn() == ("ok", set()), "and it is handed over once"


@pytest.mark.parametrize("name", CHANGES)
def test_1b_what_the_budget_does_not_reach_is_booked_and_nothing_else(insee, name, monkeypatch):
    change, want = CHANGES[name]
    change(insee.data)
    monkeypatch.setattr(derive, "derive_and_put", lambda ids, b, *a, **k: {
        "deferred": len(ids), "deferred_ids": list(ids), "failed": list(ids), "put_ids": []})
    assert insee.turn()[0] == "ok"
    assert {i.split(":", 1)[1] for i in insee.rig.queue()} == want


@pytest.mark.parametrize("gone", ["absent", "empty"])
def test_2_a_value_that_insee_removes_stays_stored_and_is_not_reported(insee, gone):
    if gone == "absent":
        del insee.data["F1"]["A"]["2026-08"]
    else:
        insee.data["F1"]["A"]["2026-08"] = None
    n = insee.rows()
    assert insee.turn() == ("ok", set()) and insee.rows() == n


def test_3_every_returned_series_keeps_its_freshness_cursor(insee):
    res = M.update(None, None)
    assert set(res.series_cursors) == {"A", "B", "C"} and res.changed_keys == {}


def test_4_killed_after_a_flow_merged_the_next_pass_hands_its_changes_over(insee, monkeypatch):
    insee.data["F1"]["A"]["2026-08"] = 2.0
    real = insee._get

    def die(sess, url, *_):
        if "/F2" in url:
            raise KeyboardInterrupt
        return real(sess, url)
    monkeypatch.setattr(M, "_get_xml", die)
    with pytest.raises(KeyboardInterrupt):
        M.update(None, None)
    monkeypatch.setattr(M, "_get_xml", real)
    status, derived = insee.turn()
    assert status == "ok" and "A" in derived and "C" not in derived, "flow F1 was merged, F2 was not"
    assert insee.turn() == ("ok", set())


def test_4b_a_pass_that_never_reached_its_csv_step_names_exactly_the_changed_ones(insee):
    insee.data["F1"]["A"]["2026-08"] = 2.0
    M.update(None, None)
    assert insee.turn() == ("ok", {"A"})


def test_4c_an_abandoned_csv_step_is_handed_over_again(insee, monkeypatch):
    insee.data["F2"]["C"]["2026-10"] = 2.0
    real = orchestrate._derive_changed_csvs

    def trip(*a, **k):
        raise orchestrate.UnitTimeout("fence")
    monkeypatch.setattr(orchestrate, "_derive_changed_csvs", trip)
    assert insee.turn()[1] == set()
    monkeypatch.setattr(orchestrate, "_derive_changed_csvs", real)
    assert insee.turn() == ("ok", {"C"})


def test_4d_killed_in_the_merge_of_the_second_flow_the_first_is_still_owed(insee, monkeypatch):
    insee.data["F1"]["A"]["2026-08"] = 2.0
    real = M.merge.merge_and_write

    def die(path, *a, **k):
        if path == insee.file("F2"):                             # its mark is stored, and it replaced the mark of F1
            raise KeyboardInterrupt
        return real(path, *a, **k)
    with monkeypatch.context() as m:
        m.setattr(M.merge, "merge_and_write", die)
        with pytest.raises(KeyboardInterrupt):
            M.update(None, None)
    status, derived = insee.turn()
    assert status == "ok" and "A" in derived


def test_5_a_broken_flow_does_not_lose_the_changes_of_the_others(insee):
    insee.data["F1"]["A"]["2026-08"] = 2.0
    insee.broken = {"F2"}
    assert insee.turn() == ("partial", {"A"})
    assert "SDMX envelope gone" in insee.rig.state.get_unit(SRC, "_all")["last_error"]
    assert insee.turn() == ("partial", set()), "handed over once; the break stays visible"


def test_6_a_flow_is_not_merged_when_its_mark_cannot_be_stored(insee, monkeypatch):
    insee.data["F1"]["A"]["2026-08"] = 2.0
    before = open(insee.file("F1"), "rb").read()
    monkeypatch.setattr(O.OwedMark, "restore", lambda self, m: False)
    assert M.update(None, None).status == "partial"
    assert open(insee.file("F1"), "rb").read() == before


@pytest.mark.parametrize("kw", [{"status": "partial"}, {"obs_count": 5},
                                {"last_error": "csv coverage note: csv phase exceeded its 60-min fence"}])
def test_7_the_switch_owes_every_series_once_unless_the_last_pass_proves_otherwise(rig, monkeypatch, kw):  # noqa: F811
    x = Insee(rig, monkeypatch)
    x.recorded(**kw)
    assert x.turn() == ("ok", {"A", "B", "C"})
    assert x.turn() == ("ok", set())
