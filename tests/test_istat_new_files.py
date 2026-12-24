"""istat: files that only the crawler's folder has reach the store and are asked in the same turn; the headline flows are
asked in every turn (updater/strategies/fetchers/_istat_new_files.py), through the real istat.update().

The store is R2 here: `store` holds what R2 has, `rig.out` is the crawler's folder."""
from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_istat_run_ceiling import _Kill, rig  # noqa: E402,F401
from updater import merge  # noqa: E402
from updater.strategies.fetchers import _istat_new_files as nf, istat  # noqa: E402

HEAD = nf.HEADLINE[0]


def _table(values=(1.0, 2.0), first=2020):
    return pa.table({"series_key": pa.array(["FREQ=A:REF_AREA=IT"] * len(values), pa.string()),
                     "obs_date": pa.array([dt.date(first + i, 12, 31) for i in range(len(values))], pa.date32()),
                     "value": pa.array(list(values), pa.float64())})


@pytest.fixture
def two(rig, tmp_path, monkeypatch):  # noqa: F811
    store = tmp_path / "r2"
    store.mkdir()
    r2 = {"on": True, "puts": []}

    class _R2:
        def put_if(self, key, data, if_none_match=False):
            assert if_none_match and key.startswith("clean_full/istat/")
            r2["puts"].append(os.path.basename(key)[:-8])
            p = store / os.path.basename(key)
            if p.exists():
                return None
            p.write_bytes(data)
            return "etag"

    def _there(p):
        return str(p).replace(str(rig.out), str(store)) if r2["on"] and str(p).endswith((".parquet", "istat")) else p
    for name in ("list_parquets", "row_count", "read_table"):
        real = getattr(istat.blob, name)
        monkeypatch.setattr(istat.blob, name, lambda p, *a, _f=real, **k: _f(_there(p), *a, **k))
    real_merge = merge.merge_and_write
    monkeypatch.setattr(merge, "merge_and_write", lambda p, *a, **k: real_merge(_there(p), *a, **k))
    monkeypatch.setattr(istat.blob, "_r2_routed", lambda: None)            # every other blob call stays on the disk
    monkeypatch.setattr(nf, "blob", type("B", (), {
        "_r2_routed": staticmethod(lambda: _R2() if r2["on"] else None),
        "_path_to_key": staticmethod(istat.blob._path_to_key),
        "read_bytes": staticmethod(istat.blob.read_bytes),
        "write_bytes_atomic": staticmethod(istat.blob.write_bytes_atomic)}))
    monkeypatch.setattr(nf.config, "ROOT", str(tmp_path))
    monkeypatch.setattr(nf, "MIN_CATALOGUED", 1)
    db = tmp_path / "data" / "catalog.db"

    def catalogue(*ids):
        con = sqlite3.connect(db)
        con.execute("CREATE TABLE IF NOT EXISTS series(series_id TEXT PRIMARY KEY)")
        con.execute("DELETE FROM series")
        con.executemany("INSERT INTO series VALUES(?)", [("istat:" + i,) for i in ids] + [("istata:Z",)])
        con.commit()
        con.close()

    def stored(*flows):
        for f in flows:
            pq.write_table(_table((1.0,)), store / f"{f}.parquet")

    def new(flow, table=None, age_h=5):
        p = rig.out / f"{flow}.parquet"
        pq.write_table(_table() if table is None else table, p)
        os.utime(p, (os.path.getmtime(p) - age_h * 3600,) * 2)
        return p
    rig.store, rig.r2, rig.catalogue, rig.stored, rig.new = store, r2, catalogue, stored, new
    rig.go = lambda **k: rig.run(delay=1.0, **k)
    return rig


def test_a_new_file_goes_to_the_store_and_is_asked_in_the_same_turn(two):
    two.stored("F01", "F02")
    two.new("N1")
    two.new("X1")                                                          # no catalogue row
    two.catalogue("F01", "F02#A", "N1#B")
    res, host, _ = two.go()
    assert two.r2["puts"] == ["N1"] and list(host.starts) == ["N1", "F01", "F02"]
    assert res.status == "ok", res.error
    assert res.series_cursors["N1"] == "2026-12-31" and pq.read_metadata(two.store / "N1.parquet").num_rows == 3
    res, host, _ = two.go()
    assert two.r2["puts"] == ["N1"] and sorted(host.starts) == ["F01", "F02", "N1"]


def test_headline_flows_are_asked_in_every_turn_and_do_not_move_the_bookmark(two):
    two.stored("F01", "F02", "F03", HEAD)
    two.catalogue("F01", "F02", "F03", HEAD)
    from updater.strategies.fetchers import _common
    _common.save_rotation(str(two.out), "F01.parquet")
    plan = {"F03": "kill"}
    for _ in range(2):
        with pytest.raises(_Kill):
            two.go(plan=plan)
        assert list(two.last_host.starts) in ([HEAD, "F02", "F03"], [HEAD, "F03"])
        assert two.bookmark() == "F02.parquet"
    with pytest.raises(_Kill):
        two.go(plan={HEAD: "ok", "F03": "kill"})
    assert two.bookmark() == "F02.parquet"


def test_a_headline_flow_that_is_new_comes_first(two):
    two.stored("F01")
    two.new("A0")
    two.new(HEAD)
    two.catalogue("F01", "A0", HEAD)
    _, host, _ = two.go()
    assert list(host.starts) == [HEAD, "A0", "F01"]


def test_at_most_the_cap_and_the_rest_in_a_later_turn(two, monkeypatch):
    monkeypatch.setattr(nf, "NEW_PER_TURN", 2)
    two.stored("F01")
    for f in ("N1", "N2", "N3"):
        two.new(f)
    two.catalogue("F01", "N1", "N2", "N3")
    two.go()
    assert two.r2["puts"] == ["N1", "N2"]
    two.go()
    assert two.r2["puts"] == ["N1", "N2", "N3"]


def test_a_turn_that_ends_before_the_flow_leaves_no_file_in_the_store(two):
    """Else the file would lie in the store without its new periods and without CSVs until the rotation reaches it."""
    two.stored("F01")
    two.new("N1")
    two.new("N2")
    two.catalogue("F01", "N1", "N2")
    with pytest.raises(_Kill):
        two.go(plan={"N1": "kill"})
    assert two.r2["puts"] == ["N1"] and not (two.store / "N2.parquet").exists()


BAD = {
    "no value": _table((None, None)), "not a number": _table((float("nan"), float("nan"))),
    "more than half": _table((1.0, None, None)), "date": _table(first=2200),
    "columns": pa.table({"a": [1]}), "no rows": _table(()),
}


@pytest.mark.parametrize("what", [*BAD, "broken", "short", "gap", "window"])
def test_a_bad_file_is_named_once_and_stays_out(two, what, capsys):
    flow = "122_54_DF_DCSC_TUR_1" if what == "window" else "N1"
    two.stored("F01")
    two.catalogue("F01", flow)
    p = two.new(flow, BAD.get(what))
    if what == "broken":
        p.write_bytes(p.read_bytes()[:-20])
        os.utime(p, (1e9, 1e9))
    if what == "short":
        (two.out / "_sliced_rows.json").write_text(json.dumps({flow: 9}))
    if what == "gap":
        (two.out / "_sliced_gaps.json").write_text(json.dumps({flow: {"windows": ["2003: timeout"]}}))
    res, host, _ = two.go()
    assert two.r2["puts"] == [] and list(host.starts) == ["F01"]
    assert res.status == "partial" and flow in res.error, res.error
    assert flow in json.loads((two.out / nf.REFUSED_FILE).read_text())
    capsys.readouterr()
    res, _, _ = two.go()
    assert res.status == "ok" and flow in capsys.readouterr().out          # once in the mail, in every log
    if what in ("no value", "gap", "window", "broken"):                    # and it is taken when it is good
        for n in ("_sliced_rows.json", "_sliced_gaps.json"):
            (two.out / n).write_text(json.dumps({flow: 2} if "rows" in n else {}))
        two.new(flow)
        two.go()
        assert two.r2["puts"] == [flow] and json.loads((two.out / nf.REFUSED_FILE).read_text()) == {}


def test_half_empty_and_projections_are_no_fault(two):
    two.stored("F01")
    two.new("N1", _table((1.0, None)))
    two.new("N2", _table((1.0,), first=2120))
    two.catalogue("F01", "N1", "N2")
    two.go()
    assert two.r2["puts"] == ["N1", "N2"]


def test_a_young_file_waits_without_a_word(two):
    two.stored("F01")
    two.new("N1", age_h=0.1)
    two.catalogue("F01", "N1")
    res, _, _ = two.go()
    assert two.r2["puts"] == [] and res.status == "ok"


@pytest.mark.parametrize("text", ["{not json", "[]"])
@pytest.mark.parametrize("name", ["_sliced_gaps.json", "_sliced_rows.json"])
def test_a_broken_note_of_the_crawler_takes_nothing_and_stops_nothing(two, name, text):
    """"No gaps" instead would let a file with a hole through."""
    two.stored("F01")
    two.new("N1")
    two.catalogue("F01", "N1")
    (two.out / name).write_text(text)
    res, host, _ = two.go()
    assert two.r2["puts"] == [] and list(host.starts) == ["F01"]
    assert res.status == "partial" and "new files: the look at the crawler's folder failed" in res.error


@pytest.mark.parametrize("call", ["read_bytes", "write_bytes_atomic"])
def test_an_error_of_the_store_does_not_stop_the_turn(two, monkeypatch, call):
    two.stored("F01")
    two.new("N1", BAD["no value"])                                         # so that the list of the refused is written
    two.catalogue("F01", "N1")
    real = getattr(nf.blob, call)
    monkeypatch.setattr(nf.blob, call, staticmethod(
        lambda p, *a: 1 / 0 if str(p).endswith(nf.REFUSED_FILE) else real(p, *a)))
    res, host, _ = two.go()
    assert list(host.starts) == ["F01"] and res.status == "partial" and "none taken" in res.error


def test_a_broken_list_of_the_refused_is_written_again(two):
    two.stored("F01")
    two.new("N1")
    two.catalogue("F01", "N1")
    (two.out / nf.REFUSED_FILE).write_text("{x")
    two.go()
    assert two.r2["puts"] == ["N1"]


def test_one_file_that_cannot_be_checked_does_not_stop_the_others(two, monkeypatch):
    two.stored("F01")
    text = pa.table({"series_key": ["a"], "obs_date": pa.array([dt.date(2020, 1, 1)], pa.date32()), "value": ["x"]})
    two.new("N1", text)
    two.new("N2", text)
    two.new("N3")
    two.catalogue("F01", "N1", "N2", "N3")
    real = nf.pq.read_table

    def busy(p, **k):
        if "N2" in str(p):
            raise PermissionError(13, "in use")
        return real(p, **k)
    monkeypatch.setattr(nf.pq, "read_table", busy)
    res, host, _ = two.go()
    assert two.r2["puts"] == ["N3"] and list(host.starts) == ["N3", "F01"]
    assert "N1: new file not taken" in res.error and "N2: new file not taken" in res.error


def test_a_catalogue_that_is_wrong_in_part_stops_no_stored_flow(two, monkeypatch):
    flows = [f"F{i:02d}" for i in range(1, 21)]
    two.stored(*flows)
    two.new("N1")
    two.catalogue(*flows)
    two.go()                                                               # remembers 20
    two.catalogue(*flows[:18], "N1")
    res, host, _ = two.go()
    assert sorted(host.starts) == flows and two.r2["puts"] == []
    assert res.status == "partial" and "the catalogue has rows for 18 of 20 stored flows" in res.error
    res, host, _ = two.go()
    assert sorted(host.starts) == flows, "a bad count is not remembered"
    two.catalogue(*flows[:19], "N1")                                       # one of twenty is inside the limit
    res, host, _ = two.go()
    assert sorted(host.starts) == flows[:19] + ["N1"] and res.status == "ok"
    assert "1 stored flows have no catalogue row and are not asked (F20)" in res.error


def _owed(two):
    return json.loads((two.out / nf.CARRIED_FILE).read_text())


def test_new_files_of_a_killed_turn_are_asked_first_in_the_next_one(two, monkeypatch):
    """The CSV step comes after the turn: a killed turn has put the file into the store, and nobody can load it."""
    monkeypatch.setattr(nf, "NEW_PER_TURN", 2)
    two.stored("F01", "F02")
    for f in ("N1", "N2", "N3"):
        two.new(f)
    two.catalogue("F01", "F02", "N1", "N2", "N3")
    with pytest.raises(_Kill):
        two.go(plan={"N1": "kill"})
    assert two.r2["puts"] == ["N1"] and _owed(two) == ["N1"]
    res, host, _ = two.go(plan={"N1": "ok"})
    assert list(host.starts) == ["N1", "N2", "F01", "F02"], "N1 counts in the two of this turn"
    assert "N1" in res.series_cursors and _owed(two) == []


def test_a_flow_that_was_not_handed_over_stays_on_the_list(two):
    two.stored("F01", "F02")
    two.catalogue("F01", "F02")
    (two.out / nf.CARRIED_FILE).write_text('["F02", "Z9"]')
    _, host, _ = two.go()
    assert list(host.starts) == ["F02", "F01"] and _owed(two) == ["Z9"]


@pytest.mark.parametrize("call", ["read_bytes", "write_bytes_atomic"])
def test_no_file_goes_to_the_store_without_its_name_on_the_list(two, monkeypatch, call):
    two.stored("F01")
    two.new("N1")
    two.catalogue("F01", "N1")
    real = getattr(nf.blob, call)
    monkeypatch.setattr(nf.blob, call, staticmethod(
        lambda p, *a: 1 / 0 if str(p).endswith(nf.CARRIED_FILE) else real(p, *a)))
    res, host, _ = two.go()
    assert two.r2["puts"] == [] and list(host.starts) == ["F01"] and res.status == "partial"


@pytest.mark.parametrize("text", ["{x", "5"])
def test_a_broken_list_is_begun_again(two, text):
    two.stored("F01")
    two.new("N1")
    two.catalogue("F01", "N1")
    (two.out / nf.CARRIED_FILE).write_text(text)
    res, _, _ = two.go()
    assert two.r2["puts"] == ["N1"] and res.status == "ok" and _owed(two) == []


def test_small_losses_do_not_add_up(two):
    flows = [f"F{i:02d}" for i in range(1, 26)]
    two.stored(*flows)
    two.catalogue(*flows)
    two.go()                                                               # remembers 25
    two.catalogue(*flows[:24])
    res, host, _ = two.go()
    assert sorted(host.starts) == flows[:24] and res.status == "ok"
    two.catalogue(*flows[:23])                                             # 96 % of the last turn, 92 % of the first
    res, host, _ = two.go()
    assert sorted(host.starts) == flows and res.status == "partial"
    assert "the catalogue has rows for 23 of 25 stored flows" in res.error


def test_the_first_turn_believes_only_a_catalogue_of_the_known_size(two, monkeypatch):
    monkeypatch.setattr(nf, "MIN_CATALOGUED", 3)
    two.stored("F01", "F02", "F03")
    two.new("N1")
    two.catalogue("F01", "F02", "N1")
    res, host, _ = two.go()
    assert sorted(host.starts) == ["F01", "F02", "F03"] and "2 of 3 stored flows, and 3 are the least" in res.error


def test_the_message_counts_what_waits_and_the_mail_prints_it(two, monkeypatch):
    from updater import health, notes, send_digest as sd
    monkeypatch.setattr(nf, "NEW_PER_TURN", 1)
    two.stored("F01")
    for f in ("N1", "N2", "N3"):
        two.new(f)
    two.new("A0", BAD["no value"])
    two.catalogue("F01", "A0", "N1", "N2", "N3")
    res, _, _ = two.go()
    res, _, _ = two.go()
    want = "2 still wait, 1 went to the store in this pass, 1 of the waiting are refused (A0)"
    assert res.status == "ok" and res.error.endswith(f"{notes.NEW_FILES_NOTE} {want}"), res.error
    clean = "3 sub-unit(s) attempted, none failed; 2 deferred by budget, not reached in this pass [x, y]"
    assert health._is_clean_deferral_note(f"{clean}; {notes.NEW_FILES_NOTE} {want}")
    row = {"id": 1, "ts_utc": "2026-12-24T09:00:00+00:00", "source_id": "istat", "unit_id": "_all", "status": "partial",
           "note": f"{clean}; {notes.NEW_FILES_NOTE} {want}"}
    got = sd.rest_lines([row], {("istat", "_all")}, notes.NEW_FILES_NOTE, sd.NEW_FILES_HEAD, 400)
    assert got[0] == sd.NEW_FILES_HEAD and got[1].endswith(want) and len(got) == 3
    src = open(sd.__file__, encoding="utf-8").read()
    assert "lines += _newf" in src and "for l in _newf" in src, "both bodies"


def test_nothing_new_and_nothing_left_out_says_nothing(two):
    two.stored("F01")
    two.catalogue("F01")
    res, _, _ = two.go()
    assert "new files" not in (res.error or "")


def test_an_object_that_came_meanwhile_is_kept(two, monkeypatch):
    two.stored("F01")
    two.new("N1")
    two.catalogue("F01", "N1")
    real = nf.new_files

    def late(*a):
        got = real(*a)
        pq.write_table(_table((7.0,)), two.store / "N1.parquet")
        return got
    monkeypatch.setattr(nf, "new_files", late)
    two.go()
    assert 7.0 in pq.read_table(two.store / "N1.parquet").column("value").to_pylist()


def test_an_upload_that_fails_is_said_and_the_turn_goes_on(two, monkeypatch):
    two.stored("F01")
    two.new("N1")
    two.catalogue("F01", "N1")

    def fail(path):
        raise OSError("no")
    monkeypatch.setattr(nf, "put_new", fail)
    res, host, _ = two.go()
    assert list(host.starts) == ["F01"] and res.status == "partial" and "N1: new file not taken" in res.error


def test_under_a_local_store_nothing_is_carried_and_only_catalogued_flows_are_asked(two):
    two.r2["on"] = False
    for f in ("F01", "F02", "X1"):
        two.new(f)
    two.catalogue("F01", "F02")
    _, host, _ = two.go()
    assert two.r2["puts"] == [] and list(host.starts) == ["F01", "F02"]


@pytest.mark.parametrize("catalogue", ["none", "of another store"])
def test_without_the_right_catalogue_every_stored_flow_is_asked_and_nothing_is_carried(two, catalogue):
    two.stored("F01", "F02")
    two.new("N1")
    if catalogue != "none":
        two.catalogue("Q1", "N1")
    res, host, _ = two.go()
    assert two.r2["puts"] == [] and list(host.starts) == ["F01", "F02"]
    assert res.status == "partial" and "the catalogue " in res.error


def test_a_404_names_the_host_that_was_not_asked(two, monkeypatch):
    two.stored("F01", "F02")
    two.catalogue("F01", "F02")
    from test_istat_run_ceiling import _Istat, _Resp
    real = _Istat.get

    def get(self, url, **k):
        r = real(self, url, **k)
        return _Resp(404, b"Could not find Dataflow and/or DSD related with this data request") if "F02" in url else r
    monkeypatch.setattr(_Istat, "get", get)
    res, _, _ = two.go(sdmx="redirect")
    assert res.status == "partial" and "F02: ISTAT answers 404 'could not find' this flow (not asked: " in res.error
    assert "F02: real body" not in res.error and "both" not in res.error
