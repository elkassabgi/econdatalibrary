"""The measured IMF pass (_imf_direct.run(..., measured=True)) reports the series whose STORED value changed: all of
them, and no others - and it does not lose one when a pass dies between the merge and its CSV step.

Everything goes through the REAL run_once, the real merge and a real local store and state store. Replaced: the
network pull (it writes the staging parquet and its key-dimension record, as jobs/ingest_imf_direct.py does), the key
to id map (1:1), the CSV bytes and the PUT. What is asserted is what a user gets: the ids whose CSV was derived, or
the ids that were booked in csv_retry_queue.
"""
from __future__ import annotations

import datetime as dt
import json
import os

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from tests.test_drain_retry_on_no_change import SRC, _Strategy, rig  # noqa: E402,F401 - rig is a fixture
from updater import blob, config, derive, orchestrate  # noqa: E402
from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.strategies.fetchers import _imf_direct as M  # noqa: E402
from updater.strategies.fetchers import _owed_mark as O  # noqa: E402

A, B, C = "BOP:AAA.Q.USD", "BOP:BBB.Q.USD", "BOP:CCC.Q.USD"
D1, D2, D3 = dt.date(2026, 3, 31), dt.date(2026, 6, 30), dt.date(2026, 9, 30)
BASE = {(k, d): 1.0 for k in (A, B, C) for d in (D1, D2)}
DIMS = ["COUNTRY", "FREQUENCY", "UNIT"]


class Imf:
    def __init__(self, rig, mp):  # noqa: F811
        self.rig, self.mp, self.data, self.dims, self.pulls = rig, mp, dict(BASE), list(DIMS), 0
        self.dir = config.source_dir(SRC)
        self.path = os.path.join(self.dir, f"{SRC}.parquet")
        self.mark = os.path.join(self.dir, "_owed_keys.json")
        self.measured = True
        mp.setattr(M, "_flow_version", lambda flow: "1.0")
        mp.setattr(M.ing, "pull", self._pull)
        mp.setattr(orchestrate, "_map_changed", lambda s, changed, merge_measured: ([f"{s}:{k}" for k in changed], []))

    def _pull(self, flow, agency, sid, out_path=None, min_obs=0, resume_token=None):
        self.pulls += 1
        rows = sorted(self.data)
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        pq.write_table(pa.table({"series_key": pa.array([k for k, _ in rows], pa.string()),
                                 "obs_date": pa.array([d for _, d in rows], pa.date32()),
                                 "value": pa.array([self.data[r] for r in rows], pa.float64())}), out_path)
        if self.dims is not None:
            with open(out_path + ".dims.json", "w", encoding="utf-8") as fh:
                json.dump({"flow": flow, "agency": agency, "key_dims": self.dims}, fh)
        return len(rows)

    def fetch(self):
        return M.run("BOP", "IMF.STA", SRC, measured=self.measured)

    def turn(self):
        """One pass of run_once. Returns (status, the store keys whose CSV was derived)."""
        self.rig.derived.clear()
        s = _Strategy(vintage="v2")
        s.run = lambda unit, since=None: self.fetch()
        ((_unit, status),) = self.rig.run(strategy=s)
        return status, {i.split(":", 1)[1] for i in self.rig.derived}

    def turn_before_the_change_report(self):
        """One pass as run_once did it before 2026-12-23: nobody compares the merge with the report, so the fetcher's own
        status stands. Only that step is taken out; the fetcher, the merge and the CSV step are the real ones."""
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(orchestrate, "_settle_changed_set", lambda unit, res: set())
            return self.turn()

    def store(self):
        t = pq.read_table(self.path).to_pydict()
        return dict(zip(zip(t["series_key"], t["obs_date"]), t["value"]))

    def queue(self):
        return {i.split(":", 1)[1] for i in self.rig.queue()}

    def defer_all(self):
        self.mp.setattr(derive, "derive_and_put", lambda ids, b, *a, **k: {
            "deferred": len(ids), "deferred_ids": list(ids), "failed": list(ids), "put_ids": []})


@pytest.fixture
def imf(rig, monkeypatch):  # noqa: F811
    x = Imf(rig, monkeypatch)
    assert x.turn() == ("ok", {A, B, C}), "a first publish reports every series"
    assert x.turn() == ("no_change", set()), "the same data again reports nothing and derives nothing"
    return x


# ---- 1. each kind of real change is booked, and only it -------------------------------------------------------

NEW = "BOP:DDD.Q.USD"
A_EUR = "BOP:AAA.Q.EUR"
CHANGES = {
    "an old value is revised": (lambda d: d.update({(A, D1): 2.0}), {A}),
    "a value is revised in the last digit": (lambda d: d.update({(B, D2): 1.0000000000000002}), {B}),
    "a new period": (lambda d: d.update({(A, D3): 5.0}), {A}),
    "a new series": (lambda d: d.update({(NEW, D1): 7.0}), {NEW}),
    "the unit code of a series changes": (
        lambda d: [d.update({(A_EUR, x): d.pop((A, x))}) for x in (D1, D2)], {A_EUR}),
    "a revision and a new period in two series": (
        lambda d: d.update({(A, D1): 9.0, (C, D3): 1.0}), {A, C}),
}


@pytest.mark.parametrize("name", CHANGES)
def test_1_a_real_change_is_derived_and_nothing_else(imf, name):
    change, want = CHANGES[name]
    change(imf.data)
    assert imf.turn() == ("ok", want)
    said = imf.rig.state.get_unit(SRC, "_all")["last_error"] or ""
    assert "owed by an earlier pass" not in said, "the change is of this pass"
    assert {r: imf.store()[r] for r in imf.data} == imf.data, "the store holds what IMF publishes now"
    assert imf.turn() == ("no_change", set()), "and it is reported once"


@pytest.mark.parametrize("name", CHANGES)
def test_1b_what_the_budget_does_not_reach_is_booked_and_nothing_else(imf, name):
    change, want = CHANGES[name]
    change(imf.data)
    imf.defer_all()
    assert imf.turn()[0] == "ok"
    assert imf.queue() == want


def test_1c_control_the_unmeasured_pass_books_every_series_for_one_new_period(imf):
    imf.measured = False
    imf.data[(A, D3)] = 5.0
    imf.defer_all()
    assert imf.turn()[0] == "ok"
    assert imf.queue() == {A, B, C}, "the defect: this is what filled the queue"


def test_1d_control_the_unmeasured_pass_loses_a_revision_that_adds_no_row(imf):
    """The defect, and beside it the same kind of revision with orchestrate._settle_changed_set in place."""
    imf.measured = False
    imf.data[(A, D1)] = 2.0
    assert imf.turn_before_the_change_report() == ("no_change", set()), "the defect: stored, never derived"
    assert imf.store()[(A, D1)] == 2.0
    imf.data[(A, D1)] = 3.0
    assert imf.turn() == ("ok", {A}) and imf.store()[(A, D1)] == 3.0


# ---- 2. what does not change the store, and the change that must not be merged ----------------------------------

def test_2_a_value_that_imf_removes_stays_stored_and_is_counted_not_booked(imf, capsys):
    del imf.data[(A, D1)]
    assert imf.turn() == ("no_change", set())
    assert imf.store()[(A, D1)] == 1.0, "the merge never shrinks: the stored and served value stays"
    assert "at least 1 stored observation(s) are not in this pull" in capsys.readouterr().out


@pytest.mark.parametrize("dims", [["COUNTRY", "FREQUENCY", "METHODOLOGY", "UNIT"], ["COUNTRY", "UNIT"],
                                  ["COUNTRY", "FREQUENCY", "UNIT_MEASURE"]])
def test_2b_a_moved_key_dimension_is_refused_and_nothing_is_merged(imf, dims):
    before = open(imf.path, "rb").read()
    imf.dims = dims
    if len(dims) == len(DIMS):                               # only the name shows it: the keys have as many parts as before
        imf.data[(A, D3)] = 5.0
    else:
        imf.data = {(k.replace(".Q.", ".Q.."), d): v for (k, d), v in imf.data.items()}
    status, derived = imf.turn()
    assert (status, derived) == ("partial", set())
    assert open(imf.path, "rb").read() == before
    assert "changed the key dimensions" in imf.rig.state.get_unit(SRC, "_all")["last_error"]
    assert json.load(open(imf.path + ".dims.json", encoding="utf-8"))["key_dims"] == DIMS, "the record stays too"


@pytest.mark.parametrize("stale_record", [True, False])
def test_2c_a_moved_key_is_refused_without_a_record_of_this_pull(imf, stale_record):
    """The sliced pull records no dimensions. The record of an earlier pull can still lie in the stage folder: it is set
    aside, never taken for the record of this one."""
    before = open(imf.path, "rb").read()
    imf.dims = None
    if stale_record:
        os.makedirs(M._stage_dir(SRC), exist_ok=True)
        with open(os.path.join(M._stage_dir(SRC), f"{SRC}.stage.dims.json"), "w", encoding="utf-8") as fh:
            json.dump({"key_dims": ["OLD"]}, fh)
    imf.data[("BOP:AAA.Q.X.USD", D1)] = 5.0                  # ONE key of another form among good ones
    assert imf.turn() == ("partial", set())
    assert open(imf.path, "rb").read() == before
    del imf.data[("BOP:AAA.Q.X.USD", D1)]
    imf.data[(A, D3)] = 5.0
    pulls = imf.pulls
    assert imf.turn() == ("partial", set()) and imf.pulls == pulls, "refused: on hold, no second pull"
    from updater.strategies.fetchers._key_hold import KeyHold
    hold = KeyHold(imf.dir, SRC)
    hold.accept(hold.hold()["utc"])                          # what tools/key_form_hold.py --accept does
    assert imf.turn() == ("ok", {A}), "keys of the stored form go on without a record of the pull"


def test_2d_with_no_record_beside_the_store_the_pass_goes_on_and_says_so(imf, capsys):
    os.remove(imf.path + ".dims.json")
    imf.data[(A, D3)] = 5.0
    assert imf.turn() == ("ok", {A})
    assert "key dimensions not compared (no record beside the store)" in capsys.readouterr().out


# ---- 3. a pass that dies between the merge and the record of its CSV step loses nothing ------------------------

def test_3_killed_after_the_merge_the_next_pass_derives_exactly_the_changed_keys(imf):
    imf.data[(A, D1)] = 2.0
    imf.fetch()                                      # merged; the Result never reaches the orchestrator
    assert imf.turn() == ("ok", {A}), "the merge finds no change now: the mark names the key"
    assert imf.turn() == ("no_change", set()), "settled"


def test_3b_an_owed_key_and_a_new_change_go_together(imf):
    imf.data[(A, D1)] = 2.0
    imf.fetch()
    imf.data[(C, D3)] = 3.0
    assert imf.turn() == ("ok", {A, C})


def test_3c_killed_inside_the_merge_every_key_is_handed_over(imf, monkeypatch):
    imf.data[(A, D1)] = 2.0
    real = M.merge.merge_and_write

    def die(*a, **k):
        real(*a, **k)
        raise KeyboardInterrupt
    monkeypatch.setattr(M.merge, "merge_and_write", die)
    with pytest.raises(KeyboardInterrupt):
        imf.fetch()
    monkeypatch.setattr(M.merge, "merge_and_write", real)
    assert imf.turn() == ("ok", {A, B, C})
    assert imf.turn() == ("no_change", set())


def test_3d_a_csv_step_abandoned_at_its_fence_is_handed_over_again(imf, monkeypatch):
    imf.data[(A, D1)] = 2.0
    real = orchestrate._derive_changed_csvs

    def trip(*a, **k):
        raise orchestrate.UnitTimeout("fence")
    monkeypatch.setattr(orchestrate, "_derive_changed_csvs", trip)
    status, derived = imf.turn()
    assert derived == set() and imf.queue() == set(), "the fence queues nothing"
    monkeypatch.setattr(orchestrate, "_derive_changed_csvs", real)
    assert imf.turn() == ("ok", {A})
    assert imf.turn() == ("no_change", set())


def test_3e_a_crashed_csv_step_is_handed_over_again(imf, monkeypatch):
    imf.data[(A, D1)] = 2.0
    real = orchestrate._map_changed

    def boom(*a, **k):
        raise RuntimeError("catalogue gone")         # before the mapping: nothing is queued
    monkeypatch.setattr(orchestrate, "_map_changed", boom)
    assert imf.turn() == ("partial", set()) and imf.queue() == set()
    monkeypatch.setattr(orchestrate, "_map_changed", real)
    assert imf.turn() == ("ok", {A})


def test_3f_a_failed_pull_keeps_the_debt(imf, monkeypatch):
    imf.data[(A, D1)] = 2.0
    imf.fetch()

    def down(*a, **k):
        raise OSError("down")
    monkeypatch.setattr(M.ing, "pull", down)
    assert imf.turn() == ("transient_fail", set())
    monkeypatch.setattr(M.ing, "pull", imf._pull)
    assert imf.turn() == ("ok", {A})


def test_3g_killed_between_the_merge_and_the_hand_over(imf, monkeypatch):
    imf.data[(A, D1)] = 2.0

    def die(*_a):
        raise KeyboardInterrupt
    with monkeypatch.context() as m:
        m.setattr(M, "_carry_dims_sidecar", die)                 # the first step after the merge
        with pytest.raises(KeyboardInterrupt):
            imf.fetch()
    assert imf.turn() == ("ok", {A}), "the mark names the key as soon as the merge is done"


# ---- 4. the switch from the unmeasured code (ledger R1766) ------------------------------------------------------

@pytest.fixture
def old(rig, monkeypatch):  # noqa: F811
    x = Imf(rig, monkeypatch)
    x.measured = False
    assert x.turn() == ("ok", {A, B, C})
    assert not os.path.exists(x.mark), "the unmeasured pass writes no mark"
    return x


def test_4_after_an_ok_unmeasured_pass_nothing_is_owed(old):
    old.measured = True
    assert old.turn() == ("no_change", set())
    old.data[(B, D3)] = 4.0
    assert old.turn() == ("ok", {B})


def test_4b_after_an_unmeasured_revision_that_nothing_derived_every_key_is_owed_once(old):
    old.data[(A, D1)] = 2.0
    assert old.turn_before_the_change_report() == ("no_change", set()), "the old code: stored, never derived"
    old.measured = True
    assert old.turn() == ("ok", {A, B, C})
    assert old.turn() == ("no_change", set())


def test_4b2_after_an_unmeasured_revision_whose_csv_was_made_nothing_is_owed(old):
    old.data[(A, D1)] = 2.0
    assert old.turn() == ("ok", {A}), "orchestrate._settle_changed_set made the CSV"
    old.measured = True
    assert old.turn() == ("no_change", set())


def test_4c_after_an_unmeasured_pass_killed_past_its_merge_every_key_is_owed_once(old):
    old.data[(A, D3)] = 2.0
    old.fetch()                                      # merged one more row than the unit row records
    old.measured = True
    assert old.turn() == ("ok", {A, B, C})


def test_4d_after_an_unmeasured_pass_whose_csv_step_was_abandoned_every_key_is_owed_once(old, monkeypatch):
    real = orchestrate._derive_changed_csvs

    def trip(*a, **k):
        raise orchestrate.UnitTimeout("fence")
    monkeypatch.setattr(orchestrate, "_derive_changed_csvs", trip)
    old.data[(A, D3)] = 2.0
    old.turn()
    monkeypatch.setattr(orchestrate, "_derive_changed_csvs", real)
    old.measured = True
    assert old.turn() == ("ok", {A, B, C})


# ---- 5. a mark that cannot be trusted or stored ------------------------------------------------------------------

@pytest.mark.parametrize("raw", [b"", b"[]", b'"x"', b"\xff", b'{"form": "owed"}',
                                 b'{"source": "other", "form": "owed", "keys": []}',
                                 b'{"source": "cnb", "form": "handed", "keys": []}',
                                 b'{"source": "cnb", "form": "owed", "keys": [1]}'])
def test_5_a_file_that_is_not_a_mark_stops_the_pass_before_the_pull(imf, raw):
    with open(imf.mark, "wb") as fh:
        fh.write(raw)
    n = imf.pulls
    with pytest.raises(DefinitiveError, match="RECOVERY"):
        imf.fetch()
    assert imf.pulls == n


def test_5b_a_mark_that_cannot_be_read_is_transient(imf, monkeypatch):
    def no(path):
        raise OSError("r2 down")
    monkeypatch.setattr(blob, "read_bytes", no)
    with pytest.raises(TransientError, match="unreadable"):
        imf.fetch()


def test_5c_when_the_mark_cannot_be_stored_nothing_is_merged(imf, monkeypatch):
    before = open(imf.path, "rb").read()
    imf.data[(A, D1)] = 2.0

    def no(self, m):
        return False
    monkeypatch.setattr(O.OwedMark, "restore", no)
    with pytest.raises(TransientError, match="nothing merged"):
        imf.fetch()
    assert open(imf.path, "rb").read() == before


def test_5d_a_refused_merge_puts_the_earlier_mark_back(imf, monkeypatch):
    imf.data[(A, D1)] = 2.0
    imf.fetch()
    before = open(imf.mark, "rb").read()

    def refuse(*a, **k):
        raise DefinitiveError("refusing shrink")
    monkeypatch.setattr(M.merge, "merge_and_write", refuse)
    with pytest.raises(DefinitiveError, match="refusing shrink"):
        imf.fetch()
    assert open(imf.mark, "rb").read() == before


def test_5e_a_mark_past_the_cap_names_no_key_and_owes_every_key(imf, monkeypatch):
    monkeypatch.setattr(O, "MAX_NAMED", 1)
    imf.data[(A, D1)] = 2.0
    imf.fetch()
    assert json.load(open(imf.mark, encoding="utf-8"))["keys"] == ["BOP:AAA.Q.USD"], "at the cap: named"
    imf.data[(B, D1)] = 2.0
    imf.fetch()
    assert json.load(open(imf.mark, encoding="utf-8"))["keys"] is None, "past the cap: every key"
    assert imf.turn() == ("ok", {A, B, C})


# ---- 6. pins ------------------------------------------------------------------------------------------------------

def test_6_the_five_measured_sources_and_the_one_that_must_not_be(monkeypatch):
    import importlib
    seen = {}
    monkeypatch.setattr(M, "run", lambda flow, agency, source, measured=False: seen.update({source: measured}))
    for s in ("bop", "gfsbs", "gfscofog", "irfcl", "pip", "gfssoo"):
        importlib.import_module(f"updater.strategies.fetchers.imf_{s}_direct").update(None, None)
    assert seen == {"imf_bop_direct": True, "imf_gfsbs_direct": True, "imf_gfscofog_direct": True,
                    "imf_irfcl_direct": True, "imf_pip_direct": True, "imf_gfssoo_direct": False}


def test_6b_the_words_that_mean_a_lost_csv_step_are_the_orchestrators_own():
    src = open(orchestrate.__file__, encoding="utf-8").read()
    assert orchestrate._CSV_FENCE_MARK == O.LOST_NOTES[0]
    assert f'_crash = (f"{O.LOST_NOTES[1]}: "' in src
