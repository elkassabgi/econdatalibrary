"""No changed series is dropped in silence, and last_updated does not pass a CSV debt (2026-12-23).

THE FAULT. The changed-series report of a pass holds at most CURSOR_CAP keys, and what was cut was owed nowhere. But a
reported key is a key that was READ: a debt for every cut key would come back after each payment. So the report is
compared with what the merges changed (orchestrate._settle_changed_set). bls has its own tests
(tests/test_bls_public_series.py).

Everything goes through the real run_once, the real merge and a real local store and state store. Replaced: the
fetcher, the catalogue read, the CSV bytes and the PUT.
"""
from __future__ import annotations

import datetime as dt
import os
import sqlite3

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from core import sync_state_d1 as d1sync  # noqa: E402
from tests.test_drain_retry_on_no_change import SRC, _Strategy, rig  # noqa: E402,F401 - rig is a fixture
from updater import config, merge, orchestrate  # noqa: E402
from updater.state import DDL, StateStore  # noqa: E402
from updater.strategies.base import Result  # noqa: E402
from updater.strategies.fetchers import _common as C  # noqa: E402

D = "2026-10-01"
N = "2026-11-01"


# ---- 1. the cap functions count what they drop ------------------------------------------------------------------

def _table(keys, day=dt.date(2026, 10, 1)):
    return pa.table({"series_key": pa.array(list(keys), pa.string()),
                     "obs_date": pa.array([day] * len(keys), pa.date32()),
                     "value": pa.array([1.0] * len(keys), pa.float64())})


def test_1_each_cap_function_counts_the_keys_it_drops(tmp_path):
    p = str(tmp_path / "x.parquet")
    pq.write_table(_table("abcde"), p)

    C.begin_cursor_report()
    assert len(C.cursors_from_table(_table("abcde"), cap=5)) == 5 and C.cursors_dropped() == 0, "exactly full: nothing"
    assert len(C.cursors_from_table(_table("abcde"), cap=3)) == 3 and C.cursors_dropped() == 2

    C.begin_cursor_report()
    assert C.cursors_dropped() == 0, "a new unit starts at zero"
    assert len(C.cursors_from_parquet(p, cap=1)) == 1 and C.cursors_dropped() == 4

    C.begin_cursor_report()
    dst = {"a": D, "b": D}
    C.merge_cursor_map(dst, {"a": N, "c": N}, cap=2)
    assert dst == {"a": N, "b": D} and C.cursors_dropped() == 1, "a key that is there is updated, a new one is counted"

    C.begin_cursor_report()
    C.merge_cursors({"a": D, "z": D}, p, cap=2)
    assert C.cursors_dropped() >= 1, "a file that is not read at all counts too"

    C.begin_cursor_report()
    dst = {"z": D}
    C.merge_cursors(dst, p, cap=2)
    assert len(dst) == 2 and C.cursors_dropped() == 4, "3 that the read cut, and 1 that was read and had no room"


# ---- 2. what a dropped key owes ---------------------------------------------------------------------------------

DAY = dt.date(2026, 10, 1)
NEXT = dt.date(2026, 11, 1)
CAT = {"A", "B", "Z"}                       # the store keys that have a catalogue id; the others are stored only


class Src:
    """A fetcher of the common shape: it reads every series, and its report is cut at `cap` (sorted, first ones)."""

    def __init__(self, rig, mp):  # noqa: F811
        self.rig, self.cap, self.status, self.form = rig, 100, None, (lambda k: k)
        self.path = os.path.join(config.source_dir(SRC), "x.parquet")
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        self.grain = lambda k: k            # store key -> native catalogue id
        mp.setattr(orchestrate, "_map_changed", self.map)

    def map(self, source, keys, merge_measured):
        hit = [k for k in keys if self.grain(k) in CAT]
        return sorted({f"{source}:{self.grain(k)}" for k in hit}), [k for k in keys if k not in hit]

    def turn(self, rows):
        def update(unit, since=None):
            t = pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                          "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                          "value": pa.array([r[2] for r in rows], pa.float64())})
            before = pq.read_table(self.path).num_rows if os.path.exists(self.path) else 0
            n, last = merge.merge_and_write(self.path, t)
            tally = C.Tally()
            tally.added_unit(max(0, n - before))
            cur = {self.form(k): v for k, v in C.cursors_from_table(t, cap=self.cap).items()}
            res = C.finalize(tally, n, last, source=SRC, series_cursors=cur, merged_rows=len(rows))
            if self.status:
                res.status = self.status
            return res
        self.rig.derived.clear()
        s = _Strategy(vintage="v2")
        s.run = update
        ((_u, status),) = self.rig.run(strategy=s)
        return status, {i.split(":", 1)[1] for i in self.rig.derived}

    def owed(self):
        return {r["source_id"] for r in self.rig.state.full_rederives_owed()}

    def freshness(self, key):
        r = self.rig.state.db.execute("SELECT last_obs_date FROM series_cursor WHERE source_id=? AND series_key=?",
                                      (SRC, key)).fetchone()
        return r and r[0]


OLD_ROWS = [(k, DAY, 1.0) for k in "ABMZ"]


@pytest.fixture
def src(rig, monkeypatch):  # noqa: F811
    x = Src(rig, monkeypatch)
    assert x.turn(OLD_ROWS) == ("ok", CAT)
    x.cap = 1                                                       # from here on only "A" is reported
    return x


def _with(key, day=DAY, value=5.0):
    return [r for r in OLD_ROWS if r[:2] != (key, day)] + [(key, day, value)]


def test_2_keys_that_were_only_read_again_owe_nothing(src):
    assert src.turn(_with("A", NEXT)) == ("ok", {"A"}), "B, M and Z were dropped, and none of them changed"
    assert not src.owed()


def test_2_a_dropped_public_series_with_a_new_row_gets_its_csv_in_this_pass(src):
    assert src.turn(_with("Z", NEXT)) == ("ok", {"A", "Z"})
    assert not src.owed(), "its CSV is made, so there is no debt"
    assert src.freshness("Z") == "2026-10-01", "the added key is for the CSV step; its freshness row is not blanked"


def test_2_a_dropped_changed_series_without_a_catalogue_id_owes_nothing(src):
    assert src.turn(_with("M", NEXT)) == ("ok", {"A"})
    assert not src.owed()


@pytest.mark.parametrize("status", ["ok", "partial"])
def test_2_a_mixed_pass_makes_the_csv_of_a_revised_series_outside_its_report(src, status):
    src.status = status
    assert src.turn(_with("Z") + [("A", NEXT, 2.0)]) == (status, {"A", "Z"})
    assert not src.owed()


def test_2_more_changed_public_ids_than_the_cap_are_owed(src, monkeypatch):
    monkeypatch.setattr(orchestrate, "CURSOR_CAP", 1)
    assert src.turn(OLD_ROWS + [(k, NEXT, 3.0) for k in "BZ"]) == ("ok", {"A", "B"})
    assert src.owed() == {SRC}


def test_2_the_debt_does_not_come_back_after_its_payment(src, monkeypatch):
    rows = OLD_ROWS + [(k, NEXT, 3.0) for k in "BZ"]
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "CURSOR_CAP", 1)
        src.turn(rows)
    assert src.owed() == {SRC}
    src.rig.state.clear_full_rederive_owed(SRC)
    for value in (7.0, 8.0):
        assert src.turn(rows + [("A", NEXT, value)])[0] == "ok"
        assert not src.owed()


@pytest.mark.parametrize("name", ["not all named", "no merge", "catalogue unreadable", "another key form"])
def test_2_unknown_counts_as_a_debt(src, monkeypatch, name):
    if name == "another key form":
        src.form = lambda k: "T/" + k
        src.grain = lambda k: k if k.startswith("T/") else "not an id: " + k
    elif name == "catalogue unreadable":
        calls = []

        def once(*a):
            calls.append(a)
            if len(calls) == 1:
                raise OSError("planted")
            return src.map(*a)
        monkeypatch.setattr(orchestrate, "_map_changed", once)
    else:
        lie = {"not all named": {"all_named": False}, "no merge": {"merges": 0}}[name]
        real = merge.change_report
        monkeypatch.setattr(orchestrate, "change_report", lambda: {**real(), "added": set(), "revised": set(), **lie})
    src.turn(_with("Z", NEXT))
    assert src.owed() == {SRC}


@pytest.mark.parametrize("key,debt", [("Z", {SRC}), ("M", set())], ids=["public", "no catalogue id"])
def test_2_an_uncut_report_that_lacks_a_named_public_series_is_owed_when_not_all_are_named(src, monkeypatch, key, debt):
    src.cap, real_cursors = 100, C.cursors_from_table
    monkeypatch.setattr(C, "cursors_from_table", lambda *a, **k: {x: d for x, d in real_cursors(*a, **k).items() if x != key})
    real = merge.change_report
    monkeypatch.setattr(orchestrate, "change_report", lambda: {**real(), "all_named": False})
    status, made = src.turn(_with(key, NEXT))
    assert status == "ok" and made == CAT, "the named one gets its CSV now"
    assert src.owed() == debt, "nothing was dropped, but the report is proven incomplete only for a public series"


def test_2_many_changed_store_keys_of_one_reported_table_owe_nothing(src, monkeypatch):
    src.grain = lambda k: "B" if k.startswith("t") else k
    monkeypatch.setattr(orchestrate, "CURSOR_CAP", 2)
    src.cap = 5                                                     # A, B, M, Z and t0 are reported
    status, made = src.turn(OLD_ROWS + [(f"t{i}", NEXT, 1.0) for i in range(9)])
    assert status == "ok" and "B" in made and not src.owed()


def test_2_a_complete_changed_set_is_left_alone(rig, monkeypatch):  # noqa: F811
    monkeypatch.setattr(orchestrate, "_map_changed", lambda s, ch, merge_measured: ([f"{s}:{k}" for k in ch], []))
    s = _Strategy(vintage="v2")

    def run(unit, since=None):
        C.note_cursors_dropped(7)
        return Result(status="ok", obs=9, series_cursors={"A": D}, changed_keys={"A": D})
    s.run = run
    rig.run(strategy=s)
    assert not rig.state.full_rederives_owed()


# ---- 3. last_updated --------------------------------------------------------------------------------------------

OLD, NEW = "2026-11-08T10:00:00+00:00", "2026-12-19T23:03:00+00:00"


def _state(tmp_path):
    st = StateStore(str(tmp_path / "s.db"))
    for sid in ("owes", "clean"):
        st.upsert_unit(sid, "_all", strategy="x", status="no_change", last_success_utc=NEW, last_attempt_utc=NEW)
        st.upsert_source(sid, strategy="x", cadence="weekly", status="ok", last_success_utc=NEW, last_attempt_utc=NEW)
    return st


def _public_dates(st, tmp_path):
    out = str(tmp_path / "sql")
    os.makedirs(out, exist_ok=True)
    files, counts = d1sync.emit_sql(st.path, out, gated=set(), discontinued=set(), data_through=False)
    d1sync.verify_replay(st.path, files, counts, gated=set(), discontinued=set())
    mem = sqlite3.connect(":memory:")
    for f in files:
        with open(f, encoding="utf-8") as fh:
            mem.executescript(fh.read())
    return {t: dict(mem.execute(f"SELECT source_id, last_success_utc FROM {t}")) for t in ("unit_state", "source_state")}


def _owed_row(st):
    return dict(next(iter(st.full_rederives_owed())))


def test_3_last_updated_stands_at_the_first_booking_until_the_debt_is_paid(tmp_path, monkeypatch):
    from updater import state as S
    st = _state(tmp_path)
    monkeypatch.setattr(S, "now_utc", lambda: OLD)
    st.note_full_rederive_owed("owes", note="n")
    monkeypatch.setattr(S, "now_utc", lambda: "2026-12-01T00:00:00+00:00")
    st.note_full_rederive_owed("owes", note="n")                       # booked again: the first date stays
    assert _owed_row(st)["noted_utc"].startswith("2026-12-01"), "noted_utc is still the last booking"
    for t, d in _public_dates(st, tmp_path).items():
        assert d == {"owes": OLD, "clean": NEW}, t
    assert st.db.execute("SELECT last_success_utc FROM unit_state WHERE source_id='owes'").fetchone()[0] == NEW, \
        "state.db keeps the true last success for the due clock and the gate"
    st.clear_full_rederive_owed("owes")
    for t, d in _public_dates(st, tmp_path).items():
        assert d == {"owes": NEW, "clean": NEW}, t
    st.close()


def test_3_a_state_file_from_before_the_column_is_migrated_once(tmp_path):
    p = str(tmp_path / "old.db")
    con = sqlite3.connect(p)
    con.executescript(DDL)
    con.execute("INSERT INTO full_rederive_owed VALUES ('owes','v',?, 'n')", (OLD,))
    con.commit()
    con.close()
    for _ in range(2):
        st = StateStore(p)
        assert _owed_row(st)["first_noted_utc"] == OLD
        st.close()
