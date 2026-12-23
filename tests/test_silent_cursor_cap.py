"""No changed series is dropped in silence, and last_updated does not pass a CSV debt (2026-12-23).

THE FAULT. The changed-series report of a pass holds at most CURSOR_CAP keys. bls filled it survey by survey, so the
CPI, payroll and unemployment series that the library serves were not in it: their CSVs were not made, nothing owed
them, and the next quiet pass moved the public last_updated.

Everything goes through the real run_once, the real merge and a real local store and state store. Replaced: the BLS
network calls (probe and download), the catalogue read, the CSV bytes and the PUT.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from core import sync_state_d1 as d1sync  # noqa: E402
from tests.test_drain_retry_on_no_change import SRC, _Strategy, rig  # noqa: E402,F401 - rig is a fixture
from updater import config, orchestrate  # noqa: E402
from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.state import DDL, StateStore  # noqa: E402
from updater.strategies.base import Result  # noqa: E402
from updater.strategies.fetchers import _common as C  # noqa: E402
from updater.strategies.fetchers import bls as B  # noqa: E402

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


# ---- 2. the orchestrator books the debt -------------------------------------------------------------------------

def _pass(rig, result, drop=0):  # noqa: F811
    s = _Strategy(vintage="v2")

    def run(unit, since=None):
        C.note_cursors_dropped(drop)
        return result
    s.run = run
    ((_unit, status),) = rig.run(strategy=s)
    return status


@pytest.fixture
def mapped(rig, monkeypatch):  # noqa: F811
    monkeypatch.setattr(orchestrate, "_map_changed", lambda s, changed, merge_measured: ([f"{s}:{k}" for k in changed], []))
    return rig


def _owed(rig):  # noqa: F811
    return {r["source_id"]: dict(r) for r in rig.state.full_rederives_owed()}


def test_2_a_dropped_key_books_a_full_rederive(mapped):
    assert _pass(mapped, Result(status="ok", obs=9, series_cursors={"A": D}), drop=7) == "ok"
    assert SRC in _owed(mapped) and "truncated" in _owed(mapped)[SRC]["note"]


def test_2_controls_nothing_dropped_or_a_complete_changed_set_books_nothing(mapped):
    _pass(mapped, Result(status="ok", obs=9, series_cursors={"A": D}))
    assert not _owed(mapped)
    _pass(mapped, Result(status="ok", obs=9, series_cursors={"A": D}, changed_keys={"A": D}), drop=7)
    assert not _owed(mapped), "changed_keys is the complete answer; the cursors are freshness only"


def test_2_the_count_does_not_leak_into_the_next_unit(mapped):
    C.note_cursors_dropped(5)                     # left over from an earlier unit
    _pass(mapped, Result(status="ok", obs=9, series_cursors={"A": D}))
    assert not _owed(mapped)


# ---- 3. bls -----------------------------------------------------------------------------------------------------

CPI, CORE, JOBS = "CUUR0000SA0", "CUUR0000SA0L1E", "CES0000000001"
PUBLIC = {CPI, CORE, JOBS}
HEAD = "series_id\tyear\tperiod\tvalue\tfootnote_codes\n"


class Bls:
    """BLS with three surveys; `ca` (alphabetically first) holds more series than the cap and none is public."""

    def __init__(self, rig, mp):  # noqa: F811
        self.rig, self.mp, self.reads = rig, mp, []
        self.down = set()                                    # surveys whose download fails
        self.data = {(f"CAUR{i:07d}", 2026, 10): 1.0 for i in range(6)}
        self.data.update({(k, 2026, m): 100.0 + m for k in PUBLIC for m in (9, 10)})
        self.ver = {"ca": 1, "cu": 1, "ce": 1}
        self.dir = config.source_dir("bls")
        os.makedirs(self.dir, exist_ok=True)
        self.mark = os.path.join(self.dir, "_owed_keys.json")
        for sv in self.ver:
            rows = sorted(k for k in self.data if k[0][:2].lower() == sv)
            pq.write_table(pa.table({
                "series_id": pa.array([r[0] for r in rows], pa.string()),
                "obs_date": pa.array([dt.date(r[1], r[2], 1) for r in rows], pa.date32()),
                "value": pa.array([self.data[r] for r in rows], pa.float64()),
                "period": pa.array([f"M{r[2]:02d}" for r in rows], pa.string())}), self.file(sv))
        mp.setattr(B, "CURSOR_CAP", 3)
        mp.setattr(B, "public_keys", lambda s: set(PUBLIC))
        mp.setattr(B, "_session", lambda: None)
        mp.setattr(B, "_survey_vintage", lambda s, sv, r=None: (f"v{self.ver[sv]}", [f"{sv}.data.0.Current"], False, False))
        mp.setattr(B, "_download", self._download)
        mp.setattr(orchestrate, "_map_changed", lambda s, changed, merge_measured: ([f"{s}:{k}" for k in changed], []))

    def file(self, sv):
        return os.path.join(self.dir, f"{sv}.parquet")

    def _download(self, sess, sv, f, dest):
        self.reads.append(sv)
        if sv in self.down:
            raise TransientError("planted outage")
        with open(dest, "w", encoding="utf-8") as fh:
            fh.write(HEAD)
            for (k, y, m), v in sorted(self.data.items()):
                if k[:2].lower() == sv:
                    fh.write(f"{k}\t{y}\tM{m:02d}\t{v}\t\n")

    def publish(self, sv, rows):
        self.data.update(rows)
        self.ver[sv] += 1

    def turn(self):
        self.rig.derived.clear()
        self.reads.clear()
        s = _Strategy(vintage="v2")
        s.run = lambda unit, since=None: B.update(unit, since)
        ((_unit, status),) = self.rig.run(strategy=s, sources=("bls",))
        return status, {i.split(":", 1)[1] for i in self.rig.derived}

    def store(self, k, day):
        t = pq.read_table(self.file(B._survey_of(k))).to_pydict()
        return {(a, str(d)): v for a, d, v in zip(t["series_id"], t["obs_date"], t["value"])}.get((k, day))

    def form(self):
        with open(self.mark, encoding="utf-8") as fh:
            return json.load(fh).get("form")


@pytest.fixture
def bls(rig, monkeypatch):  # noqa: F811
    return Bls(rig, monkeypatch)


@pytest.fixture
def settled(bls):
    assert bls.turn() == ("ok", PUBLIC), "the first pass with an absent mark makes every public CSV once"
    assert bls.turn() == ("no_change", set()), "and then nothing is owed"
    assert bls.reads == [], "an unmoved survey without a debt is not read"
    return bls


def test_3_a_new_month_reaches_cpi_although_an_earlier_survey_fills_the_cap(settled):
    settled.publish("ca", {(f"CAUR{i:07d}", 2026, 11): 2.0 for i in range(6)})
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    assert settled.turn() == ("ok", {CPI}), "CORE did not change, and no ca series has a CSV"
    assert settled.store(CPI, N) == 336.04
    assert not _owed(settled.rig), "a dropped series without a catalogue row is no debt"
    assert settled.turn() == ("no_change", set())


def test_3_a_revision_without_a_new_row_makes_the_csv(settled):
    settled.publish("ce", {(JOBS, 2026, 9): 159209.0})
    assert settled.turn() == ("ok", {JOBS})
    assert settled.store(JOBS, "2026-09-01") == 159209.0


def test_3_the_same_values_again_make_nothing(settled):
    settled.publish("cu", {})
    assert settled.turn() == ("no_change", set())
    assert settled.reads == ["cu"], "positive control: the survey was read"


def test_3_a_lost_csv_step_is_repaired_by_a_later_pass(settled, monkeypatch):
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_derive_changed_csvs", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("planted")))
        assert settled.turn()[1] == set()
    assert settled.form() == "handed"
    assert settled.turn()[1] == {CPI}, "BLS did not move, the store is right, and the CSV is made"
    assert settled.reads == ["cu"], "only the survey that owes is read again"
    assert settled.turn() == ("no_change", set())


def test_3_an_owed_series_survives_an_outage_of_its_survey(bls):
    bls.down = {"cu"}
    status, made = bls.turn()
    assert (status, made) == ("partial", {JOBS})
    assert bls.form() == "owed"
    bls.down = set()
    assert {CPI, CORE} <= bls.turn()[1]
    assert bls.turn() == ("no_change", set())


def test_3_a_kill_after_the_merge_owes_every_public_series(settled, monkeypatch):
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    real = B.merge.merge_and_write

    def merge_then_die(*a, **k):
        real(*a, **k)
        raise KeyboardInterrupt
    with monkeypatch.context() as m:
        m.setattr(B.merge, "merge_and_write", merge_then_die)
        with pytest.raises(KeyboardInterrupt):
            B.update(None, None)
    assert settled.form() == "merging"
    assert settled.turn()[1] == PUBLIC


def test_3_a_catalogued_series_without_any_row_does_not_stay_owed(bls, monkeypatch, capsys):
    monkeypatch.setattr(B, "public_keys", lambda s: PUBLIC | {"CUUR0000GONE"})
    assert bls.turn() == ("ok", PUBLIC)
    assert "CUUR0000GONE" in capsys.readouterr().out
    assert bls.turn() == ("no_change", set())


def test_3_an_unreadable_catalogue_stops_the_pass_before_a_merge(settled, monkeypatch):
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    monkeypatch.setattr(B, "public_keys", lambda s: (_ for _ in ()).throw(TransientError("planted")))
    assert settled.turn()[0] == "transient_fail"
    assert settled.store(CPI, N) is None


def test_3_a_table_id_is_refused_until_the_code_can_read_it(settled, monkeypatch):
    monkeypatch.setattr(B, "public_keys", lambda s: PUBLIC | {"table:ca#CAU00"})
    with pytest.raises(DefinitiveError, match="table:ca#CAU00"):
        B.update(None, None)


def test_3_public_keys_reads_the_catalogue_and_fails_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ROOT", str(tmp_path))
    with pytest.raises(TransientError):
        C.public_keys("bls")
    os.makedirs(tmp_path / "data")
    con = sqlite3.connect(tmp_path / "data" / "catalog.db")
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT)")
    con.executemany("INSERT INTO series VALUES (?,?)", [("bls:" + CPI, "bls"), ("blsx:NO", "blsx"), ("bl:NO", "bl")])
    con.commit()
    con.close()
    assert C.public_keys("bls") == {CPI}


# ---- 4. last_updated --------------------------------------------------------------------------------------------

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


def test_4_last_updated_stands_at_the_first_booking_until_the_debt_is_paid(tmp_path, monkeypatch):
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


def test_4_a_state_file_from_before_the_column_is_migrated_once(tmp_path):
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
