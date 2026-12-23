"""bls makes the CSV of every PUBLIC series whose value changed, and never loses one (2026-12-23).

THE FAULT. The changed-series report of a pass holds at most CURSOR_CAP keys. bls filled it survey by survey, so the
CPI, payroll and unemployment series that the library serves were not in it: their CSVs were not made, and the next
quiet pass moved the public last_updated.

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

from tests.test_drain_retry_on_no_change import _Strategy, rig  # noqa: E402,F401 - rig is a fixture
from updater import config, orchestrate  # noqa: E402
from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.strategies.fetchers import _common as C  # noqa: E402
from updater.strategies.fetchers import bls as B  # noqa: E402

N = "2026-11-01"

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


def test_a_new_month_reaches_cpi_although_an_earlier_survey_fills_the_cap(settled):
    settled.publish("ca", {(f"CAUR{i:07d}", 2026, 11): 2.0 for i in range(6)})
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    assert settled.turn() == ("ok", {CPI}), "CORE did not change, and no ca series has a CSV"
    assert settled.store(CPI, N) == 336.04
    assert not settled.rig.state.full_rederives_owed(), "a changed series without a catalogue row is no debt"
    assert settled.turn() == ("no_change", set())


def test_a_revision_without_a_new_row_makes_the_csv(settled):
    settled.publish("ce", {(JOBS, 2026, 9): 159209.0})
    assert settled.turn() == ("ok", {JOBS})
    assert settled.store(JOBS, "2026-09-01") == 159209.0


def test_the_same_values_again_make_nothing(settled):
    settled.publish("cu", {})
    assert settled.turn() == ("no_change", set())
    assert settled.reads == ["cu"], "positive control: the survey was read"


def test_a_lost_csv_step_is_repaired_by_a_later_pass(settled, monkeypatch):
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_derive_changed_csvs", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("planted")))
        assert settled.turn()[1] == set()
    assert settled.form() == "handed"
    assert settled.turn()[1] == {CPI}, "BLS did not move, the store is right, and the CSV is made"
    assert settled.reads == ["cu"], "only the survey that owes is read again"
    assert settled.turn() == ("no_change", set())


def test_an_owed_series_survives_an_outage_of_its_survey(bls):
    bls.down = {"cu"}
    status, made = bls.turn()
    assert (status, made) == ("partial", {JOBS})
    assert bls.form() == "owed"
    bls.down = set()
    assert {CPI, CORE} <= bls.turn()[1]
    assert bls.turn() == ("no_change", set())


def test_a_kill_after_the_merge_owes_every_public_series(settled, monkeypatch):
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


def test_a_catalogued_series_without_any_row_does_not_stay_owed(bls, monkeypatch, capsys):
    monkeypatch.setattr(B, "public_keys", lambda s: PUBLIC | {"CUUR0000GONE"})
    assert bls.turn() == ("ok", PUBLIC)
    assert "CUUR0000GONE" in capsys.readouterr().out
    assert bls.turn() == ("no_change", set())


def test_an_unreadable_catalogue_stops_the_pass_before_a_merge(settled, monkeypatch):
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    monkeypatch.setattr(B, "public_keys", lambda s: (_ for _ in ()).throw(TransientError("planted")))
    assert settled.turn()[0] == "transient_fail"
    assert settled.store(CPI, N) is None


def test_a_catalogue_without_a_bls_row_stops_the_pass_and_keeps_the_debt(bls, tmp_path, monkeypatch):
    bls.down = {"cu"}
    bls.turn()                                               # CPI and CORE stay owed
    with open(bls.mark, encoding="utf-8") as fh:
        before = fh.read()
    bls.down = set()
    root = tmp_path / "empty_catalogue"
    os.makedirs(root / "data")
    con = sqlite3.connect(root / "data" / "catalog.db")
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT)")
    con.execute("INSERT INTO series VALUES ('blsx:NO', 'blsx')")
    con.commit()
    con.close()
    with monkeypatch.context() as m:
        m.setattr(B, "public_keys", C.public_keys)           # the real one
        m.setattr(config, "ROOT", str(root))
        with pytest.raises(TransientError, match="no series of this source"):
            B.update(None, None)
    with open(bls.mark, encoding="utf-8") as fh:
        assert fh.read() == before
    assert {CPI, CORE} <= bls.turn()[1], "the debt is paid when the catalogue is there again"


def test_an_owed_id_that_left_the_catalogue_is_named(bls, monkeypatch, capsys):
    bls.down = {"cu"}
    bls.turn()
    bls.down = set()
    monkeypatch.setattr(B, "public_keys", lambda s: PUBLIC - {CORE})
    assert CPI in bls.turn()[1]
    said = [x for x in capsys.readouterr().out.splitlines() if "no longer in the catalogue" in x]
    assert len(said) == 1 and CORE in said[0] and CPI not in said[0]


def test_a_table_id_is_refused_until_the_code_can_read_it(settled, monkeypatch):
    monkeypatch.setattr(B, "public_keys", lambda s: PUBLIC | {"table:ca#CAU00"})
    with pytest.raises(DefinitiveError, match="table:ca#CAU00"):
        B.update(None, None)


def test_public_keys_reads_the_catalogue_and_fails_closed(tmp_path, monkeypatch):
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
