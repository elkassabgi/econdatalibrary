"""The release check (strategies/base.py RELEASE_CHECK, orchestrate._release_check), 2026-12-23.

WHY. WGI released on 2026-09-25 and FAO's Forestry data on 2026-12-21. Both units are annual, so both were next due in
mid-2027. An admitted annual unit now has its cheap probe read about once a week; a new release makes it due. The
rules: the check only ADDS passes (the regular annual pass always downloads), it never ends a run, it is no success,
and it starts at most RELEASE_CHECK_MAX_PER_PASS downloads in one pass. Hermetic: fake fetchers, a temp state.db."""
from __future__ import annotations

import datetime as dt
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import config, orchestrate, registry  # noqa: E402
from updater.state import StateStore  # noqa: E402
from updater.strategies import base, bulk_snapshot_if_changed as S5, overwrite_if_changed as S1  # noqa: E402
from updater.strategies.base import DATE_TAIL, STAMP_SEP, Unit  # noqa: E402
from updater.strategies.fetchers._common import Tally, finalize  # noqa: E402

NOW = dt.datetime(2026, 12, 23, 12, 0, tzinfo=dt.timezone.utc)
SID = "wgi"


def _ago(days):
    return (NOW - dt.timedelta(days=days)).isoformat()


class Fake:
    """A fetcher that counts its probes and its fetches."""

    def __init__(self, token, admitted=True):
        self.token, self.probes, self.fetches = token, 0, 0
        if admitted:
            self.RELEASE_CHECK = True

    def current_vintage(self, unit):
        self.probes += 1
        if isinstance(self.token, Exception):
            raise self.token
        return self.token

    def update(self, unit, since):
        self.fetches += 1
        t = Tally()
        t.added_unit(5, "x")
        return finalize(t, 5, "2025-12-31", source="fake", series_cursors={"k": "2025-12-31"})


@pytest.fixture
def rig(tmp_path, monkeypatch):
    for k in ("AQUEDUCT_BACKEND", "AQUEDUCT_LIVE_ONLY", "GITHUB_ACTIONS", "AQUEDUCT_RUN_LOCATION",
              "AQUEDUCT_RUN_BUDGET_MIN", "AQUEDUCT_UNIT_TIMEOUT_MIN", "AQUEDUCT_DERIVE_BUDGET_MIN", "ECONDL_DATA"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(orchestrate, "_RUN_DEADLINE_TS", orchestrate._RUN_DEADLINE_TS)
    data = tmp_path / "data"
    monkeypatch.setattr(config, "DATA_ROOT", str(data / "clean_full"))
    monkeypatch.setattr(config, "STATE_DIR", str(data / "_aqueduct"))
    monkeypatch.setattr(config, "STATE_DB", str(data / "_aqueduct" / "state.db"))
    os.makedirs(data / "_aqueduct", exist_ok=True)
    st = StateStore(str(data / "_aqueduct" / "state.db"))
    monkeypatch.setattr(orchestrate, "_derive_changed_csvs", lambda unit, res, blob, store: ([], None, [], {}))
    monkeypatch.setattr(orchestrate, "now_utc", lambda: NOW.isoformat())
    monkeypatch.setattr(base, "_today", lambda: NOW.date())

    class R:
        store = st

        @staticmethod
        def seed(vintage, success=149, attempt=149, source=SID):
            st.upsert_unit(source, "_all", strategy="overwrite_if_changed", status="ok", upstream_vintage=vintage,
                           last_success_utc=_ago(success), last_attempt_utc=_ago(attempt))

        @staticmethod
        def tick(fake, sources=(SID,), **kw):
            monkeypatch.setattr(S1, "get_fetcher", lambda sid: fake)
            return orchestrate.run_once(sources=list(sources), store=st, blob=None, **{"dry": False, **kw})

        @staticmethod
        def row(source=SID):
            return st.get_unit(source, "_all")

        @staticmethod
        def runs():
            return st.db.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
    yield R
    st.close()


def test_a_new_release_is_fetched_long_before_the_annual_date_and_its_token_is_stored(rig):
    f = Fake("rel:B")
    rig.seed("rel:A" + STAMP_SEP + "2026-07-27")
    rig.tick(f)
    assert f.fetches == 1
    assert rig.row()["upstream_vintage"] == "rel:B" + STAMP_SEP + "2026-12-23"


def test_the_placeholder_of_a_unit_that_was_never_checked_reads_as_a_new_release(rig):
    f = Fake("rel:A")
    rig.seed(DATE_TAIL)
    rig.tick(f)
    assert f.fetches == 1


def test_the_same_release_is_not_fetched_and_only_the_time_of_the_look_moves(rig, capsys):
    f = Fake("rel:A")
    rig.seed("rel:A" + STAMP_SEP + "2026-07-27")
    before, runs = rig.row(), rig.runs()
    rig.tick(f)
    after = rig.row()
    assert (f.probes, f.fetches) == (1, 0)
    assert after["last_attempt_utc"] == NOW.isoformat()
    assert {k: v for k, v in after.items() if k != "last_attempt_utc"} == \
           {k: v for k, v in before.items() if k != "last_attempt_utc"}, "a look is no success"
    assert rig.runs() == runs
    assert "RELEASE CHECK wgi/_all - same" in capsys.readouterr().out


def test_the_look_is_weekly(rig):
    f = Fake("rel:B")
    rig.seed("rel:A", attempt=5)
    rig.tick(f)
    assert (f.probes, f.fetches) == (0, 0)
    rig.seed("rel:A", attempt=7)
    rig.tick(f)
    assert f.fetches == 1


def test_a_fetcher_that_is_not_admitted_is_not_looked_at(rig):
    f = Fake("rel:B", admitted=False)
    rig.seed("rel:A")
    rig.tick(f)
    assert (f.probes, f.fetches) == (0, 0)


@pytest.mark.parametrize("token", [None, DATE_TAIL, "999995"], ids=["none", "placeholder", "a-byte-count"])
def test_a_probe_that_cannot_tell_starts_nothing_and_claims_no_look(rig, token, capsys):
    f = Fake(token)
    rig.seed("rel:A")
    before = rig.row()
    rig.tick(f)
    assert f.fetches == 0 and rig.row() == before
    assert "unknown" in capsys.readouterr().out


def test_an_error_in_the_probe_never_ends_the_run(rig, capsys):
    f = Fake(RuntimeError("boom"))
    rig.seed("rel:A")
    before = rig.row()
    rig.tick(f)
    assert f.fetches == 0 and rig.row() == before
    assert "error RuntimeError" in capsys.readouterr().out


def test_the_regular_annual_pass_downloads_although_the_token_is_equal(rig):
    """The backstop: a probe that misses a release must leave the unit where it was before the check existed."""
    f = Fake("rel:A")
    rig.seed("rel:A" + STAMP_SEP + "2026-01-20", success=337, attempt=3)
    rig.tick(f)
    assert f.fetches == 1


def test_a_dry_run_writes_nothing(rig):
    f = Fake("rel:A")
    rig.seed("rel:A")
    before = rig.row()
    rig.tick(f, dry=True)
    assert rig.row() == before


def test_at_most_three_downloads_are_started_by_the_check_in_one_pass(rig, capsys):
    many = [e["source_id"] for e in registry.load()["sources"]
            if e.get("live") and e["source_id"].startswith("fao_")][:5]
    assert len(many) == 5
    for s in many:
        rig.seed("rel:A", source=s)
    f = Fake("rel:B")
    rig.tick(f, sources=many)
    assert orchestrate.RELEASE_CHECK_MAX_PER_PASS == 3 and f.fetches == 3
    assert capsys.readouterr().out.count("held: 3 such fetches") == 2


@pytest.mark.parametrize("mod,cls", [(S1, S1.OverwriteIfChanged), (S5, S5.BulkSnapshotIfChanged)], ids=["S1", "S5"])
@pytest.mark.parametrize("cadence,want", [("annual", "moved"), ("monthly", "off"), ("weekly", "off")])
def test_only_annual_units_are_checked(monkeypatch, mod, cls, cadence, want):
    monkeypatch.setattr(mod, "get_fetcher", lambda sid: Fake("rel:B"))
    us = {"upstream_vintage": "rel:A", "last_success_utc": _ago(20), "last_attempt_utc": _ago(20)}
    assert cls().release_check(Unit("x", "_all", "s", cadence=cadence), us, NOW)[0] == want


def test_the_admitted_units():
    """An admission is a reviewed change: the probe must be keyless and must read the file(s) that update() fetches."""
    import pathlib
    d = pathlib.Path(ROOT) / "updater" / "strategies" / "fetchers"
    got = {p.stem for p in d.glob("*.py") if "\nRELEASE_CHECK = True" in p.read_text(encoding="utf-8")}
    assert got == {"wgi"} | {f"fao_{s}" for s in ("ep", "fo", "ga", "gb", "ge", "gf", "gn", "gr", "gt", "gy",
                                                  "ic", "oa", "qa", "qcl", "ql", "qp", "rp")}
    reg = {e["source_id"]: e for e in registry.load()["sources"]}
    assert all(reg[s]["cadence"] == base.RELEASE_CHECK_CADENCE for s in got)
