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

from updater import ask_again, config, orchestrate, registry  # noqa: E402
from updater.state import StateStore  # noqa: E402
from updater.strategies import (base, bulk_snapshot_if_changed as S5, extend_by_date as S2,  # noqa: E402
                                overwrite_if_changed as S1)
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
    monkeypatch.setattr(ask_again, "NEEDS_COPY", frozenset())     # the hold has its own tests below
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


@pytest.mark.parametrize("token,word", [(None, "gave no release token"), (RuntimeError("https://x.org/?key=1"), "error RuntimeError")])
def test_a_question_without_an_answer_is_named_after_three_days_and_until_the_answer(rig, monkeypatch, token, word):
    f, day = Fake(token), [0]
    monkeypatch.setattr(orchestrate, "now_utc", lambda: (NOW + dt.timedelta(days=day[0])).isoformat())

    def lines(d):
        day[0] = d
        rig.tick(f)
        return "\n".join(ask_again.ask_again_lines(rig.store.db, NOW + dt.timedelta(days=d)))
    rig.seed("rel:A")
    assert lines(0) == lines(2) == ""
    text = lines(3)
    assert f"{SID} (since 2026-12-23: " in text and word in text and "key" not in text
    assert f"{SID} (since 2026-12-23: " in lines(9)
    f.token = "rel:A"
    assert lines(10) == "", "it answered"
    f.token = token
    assert lines(20) == "" and "since 2027-01-12" in lines(23), "a new row of silence starts at zero"


def test_a_dry_run_and_a_failed_note_change_nothing(rig, monkeypatch, capsys):
    rig.seed("rel:A")
    rig.tick(Fake(None), dry=True)
    assert rig.store.db.execute("SELECT COUNT(*) FROM ask_again_check").fetchone()[0] == 0
    monkeypatch.setattr(ask_again, "note_question", lambda *a: 1 / 0)
    rig.tick(Fake(None))
    assert "its note was not kept (ZeroDivisionError)" in capsys.readouterr().out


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


@pytest.mark.parametrize("mod,cls", [(S1, S1.OverwriteIfChanged), (S2, S2.ExtendByDate), (S5, S5.BulkSnapshotIfChanged)],
                         ids=["S1", "S2", "S5"])
@pytest.mark.parametrize("cadence,days,want", [
    ("annual", 7, "moved"), ("annual", 6, "off"), ("quarterly", 7, "moved"), ("quarterly", 6, "off"),
    ("monthly", 3, "moved"), ("monthly", 2, "off"), ("weekly", 20, "off"), ("daily", 20, "off")])
def test_the_question_is_asked_every_7_days_and_for_a_monthly_unit_every_3(monkeypatch, mod, cls, cadence, days, want):
    monkeypatch.setattr(mod, "get_fetcher", lambda sid: Fake("rel:B"))
    us = {"upstream_vintage": "rel:A", "last_success_utc": _ago(20), "last_attempt_utc": _ago(days)}
    assert cls().release_check(Unit("x", "_all", "s", cadence=cadence), us, NOW)[0] == want


def test_the_admitted_units():
    """An admission is a reviewed change: the probe must be keyless and must read the file(s) that update() fetches."""
    import pathlib
    d = pathlib.Path(ROOT) / "updater" / "strategies" / "fetchers"
    got = {p.stem for p in d.glob("*.py") if "\nRELEASE_CHECK = True" in p.read_text(encoding="utf-8")}
    assert got == {"wgi", "fdic", "worldbank_wdi"} | {f"fao_{s}" for s in ("ep", "fo", "ga", "gb", "ge", "gf", "gn", "gr", "gt", "gy",
                                                  "ic", "oa", "qa", "qcl", "ql", "qp", "rp")}
    reg = {e["source_id"]: e for e in registry.load()["sources"]}
    assert all(reg[s]["cadence"] in base.RELEASE_CHECK_DAYS for s in got)


# ---- held until a proved copy of the store file exists (ask_again.NEEDS_COPY)
HELD = {"wgi", "etr", "ppi"} | {f"fao_{s}" for s in ("ep", "fo", "ga", "gb", "ge", "gf", "gn", "gr", "gt", "gy", "ic", "oa", "qa", "qcl", "ql",
                                       "qp", "rp", "et", "pp")}
REAL_NEEDS_COPY = ask_again.NEEDS_COPY


def test_the_list_of_units_without_a_copy():
    """A name goes out when a proved copy of its store file exists, and then out of here too."""
    assert REAL_NEEDS_COPY == HELD and len(HELD) == 22
    reg = {e["source_id"]: e for e in registry.load()["sources"]}
    assert all(reg[s]["cadence"] in ask_again.WAIT_DAYS for s in HELD)


def test_a_held_unit_is_not_looked_at_and_its_row_does_not_move(rig, monkeypatch):
    monkeypatch.setattr(ask_again, "NEEDS_COPY", REAL_NEEDS_COPY)
    f = Fake("rel:B")
    rig.seed("rel:A")
    before, runs = rig.row(), rig.runs()
    rig.tick(f)
    assert (f.probes, f.fetches) == (0, 0) and rig.row() == before and rig.runs() == runs


def test_a_held_unit_is_in_the_mail_with_its_reason_and_the_other_rule_does_not_start_it(rig, monkeypatch):
    """Quiet, cheap and long not asked: without the hold ask_again would start an ordinary pass of it."""
    f = Fake(None)
    monkeypatch.setattr(ask_again, "NEEDS_COPY", REAL_NEEDS_COPY)
    rig.seed("rel:A")
    rig.store.upsert_unit(SID, "_all", status="no_change")
    rig.store.log_run(SID, "_all", "no_change", obs=0, dur_s=5.0)
    rig.tick(f)
    assert f.fetches == 0
    got = rig.store.db.execute("SELECT verdict, why_not FROM ask_again_check WHERE source_id='wgi'").fetchall()
    assert [tuple(r) for r in got] == [("held", "its store file has no proved copy yet")]
    text = "\n".join(ask_again.ask_again_lines(rig.store.db, NOW))
    assert "its store file has no proved copy yet: wgi (not before 2027-06-" in text


def test_a_held_unit_takes_no_place_of_the_three(rig, monkeypatch):
    many = [e["source_id"] for e in registry.load()["sources"]
            if e.get("live") and e["source_id"].startswith("fao_") and e["source_id"] in HELD][:5]
    monkeypatch.setattr(ask_again, "NEEDS_COPY", frozenset(many[:2]))
    for s in many:
        rig.seed("rel:A", source=s)
    f = Fake("rel:B")
    rig.tick(f, sources=many)
    assert f.fetches == 3
    assert [rig.row(s)["last_attempt_utc"] == _ago(149) for s in many] == [True, True, False, False, False]


# ---- the date-tail strategy: a question for a unit that always fetches its tail
def test_an_admitted_date_tail_unit_stores_the_release_that_it_read_before_the_pull(monkeypatch):
    f = Fake("rel:B")
    monkeypatch.setattr(S2, "get_fetcher", lambda sid: f)
    pull = f.update
    f.update = lambda unit, since: (setattr(f, "token", "rel:C"), pull(unit, since))[1]    # a release during the pull
    s, u = S2.ExtendByDate(), Unit("x", "_all", "extend_by_date", cadence="quarterly")
    assert s.detect_change(u, {}) == "date-tail"
    assert s.run(u, None).new_vintage.split(STAMP_SEP)[0] == "rel:B"


def test_a_date_tail_unit_without_a_question_and_a_question_that_fails_change_nothing(monkeypatch):
    u = Unit("x", "_all", "extend_by_date", cadence="quarterly")
    for f, probes in ((Fake("rel:B", admitted=False), 0), (Fake(RuntimeError("down")), 1)):
        monkeypatch.setattr(S2, "get_fetcher", lambda sid, f=f: f)
        r = S2.ExtendByDate().run(u, None)
        assert (r.new_vintage, r.status, f.probes, f.fetches) == (DATE_TAIL, "ok", probes, 1)


class _Answer:
    def __init__(self, code, body):
        self.status_code, self.body = code, body

    def json(self):
        return self.body


def _quarters(**n):
    return {"data": [{"data": {"REPDTE": q[1:], "count": c}} for q, c in n.items()]}


@pytest.mark.parametrize("code,body,want", [
    (200, _quarters(q20260930=4284, q20260630=4314, q20260331=4353), "REPDTE:20260930"),
    (200, _quarters(q20260630=4314, q20260930=4284), "REPDTE:20260930"),
    (200, _quarters(q20260930=300, q20260630=4314), None),            # the first banks of a quarter only
    (200, _quarters(q20260930=3882, q20260630=4314), None), (200, _quarters(q20260930=3883, q20260630=4314), "REPDTE:20260930"),
    (200, _quarters(q20260930=4284), None), (200, {"errors": []}, None), (503, {}, None)])
def test_the_question_of_fdic(monkeypatch, code, body, want):
    from updater.strategies.fetchers import fdic
    monkeypatch.setattr(fdic.requests, "get", lambda url, **kw: _Answer(code, body))
    assert fdic.current_vintage(None) == want


@pytest.mark.parametrize("answer,want", [
    ([{"total": 1}, [{"id": "2", "lastupdated": "2026-12-16"}]], "WDI:2026-12-16"), ("transient", None), (None, None),
    ([{"message": []}], None), ([{}, [{"id": "2", "lastupdated": ""}]], None)])
def test_the_question_of_worldbank_wdi(monkeypatch, answer, want):
    from updater.strategies.fetchers import worldbank_wdi
    monkeypatch.setattr(worldbank_wdi, "_get_json", lambda url, params: answer)
    assert worldbank_wdi.current_vintage(None) == want
