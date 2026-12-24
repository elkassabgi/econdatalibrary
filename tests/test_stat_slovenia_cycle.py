"""stat_slovenia: `ok` once every group was worked this cycle, never on a budget-stopped pass (2026-09-23).

Its 40-minute budget stop booked nothing, so a pass that stopped part-way (2026-09-12: after 75 of 146
groups, 71 left; 09-19: after 102, 44 left) would read ok and wait its cadence. Two mis-flagged tables kept the source
partial and hid it (review AR-125). The real update() runs over a real store; SURS is faked.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
import types

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from updater.strategies.fetchers import stat_slovenia as S  # noqa: E402

GROUPS = ("AAA", "BBB", "CCC")
ROWS = {"AAA": 1, "BBB": 2, "CCC": 4}          # distinct sizes, so a miscount shows


class _Deadline:
    def __init__(self, allow):
        self.allow, self.asked = allow, 0

    def spent(self):
        self.asked += 1
        return self.asked > self.allow

    def elapsed_min(self):
        return 40.0


def _wire(monkeypatch, tmp_path, allow, fail=()):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(S, "_out_dir", lambda: str(tmp_path))
    monkeypatch.setattr(S, "RATE", 0)
    (tmp_path / "_catalog.json").write_text(json.dumps([{"id": f"{g}01S.px"} for g in GROUPS]))
    for g in GROUPS:
        p = tmp_path / f"{g}.parquet"
        if not p.exists():
            n = ROWS[g]
            pq.write_table(pa.table({"series_key": [f"SI:{g}01S:X={i}" for i in range(n)],
                                     "obs_date": pa.array([dt.date(2026, 12, 31)] * n),
                                     "value": [1.0] * n}), p)
    monkeypatch.setattr(S, "Deadline", lambda minutes=None: _Deadline(allow))
    asked = []

    def _meta(sess, tid):
        asked.append(tid[:3])
        if tid[:3] in fail:
            raise S.TransientError("pretend SURS timed out")
        # current through the stored frontier: alive, nothing newer, no POST
        return {"title": "t", "variables": [{"code": "X", "values": ["0"]},
                                            {"code": "LETO", "values": ["2026"], "time": True}]}
    monkeypatch.setattr(S, "_get_meta", _meta)
    monkeypatch.setattr(S, "_post_query", lambda *a, **k: pytest.fail("no POST expected"))
    return asked, types.SimpleNamespace(config={}, key="stat_slovenia/_all")


def test_ok_only_on_the_pass_that_completes_the_cycle(monkeypatch, tmp_path):
    runs = []
    for _ in range(4):
        asked, unit = _wire(monkeypatch, tmp_path, allow=1)          # one group per pass
        res = S.update(unit, None)
        runs.append((res.status != "partial", asked))
    assert [r[0] for r in runs] == [False, False, True, False], runs
    assert [r[1] for r in runs] == [["AAA"], ["BBB"], ["CCC"], ["AAA"]], runs


def test_a_budget_stop_books_the_unworked_groups_deferred(monkeypatch, tmp_path):
    asked, unit = _wire(monkeypatch, tmp_path, allow=1)
    res = S.update(unit, None)
    assert res.status == "partial" and "2 deferred" in (res.error or ""), res.error
    assert "BBB: budget" in res.error and "CCC: budget" in res.error


def test_a_group_whose_table_failed_stays_owed(monkeypatch, tmp_path):
    asked, unit = _wire(monkeypatch, tmp_path, allow=99, fail=("BBB",))
    assert S.update(unit, None).status == "partial"
    assert S.RotationCycle(str(tmp_path), list(GROUPS)).unvisited() == ["BBB"]


def test_a_worked_group_is_not_fetched_again_this_cycle(monkeypatch, tmp_path):
    _wire(monkeypatch, tmp_path, allow=1)
    S.update(_wire(monkeypatch, tmp_path, allow=1)[1], None)          # AAA
    asked, unit = _wire(monkeypatch, tmp_path, allow=99)
    res = S.update(unit, None)
    assert "AAA" not in asked and res.status != "partial", (asked, res.status, res.error)


def test_obs_is_the_store_total_on_every_pass(monkeypatch, tmp_path):
    stored = sum(ROWS.values())
    for allow in (0, 1, 1, 99):
        res = S.update(_wire(monkeypatch, tmp_path, allow=allow)[1], None)
        assert res.obs == stored, (allow, res.obs, stored)


def test_one_group_failing_on_every_pass_does_not_freeze_the_others(monkeypatch, tmp_path):
    """Review R1111 P6: CCC failed on every pass, and passes 2 and 3 asked only CCC while every
    other group waited for ever. The quarantine (RotationCycle.QUARANTINE_AFTER) closes over it."""
    asked_per_pass = []
    for _ in range(4):
        asked, unit = _wire(monkeypatch, tmp_path, allow=99, fail=("CCC",))
        res = S.update(unit, None)
        asked_per_pass.append(sorted(set(asked)))
        assert res.status == "partial" and "CCC" in (res.error or ""), "the failure stays loud"
    assert asked_per_pass == [list(GROUPS), ["CCC"], ["CCC"], ["CCC"]], asked_per_pass
    _end_the_rest(tmp_path)
    asked, unit = _wire(monkeypatch, tmp_path, allow=99, fail=("CCC",))
    S.update(unit, None)
    assert sorted(set(asked)) == list(GROUPS), "after SWEEP_DAYS every group is asked again"


def _end_the_rest(tmp_path):
    """Put the start of the rest far back. The file must hold one, or the test proves nothing."""
    p = tmp_path / S.RotationCycle.FILE
    d = json.loads(p.read_text())
    assert d["resting_since"], d
    p.write_text(json.dumps({**d, "resting_since": "2020-01-01T00:00:00Z"}))


def test_negative_control_one_pass_that_reaches_every_group_is_not_partial(monkeypatch, tmp_path):
    asked, unit = _wire(monkeypatch, tmp_path, allow=99)
    res = S.update(unit, None)
    assert res.status != "partial" and asked == list(GROUPS), (res.status, asked)


def test_a_group_that_raises_every_pass_does_not_freeze_the_groups_after_it(monkeypatch, tmp_path):
    """Review R1114: the sweep offset was written AFTER a group's work, so a raising group was
    started first again on every pass and ended it - [AAA,BBB] then [BBB] four times, CCC never."""
    class _Boom(Exception):
        pass
    asked_per_pass = []
    for i in range(5):
        if i == 4:
            _end_the_rest(tmp_path)
        asked, unit = _wire(monkeypatch, tmp_path, allow=99)

        def _meta(sess, tid, _asked=asked):
            _asked.append(tid[:3])
            if tid.startswith("BBB"):
                raise _Boom("pretend a merge guard refused")
            return {"title": "t", "variables": [{"code": "X", "values": ["0"]},
                                                {"code": "LETO", "values": ["2026"], "time": True}]}
        monkeypatch.setattr(S, "_get_meta", _meta)
        with pytest.raises(_Boom):
            S.update(unit, None)
        asked_per_pass.append(sorted(set(asked)))
    assert any("CCC" in a for a in asked_per_pass), asked_per_pass
    assert sum("AAA" in a for a in asked_per_pass[2:]) >= 1, f"AAA refreshed again: {asked_per_pass}"


def test_the_orchestrators_timeout_in_the_offset_write_is_not_swallowed(monkeypatch, tmp_path):
    """Review AR-133: the offset write's broad except swallowed a UnitTimeout landing in it."""
    from updater import orchestrate
    asked, unit = _wire(monkeypatch, tmp_path, allow=99)
    real = S.blob.write_bytes_atomic

    def _write(path, data):
        if path.endswith(S._SWEEP_FILE):
            raise orchestrate.UnitTimeout("pretend the 45-min alarm fired in the offset write")
        return real(path, data)
    monkeypatch.setattr(S.blob, "write_bytes_atomic", _write)
    with pytest.raises(orchestrate.UnitTimeout):
        S.update(unit, None)


def test_after_the_alarm_fired_an_offset_write_error_propagates(monkeypatch, tmp_path):
    """AR-138: once UNIT_TIMEOUT_FIRED is set, any error from the offset write is the timeout."""
    from updater import orchestrate
    asked, unit = _wire(monkeypatch, tmp_path, allow=99)
    real = S.blob.write_bytes_atomic

    def _write(path, data):
        if path.endswith(S._SWEEP_FILE):
            raise OSError("interrupted write")
        return real(path, data)
    monkeypatch.setattr(S.blob, "write_bytes_atomic", _write)
    monkeypatch.setattr(orchestrate, "UNIT_TIMEOUT_FIRED", True)
    with pytest.raises(OSError):
        S.update(unit, None)


def test_an_ordinary_offset_write_error_is_still_ignored(monkeypatch, tmp_path):
    """AR-138 negative control: a lost offset costs one repeated sweep, never the run."""
    asked, unit = _wire(monkeypatch, tmp_path, allow=99)
    real = S.blob.write_bytes_atomic

    def _write(path, data):
        if path.endswith(S._SWEEP_FILE):
            raise OSError("disk hiccup")
        return real(path, data)
    monkeypatch.setattr(S.blob, "write_bytes_atomic", _write)
    assert S.update(unit, None).status != "partial"


def test_a_group_killed_mid_work_counts_as_a_failed_attempt(monkeypatch, tmp_path):
    """AR-127 P5: a raise or kill inside a group never reached visit(); begin() marks it in flight."""
    asked, unit = _wire(monkeypatch, tmp_path, allow=99)

    class _Kill(BaseException):
        pass

    def _meta(sess, tid):
        if tid.startswith("BBB"):
            raise _Kill()
        return {"title": "t", "variables": [{"code": "X", "values": ["0"]},
                                            {"code": "LETO", "values": ["2026"], "time": True}]}
    monkeypatch.setattr(S, "_get_meta", _meta)
    with pytest.raises(_Kill):
        S.update(unit, None)
    assert S.RotationCycle(str(tmp_path), list(GROUPS)).failing == {"BBB": 1}
