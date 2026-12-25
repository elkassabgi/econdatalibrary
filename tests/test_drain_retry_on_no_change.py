"""No_change, NOT DUE and BUDGET SKIPPED (G1) sources drain their csv_retry_queue AFTER the unit loop, in
leftover time.

WHAT WAS WRONG. run_once called _drain_csv_retry_queue only inside the CSV phase of a pass that ran update() and
merged (ok/partial, or a transient_fail with a changed set). A source whose vintage probe matched the stored one
(no_change), or that was NOT DUE, kept its parked ids until its upstream next changed: months for a quarterly or
annual publisher. The resumable fetchers hand every key over on their first pass, and on the desktop most of
those ids are budget-deferred into the queue.

WHAT THESE TESTS HOLD (review AR-413, decisions D1-D6), all through the REAL run_once on real registry entries,
with the strategy replaced by a fake:
  (a) after the loop, a probe-matched source and a NOT DUE source both drain: successes are PUT, cleared and
      recorded for the catalog sync; the no_change record and its run row are exactly what the loop wrote
      (last_error kept byte for byte, dur_s untouched, no extra runs row); a `>>> ... (csv retry drain)` /
      `<<< ... took Ns` pair is printed;
  (b) ONE leftover budget for the pass: the run remainder minus the margin; with no time left nothing drains;
      sources go oldest-enqueued first (with the rotation switched off; the rotation and the per-source share
      are tested in test_csv_retry_backlog.py) and a source the budget did not reach is named;
      _CSV_RETRY_CAP holds;
  (c) attempts: a TRIED refailure stays queued with attempts + 1 and enqueued_utc kept; an id the derive budget
      never reached keeps its counter; least-tried ids go first, so a queue whose head always fails reaches its
      tail on the next pass;
  (d) nothing drains for served_by lane, on a cloud runner, on a dry run, after an undeterminable probe, for a
      source that ran update() this pass (its in-loop drain already ran, once), or when another run holds a
      lease - that skip writes no `locked` row; the drain's own lease lives for its budget plus the margin;
  (e) under AQUEDUCT_BACKEND=r2 a file whose local copy is not R2's object holds its ids back: no PUT, still
      queued, attempts unchanged; the same file equal to R2 is derived;
  (f) an error (any BaseException but KeyboardInterrupt/SystemExit) in one source's drain is printed and the
      next source drains; KeyboardInterrupt leaves;
  (g) tools/record_killed_unit.py records nothing for a kill inside the drain.
Nothing goes to the network: the CSV body comes from a stand-in for core.derive_csv's builder, the PUT goes to a
list, R2 is a fake client. No path outside tmp_path is written.
"""
from __future__ import annotations

import hashlib
import os
import sys
import time
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from updater import config, derive, orchestrate  # noqa: E402
from updater.state import StateStore  # noqa: E402
from updater.strategies.base import Result  # noqa: E402

SRC = "cnb"                      # real registry sources with a fetcher module; none of their code is called
SRC2 = "frankfurter"
TOKEN = "handed:imts:2026-10-30T00:00:00Z|planted last_error that a drain must never rewrite"


class _Blob:
    def __init__(self):
        self.keys = []

    def put_atomic(self, key, data, plain=False):
        self.keys.append(key)

    def get(self, key):                                    # pragma: no cover - not csv_merge_served
        return None


class _Strategy:
    """is_due: `due`. detect_change: `vintage` (None = unchanged), with probe token `token` (None = cannot tell).
    run: `result`."""

    def __init__(self, token="v1", result=None, vintage=None, due=True):
        self.token, self.result, self.vintage, self.due = token, result, vintage, due
        self.ran = 0

    def is_due(self, unit, us, **k):
        return self.due

    def detect_change(self, unit, us):
        self._cur = self.token
        return self.vintage

    def run(self, unit, since=None):
        self.ran += 1
        if self.result is None:
            raise AssertionError("no update() expected")
        return self.result


class _Rig:
    def __init__(self, tmp_path, monkeypatch):
        self.tmp, self.mp = tmp_path, monkeypatch
        self.blob = _Blob()
        self.state = StateStore(str(tmp_path / "data" / "_aqueduct" / "state.db"))
        self.fail = set()               # ids whose derive fails
        self.slow = 0.0                 # seconds per derived id
        self.derived = []

        def body(sid):
            self.derived.append(sid)
            if self.slow:
                time.sleep(self.slow)
            if sid in self.fail:
                raise KeyError(f"no store rows for {sid}")
            return f"series_id,obs_date,value\n{sid.split(':', 1)[1]},2026-01-01,1.0\n".encode()
        monkeypatch.setattr(derive, "_series_csv_bytes", body)

    def seed(self, source, ids, when=None):
        self.state.upsert_unit(source, "_all", strategy="extend_by_date", status="ok", upstream_vintage="v1",
                               last_success_utc="2026-10-01T00:00:00Z", last_attempt_utc="2026-10-01T00:00:00Z",
                               last_error=TOKEN)
        if ids:
            self.state.enqueue_csv_retry(source, ids, "derive budget spent — deferred, not failed")
            if when:
                self.state.db.execute("UPDATE csv_retry_queue SET enqueued_utc=? WHERE source_id=?", (when, source))
                self.state.db.commit()

    def run(self, strategy=None, sources=(SRC,), dry=False):
        self.strategy = strategy or _Strategy()
        self.mp.setattr(orchestrate, "get_strategy", lambda name: self.strategy)
        return orchestrate.run_once(sources=list(sources), store=self.state, blob=self.blob, dry=dry)

    def queue(self, source=SRC):
        return {r["series_id"]: r for r in self.state.csv_retries(source)}

    def runs(self, source=SRC):
        return self.state.db.execute("SELECT status, obs, dur_s, note FROM runs WHERE source_id=? ORDER BY id",
                                     (source,)).fetchall()


@pytest.fixture
def rig(tmp_path, monkeypatch):
    for k in ("AQUEDUCT_BACKEND", "AQUEDUCT_LIVE_ONLY", "GITHUB_ACTIONS", "AQUEDUCT_RUN_LOCATION",
              "AQUEDUCT_RUN_BUDGET_MIN", "AQUEDUCT_UNIT_TIMEOUT_MIN", "AQUEDUCT_DERIVE_BUDGET_MIN",
              "AQUEDUCT_RETRY_DRAIN_MARGIN_MIN", "AQUEDUCT_RETRY_DRAIN_MAX_MIN", "AQUEDUCT_RETRY_DRAIN_PER_SOURCE_MIN",
              "ECONDL_DATA"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("AQUEDUCT_DERIVE_WORKERS", "1")
    # the rotation switched off (drain_order's oldest-enqueued list as it is), so a two-source test does not depend
    # on the real date; the rotation and the per-source share have their own tests (test_csv_retry_backlog.py)
    monkeypatch.setattr(orchestrate, "rotate_drain_order", lambda order, day, ring=None: list(order))
    monkeypatch.setattr(orchestrate, "_RUN_DEADLINE_TS", orchestrate._RUN_DEADLINE_TS)   # run_once sets it
    data = tmp_path / "data"
    monkeypatch.setattr(config, "DATA_ROOT", str(data / "clean_full"))
    monkeypatch.setattr(config, "STATE_DIR", str(data / "_aqueduct"))
    monkeypatch.setattr(config, "STATE_DB", str(data / "_aqueduct" / "state.db"))
    os.makedirs(data / "_aqueduct", exist_ok=True)
    r = _Rig(tmp_path, monkeypatch)
    yield r
    r.state.close()


@pytest.fixture
def clock(monkeypatch):
    """A clock that only a planted sleep moves: a full computer cannot spend the drain's few seconds."""
    now = [time.time()]
    start = now[0]
    fake = types.SimpleNamespace(**vars(time))
    fake.time = lambda: now[0]
    fake.monotonic = lambda: now[0] - start
    fake.sleep = lambda seconds: now.__setitem__(0, now[0] + seconds)
    for module in (orchestrate, derive, sys.modules[__name__]):
        monkeypatch.setattr(module, "time", fake)


def _ids(n, source=SRC):
    return [f"{source}:S{i:03d}" for i in range(n)]


def _puts(rig, ids):
    return sorted(k for k in rig.blob.keys if k in {derive.r2_key(s) for s in ids})


# ---- (a) a probe-matched and a NOT DUE source drain after the loop -----------------------------------

def test_a_probe_matched_pass_drains_after_the_loop_and_leaves_its_record_alone(rig, capsys):
    rig.seed(SRC, _ids(3))
    before = rig.state.get_unit(SRC, "_all")
    results = rig.run()
    assert results == [(f"{SRC}/_all", "no_change")], results
    assert _puts(rig, _ids(3)) == sorted(derive.r2_key(s) for s in _ids(3)), "every parked id was derived and PUT"
    assert rig.queue() == {}
    row = rig.state.get_unit(SRC, "_all")
    assert row["status"] == "no_change" and row["upstream_vintage"] == "v1"
    assert row["last_error"] == TOKEN, "the drain never writes last_error (imf_imts_direct settles on it)"
    assert {k: v for k, v in row.items() if not k.endswith("_utc") and k != "status"} == \
           {k: v for k, v in before.items() if not k.endswith("_utc") and k != "status"}
    (status, obs, dur, note), = rig.runs()
    assert (status, obs, dur) == ("no_change", 0, 0.0), "one run row, the loop's own, with no drain time in it"
    assert note.startswith("vintage probe matched stored")
    out = capsys.readouterr().out
    assert f"[orchestrator] >>> {SRC}/_all (csv retry drain)" in out
    assert f"[orchestrator] <<< {SRC}/_all took " in out
    assert "csv retry queue 3 -> attempted 3, cleared 3, still queued 0" in out
    synced = (rig.tmp / "data" / "_aqueduct" / "pending_catalog_sync.txt").read_text().split()
    assert sorted(synced) == _ids(3), "cleared ids are recorded for the D1 catalog sync"
    assert rig.strategy.ran == 0, "no update() on a probe-matched pass"
    assert rig.state.lease_holder(f"{SRC}/_all") is None, "the drain released its lease"


def test_a_not_due_source_drains_too_and_gets_no_state_row_from_it(rig):
    rig.seed(SRC, _ids(2))
    before = rig.state.get_unit(SRC, "_all")
    assert rig.run(strategy=_Strategy(due=False)) == []
    assert rig.queue() == {} and len(_puts(rig, _ids(2))) == 2
    assert rig.state.get_unit(SRC, "_all") == before, "a NOT DUE unit's state is byte-identical after the drain"
    assert rig.runs() == []


def test_an_empty_queue_drains_nothing_and_says_so(rig, capsys):
    rig.seed(SRC, [])
    assert rig.run() == [(f"{SRC}/_all", "no_change")]
    assert rig.derived == [] and rig.blob.keys == []
    out = capsys.readouterr().out
    assert "(csv retry drain)" not in out, "no source is drained"
    assert "csv retry drain after the unit loop: 0 candidates with queued ids (1 " in out, \
        "AR-413 P9: an empty drain is said, not silent"


# ---- (a2) G1: a BUDGET SKIPPED source drains too ------------------------------------------------------

class _NeverProbed(_Strategy):
    def detect_change(self, unit, us):
        raise AssertionError("a budget-skipped unit is never probed")

    def is_due(self, unit, us, **k):
        # The BUDGET SKIP label (_budget_skip_due_label) asks is_due and prints "due unknown" on any error; the
        # loop's own due check is not guarded, so a unit that got past the gate would fail the test here.
        raise AssertionError("a budget-skipped unit never reaches the due check")


def test_g1_budget_skipped_sources_drain_and_keep_their_turn(rig, monkeypatch, capsys):
    """The desktop pass of 2026-11-02 01:07Z had 90 min left and budget-skipped every giant (usda, wid, eia, istat)
    against a 90-min reserve, so the leftover drain never ran for the queues they hold. A unit with no cost on
    record needs 2 x 45 = 90 min; a 60-min run skips both sources (two sources: a single-source dispatch is never
    capped) and the drain then gets min(60 - 15, 45) = 45 min."""
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "60")
    rig.seed(SRC, _ids(2))
    rig.seed(SRC2, _ids(3, SRC2))
    before = {s_: rig.state.get_unit(s_, "_all") for s_ in (SRC, SRC2)}
    assert rig.run(strategy=_NeverProbed(), sources=(SRC, SRC2)) == []
    out = capsys.readouterr().out
    for s_, n in ((SRC, 2), (SRC2, 3)):
        assert f"[orchestrator] BUDGET SKIP {s_}/_all" in out
        assert f"[orchestrator] >>> {s_}/_all (csv retry drain)" in out
        assert rig.queue(s_) == {} and len(_puts(rig, _ids(n, s_))) == n
        assert rig.state.get_unit(s_, "_all") == before[s_], "the drain writes nothing on a budget-skipped unit"
        assert rig.runs(s_) == [], "no run row: the unit is still owed its turn"
        assert rig.state.lease_holder(f"{s_}/_all") is None
    assert "NOT ATTEMPTED this run" in out, "the skip summary is unchanged"


def test_g1_a_budget_skip_with_no_leftover_time_does_not_drain(rig, monkeypatch, capsys):
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "10")              # skipped, and 10 - 15 < the floor
    rig.seed(SRC, _ids(2))
    rig.seed(SRC2, _ids(2, SRC2))
    rig.run(strategy=_NeverProbed(), sources=(SRC, SRC2))
    out = capsys.readouterr().out
    assert f"BUDGET SKIP {SRC}/_all" in out and "no leftover time" in out
    assert rig.derived == [] and len(rig.queue(SRC)) == 2 and len(rig.queue(SRC2)) == 2


def test_g1_a_budget_skipped_unit_beside_one_that_ran_blocks_the_source(rig, monkeypatch, capsys):
    """AR-413 P2: the every-unit rule holds for a budget skip. cnb has two units; the cost on record is per SOURCE,
    so a stand-in cost map answers "never run" (reserve 90 > 60: BUDGET SKIP) for cnb's first unit the loop
    reaches and 1 s (admitted) for the second, which then runs update() and transient-fails. cnb is not drained."""
    import dataclasses
    real_units = orchestrate.registry.all_units

    def units(path=None):
        us = real_units(path)
        base = next(u for u in us if u.source_id == SRC)
        return us + [dataclasses.replace(base, unit_id="part2")]
    monkeypatch.setattr(orchestrate.registry, "all_units", units)

    class _Costs(dict):
        armed = False
        calls = 0

        def get(self, k, d=None):
            if self.armed and k == SRC:
                _Costs.calls += 1
                return None if _Costs.calls == 1 else 1.0
            return super().get(k, d)
    costs = _Costs()
    monkeypatch.setattr(rig.state, "run_cost_estimate", lambda *a, **k: costs)
    real_order = orchestrate.order_units

    def order(us, c, st):
        out = real_order(us, c, st)
        costs.armed = True                          # only the budget gate's lookups see the stand-in answers
        return out
    monkeypatch.setattr(orchestrate, "order_units", order)

    class _Ran(_Strategy):
        def detect_change(self, unit, us):
            self._cur = "v1"
            return "v2"
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "60")
    rig.seed(SRC, _ids(2))
    rig.run(strategy=_Ran(result=Result(status="transient_fail", error="503")), sources=(SRC, SRC2))
    out = capsys.readouterr().out
    assert out.count(f"BUDGET SKIP {SRC}/") == 1, out
    assert rig.strategy.ran >= 1, "the admitted cnb unit ran update()"
    assert rig.derived == [] and len(rig.queue()) == 2, "a source with a unit that ran is not leftover-drained"


def test_g1_a_single_source_dispatch_is_never_budget_skipped(rig, monkeypatch, capsys):
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "60")              # reserve 90 > 60, but one source: never capped
    rig.seed(SRC, _ids(2))
    assert rig.run() == [(f"{SRC}/_all", "no_change")]
    out = capsys.readouterr().out
    assert "[orchestrator] BUDGET SKIP " not in out
    assert rig.queue() == {}, "it drains as a no_change, exactly as before G1"


@pytest.mark.parametrize("kind", ["pending", "broken"])
def test_g1_a_budget_skipped_unit_without_a_working_adapter_is_not_drained(rig, monkeypatch, capsys, kind):
    """AR-413 P3: the budget gate runs before _has_adapter. A skipped unit the loop would call PENDING (no fetcher)
    or BROKEN (fetcher fails at import) blocks its source; the other skipped source still drains."""
    real = orchestrate._has_adapter

    def has(unit):
        if unit.source_id == SRC:
            if kind == "broken":       # the loop's BROKEN branch: _has_adapter raises
                raise ImportError("planted: the adapter fails at import")
            return False               # the loop's PENDING branch
        return real(unit)
    monkeypatch.setattr(orchestrate, "_has_adapter", has)
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "60")
    rig.seed(SRC, _ids(2))
    rig.seed(SRC2, _ids(2, SRC2))
    rig.run(strategy=_NeverProbed(), sources=(SRC, SRC2))
    out = capsys.readouterr().out
    assert f"BUDGET SKIP {SRC}/_all" in out and f"BUDGET SKIP {SRC2}/_all" in out
    assert f">>> {SRC}/_all (csv retry drain)" not in out
    assert not [d for d in rig.derived if d.startswith(SRC + ":")] and len(rig.queue(SRC)) == 2
    assert rig.queue(SRC2) == {}, "the source with a working fetcher still drains (negative control)"
    assert rig.runs(SRC) == [], "nothing recorded for the skipped unit"
    assert f"csv retry drain: {SRC}/_all was BUDGET SKIPPED and has no working adapter" in out


def test_g1_a_budget_skipped_imf_imts_direct_keeps_its_handed_mark(rig, monkeypatch):
    """AR-413 P5: a budget skip writes NOTHING to unit_state, source_state or runs. imf_imts_direct settles its
    handed mark on last_error; a budget skip (and the drain after it) must not touch it."""
    imts = "imf_imts_direct"
    # 50, not 60: imf_imts_direct declares window_stop and reserves its own 55 min, so a 60-min pass admits it;
    # 50 keeps it BUDGET SKIPPED, which is what this test is about.
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "50")
    rig.seed(imts, [f"{imts}:A.B.C.D.E.F"])
    rig.seed(SRC, _ids(1))
    unit_before = rig.state.get_unit(imts, "_all")
    src_rows = lambda: rig.state.db.execute(                          # noqa: E731
        "SELECT * FROM source_state WHERE source_id=?", (imts,)).fetchall()
    src_before = src_rows()
    rig.run(strategy=_NeverProbed(), sources=(imts, SRC))
    assert rig.state.get_unit(imts, "_all") == unit_before
    assert rig.state.get_unit(imts, "_all")["last_error"] == TOKEN, "the handed mark is byte-identical"
    assert src_rows() == src_before and rig.runs(imts) == []
    assert rig.queue(imts) == {}, "not vacuous: imf_imts_direct WAS drained, and its record is still untouched"


# ---- (b) one leftover budget ------------------------------------------------------------------------

def test_no_leftover_time_means_no_drain(rig, monkeypatch, capsys):
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "10")              # 10 min left, margin 15: nothing left
    rig.seed(SRC, _ids(2))
    rig.run()
    assert rig.derived == [] and len(rig.queue()) == 2
    assert "no leftover time" in capsys.readouterr().out


def test_the_margin_is_kept_from_the_remainder(rig, monkeypatch):
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "20")
    monkeypatch.setenv("AQUEDUCT_RETRY_DRAIN_MARGIN_MIN", "15")
    seen = _spy_derive_budget(monkeypatch)
    rig.seed(SRC, _ids(1))
    rig.run()
    assert 4.0 < seen["budget"] <= 5.0, seen       # 20-min run, ~0 spent, 15-min margin


def _spy_derive_budget(monkeypatch):
    """Record the budget_min the drain hands derive_and_put."""
    seen = {}
    real = derive.derive_and_put

    def spy(ids, blob, budget_min=None, **kw):
        seen["budget"] = budget_min
        return real(ids, blob, budget_min=budget_min, **kw)
    monkeypatch.setattr(derive, "derive_and_put", spy)
    return seen


def test_a_2880_minute_run_budget_still_caps_the_drain_and_its_lease(rig, monkeypatch):
    """AR-413 F1: run_local_heavy.ps1 sets AQUEDUCT_RUN_BUDGET_MIN=2880. Remainder minus margin alone gave one drain
    2,865 minutes; the cap is AQUEDUCT_RETRY_DRAIN_MAX_MIN, default 120 (it was the derive budget, 45), and the
    lease follows."""
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "2880")
    # a per-source share above the cap, so the CAP is what binds here (the share: test_csv_retry_backlog.py)
    monkeypatch.setenv("AQUEDUCT_RETRY_DRAIN_PER_SOURCE_MIN", "200")
    seen = _spy_derive_budget(monkeypatch)
    ttls = []
    real = rig.state.claim_lease

    def spy(key, owner, ttl_s=3600):
        ttls.append((key, ttl_s))
        return real(key, owner=owner, ttl_s=ttl_s)
    monkeypatch.setattr(rig.state, "claim_lease", spy)
    rig.seed(SRC, _ids(1))
    rig.run()
    assert 119.0 < seen["budget"] <= 120.0, seen
    drain_ttls = [t for k, t in ttls if k == f"{SRC}/_all"]
    assert drain_ttls and drain_ttls[-1] <= (120 + 15) * 60 + 1, drain_ttls
    monkeypatch.setenv("AQUEDUCT_RETRY_DRAIN_MAX_MIN", "10")
    rig.seed(SRC, _ids(1))
    rig.run()
    assert 9.0 < seen["budget"] <= 10.0, seen
    for bad in ("0", "-5", "nope"):                                   # never "unbounded"
        monkeypatch.setenv("AQUEDUCT_RETRY_DRAIN_MAX_MIN", bad)
        assert orchestrate._drain_max_min() == 120.0, bad
    monkeypatch.delenv("AQUEDUCT_RETRY_DRAIN_MAX_MIN")
    monkeypatch.setenv("AQUEDUCT_DERIVE_BUDGET_MIN", "30")            # no longer tied to the derive budget
    assert orchestrate._drain_max_min() == 120.0


@pytest.mark.parametrize("run_min, want", [(95, 80.0), (100, 85.0), (228, 120.0)])
def test_the_drain_stops_at_remainder_minus_margin_below_the_cap_and_at_the_cap_above(rig, monkeypatch,
                                                                                     run_min, want):
    """The default cap (120) bounds a long window only: a 100-min run leaves 100 - 15 = 85 < 120 and the drain gets
    85 (the margin is kept); a 228-min run (the size of a 2026-11-18 pass) leaves 213 > 120 and the drain gets 120.
    The per-source share is set above both, so the PASS budget is what the derive sees."""
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", str(run_min))
    monkeypatch.setenv("AQUEDUCT_RETRY_DRAIN_PER_SOURCE_MIN", "500")
    seen = _spy_derive_budget(monkeypatch)
    rig.seed(SRC, _ids(1))
    rig.run()
    assert want - 1.0 < seen["budget"] <= want, seen
    # the same rule without the unit loop in front of it
    monkeypatch.setattr(orchestrate, "_RUN_DEADLINE_TS", time.time() + run_min * 60.0)
    assert want - 0.1 < orchestrate._leftover_drain_min() <= want


def test_sources_drain_oldest_enqueued_first_under_one_pass_budget(rig, monkeypatch, capsys):
    # the pass budget is fixed here, not taken from a tight run ceiling: the unit loop before it (registry load,
    # probe) takes seconds on a loaded machine and would eat a ceiling sized to the second
    monkeypatch.setattr(orchestrate, "_leftover_drain_min", lambda: 0.2)   # 12 s of leftover time in all
    monkeypatch.setattr(orchestrate, "_DRAIN_FLOOR_MIN", 0.05)
    rig.slow = 0.1
    rig.seed(SRC, _ids(400), when="2026-10-20T00:00:00Z")            # newer
    rig.seed(SRC2, _ids(3, SRC2), when="2026-09-01T00:00:00Z")       # older: goes first
    for s_ in (SRC, SRC2):                                            # a 1 s cost on record: both units admitted
        rig.state.log_run(s_, "_all", "ok", dur_s=1.0)
    rig.run(sources=(SRC, SRC2))
    out = capsys.readouterr().out
    assert out.index(f">>> {SRC2}/_all (csv retry drain)") < out.index(f">>> {SRC}/_all (csv retry drain)")
    assert rig.queue(SRC2) == {}
    assert 0 < len([s for s in rig.derived if s.startswith(SRC + ":")]) < 400, "the pass budget bounds the second"
    assert len(rig.queue(SRC)) > 0


def test_a_source_the_pass_budget_did_not_reach_is_named(rig, monkeypatch, capsys):
    monkeypatch.setattr(orchestrate, "_leftover_drain_min", lambda: 0.2)
    monkeypatch.setattr(orchestrate, "_DRAIN_FLOOR_MIN", 0.05)
    rig.slow = 0.1
    rig.seed(SRC2, _ids(400, SRC2), when="2026-09-01T00:00:00Z")
    rig.seed(SRC, _ids(2), when="2026-10-20T00:00:00Z")
    for s_ in (SRC, SRC2):
        rig.state.log_run(s_, "_all", "ok", dur_s=1.0)
    rig.run(sources=(SRC, SRC2))
    out = capsys.readouterr().out
    assert "leftover time spent - 1 source(s) not drained this pass: cnb" in out
    assert len(rig.queue(SRC)) == 2


def test_the_per_pass_cap_holds(rig, monkeypatch):
    monkeypatch.setattr(orchestrate, "_CSV_RETRY_CAP", 2)
    rig.seed(SRC, _ids(5))
    rig.run()
    assert len(rig.derived) == 2 and len(rig.queue()) == 3


@pytest.mark.parametrize("fail_all, still", [(False, 3), (True, 5)])
def test_the_printed_still_queued_counts_the_ids_past_the_cap(rig, monkeypatch, capsys, fail_all, still):
    """2026-11-18: eia's drain line read "still queued 0" with 26,717 ids left past the 20,000 cap; the line
    counted only the ids that failed again, the summary (the <<< line) counted the rest too. A queue LARGER than
    the cap: the printed figure is refailed + held back + past the cap, the same number as the summary's."""
    monkeypatch.setattr(orchestrate, "_CSV_RETRY_CAP", 2)
    rig.seed(SRC, _ids(5))
    if fail_all:
        rig.fail = set(_ids(5))
    rig.run()
    assert len(rig.derived) == 2 and len(rig.queue()) == still, "the store agrees with the figure"
    out = capsys.readouterr().out
    cleared = 0 if fail_all else 2
    assert (f"csv retry queue 5 -> attempted 2, cleared {cleared}, still queued {still}, "
            f"3 not attempted (past the cap of 2)") in out, out
    assert f"(csv retry drain: attempted 2, cleared {cleared}, still queued {still})" in out, out


def test_a_queue_within_the_cap_prints_no_past_the_cap_note(rig, capsys):
    rig.seed(SRC, _ids(3))
    rig.fail = {_ids(3)[0]}
    rig.run()
    out = capsys.readouterr().out
    assert "csv retry queue 3 -> attempted 3, cleared 2, still queued 1\n" in out, out
    assert "past the cap" not in out


def test_the_per_pass_cap_holds_when_turns_end_on_time(monkeypatch):
    """AR-285 round 3 (mutant R1): a turn that ends on TIME, not on the cap, sends the source into later rounds.
    Each later turn must get only what is LEFT of the per-pass cap, or the pass tries more than _CSV_RETRY_CAP ids
    of one source. Hermetic: a fake clock, a fake store, and a fake drain that reaches 10 ids per turn and then
    runs out of its share. Cap 25, 1,000 queued: the turns must be given 25, 15, 5 and try 25 ids in all."""
    import time as _time

    class Clock:
        def __init__(self, t):
            self.t = t

        def time(self):
            return self.t

        def __getattr__(self, n):
            return getattr(_time, n)

    class Store:
        def __init__(self, q):
            self.q = q

        def csv_retry_sources(self):
            return dict(self.q)

        def claim_lease(self, key, owner, ttl_s=3600):
            return True

        def release_lease(self, key, owner=None):
            pass

    class Unit:
        def __init__(self, s):
            self.source_id, self.key = s, s + "/_all"

    clock = Clock(20409 * 86400 + 3600.0)
    monkeypatch.setattr(orchestrate, "time", clock)
    monkeypatch.setattr(orchestrate, "_here", lambda: "local")
    monkeypatch.setattr(orchestrate, "_served_by_lane", lambda s: False)
    monkeypatch.setattr(orchestrate, "_leftover_drain_min", lambda: 45.0)
    monkeypatch.setattr(orchestrate, "_drain_margin_min", lambda: 15.0)
    monkeypatch.setattr(orchestrate, "_drain_per_source_min", lambda: 5.0)
    monkeypatch.setattr(orchestrate, "_r2_mirror_gate", lambda sid, d=None, cache=None: None)
    monkeypatch.setattr(orchestrate, "_CSV_RETRY_CAP", 25)
    caps, tried = [], []

    def fake_drain(unit, blob, store, deadline_ts=None, id_gate=None, skip=None, cap=None):
        caps.append(cap)
        eff = orchestrate._CSV_RETRY_CAP if cap is None else max(0, min(int(cap), orchestrate._CSV_RETRY_CAP))
        n = store.q[unit.source_id][0] - len(skip or ())
        k = min(10, eff, n)                    # the turn's TIME runs out after 10 ids, before its cap
        ids = [f"{unit.source_id}:{len(skip or ()) + i}" for i in range(k)]
        assert not set(ids) & set(skip or ()), "no id is tried twice in one pass"
        tried.extend(ids)
        clock.t = deadline_ts                  # the turn used its whole share
        return {"queued": n, "attempted": k, "cleared": 0, "still_queued": n, "held_back": 0, "tried": ids,
                "untried": n - k}

    monkeypatch.setattr(orchestrate, "_drain_csv_retry_queue", fake_drain)
    turns = orchestrate._drain_leftover_retries({"x": [Unit("x")]}, None, Store({"x": (1000, "2026-10-01")}),
                                                route={"x"})
    assert len(turns) >= 2, "the scenario needs later rounds: the first turn ended on time with ids unreached"
    assert len(tried) > 0
    assert len(tried) <= orchestrate._CSV_RETRY_CAP, (caps, len(tried))
    assert caps == [25, 15, 5] and len(tried) == 25, (caps, len(tried))


# ---- (c) attempts -----------------------------------------------------------------------------------

def test_a_tried_refailure_counts_and_keeps_its_age(rig):
    ids = _ids(3)
    rig.seed(SRC, ids)
    rig.fail = {ids[1]}
    q0 = rig.queue()
    rig.run()
    q = rig.queue()
    assert set(q) == {ids[1]}
    assert q[ids[1]]["attempts"] == q0[ids[1]]["attempts"] + 1
    assert q[ids[1]]["enqueued_utc"] == q0[ids[1]]["enqueued_utc"], "the debt keeps its age"
    assert "KeyError" in (q[ids[1]]["last_error"] or "")
    assert rig.state.get_unit(SRC, "_all")["status"] == "no_change", "a refailure never demotes (R359)"
    rig.run()
    assert rig.queue()[ids[1]]["attempts"] == q0[ids[1]]["attempts"] + 2


def test_ids_the_derive_budget_never_reached_keep_their_counter(rig, monkeypatch):
    monkeypatch.setattr(orchestrate, "_leftover_drain_min", lambda: 0.03)  # ~1.8 s of drain
    monkeypatch.setattr(orchestrate, "_DRAIN_FLOOR_MIN", 0.01)
    rig.slow = 0.2
    rig.seed(SRC, _ids(40))
    rig.run()
    q = rig.queue()
    assert 0 < len(rig.derived) < 40, len(rig.derived)
    assert set(q) == set(_ids(40)) - set(rig.derived)
    assert all(r["attempts"] == 1 for r in q.values()), "an id never tried keeps its attempts counter"


def test_a_queue_whose_head_always_fails_reaches_its_tail_next_pass(rig, monkeypatch):
    """AR-413 P10 at small scale: cap 4, 5 queued, the first 4 always fail. The cap is PER PASS across the
    work-conserving rounds (AR-285 F1), so the tail waits for the next pass; there it goes first (ORDER BY attempts)."""
    monkeypatch.setattr(orchestrate, "_CSV_RETRY_CAP", 4)
    ids = _ids(5)
    rig.seed(SRC, ids)
    rig.fail = set(ids[:4])
    q0 = rig.queue()
    rig.run()
    assert ids[4] not in rig.derived, "the per-pass cap holds across rounds"
    assert all(rig.derived.count(s) == 1 for s in ids[:4]), "no id is tried twice in one pass"
    q = rig.queue()
    assert all(q[s]["attempts"] == q0[s]["attempts"] + 1 for s in ids[:4])
    rig.derived.clear()
    rig.run()
    assert ids[4] in rig.derived, "the never-tried tail goes first once the head has refailed"
    assert ids[4] not in rig.queue()


# ---- (d) where nothing drains -----------------------------------------------------------------------

def test_a_served_by_lane_source_does_not_drain(rig):
    assert orchestrate._served_by_lane("statcan")
    ids = _ids(2, "statcan")
    rig.seed("statcan", ids)
    rig.run(sources=("statcan",))
    assert rig.derived == [] and set(rig.queue("statcan")) == set(ids)


def test_a_cloud_runner_does_not_drain(rig, monkeypatch, capsys):
    monkeypatch.setenv("AQUEDUCT_RUN_LOCATION", "cloud")
    rig.seed(SRC, _ids(2))
    rig.run()
    assert rig.derived == [] and all(r["attempts"] == 1 for r in rig.queue().values())
    assert "NOT on a cloud runner" in capsys.readouterr().out


def test_a_dry_run_does_not_drain(rig):
    rig.seed(SRC, _ids(2))
    rig.run(dry=True)
    assert rig.derived == [] and len(rig.queue()) == 2


def test_an_undeterminable_probe_does_not_drain(rig):
    rig.seed(SRC, _ids(2))
    rig.run(strategy=_Strategy(token=None))
    assert rig.derived == [] and len(rig.queue()) == 2


def test_a_source_that_ran_update_drains_once_in_the_loop_not_again(rig):
    rig.seed(SRC, _ids(2))
    rig.fail = {_ids(2)[0]}
    rig.run(strategy=_Strategy(vintage="v2", result=Result(status="partial", obs=1, changed_keys={})))
    assert sorted(rig.derived) == _ids(2), "each queued id tried exactly once: the in-loop drain only"
    assert rig.state.get_unit(SRC, "_all")["status"] == "partial"
    assert rig.queue()[_ids(2)[0]]["attempts"] == 2, "the in-loop drain counts a tried refailure too"


def test_a_source_with_one_quiet_unit_and_one_that_ran_is_not_drained(rig, monkeypatch):
    """A source qualifies only when EVERY unit of it this pass was a no_change, NOT DUE or BUDGET SKIPPED. Here cnb/_all's probe
    matches but a second unit of cnb ran update() (transient_fail): no leftover drain for cnb."""
    import dataclasses
    real_units = orchestrate.registry.all_units

    def units(path=None):
        us = real_units(path)
        base = next(u for u in us if u.source_id == SRC)
        return us + [dataclasses.replace(base, unit_id="part2")]
    monkeypatch.setattr(orchestrate.registry, "all_units", units)

    class _TwoUnits(_Strategy):
        def detect_change(self, unit, us):
            self._cur = "v1"
            return None if unit.unit_id == "_all" else "v2"
    rig.seed(SRC, _ids(2))
    results = rig.run(strategy=_TwoUnits(result=Result(status="transient_fail", error="503")))
    assert sorted(results) == [(f"{SRC}/_all", "no_change"), (f"{SRC}/part2", "transient_fail")], results
    assert rig.derived == [] and len(rig.queue()) == 2


def test_a_plain_transient_fail_does_not_drain(rig):
    rig.seed(SRC, _ids(2))
    rig.run(strategy=_Strategy(vintage="v2", result=Result(status="transient_fail", error="503")))
    assert rig.derived == [] and len(rig.queue()) == 2


def test_a_held_lease_skips_the_source_and_writes_no_locked_row(rig, capsys):
    rig.seed(SRC, _ids(2))
    assert rig.state.claim_lease(f"{SRC}/_all", owner="orch-other", ttl_s=3600)
    assert rig.run() == [(f"{SRC}/_all", "no_change")]
    assert rig.derived == [] and len(rig.queue()) == 2
    assert rig.state.lease_holder(f"{SRC}/_all")["owner"] == "orch-other"
    assert [r[0] for r in rig.runs()] == ["no_change"], "no `locked` row for a drain that could not lease"
    assert "csv retry drain skipped for cnb" in capsys.readouterr().out


def test_the_drain_lease_lives_for_its_budget_plus_the_margin(rig, monkeypatch):
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "40")
    ttls = []
    real = rig.state.claim_lease

    def spy(key, owner, ttl_s=3600):
        ttls.append((key, ttl_s))
        return real(key, owner=owner, ttl_s=ttl_s)
    monkeypatch.setattr(rig.state, "claim_lease", spy)
    rig.seed(SRC, _ids(1))
    rig.run()
    drain_ttls = [t for k, t in ttls if k == f"{SRC}/_all"]
    # min((40-15), the 15-min per-source share) + the 15-min margin
    assert drain_ttls and 24 * 60 < drain_ttls[-1] <= 30 * 60 + 2, drain_ttls


# ---- (e) the mirror check under r2 ------------------------------------------------------------------

class _S3:
    def __init__(self, etag, size, head_s=0.0):
        self.etag, self.size, self.head_s, self.heads, self.gets = etag, size, head_s, [], []

    def head_object(self, Bucket, Key):
        self.heads.append(Key)
        if self.head_s:
            time.sleep(self.head_s)
        return {"ETag": f'"{self.etag}"', "ContentLength": self.size, "LastModified": "2026-10-30T00:00:00Z"}

    def get_object(self, **kw):                                        # what _r2_object_md5 would call
        self.gets.append(kw.get("Key"))
        raise AssertionError("the drain's mirror check read a whole object")


@pytest.fixture
def r2rig(rig, monkeypatch):
    import core.cutover as cutover
    import core.r2_util as r2_util
    from econdl import _resolve
    store = rig.tmp / "data" / "clean_full"
    (store / SRC).mkdir(parents=True)
    f = store / SRC / "cnb.parquet"
    f.write_bytes(b"planted store bytes - the local mirror's copy")
    monkeypatch.setenv("AQUEDUCT_BACKEND", "r2")
    monkeypatch.setenv("ECONDL_DATA", str(store))
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    monkeypatch.setattr(_resolve, "resolve", lambda sid, root=None: types.SimpleNamespace(parquet_path=str(f)))
    md5 = hashlib.md5(f.read_bytes()).hexdigest()                    # noqa: S324
    holder = {}

    def client(write=False, pool=None):
        return holder["s3"]
    monkeypatch.setattr(r2_util, "client", client)
    rig.r2 = (f, md5, holder)
    return rig


def test_a_mirror_behind_r2_holds_its_ids_back(r2rig, capsys):
    f, md5, holder = r2rig.r2
    holder["s3"] = _S3("0" * 32, f.stat().st_size)                   # R2 holds other bytes: the mirror is behind
    r2rig.seed(SRC, _ids(2))
    r2rig.run()
    assert r2rig.blob.keys == [] and r2rig.derived == [], "no PUT from a mirror that is not R2's object"
    q = r2rig.queue()
    assert set(q) == set(_ids(2)) and all(r["attempts"] == 1 for r in q.values())
    out = capsys.readouterr().out
    assert "HOLDS BACK" in out and "cnb.parquet" in out
    assert holder["s3"].heads == ["clean_full/cnb/cnb.parquet"], "one HEAD per file, not per id"


def test_a_mirror_equal_to_r2_derives(r2rig):
    f, md5, holder = r2rig.r2
    holder["s3"] = _S3(md5, f.stat().st_size)
    r2rig.seed(SRC, _ids(2))
    r2rig.run()
    assert len(r2rig.blob.keys) == 2 and r2rig.queue() == {}


class _OwnTurn:
    source_id = key = SRC


def _own_turn(r2rig):
    """The drain as run_once calls it inside a unit's own turn: no gate and no deadline."""
    return orchestrate._drain_csv_retry_queue(_OwnTurn(), r2rig.blob, r2rig.state)


def test_a_units_own_turn_on_the_workstation_makes_no_csv_from_a_file_behind_r2(r2rig, capsys):
    f, md5, holder = r2rig.r2
    holder["s3"] = _S3("0" * 32, f.stat().st_size)
    r2rig.seed(SRC, _ids(2))
    s = _own_turn(r2rig)
    assert r2rig.blob.keys == [] and r2rig.derived == [], "an old local file must not replace a newer public CSV"
    q = r2rig.queue()
    assert set(q) == set(_ids(2)) and all(r["attempts"] == 1 for r in q.values()), "the debt stays on the list"
    assert (s["held_back"], s["still_queued"], s["cleared_ids"]) == (2, 2, [])
    assert "HOLDS BACK" in capsys.readouterr().out


@pytest.mark.parametrize("fault", ["no client", "no answer", "no local file", "no such object"])
def test_a_units_own_turn_that_can_not_compare_keeps_the_debt(r2rig, monkeypatch, fault):
    """What can not be compared is never "equal": nothing is made, and the id stays on the list as it was."""
    import core.r2_util as r2_util
    f, md5, holder = r2rig.r2
    s3 = holder["s3"] = _S3(md5, f.stat().st_size)

    def refuse(*a, **k):
        raise RuntimeError("planted: R2 does not answer")
    if fault == "no client":
        monkeypatch.setattr(r2_util, "client", refuse)
    elif fault == "no answer":
        s3.head_object = refuse
    elif fault == "no local file":
        f.unlink()
    else:
        def none(**k):
            e = RuntimeError("planted: 404")
            e.response = {"Error": {"Code": "404"}, "ResponseMetadata": {"HTTPStatusCode": 404}}
            raise e
        s3.head_object = none
    r2rig.seed(SRC, _ids(2))
    s = _own_turn(r2rig)
    assert r2rig.blob.keys == [] and r2rig.derived == [] and s["held_back"] == 2
    q = r2rig.queue()
    assert set(q) == set(_ids(2)) and all(r["attempts"] == 1 for r in q.values())


def test_a_units_own_turn_on_the_workstation_makes_the_csvs_of_a_file_level_with_r2(r2rig):
    f, md5, holder = r2rig.r2
    holder["s3"] = _S3(md5, f.stat().st_size)
    r2rig.seed(SRC, _ids(2))
    s = _own_turn(r2rig)
    assert len(r2rig.blob.keys) == 2 and r2rig.queue() == {} and sorted(s["cleared_ids"]) == _ids(2)


def test_a_check_that_the_caller_gives_is_not_replaced(r2rig):
    f, md5, holder = r2rig.r2
    holder["s3"] = _S3("0" * 32, f.stat().st_size)                     # the own check would hold both back
    r2rig.seed(SRC, _ids(2))
    orchestrate._drain_csv_retry_queue(_OwnTurn(), r2rig.blob, r2rig.state, id_gate=lambda ids: (ids[:1], ids[1:]))
    assert holder["s3"].heads == [] and set(r2rig.queue()) == {_ids(2)[1]}


def test_the_check_of_a_units_own_turn_has_an_end(r2rig, clock, monkeypatch, capsys):
    f, md5, holder = r2rig.r2
    holder["s3"] = _S3(md5, f.stat().st_size, head_s=orchestrate._IN_TURN_CHECK_S + 1)
    r2rig.seed(SRC, _ids(2))
    _own_turn(r2rig)
    q = r2rig.queue()
    assert set(q) == {_ids(2)[1]} and q[_ids(2)[1]]["attempts"] == 1, "the first is made, the second was not checked"
    assert "time ran out in the mirror check" in capsys.readouterr().out


def test_a_cloud_runner_makes_no_check_in_a_units_own_turn(r2rig, monkeypatch):
    f, md5, holder = r2rig.r2
    holder["s3"] = _S3("0" * 32, f.stat().st_size)
    monkeypatch.setenv("AQUEDUCT_RUN_LOCATION", "cloud")
    r2rig.seed(SRC, _ids(1))
    _own_turn(r2rig)
    assert holder["s3"].heads == [] and len(r2rig.blob.keys) == 1, "a runner has only the files of its own pass"


def test_an_unknown_multipart_layout_is_held_back_without_reading_the_object(r2rig, capsys):
    """AR-413 F2: _compare_one GETs a whole object for an unknown multipart layout (biotrademerch: one 18 GB file).
    The drain's check only HEADs: the file reads unproven, its ids stay queued, and the object is never read."""
    f, md5, holder = r2rig.r2
    holder["s3"] = _S3("ab" * 16 + "-3", f.stat().st_size)          # a 3-part ETag no known layout of this file gives
    r2rig.seed(SRC, _ids(2))
    r2rig.run()
    assert holder["s3"].gets == [], "no GET of a whole object"
    assert r2rig.blob.keys == [] and len(r2rig.queue()) == 2
    assert "HOLDS BACK" in capsys.readouterr().out


def test_the_mirror_check_is_charged_to_the_drain_time(r2rig, monkeypatch, capsys):
    """AR-413 F2: the derive budget is what is left AFTER the check, and the check stops at the drain's end."""
    f, md5, holder = r2rig.r2
    holder["s3"] = _S3(md5, f.stat().st_size, head_s=1.0)
    monkeypatch.setattr(orchestrate, "_leftover_drain_min", lambda: 0.1)     # 6 s for the whole drain
    monkeypatch.setattr(orchestrate, "_DRAIN_FLOOR_MIN", 0.01)
    seen = _spy_derive_budget(monkeypatch)
    r2rig.seed(SRC, _ids(2))
    r2rig.run()
    assert seen["budget"] <= 0.1 - 0.9 / 60, seen                    # the 1 s HEAD came off the derive budget
    # the drain's time runs out INSIDE the check: nothing is derived, and the unchecked ids stay queued
    holder["s3"] = _S3(md5, f.stat().st_size, head_s=7.0)
    r2rig.blob.keys.clear()
    seen.clear()
    r2rig.seed(SRC, _ids(2))
    r2rig.run()
    assert "budget" not in seen and r2rig.blob.keys == [] and len(r2rig.queue()) == 2
    assert all(r["attempts"] == 1 for r in r2rig.queue().values())
    assert "time ran out in the mirror check" in capsys.readouterr().out


def test_no_r2_client_holds_everything_back(r2rig, monkeypatch):
    import core.r2_util as r2_util

    def boom(write=False, pool=None):
        raise RuntimeError("R2 read credentials are not set")
    monkeypatch.setattr(r2_util, "client", boom)
    r2rig.seed(SRC, _ids(2))
    r2rig.run()
    assert r2rig.blob.keys == [] and len(r2rig.queue()) == 2


def test_after_t0_or_local_no_mirror_check_is_made():
    import core.cutover as cutover
    orig = cutover.is_cut_over
    try:
        os.environ["AQUEDUCT_BACKEND"] = "local"
        assert orchestrate._r2_mirror_gate(SRC) is None
        os.environ["AQUEDUCT_BACKEND"] = "r2"
        cutover.is_cut_over = lambda: True
        assert orchestrate._r2_mirror_gate(SRC) is None
        cutover.is_cut_over = lambda: False
        assert orchestrate._r2_mirror_gate(SRC) is not None
    finally:
        cutover.is_cut_over = orig
        os.environ.pop("AQUEDUCT_BACKEND", None)


# ---- (f) errors -------------------------------------------------------------------------------------

class _Odd(BaseException):
    """Not an Exception: a drain must still not end the pass over it."""


@pytest.mark.parametrize("exc", [RuntimeError("drain exploded (test)"), _Odd("odd base exception (test)")])
def test_an_error_in_one_drain_is_printed_and_the_next_source_drains(rig, monkeypatch, capsys, exc):
    rig.seed(SRC, _ids(2), when="2026-09-01T00:00:00Z")              # older: drained (and fails) first
    rig.seed(SRC2, _ids(1, SRC2), when="2026-10-01T00:00:00Z")
    real = orchestrate._drain_csv_retry_queue

    def maybe(unit, blob, store, **kw):
        if unit.source_id == SRC:
            raise exc
        return real(unit, blob, store, **kw)
    monkeypatch.setattr(orchestrate, "_drain_csv_retry_queue", maybe)
    results = rig.run(sources=(SRC, SRC2))
    assert sorted(results) == [(f"{SRC}/_all", "no_change"), (f"{SRC2}/_all", "no_change")]
    assert len(rig.queue(SRC)) == 2 and rig.queue(SRC2) == {}
    assert rig.state.lease_holder(f"{SRC}/_all") is None, "the failed drain released its lease"
    assert rig.state.get_unit(SRC, "_all")["last_error"] == TOKEN
    assert "csv retry drain FAILED for cnb" in capsys.readouterr().out


def test_keyboard_interrupt_in_the_drain_leaves(rig, monkeypatch):
    rig.seed(SRC, _ids(1))

    def stop(*a, **k):
        raise KeyboardInterrupt
    monkeypatch.setattr(orchestrate, "_drain_csv_retry_queue", stop)
    with pytest.raises(KeyboardInterrupt):
        rig.run()


# ---- (g) a kill inside the drain --------------------------------------------------------------------

def test_record_killed_unit_records_nothing_for_a_kill_in_the_drain():
    sys.path.insert(0, os.path.join(ROOT, "tools"))
    import record_killed_unit as rk
    log = "\n".join([
        "[orchestrator] >>> wid/_all (strategy=overwrite_if_changed, cadence=irregular)",
        "[orchestrator] >>> eia/_all (strategy=extend_by_date, cadence=daily)",
        "[orchestrator] <<< eia/_all took 1,200s",
        "[orchestrator] >>> wid/_all (csv retry drain)",
    ])
    assert rk.parse_killed(log, 3000.0) is None
    assert rk.killed_in_drain(log, 3000.0) == ("wid", "_all")
    closed = log + "\n[orchestrator] <<< wid/_all took 600s (csv retry drain: attempted 5, cleared 5, still queued 0)"
    assert rk.parse_killed(closed, 3000.0) is None and rk.killed_in_drain(closed, 3000.0) is None
    unit_kill = "\n".join(["[orchestrator] >>> wid/_all (csv retry drain)", "[orchestrator] <<< wid/_all took 5s",
                           "[orchestrator] >>> eia/_all (strategy=extend_by_date, cadence=daily)"])
    assert rk.parse_killed(unit_kill, 100.0)[:2] == ("eia", "_all"), "a unit kill is still recorded"


# ---- the call sites (D3) ----------------------------------------------------------------------------

def _module_ast():
    import ast
    import inspect
    return ast.parse(inspect.getsource(orchestrate))


def test_every_call_of_the_drain_in_the_module_and_its_gates():
    """_drain_csv_retry_queue is called from exactly two functions: run_once (once, under `not _csv_fence_tripped`,
    inside the CSV gate) and _leftover_turn (once, after the lease claim; _drain_leftover_retries runs each turn
    through it).
    _drain_leftover_retries is called once, from run_once, under `not dry`, after the unit loop."""
    import ast
    tree = _module_ast()
    callers = {}
    for fn in ast.walk(tree):
        if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for n in ast.walk(fn):
                if isinstance(n, ast.Call) and getattr(n.func, "id", None) == "_drain_csv_retry_queue":
                    callers.setdefault(fn.name, []).append(n)
    assert sorted(callers) == ["_leftover_turn", "run_once"], sorted(callers)
    assert all(len(v) == 1 for v in callers.values()), {k: len(v) for k, v in callers.items()}
    fns = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    run_once = fns["run_once"]
    gates = [n for n in ast.walk(run_once) if isinstance(n, ast.If) and ast.unparse(n.test) == "not _csv_fence_tripped"
             and any(c is callers["run_once"][0] for s in n.body for c in ast.walk(s))]
    assert len(gates) == 1
    left = [n for n in ast.walk(run_once) if isinstance(n, ast.Call)
            and getattr(n.func, "id", None) == "_drain_leftover_retries"]
    assert len(left) == 1
    dry_gate = [n for n in run_once.body if isinstance(n, ast.If) and ast.unparse(n.test) == "not dry"
                and any(c is left[0] for s in n.body for c in ast.walk(s))]
    assert len(dry_gate) == 1, "the leftover drain is a top-level `if not dry:` of run_once, after the loop"
    loop = [i for i, n in enumerate(run_once.body) if isinstance(n, ast.For) and ast.unparse(n.target) == "unit"]
    assert len(loop) == 1 and run_once.body.index(dry_gate[0]) == loop[0] + 1, "right after the unit loop"
    src = ast.unparse(fns["_drain_leftover_retries"])
    assert "_here() == 'cloud'" in src and "_served_by_lane" in src
    assert src.count("_leftover_turn(") == 1, "each turn goes through _leftover_turn"
    turn = ast.unparse(fns["_leftover_turn"])
    assert turn.index("store.claim_lease") < turn.index("_drain_csv_retry_queue(")
