"""Discriminating tests for the ONE-ceiling fix (run 31466202723, R414 rule).

Three consecutive daily runs were step-killed because each phase was bounded
alone but the phases' SUM crossed the step timeout. The fix has two mechanical
parts, and each gets BOTH directions tested (a guard that only proves it blocks
can have been wired to block everything — R414):

  1. the unit start-gate looks ahead a worst case of 2x the per-unit SIGALRM;
  2. every derive call's budget is capped by the ceiling's remainder, with a
     floor above zero because derive.py treats budget_min=0 as UNBOUNDED.
"""
import time

import pytest

from updater import orchestrate


@pytest.fixture(autouse=True)
def _restore_deadline():
    prev = orchestrate._RUN_DEADLINE_TS
    yield
    orchestrate._RUN_DEADLINE_TS = prev


def _gate_would_skip(deadline_ts: float) -> bool:
    """The exact expression the unit loop evaluates before starting a unit."""
    return time.time() + 2 * orchestrate._unit_timeout_min() * 60.0 > deadline_ts


def test_gate_skips_when_worst_case_crosses_ceiling(monkeypatch):
    monkeypatch.delenv("AQUEDUCT_UNIT_TIMEOUT_MIN", raising=False)  # default 45
    # 80 minutes left < 2x45 worst case -> must refuse to start (worldbank_esg
    # entered minute 207 of a 240 gate and ran 78 min into the step kill).
    assert _gate_would_skip(time.time() + 80 * 60)


def test_gate_allows_when_worst_case_fits(monkeypatch):
    monkeypatch.delenv("AQUEDUCT_UNIT_TIMEOUT_MIN", raising=False)
    # 100 minutes left > 90 worst case -> must start (a gate that refuses
    # everything is the R414 failure in the other direction).
    assert not _gate_would_skip(time.time() + 100 * 60)


def test_derive_budget_capped_by_remainder(monkeypatch):
    monkeypatch.setenv("AQUEDUCT_DERIVE_BUDGET_MIN", "45")
    orchestrate._RUN_DEADLINE_TS = time.time() + 10 * 60   # 10 min left
    kw = orchestrate._capped_derive_budget()
    assert 9.0 < kw["budget_min"] <= 10.0                   # remainder wins over 45


def test_derive_budget_env_wins_when_remainder_large(monkeypatch):
    monkeypatch.setenv("AQUEDUCT_DERIVE_BUDGET_MIN", "45")
    orchestrate._RUN_DEADLINE_TS = time.time() + 200 * 60
    assert orchestrate._capped_derive_budget()["budget_min"] == pytest.approx(45.0)


def test_derive_budget_floor_never_unbounds(monkeypatch):
    # THE TRAP: derive.py treats budget_min=0 as 'disabled' (unbounded). At or
    # past the ceiling the cap must clamp to a tiny positive value that defers
    # everything — never to the 0 that would unbound the derive.
    monkeypatch.setenv("AQUEDUCT_DERIVE_BUDGET_MIN", "45")
    orchestrate._RUN_DEADLINE_TS = time.time() - 60        # ceiling already passed
    b = orchestrate._capped_derive_budget()["budget_min"]
    assert b > 0 and b <= 0.05 + 1e-9


def test_no_ceiling_means_env_path(monkeypatch):
    orchestrate._RUN_DEADLINE_TS = None
    assert orchestrate._capped_derive_budget() == {}


# ---- the CSV-phase fence (review R1144, "Outside this branch") -------------------------------------
# `(_remaining_run_min() or 60.0)` read a remainder of 0.0 (the ceiling has PASSED) as falsy and armed
# the full 60-minute fence - enough to carry the run into the step kill the fence exists to prevent.

def test_csv_fence_past_the_ceiling_is_the_one_minute_floor():
    orchestrate._RUN_DEADLINE_TS = time.time() - 60        # ceiling passed: _remaining_run_min() == 0.0
    assert orchestrate._remaining_run_min() == 0.0
    assert orchestrate._csv_fence_min() == 1.0


def test_csv_fence_with_no_ceiling_is_sixty():
    orchestrate._RUN_DEADLINE_TS = None                     # AQUEDUCT_RUN_BUDGET_MIN <= 0: unknown
    assert orchestrate._remaining_run_min() is None
    assert orchestrate._csv_fence_min() == 60.0


def test_csv_fence_is_the_remainder_plus_grace_inside_the_cap():
    orchestrate._RUN_DEADLINE_TS = time.time() + 10 * 60
    assert 11.9 < orchestrate._csv_fence_min() <= 12.0      # 10 min left + 2 grace
    orchestrate._RUN_DEADLINE_TS = time.time() + 200 * 60
    assert orchestrate._csv_fence_min() == 60.0             # capped
    orchestrate._RUN_DEADLINE_TS = time.time() + 3          # a few seconds left: still graced, not floored
    assert 2.0 <= orchestrate._csv_fence_min() < 2.1


def _bindings(fn, name):
    """Every node inside `fn` that BINDS `name`: plain, augmented, annotated, tuple/list/starred unpacking, for
    and comprehension targets, walrus, with ... as, except ... as, import as. (R1245: the first pin read only
    `name = value` and four ordinary rebindings fooled it.)"""
    import ast

    def binds(target):
        return any(isinstance(n, ast.Name) and n.id == name and isinstance(n.ctx, ast.Store) for n in ast.walk(target))
    out = []
    for node in ast.walk(fn):
        if isinstance(node, ast.Assign) and any(binds(t) for t in node.targets):
            out.append(node)
        elif isinstance(node, (ast.AugAssign, ast.AnnAssign, ast.For, ast.AsyncFor, ast.comprehension)) \
                and binds(node.target):
            out.append(node)
        elif isinstance(node, ast.NamedExpr) and node.target.id == name:
            out.append(node)
        elif isinstance(node, (ast.With, ast.AsyncWith)) and any(
                i.optional_vars is not None and binds(i.optional_vars) for i in node.items):
            out.append(node)
        elif isinstance(node, ast.ExceptHandler) and node.name == name:
            out.append(node)
        elif isinstance(node, (ast.Import, ast.ImportFrom)) and any(
                (a.asname or a.name) == name for a in node.names):
            out.append(node)
    return out


def _run_once_ast():
    import ast
    import inspect
    tree = ast.parse(inspect.getsource(orchestrate))
    fns = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "run_once"]
    assert len(fns) == 1
    return fns[0]


def test_the_csv_phase_arms_its_fence_from_the_helper():
    """The call site, not only the helper: run_once's `(csv phase)` fence must take its minutes from
    _csv_fence_min(), bound ONCE, and the fenced block must be the one that runs the CSV phase. Read through the
    parser, so a comment or string cannot satisfy it."""
    import ast
    run_once = _run_once_ast()
    fenced = [w for w in ast.walk(run_once) if isinstance(w, ast.With) and any(
        isinstance(i.context_expr, ast.Call) and getattr(i.context_expr.func, "id", None) == "_unit_deadline"
        and "(csv phase)" in ast.unparse(i.context_expr.args[0]) for i in w.items)]
    assert len(fenced) == 1, [ast.unparse(w)[:120] for w in fenced]
    call = next(i.context_expr for i in fenced[0].items)
    arg = call.args[1]
    assert isinstance(arg, ast.Name), ast.unparse(arg)
    binds = _bindings(run_once, arg.id)
    assert len(binds) == 1 and isinstance(binds[0], ast.Assign) and len(binds[0].targets) == 1 \
        and ast.unparse(binds[0].value) == "_csv_fence_min()", [ast.unparse(b)[:120] for b in binds]
    # what the fence COVERS (R1245 RV5: the work moved out of the `with` passed every test)
    inside = {getattr(n.func, "id", None) for s in fenced[0].body for n in ast.walk(s) if isinstance(n, ast.Call)}
    assert "_derive_changed_csvs" in inside, inside
    # and neither name the fence is built from is rebound inside run_once (R1246 N3-N6: a local shadow of
    # _unit_deadline made every fence a no-op and passed)
    for name in ("_unit_deadline", "_csv_fence_min", "_unit_window_min"):
        assert not _bindings(run_once, name), (name, [ast.unparse(b)[:120] for b in _bindings(run_once, name)])


def test_every_alarm_site_in_run_once_takes_its_minutes_from_its_helper():
    """R1248/R1251: run_once arms exactly three alarms, IN THIS ORDER, each wrapping its phase's call:
       the probe  - _unit_window_min() around strat.detect_change
       the update - _unit_window_min() around strat.run
       the csv    - _csv_fence (bound once from _csv_fence_min(), pinned above) around _derive_changed_csvs.
    A LIST, not a dict keyed by label (R1251 B5/B6: a second site with the same label overwrote the first key);
    every mention of _unit_deadline / _unit_window_min / _csv_fence_min in run_once must BE one of those sites (an
    alias is a site - B3/B4); the phase call must sit inside its block (C1/C2). Limits of a parser pin, stated:
    it refuses the roads that rebind module state it can name - globals()/vars()/setattr/exec/eval, any
    `sys.modules` or `__dict__` access, any `global` other than _RUN_DEADLINE_TS (R1251 D1-D4) - and cannot see
    a helper that does it for run_once from elsewhere."""
    import ast
    run_once = _run_once_ast()

    def calls_in(stmts):
        return {ast.unparse(n.func) for s in stmts for n in ast.walk(s) if isinstance(n, ast.Call)}
    sites = []
    for w in ast.walk(run_once):
        if isinstance(w, ast.With):
            for i in w.items:
                c = i.context_expr
                if isinstance(c, ast.Call) and getattr(c.func, "id", None) == "_unit_deadline":
                    sites.append((w.lineno, ast.unparse(c.args[0]), ast.unparse(c.args[1]), calls_in(w.body)))
    sites.sort()
    expected = [("unit.key + ' (detect_change)'", "_unit_window_min()", "strat.detect_change"),
                ("unit.key", "_unit_window_min()", "strat.run"),
                ("unit.key + ' (csv phase)'", "_csv_fence", "_derive_changed_csvs")]
    assert [(lab, mins) for _l, lab, mins, _b in sites] == [(lab, mins) for lab, mins, _c in expected], sites
    for (_l, lab, _m, body), (_lab, _mins, call) in zip(sites, expected):
        assert call in body, (lab, call, body)
    # every mention of an alarm helper is one of the sites above (or the one _csv_fence binding) - an alias is a site
    mentions = {}
    for n in ast.walk(run_once):
        if isinstance(n, ast.Name) and n.id in ("_unit_deadline", "_unit_window_min", "_csv_fence_min"):
            mentions[n.id] = mentions.get(n.id, 0) + 1
    assert mentions == {"_unit_deadline": 3, "_unit_window_min": 2, "_csv_fence_min": 1}, mentions
    reach = [ast.unparse(n)[:80] for n in ast.walk(run_once)
             if (isinstance(n, ast.Call) and getattr(n.func, "id", None) in ("globals", "setattr", "vars", "exec", "eval"))
             or (isinstance(n, ast.Attribute) and n.attr in ("modules", "__dict__", "setattr"))
             or (isinstance(n, ast.Global) and set(n.names) - {"_RUN_DEADLINE_TS"})]
    assert not reach, reach


def _fn_ast(name):
    import ast
    import inspect
    tree = ast.parse(inspect.getsource(orchestrate))
    fns = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name]
    assert len(fns) == 1, name
    return fns[0]


def test_run_once_hands_the_drain_over_only_when_the_csv_fence_held():
    """The drain moved into _drain_csv_retry_queue (so it can be RUN in a test, review R1254 item 1). run_once must
    call it exactly once, only under `if not _csv_fence_tripped` - retrying OLD ids in an exhausted window is the
    overrun being fenced."""
    import ast
    import inspect
    run_once = _fn_ast("run_once")
    calls = [n for n in ast.walk(run_once) if isinstance(n, ast.Call)
             and getattr(n.func, "id", None) == "_drain_csv_retry_queue"]
    assert len(calls) == 1 and [ast.unparse(a) for a in calls[0].args] == ["unit", "blob", "store"], \
        [ast.unparse(c) for c in calls]
    # MODULE-WIDE (review AR-413 O3): a drain call hidden in a helper would pass the run_once-only count above. The two
    # other callers have no fence verdict to share, for no fresh CSV phase ran before them: the leftover drain stands
    # after the unit loop and ends by its own deadline, and _pay_dead_pass runs in the loop, only for a turn that ended
    # "no_change". It gives no deadline and no gate, so its time is what is left of the run (_capped_derive_budget and
    # _csv_fence_min; run in the next test). Their other gates: tests/test_drain_retry_on_no_change.py.
    tree = ast.parse(inspect.getsource(orchestrate))
    callers = sorted({fn.name for fn in ast.walk(tree) if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef))
                      for n in ast.walk(fn) if isinstance(n, ast.Call)
                      and getattr(n.func, "id", None) == "_drain_csv_retry_queue"})
    assert callers == ["_leftover_turn", "_pay_dead_pass", "run_once"], callers
    every = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and getattr(n.func, "id", None) == "_drain_csv_retry_queue"]
    assert len(every) == 3, [ast.unparse(c) for c in every]
    pay = [c for c in ast.walk(_fn_ast("_pay_dead_pass")) if isinstance(c, ast.Call)
           and getattr(c.func, "id", None) == "_drain_csv_retry_queue"]
    assert [([ast.unparse(a) for a in c.args], [k.arg for k in c.keywords]) for c in pay] == [(["unit", "blob", "store"], ["skip"])]
    paid = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and getattr(n.func, "id", None) == "_pay_dead_pass"]
    assert len(paid) == 1
    only = [n for n in ast.walk(run_once) if isinstance(n, ast.If) and ast.unparse(n.test) == "_dead and status == 'no_change'"
            and any(ast.unparse(c) == ast.unparse(paid[0]) for s in n.body for c in ast.walk(s))]
    assert len(only) == 1
    gates = [n for n in ast.walk(run_once) if isinstance(n, ast.If) and ast.unparse(n.test) == "not _csv_fence_tripped"
             and any(c is calls[0] for s in n.body for c in ast.walk(s))]
    assert len(gates) == 1


@pytest.mark.parametrize("left_s, budget, fence", [(-60, 0.05, 1.0), (600, 10.0, 12.0)])
def test_the_payment_of_a_dead_pass_takes_only_what_is_left_of_the_run(tmp_path, monkeypatch, left_s, budget, fence):
    """Past the run's end it may start 3 seconds of work under a fence of one minute; before it, the remainder."""
    import contextlib
    from types import SimpleNamespace
    from updater import derive
    from updater.state import StateStore
    monkeypatch.delenv("AQUEDUCT_DERIVE_BUDGET_MIN", raising=False)
    seen = {}

    @contextlib.contextmanager
    def deadline(label, minutes):
        seen["fence"] = minutes
        yield
    monkeypatch.setattr(orchestrate, "_unit_deadline", deadline)
    monkeypatch.setattr(derive, "derive_and_put", lambda ids, *_a, **k: seen.update(ids=list(ids), budget=k.get("budget_min"))
                        or {"put": 0, "put_ids": [], "failed": list(ids)})
    store = StateStore(str(tmp_path / "state.db"))
    try:
        store.enqueue_csv_retry("cnb", ["cnb:A"], "planted")
        orchestrate._RUN_DEADLINE_TS = time.time() + left_s
        orchestrate._pay_dead_pass(SimpleNamespace(source_id="cnb", unit_id="_all", key="cnb/_all"), object(), store, {"cnb:A"})
    finally:
        store.close()
    assert seen["ids"] == ["cnb:A"]
    assert seen["budget"] == pytest.approx(budget, abs=0.2 if left_s > 0 else 0)
    assert seen["fence"] == pytest.approx(fence, abs=0.2 if left_s > 0 else 0)


def test_the_drain_arms_its_own_fence_around_derive():
    """_drain_csv_retry_queue arms exactly one alarm, from _csv_fence_min(), around derive_and_put; it rebinds none
    of the alarm helpers and reaches no module state by the roads a parser can name."""
    import ast
    # the derive + booking moved into _drain_derive_and_book (review AR-285 F3); the fence moved with it, and
    # neither caller arms another one
    for caller in ("_drain_csv_retry_queue", "_drain_gated_chunks"):
        c = _fn_ast(caller)
        assert any(isinstance(n, ast.Call) and getattr(n.func, "id", None) == "_drain_derive_and_book"
                   for n in ast.walk(c)), caller
        assert not any(isinstance(n, ast.Name) and n.id in ("_unit_deadline", "_csv_fence_min")
                       for n in ast.walk(c)), caller
    fn = _fn_ast("_drain_derive_and_book")
    sites = [(ast.unparse(i.context_expr.args[0]), ast.unparse(i.context_expr.args[1]),
              {ast.unparse(n.func) for s in w.body for n in ast.walk(s) if isinstance(n, ast.Call)})
             for w in ast.walk(fn) if isinstance(w, ast.With) for i in w.items
             if isinstance(i.context_expr, ast.Call) and getattr(i.context_expr.func, "id", None) == "_unit_deadline"]
    assert [(a, b) for a, b, _c in sites] == [("unit.key + ' (csv retry drain)'", "_csv_fence_min()")], sites
    assert "_derive_mod.derive_and_put" in sites[0][2], sites
    mentions = {}
    for n in ast.walk(fn):
        if isinstance(n, ast.Name) and n.id in ("_unit_deadline", "_unit_window_min", "_csv_fence_min"):
            mentions[n.id] = mentions.get(n.id, 0) + 1
    assert mentions == {"_unit_deadline": 1, "_csv_fence_min": 1}, mentions
    for name in ("_unit_deadline", "_csv_fence_min", "UnitTimeout"):
        assert not _bindings(fn, name), name
    reach = [ast.unparse(n)[:80] for n in ast.walk(fn)
             if (isinstance(n, ast.Call) and getattr(n.func, "id", None) in ("globals", "setattr", "vars", "exec", "eval"))
             or (isinstance(n, ast.Attribute) and n.attr in ("modules", "__dict__", "setattr")) or isinstance(n, ast.Global)]
    assert not reach, reach


@pytest.fixture
def drain(tmp_path, monkeypatch):
    """Run the REAL _drain_csv_retry_queue against a StateStore, with derive tripping the fence after it has PUT
    some ids, failed one, left one unreached and (flow grain) found one too large."""
    import types
    from updater import derive
    from updater.state import StateStore
    st = StateStore(path=str(tmp_path / "state.db"))
    monkeypatch.setattr(orchestrate.config, "STATE_DIR", str(tmp_path / "_aqueduct"))
    monkeypatch.setattr(orchestrate, "_csv_desktop_excluded", lambda sid: set())
    unit = types.SimpleNamespace(key="zz/_all", source_id="zz", unit_id="_all")

    def run(grain, partial, queued):
        st.enqueue_csv_retry("zz", queued, "earlier failure")
        monkeypatch.setattr(orchestrate, "_csv_grain", lambda sid: grain)

        given = object()                                         # the caller's blob

        def tripping(ids, blob, **kw):
            # the caller's blob, never a fresh _resolve_blob() (review R1262 mutant X4)
            assert blob is given, "the drain derived through a blob the caller did not pass"
            if partial is None:                                  # the control: no fence, everything PUT
                return {"put": len(ids), "put_ids": list(ids), "failed": []}
            e = orchestrate.UnitTimeout("emulated fence (test)")
            e.derive_partial = partial
            raise e
        monkeypatch.setattr(derive, "derive_and_put", tripping)
        monkeypatch.setattr(orchestrate, "_resolve_blob", lambda: pytest.fail("the drain resolved its own blob"))
        orchestrate._drain_csv_retry_queue(unit, given, st)
        synced_file = tmp_path / "_aqueduct" / "pending_catalog_sync.txt"
        synced = synced_file.read_text().split() if synced_file.exists() else []
        owed = {r["series_id"]: (r["rows"], r["reason"]) for r in st.csv_desktop_owed("zz")}
        return sorted(r["series_id"] for r in st.csv_retries("zz")), synced, owed
    return run


def test_the_drain_trip_clears_and_syncs_only_what_derive_put(drain):
    """R1254 item 1 (series grain): PUT -> cleared and synced; failed and never reached -> still queued, not synced."""
    queue, synced, owed = drain("series", {"put_ids": ["zz:a"], "failed": ["zz:b"], "deferred_large": {}},
                                ["zz:a", "zz:b", "zz:c"])
    assert queue == ["zz:b", "zz:c"], queue
    assert synced == ["zz:a"], synced
    assert owed == {}, owed


def test_the_flow_drain_trip_keeps_a_too_large_id_as_too_large(drain):
    """R1254 item 5 (flow grain): nothing stays queued; the too-large id keeps its row count and reason; the failed
    and unreached ids are owed as budget-deferred; only the PUT id is synced."""
    queue, synced, owed = drain("flow", {"put_ids": ["zz:a"], "failed": ["zz:b"], "deferred_large": {"zz:d": 5_000_000}},
                                ["zz:a", "zz:b", "zz:c", "zz:d"])
    assert queue == [], queue
    assert synced == ["zz:a"], synced
    assert owed["zz:d"] == (5_000_000, orchestrate._DESKTOP_OWED_TOO_LARGE), owed
    assert owed["zz:b"] == (None, orchestrate._DESKTOP_OWED_BUDGET) and owed["zz:c"] == owed["zz:b"], owed
    assert "zz:a" not in owed, owed


def test_negative_control_a_drain_that_does_not_trip_clears_and_syncs_everything(drain):
    queue, synced, owed = drain("series", None, ["zz:e", "zz:f"])
    assert queue == [] and sorted(synced) == ["zz:e", "zz:f"] and owed == {}, (queue, synced, owed)


def test_the_binding_scan_can_fail():
    """The four rebindings that fooled the first pin (R1245 RV1-RV4), plus the others, are each seen."""
    import ast
    for src in ("x = f()\nx += 59.0", "x = f()\nx: float = 60.0", "x = f()\nx, y = 60.0, None",
                "x = f()\nfor x in (60.0,): pass", "x = f()\n(x := 60.0)", "x = f()\nwith g() as x: pass",
                "x = f()\n[0 for x in ()]", "x = f()\nimport math as x"):
        fn = ast.parse("def run_once():\n" + "\n".join("    " + ln for ln in src.splitlines()))
        assert len(_bindings(fn.body[0], "x")) == 2, src


# ---- the unit windows past the ceiling (R1245: the same class one function away) ---------------------------

def test_unit_window_past_the_ceiling_arms_the_floor_not_zero(monkeypatch):
    monkeypatch.delenv("AQUEDUCT_UNIT_TIMEOUT_MIN", raising=False)
    orchestrate._RUN_DEADLINE_TS = time.time() - 60
    assert orchestrate._unit_window_min() == orchestrate._PAST_CEILING_MIN == 1.0


def test_unit_window_unchanged_inside_the_budget_and_with_no_ceiling(monkeypatch):
    monkeypatch.delenv("AQUEDUCT_UNIT_TIMEOUT_MIN", raising=False)       # 45
    orchestrate._RUN_DEADLINE_TS = time.time() + 10 * 60
    assert 4.9 < orchestrate._unit_window_min() <= 5.0                   # half the remainder
    orchestrate._RUN_DEADLINE_TS = time.time() + 200 * 60
    assert orchestrate._unit_window_min() == 45.0
    orchestrate._RUN_DEADLINE_TS = None
    assert orchestrate._unit_window_min() == 45.0


def test_unit_window_inside_the_budget_is_never_floored(monkeypatch):
    """R1246 W2: the floor is for a PASSED ceiling only - 1 minute left gives a 30-second window, not 1 minute."""
    monkeypatch.delenv("AQUEDUCT_UNIT_TIMEOUT_MIN", raising=False)
    orchestrate._RUN_DEADLINE_TS = time.time() + 60
    assert 0.49 < orchestrate._unit_window_min() <= 0.5


def test_past_the_ceiling_a_shorter_configured_timeout_wins(monkeypatch):
    monkeypatch.setenv("AQUEDUCT_UNIT_TIMEOUT_MIN", "0.5")
    orchestrate._RUN_DEADLINE_TS = time.time() - 60
    assert orchestrate._unit_window_min() == 0.5


@pytest.mark.parametrize("t", ["0", "-5", "nan"])
def test_a_disabled_unit_timeout_stays_disabled_past_the_ceiling(monkeypatch, t):
    monkeypatch.setenv("AQUEDUCT_UNIT_TIMEOUT_MIN", t)
    orchestrate._RUN_DEADLINE_TS = time.time() - 60
    assert orchestrate._unit_window_min() == 0.0


def test_past_the_ceiling_the_unit_alarm_really_arms(monkeypatch):
    """The effect, not the number: with a POSIX signal module, the window past the ceiling ARMS a 60 s alarm
    (0.0 armed nothing). Windows has no setitimer, so the module is faked."""
    import sys
    import types
    calls = []
    fake = types.SimpleNamespace(SIGALRM=14, ITIMER_REAL=0, signal=lambda *a: None,
                                 setitimer=lambda which, secs: calls.append(secs))
    monkeypatch.setitem(sys.modules, "signal", fake)
    monkeypatch.delenv("AQUEDUCT_UNIT_TIMEOUT_MIN", raising=False)
    orchestrate._RUN_DEADLINE_TS = time.time() - 60
    with orchestrate._unit_deadline("zz/_all", orchestrate._unit_window_min()) as d:
        assert d.armed
    with orchestrate._unit_deadline("zz/_all (csv phase)", orchestrate._csv_fence_min()) as d:
        assert d.armed
    assert calls[0] == 60.0 and 60.0 in calls[1:], calls
