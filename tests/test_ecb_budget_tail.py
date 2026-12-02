"""ecb must not retry past its budget, and its budget must leave room for the file in flight.

WHY THIS EXISTS (2026-12-02). ecb's Deadline is checked BETWEEN files, so the real ceiling of
a pass is the budget PLUS the file in flight when the budget runs out. One file can cost
CONNECT_RETRIES x DATA_TIMEOUT of HTTP alone (4 x 300 s). At a 35-minute budget the margin to
the orchestrator's 45-minute kill was 10 minutes. Daily slot 46587190830 took 2,667 s and slot
46821513409 was killed at 2,700 s (transient_fail, health gate RED-SLA). A kill skips
finalize(), so the merged files get no series_cursors and no CSV derive that run.

The fix has two parts, and each test below pins one:
  1. `_http_get(..., stop=dl)` starts no new retry attempt once `stop` is spent;
  2. the default budget leaves at least 15 minutes before the 45-minute kill.
"""
from __future__ import annotations

import os
import sys
import urllib.error

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from updater.strategies.fetchers import ecb                      # noqa: E402
from updater.errors import TransientError                        # noqa: E402


class _Stop:
    def __init__(self, spent: bool):
        self._spent = spent

    def spent(self) -> bool:
        return self._spent


def _failing_urlopen(calls):
    def boom(*_a, **_kw):
        calls["n"] += 1
        raise TimeoutError("timed out")
    return boom


def test_spent_budget_stops_retries_after_the_first_attempt(monkeypatch):
    calls = {"n": 0}
    monkeypatch.setattr(ecb.urllib.request, "urlopen", _failing_urlopen(calls))
    monkeypatch.setattr(ecb.time, "sleep", lambda *_a: None)

    with pytest.raises(TransientError) as ei:
        ecb._http_get("https://example.invalid/x", stop=_Stop(True))

    assert calls["n"] == 1, f"a spent budget must allow only the first attempt, got {calls['n']}"
    msg = str(ei.value)
    assert "TimeoutError" in msg, "the error must still name what failed"
    assert ecb.BUDGET_CUT in msg, "the error must say why it was not retried"


def test_unspent_budget_still_retries_in_full(monkeypatch):
    """The control: with budget left (or no stop at all) the retry loop is unchanged."""
    for stop in (_Stop(False), None):
        calls = {"n": 0}
        monkeypatch.setattr(ecb.urllib.request, "urlopen", _failing_urlopen(calls))
        monkeypatch.setattr(ecb.time, "sleep", lambda *_a: None)
        with pytest.raises(TransientError) as ei:
            ecb._http_get("https://example.invalid/x", stop=stop)
        assert calls["n"] == ecb.CONNECT_RETRIES, (stop, calls["n"])
        assert ecb.BUDGET_CUT not in str(ei.value)


def test_budget_spent_mid_retry_stops_at_that_point(monkeypatch):
    """The budget runs out between attempts 2 and 3: attempt 3 must not start."""
    calls = {"n": 0}

    class _StopAfter:
        def spent(self):
            return calls["n"] >= 2

    monkeypatch.setattr(ecb.urllib.request, "urlopen", _failing_urlopen(calls))
    monkeypatch.setattr(ecb.time, "sleep", lambda *_a: None)
    with pytest.raises(TransientError):
        ecb._http_get("https://example.invalid/x", stop=_StopAfter())
    assert calls["n"] == 2


def test_a_404_is_still_raised_on_the_first_attempt_with_a_spent_budget(monkeypatch):
    """'No data in this window' must keep its meaning (a quiet tail), budget or not."""
    def boom(*_a, **_kw):
        raise urllib.error.HTTPError("https://example.invalid/x", 404, "nf", {}, None)

    monkeypatch.setattr(ecb.urllib.request, "urlopen", boom)
    with pytest.raises(urllib.error.HTTPError):
        ecb._http_get("https://example.invalid/x", stop=_Stop(True))


def test_default_budget_leaves_room_for_the_file_in_flight(monkeypatch):
    """R286: cap - budget must exceed the longest single unit. Read the default the module
    computes with the override env var absent, not a constant typed here."""
    import importlib
    monkeypatch.delenv("AQUEDUCT_ECB_BUDGET_MIN", raising=False)
    mod = importlib.reload(ecb)
    try:
        assert mod.BUDGET_MIN <= 30.0, mod.BUDGET_MIN
        assert 45.0 - mod.BUDGET_MIN >= 15.0
    finally:
        importlib.reload(ecb)


def test_dsd_structure_get_stops_retrying_after_the_budget(monkeypatch):
    """C1 of the review: the DSD GET in _dim_order (reached through _build_path_key) must not
    retry past the budget either. It reads the running update()'s Deadline via _RUN_STOP."""
    calls = {"n": 0}
    monkeypatch.setattr(ecb.urllib.request, "urlopen", _failing_urlopen(calls))
    monkeypatch.setattr(ecb.time, "sleep", lambda *_a: None)
    monkeypatch.setattr(ecb, "_RUN_STOP", _Stop(True))
    monkeypatch.setattr(ecb, "_dsd_cache", {})
    flow = {"dsd": "TEST_DSD_X", "dsd_agency": "ECB", "dsd_version": "1.0"}
    with pytest.raises(TransientError):
        ecb._dim_order(flow)
    assert calls["n"] == 1

    # control: no running Deadline -> full retries
    calls["n"] = 0
    monkeypatch.setattr(ecb, "_RUN_STOP", None)
    with pytest.raises(TransientError):
        ecb._dim_order(flow)
    assert calls["n"] == ecb.CONNECT_RETRIES


def test_rewinding_the_bookmark_one_file_makes_the_next_pass_start_at_the_cut_file():
    """C2 of the review: the cut file must lead the NEXT pass, not come back a cycle later.
    update() saves pfiles[i - 1] (pfiles already rotated); rotate_after must then start at
    pfiles[i], for every position including i == 0."""
    from updater.strategies.fetchers._common import rotate_after
    base = [f"F{k:02d}.parquet" for k in range(7)]
    for start in range(len(base)):
        pfiles = rotate_after(base, base[start - 1])      # this pass's rotated order
        for i, fn in enumerate(pfiles):
            assert rotate_after(base, pfiles[i - 1])[0] == fn, (start, i)
            # and the old behaviour (bookmark = the cut file) does NOT start there
            assert rotate_after(base, fn)[0] != fn


def test_update_rewinds_only_on_a_budget_cut_and_prints_late_starts():
    """Wiring checks on update()'s source (the loop needs R2 and the network to run)."""
    import inspect
    src = inspect.getsource(ecb.update)
    assert src.count("_rewind_if_cut(e, i)") == 2          # path-key build + data GET
    assert "_rewind_bookmark(out_dir, pfiles, i, err)" in src
    assert "late sub-unit start" in src
    assert "_RUN_STOP = dl" in src and "_RUN_STOP = None" in src


def test_rewind_bookmark_saves_the_previous_file_only_on_a_budget_cut(monkeypatch):
    saved = []
    monkeypatch.setattr(ecb, "save_rotation", lambda d, fn: saved.append((d, fn)))
    pf = ["A.parquet", "B.parquet", "C.parquet"]
    ecb._rewind_bookmark("d", pf, 1, TransientError(f"x; {ecb.BUDGET_CUT}"))
    ecb._rewind_bookmark("d", pf, 2, TransientError(f"x; {ecb.BUDGET_CUT}"))
    assert saved == [("d", "A.parquet"), ("d", "B.parquet")]
    saved.clear()
    # i == 0: the file LED its pass; rewinding would pin the rotation on it (review 2, F1)
    ecb._rewind_bookmark("d", pf, 0, TransientError(f"x; {ecb.BUDGET_CUT}"))
    ecb._rewind_bookmark("d", pf, 1, TransientError("ecb GET u: TimeoutError"))  # ordinary failure
    ecb._rewind_bookmark("d", ["A.parquet"], 0, TransientError(ecb.BUDGET_CUT))   # single file
    assert saved == []


def _run_passes(monkeypatch, slow_min: float, n_passes: int, n_files: int = 200):
    """Run the REAL ecb.update() n_passes times on a fake clock: no network, no R2.
    File F003's every attempt takes slow_min minutes and truncates; every other file takes
    1 minute and answers 404 (a quiet tail). Returns (first file of each pass, the
    _RUN_STOP values seen while path keys were built). Adapted from the review-2 simulation
    F:/work/maintenance/2026-12-02_ecb/review/sim/sim_pin.py."""
    import datetime as dt
    import http.client
    import types
    import updater.strategies.fetchers._common as common

    clock = {"t": 1000.0}
    monkeypatch.setattr(ecb.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(ecb.time, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    monkeypatch.delenv("AQUEDUCT_BUDGET_MIN_OVERRIDE", raising=False)
    files = [f"ECB__F{k:03d}__M.parquet" for k in range(n_files)]
    bm = {"after": ""}
    monkeypatch.setattr(ecb, "blob", types.SimpleNamespace(
        list_parquets=lambda d: list(files), row_count=lambda p: 10))
    monkeypatch.setattr(ecb, "load_rotation", lambda d: bm["after"])
    monkeypatch.setattr(ecb, "save_rotation", lambda d, k: bm.__setitem__("after", k))
    monkeypatch.setattr(ecb, "_load_catalog", lambda d: {
        ("ECB", f"F{k:03d}"): {"agency": "ECB", "id": f"F{k:03d}", "dsd": None}
        for k in range(n_files)})
    monkeypatch.setattr(ecb, "_file_max_and_keys",
                        lambda p: (dt.date(2026, 10, 1), "M", ["M.A.B"]))
    seen_stop = []
    real_build = ecb._build_path_key

    def spy_build(*a, **kw):
        seen_stop.append(ecb._RUN_STOP)
        return real_build(*a, **kw)
    monkeypatch.setattr(ecb, "_build_path_key", spy_build)

    def fake_urlopen(req, timeout=None):
        url = req.full_url
        if "F003," in url:
            clock["t"] += slow_min * 60
            raise http.client.IncompleteRead(b"x" * 10)
        clock["t"] += 60
        raise urllib.error.HTTPError(url, 404, "nf", {}, None)
    monkeypatch.setattr(ecb.urllib.request, "urlopen", fake_urlopen)

    firsts = []
    for _ in range(n_passes):
        firsts.append(common.rotate_after(list(files), bm["after"])[0])
        try:
            ecb.update(None, None)
        except Exception:
            pass        # finalize may raise on an all-quiet window; the bookmark is what we test
    return firsts, seen_stop


def test_a_file_that_is_cut_while_leading_its_pass_does_not_pin_the_rotation(monkeypatch):
    """Review 2 F1: on 99f5daf89 an 11-minute-per-attempt file that leads a pass was rewound
    to lead every later pass too (each pass attempted 1 file and deferred the rest)."""
    firsts, _ = _run_passes(monkeypatch, slow_min=11.0, n_passes=5)
    assert firsts[1] == "ECB__F003__M.parquet", firsts       # the cut file gets one leading pass
    assert len(set(firsts[2:])) == 3, firsts                    # then the rotation moves on
    assert "ECB__F003__M.parquet" not in firsts[2:], firsts


def test_update_hands_its_deadline_to_the_dsd_path(monkeypatch):
    """Review 2 finding 2: deleting `global _RUN_STOP` must fail a test. While update() builds
    path keys, ecb._RUN_STOP is the running Deadline; afterwards it is None again."""
    from updater.strategies.fetchers._common import Deadline
    _, seen = _run_passes(monkeypatch, slow_min=0.5, n_passes=1, n_files=5)
    assert seen and all(isinstance(s, Deadline) for s in seen), seen
    assert ecb._RUN_STOP is None


def test_the_data_get_in_update_passes_the_deadline():
    """The fetch call site must hand the Deadline to _http_get, or part 1 never runs."""
    import inspect
    src = inspect.getsource(ecb.update)
    assert "_http_get(url, timeout=DATA_TIMEOUT, stop=dl)" in src
