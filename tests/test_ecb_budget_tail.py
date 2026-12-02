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
    assert "budget spent" in msg, "the error must say why it was not retried"


def test_unspent_budget_still_retries_in_full(monkeypatch):
    """The control: with budget left (or no stop at all) the retry loop is unchanged."""
    for stop in (_Stop(False), None):
        calls = {"n": 0}
        monkeypatch.setattr(ecb.urllib.request, "urlopen", _failing_urlopen(calls))
        monkeypatch.setattr(ecb.time, "sleep", lambda *_a: None)
        with pytest.raises(TransientError) as ei:
            ecb._http_get("https://example.invalid/x", stop=stop)
        assert calls["n"] == ecb.CONNECT_RETRIES, (stop, calls["n"])
        assert "budget spent" not in str(ei.value)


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


def test_the_data_get_in_update_passes_the_deadline():
    """The fetch call site must hand the Deadline to _http_get, or part 1 never runs."""
    import inspect
    src = inspect.getsource(ecb.update)
    assert "_http_get(url, timeout=DATA_TIMEOUT, stop=dl)" in src
