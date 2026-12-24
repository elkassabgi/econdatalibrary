"""abs stops asking when the publisher answers none of the first fetches of a pass, nor one probe after a wait.

Daily run 51341499501 (2026-12-23): the ABS was offline by its own notice. The pass made 45 fetches, 45
failed, and it took 2,415 s of the run's 290 minutes. The real update() runs here; the ABS calls are faked,
the flow parquets and the cycle file are real.
"""
from __future__ import annotations

import datetime as dt

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from updater.strategies.fetchers import abs as A  # noqa: E402

FLOWS = tuple(f"F{i:02d}" for i in range(20))


class _Sess:
    """The session of one pass: only the probe asks it directly (collect is faked)."""

    def __init__(self, status):
        self.status, self.probes = status, []

    def get(self, url, **kw):
        self.probes.append(url)
        if isinstance(self.status, Exception):
            raise self.status
        return type("R", (), {"status_code": self.status, "close": lambda self: None})()


def _wire(monkeypatch, tmp_path, answers, probe=503):
    """answers(n) -> True when the n-th fetch of the pass (from 1) is answered. probe: the probe's answer."""
    slept = []
    monkeypatch.setattr(A.time, "sleep", slept.append)
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(A.config, "source_dir", lambda source: str(tmp_path))
    for f in FLOWS:
        pq.write_table(pa.table({"series_key": [f"{f}.k"], "obs_date": pa.array([dt.date(2026, 1, 1)]),
                                 "value": [1.0]}), tmp_path / f"{f}.parquet")
    sess = _Sess(probe)
    monkeypatch.setattr(A.ing, "session", lambda: sess)

    class Asked(list):
        pass
    asked = Asked()
    asked.sess, asked.slept = sess, slept

    def collect(sess, flow, key, params=None):
        asked.append(flow)
        if not answers(len(asked)):
            raise RuntimeError("503 Service Unavailable")
        return [f"{flow}.k"], [dt.date(2026, 8, 1)], [2.0]

    monkeypatch.setattr(A.ing, "collect", collect)
    return asked


def test_an_outage_ends_the_pass_after_the_first_fetches(monkeypatch, tmp_path, capsys):
    asked = _wire(monkeypatch, tmp_path, lambda n: False)
    res = A.update(None, None)
    assert len(asked) == A.OUTAGE_AFTER
    assert len(asked.sess.probes) == 1, "one probe, and not one for each flow that is left"
    assert asked.slept == [pytest.approx(A.OUTAGE_WAIT_MIN * 60, abs=5)], "the probe comes after the wait"
    assert res.status == "partial", "an outage is never reported as a success"
    assert f"{A.OUTAGE_AFTER}/{A.OUTAGE_AFTER} sub-unit(s) transient-failed" in res.error
    assert res.obs == len(FLOWS), "the store total still counts every flow"
    out = capsys.readouterr().out
    assert "NO ANSWER from the ABS" in out and "BUDGET" not in out


@pytest.mark.parametrize("status", [200, 404])
def test_a_short_fault_does_not_end_the_pass(monkeypatch, tmp_path, status):
    """The first eight fetches fail, the publisher is back after the wait: every other flow is fetched."""
    asked = _wire(monkeypatch, tmp_path, lambda n: n > A.OUTAGE_AFTER, probe=status)
    res = A.update(None, None)
    assert len(asked) == len(FLOWS)
    assert res.status == "partial", "the eight failed flows are still owed"


def test_a_probe_that_raises_is_no_answer(monkeypatch, tmp_path):
    asked = _wire(monkeypatch, tmp_path, lambda n: False, probe=ConnectionError("no route"))
    assert A.update(None, None).status == "partial"
    assert len(asked) == A.OUTAGE_AFTER


def test_a_probe_with_an_answer_and_fetches_that_still_fail_is_asked_again(monkeypatch, tmp_path):
    """The count starts from zero after an answer, so the pass still ends when the data stays away."""
    asked = _wire(monkeypatch, tmp_path, lambda n: False, probe=200)
    A.update(None, None)
    assert len(asked) == len(FLOWS) and len(asked.sess.probes) == (len(FLOWS) - 1) // A.OUTAGE_AFTER


def test_a_spent_budget_does_not_wait(monkeypatch, tmp_path):
    monkeypatch.setattr(A, "BUDGET_MIN", 0.0)
    monkeypatch.delenv("AQUEDUCT_BUDGET_MIN_OVERRIDE", raising=False)
    asked = _wire(monkeypatch, tmp_path, lambda n: False)
    A.update(None, None)
    assert asked == [] and asked.slept == []


def test_the_flows_of_an_outage_stay_owed(monkeypatch, tmp_path):
    """After the outage every flow is fetched, the failed ones and the ones not asked."""
    _wire(monkeypatch, tmp_path, lambda n: False)
    A.update(None, None)
    asked = _wire(monkeypatch, tmp_path, lambda n: True)
    A.update(None, None)
    assert sorted(asked) == sorted(FLOWS)


def test_one_answer_keeps_the_pass_going(monkeypatch, tmp_path):
    """Some flows fail every day; that is not an outage."""
    asked = _wire(monkeypatch, tmp_path, lambda n: n == A.OUTAGE_AFTER)
    res = A.update(None, None)
    assert len(asked) == len(FLOWS) and asked.sess.probes == []
    assert res.status == "partial"


def test_failures_after_an_answer_do_not_end_the_pass(monkeypatch, tmp_path):
    asked = _wire(monkeypatch, tmp_path, lambda n: n == 1)
    A.update(None, None)
    assert len(asked) == len(FLOWS)
