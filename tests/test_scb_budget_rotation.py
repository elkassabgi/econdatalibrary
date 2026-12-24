"""scb: a wall-clock budget below the orchestrator's 45-minute kill, with per-subject rotation (2026-12-10).

Run 48484050416 (daily-06Z-2026-12-10) killed scb at 2,700 s: the fetcher had no bound of its own, and
the last full pass (2026-11-14, no POSTs) already took 2,265 s over 2,741 tables. The fix stops the
pass on SCB_BUDGET_MIN, merges the subject in flight, books the rest as deferred (partial, never
no_change), and resumes from bookmarks written AFTER each subject merge; a RotationCycle over subjects
makes the pass that completes the catalogue read ok (statfin R1096), and its quarantine keeps one
always-failing table from holding the cycle open (R313/R1111).

The real update() runs against a real local store (tmp dir, local backend): real subject parquets,
real merge_and_write, real _catalog.json, real bookmark and cycle files. Only the SCB HTTP calls and
the clock are faked.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sys

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from updater.strategies.fetchers import scb  # noqa: E402
from updater.strategies.fetchers import _common  # noqa: E402

SUBJECTS = ("AA", "BB", "CC")
TABLES = {s: [f"{s}/T{i}" for i in (1, 2, 3)] for s in SUBJECTS}


class _Deadline:
    """spent() is asked before each unvisited subject and before each table: `allow` asks get False."""
    def __init__(self, allow):
        self.allow, self.asked = allow, 0
        self.budget_min = 28.0

    def spent(self):
        self.asked += 1
        return self.allow is not None and self.asked > self.allow

    def elapsed_min(self):
        return 28.0


def _store(tmp_path):
    cat = [{"path": p} for s in SUBJECTS for p in TABLES[s]]
    (tmp_path / "_catalog.json").write_text(json.dumps(cat), encoding="utf-8")
    for s in SUBJECTS:
        keys = [p.replace("/", ":") + ":C=x" for p in TABLES[s]]
        pq.write_table(pa.table({
            "series_key": pa.array(keys, pa.string()),
            "obs_date": pa.array([dt.date(2025, 12, 31)] * len(keys), pa.date32()),
            "value": pa.array([1.0] * len(keys), pa.float64())}), tmp_path / f"{s}.parquet")


def _wire(monkeypatch, tmp_path, allow, failing=()):
    """Every table has stored 2025 and SCB offers 2026, so each walked table merges one new row."""
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.delenv("AQUEDUCT_BUDGET_MIN_OVERRIDE", raising=False)
    monkeypatch.setattr(scb.config, "source_dir", lambda source: str(tmp_path))
    monkeypatch.setattr(scb, "Deadline", lambda minutes=None: _Deadline(allow))
    monkeypatch.setattr(scb, "RATE", 0)
    monkeypatch.setattr(scb.time, "sleep", lambda s: None)
    asked: list[str] = []

    def _meta(sess, url):
        tpath = url[len(scb.BASE) + 1:].rstrip("/")
        asked.append(tpath)
        if tpath in failing:
            raise scb.TransientError(f"pretend SCB timed out on {tpath}")
        return {"variables": [{"code": "C", "values": ["x"]},
                              {"code": "Tid", "values": ["2025", "2026"], "time": True}]}, False

    def _post(sess, url, body):
        return {"id": ["C", "Tid"], "size": [1, 1], "value": [5.0],
                "dimension": {"C": {"category": {"index": {"x": 0}}},
                              "Tid": {"category": {"index": {"2026": 0}}}}}, False
    monkeypatch.setattr(scb, "_get_meta", _meta)
    monkeypatch.setattr(scb, "_post_data", _post)
    return asked


def _has_2026(tmp_path, tpath):
    s = tpath.split("/")[0]
    t = pq.read_table(tmp_path / f"{s}.parquet").to_pylist()
    key = tpath.replace("/", ":") + ":C=x"
    return any(r["series_key"] == key and r["obs_date"] == dt.date(2026, 12, 31) for r in t)


def _bookmark(tmp_path, fname):
    p = tmp_path / fname
    return json.loads(p.read_text(encoding="utf-8")).get("after") if p.exists() else None


# --------------------------------------------------------------------------- discriminating pair
def test_budget_spent_mid_subject_defers_the_rest_merges_what_was_fetched(monkeypatch, tmp_path):
    """(a) the clock runs out inside BB after one table: partial (never no_change), the rest deferred
    and named, BB's fetched row MERGED (a stop must not discard it, R243), bookmarks written."""
    _store(tmp_path)
    # asks: AA subject, AA/T1..T3 (4), BB subject, BB/T1 (6) -> spent before BB/T2
    asked = _wire(monkeypatch, tmp_path, allow=6)
    res = scb.update(None, None)
    assert asked == ["AA/T1", "AA/T2", "AA/T3", "BB/T1"], asked
    assert res.status == "partial", f"a budget-stopped pass read {res.status}"
    assert "none failed" in res.error and "deferred by budget" in res.error, res.error
    assert "BB: 2 table(s) from BB/T2" in res.error and "CC (3 tables)" in res.error, res.error
    assert _has_2026(tmp_path, "BB/T1"), "the row fetched before the stop was discarded"
    assert not _has_2026(tmp_path, "BB/T2")
    assert _bookmark(tmp_path, scb._TBL_ROTATION) == "BB|BB/T1"
    assert _bookmark(tmp_path, "_rotation.json") == "AA", "the subject bookmark must stay before BB"
    assert set(res.series_cursors) == {"AA/T1", "AA/T2", "AA/T3", "BB/T1"}, \
        "cursors only for tables walked this pass"


def test_budget_not_spent_walks_everything_and_reads_ok(monkeypatch, tmp_path):
    """(b) the same store with time to spare: every table, ok, no deferral, the cycle closes."""
    _store(tmp_path)
    asked = _wire(monkeypatch, tmp_path, allow=None)
    res = scb.update(None, None)
    assert asked == [p for s in SUBJECTS for p in TABLES[s]]
    assert res.status == "ok", res.error
    assert "deferred" not in (res.error or "")
    assert all(_has_2026(tmp_path, p) for s in SUBJECTS for p in TABLES[s])
    cyc = json.loads((tmp_path / "_cycle.json").read_text(encoding="utf-8"))
    assert cyc["visited"] == [] and cyc.get("completed_utc"), cyc


# --------------------------------------------------------------------------- resume and wrap
def test_second_pass_resumes_after_the_bookmark_and_the_next_cycle_wraps(monkeypatch, tmp_path):
    _store(tmp_path)
    asked1 = _wire(monkeypatch, tmp_path, allow=6)
    assert scb.update(None, None).status == "partial"
    assert asked1 == ["AA/T1", "AA/T2", "AA/T3", "BB/T1"]

    asked2 = _wire(monkeypatch, tmp_path, allow=None)
    res2 = scb.update(None, None)
    # BB resumes at T2 (T1 already merged), CC follows; AA was visited this cycle and is not re-asked
    assert asked2 == ["BB/T2", "BB/T3", "CC/T1", "CC/T2", "CC/T3"], asked2
    assert res2.status == "ok", res2.error            # this pass completed the cycle
    assert _bookmark(tmp_path, scb._TBL_ROTATION) == ""
    assert _bookmark(tmp_path, "_rotation.json") == "CC"

    # A new cycle starts AFTER the last subject reached, wrapping to the top.
    asked3 = _wire(monkeypatch, tmp_path, allow=4)    # AA subject + 3 tables, then spent
    res3 = scb.update(None, None)
    assert asked3 == ["AA/T1", "AA/T2", "AA/T3"], asked3
    assert res3.status == "partial"


def test_without_the_save_the_resume_test_would_fail(monkeypatch, tmp_path):
    """NEGATIVE CONTROL inside the suite: with save_rotation disabled the second pass cannot resume
    inside BB and re-asks BB/T1 - the exact observable the resume test pins. If this test ever
    passes while the resume test also passes, the resume test is not measuring the bookmark."""
    _store(tmp_path)
    monkeypatch.setattr(scb, "save_rotation", lambda *a, **k: None)
    _wire(monkeypatch, tmp_path, allow=6)
    scb.update(None, None)
    asked2 = _wire(monkeypatch, tmp_path, allow=None)
    scb.update(None, None)
    assert asked2[0] == "BB/T1", asked2


# --------------------------------------------------------------------------- head table always fails
def test_a_head_table_that_always_fails_cannot_hold_the_cycle_open(monkeypatch, tmp_path):
    """AA/T1 times out on every pass (R313's head-blocking shape). After QUARANTINE_AFTER passes the
    cycle closes over AA, the source still reads partial and names AA/T1, BB and CC rest for SWEEP_DAYS,
    and after that they are walked again instead of being skipped for ever."""
    _store(tmp_path)
    q = _common.RotationCycle.QUARANTINE_AFTER
    for i in range(q):
        asked = _wire(monkeypatch, tmp_path, allow=None, failing=("AA/T1",))
        res = scb.update(None, None)
        assert res.status == "partial" and "AA/T1" in res.error, res.error
        if i == 0:
            assert asked == [p for s in SUBJECTS for p in TABLES[s]]
        else:
            # pass 2: BB and CC are done this cycle; only the failing AA is owed
            assert asked == TABLES["AA"], asked
    cyc = json.loads((tmp_path / "_cycle.json").read_text(encoding="utf-8"))
    assert cyc["failing"].get("AA", 0) >= q and cyc["closed_over_quarantined"] == ["AA"], cyc
    assert cyc["visited"] == ["BB", "CC"] and cyc["resting_since"], cyc
    asked = _wire(monkeypatch, tmp_path, allow=None, failing=("AA/T1",))
    res = scb.update(None, None)
    assert asked == TABLES["AA"] and res.status == "partial" and "rest note: 2 units" in res.error, res.error
    cyc = json.loads((tmp_path / "_cycle.json").read_text(encoding="utf-8"))
    (tmp_path / "_cycle.json").write_text(json.dumps({**cyc, "resting_since": "2020-01-01T00:00:00Z"}))
    asked = _wire(monkeypatch, tmp_path, allow=None, failing=("AA/T1",))
    res = scb.update(None, None)
    assert "BB/T1" in asked and "CC/T1" in asked, "the rest of the catalogue froze behind AA/T1"
    assert res.status == "partial" and "AA/T1" in res.error


def test_regrain_quarantine_is_still_honoured(monkeypatch, tmp_path):
    _store(tmp_path)
    monkeypatch.setattr(scb, "_REGRAIN_QUARANTINE", frozenset({"CC/T2"}))
    asked = _wire(monkeypatch, tmp_path, allow=None)
    res = scb.update(None, None)
    assert "CC/T2" not in asked
    assert res.status == "partial" and "quarantined pending re-grain" in res.error, res.error


def test_default_budget_leaves_headroom_over_the_worst_single_table():
    """R286: cap - budget must exceed the work after the last clock read. Worst table from the module's
    own constants (4 GETs + 4 POSTs at their timeouts, plus backoff) + 60 s for the AM frontier read
    and merge (25.5 s + 20.9 s measured 2026-12-10 on the desktop mirror)."""
    backoff = sum(min(2 ** a, 20) for a in range(scb.MAX_ATTEMPTS - 1))
    worst_table_s = (scb.MAX_ATTEMPTS * scb.GET_TIMEOUT + backoff) + \
                    (scb.MAX_ATTEMPTS * scb.POST_TIMEOUT + backoff) + 2 * scb.RATE
    assert 45 * 60 - scb.BUDGET_MIN_DEFAULT * 60 > worst_table_s + 60, worst_table_s
