"""A frankfurter pass that fetched no rows merges nothing, and must say so.

THE DEFECT (daily run of 2026-12-07). The one range request failed with a transient error. With no
row fetched, `frankfurter.update` returns before `merge.merge_and_write`, but it reported neither
`series_cursors` nor `merged_rows`. The orchestrator's no-cursors branch then could not tell "nothing
merged" from "merged, series unknown": it booked a `full_rederive_owed` row and the source joined the
health gate, for a pass that wrote nothing. Only a desktop campaign stamp clears that row.

THE RULE PINNED HERE. On the no-rows path the fetcher reports `merged_rows=0`. The orchestrator reads
that as "nothing merged, proven by the fetcher" and books no debt. The pass stays `partial` (the
transient failure is still reported) and no success is recorded.

Each test names its negative control: the same pass with `merged_rows` not reported still books.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import os
import sys
import types
import unittest.mock as mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import config, merge, orchestrate, registry          # noqa: E402
from updater.errors import TransientError                         # noqa: E402
from updater.state import StateStore                              # noqa: E402
from updater.strategies import fetchers                           # noqa: E402
from updater.strategies.base import Strategy, Unit                # noqa: E402
from updater.strategies.fetchers import frankfurter               # noqa: E402

STORE_ROWS = 4


def _seed_store(root):
    """A small frankfurter store: two currencies, two recent business days."""
    d = os.path.join(root, frankfurter.SOURCE)
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, frankfurter.FILE)
    day1 = dt.date.today() - dt.timedelta(days=4)
    day2 = dt.date.today() - dt.timedelta(days=3)
    pq.write_table(pa.table({
        "series_key": pa.array(["EURUSD", "EURGBP", "EURUSD", "EURGBP"], pa.string()),
        "obs_date": pa.array([day1, day1, day2, day2], pa.date32()),
        "value": pa.array([1.1, 0.85, 1.2, 0.86], pa.float64()),
    }), path)
    return d, path


@pytest.fixture
def env(tmp_path, monkeypatch):
    """A local store under tmp_path, an API that always fails transiently, and a merge that counts its calls."""
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    root = str(tmp_path / "store")
    monkeypatch.setattr(config, "source_dir", lambda sid: os.path.join(root, sid))
    d, path = _seed_store(root)

    calls = {"http": 0, "merge": 0}

    def no_network(session, url, tries=5):
        calls["http"] += 1
        raise TransientError("frankfurter HTTP 503")

    real_merge = merge.merge_and_write

    def counting_merge(*a, **k):
        calls["merge"] += 1
        return real_merge(*a, **k)

    monkeypatch.setattr(frankfurter, "_get_json", no_network)
    monkeypatch.setattr(frankfurter, "time", types.SimpleNamespace(sleep=lambda s: None))
    monkeypatch.setattr(merge, "merge_and_write", counting_merge)
    return types.SimpleNamespace(dir=d, path=path, calls=calls, tmp=tmp_path)


def _unit(env, run_location="any"):
    return Unit(source_id=frankfurter.SOURCE, unit_id="_all", strategy="extend_by_date", cadence="daily",
                out_paths=[env.dir], config={"run_location": run_location, "live": True})


def _derive(unit, res, store):
    with mock.patch.object(orchestrate, "_catalog_series_count", return_value=46, create=True):
        return orchestrate._derive_changed_csvs(unit, res, blob=None, store=store)


def _books(note):
    return note is not None and note.startswith(orchestrate._NO_CURSORS_NOTE)


# ---- the fetcher ------------------------------------------------------------------------------------------

def test_a_pass_that_fetched_nothing_reports_that_it_merged_nothing(env):
    before = open(env.path, "rb").read()
    res = frankfurter.update(_unit(env), None)
    assert env.calls["http"] == 1, "precondition: the one range request was made and failed"
    assert env.calls["merge"] == 0, "precondition: the no-rows path does not call merge_and_write"
    assert open(env.path, "rb").read() == before, "precondition: the store file is untouched"
    assert res.status == "partial", "the transient failure is still reported"
    assert "transient-failed" in (res.error or "")
    assert not res.series_cursors, "no row was fetched, so there is no cursor to report"
    assert res.obs == STORE_ROWS, "obs is the store total, which is why the orchestrator cannot use it"
    assert res.merged_rows == 0, "the fetcher must state that this pass merged nothing"


def test_the_stored_note_names_the_window_and_the_reason(env):
    """The run of 2026-12-07 stored "1/1 sub-unit(s) transient-failed; will retry" and nothing else: the
    exception text was dropped at the catch, so the cause of that failure is not known."""
    res = frankfurter.update(_unit(env), None)
    assert "frankfurter HTTP 503" in res.error, "the reason of the failure must reach the stored note"
    assert f"..{dt.date.today().isoformat()}: " in res.error, "the note names the date window that failed"


def test_a_pass_that_fetched_rows_still_reports_cursors_and_no_zero_claim(env, monkeypatch):
    """Control for the claim: on the path that DOES merge, merged_rows stays unreported and the
    cursors name every currency fetched, so that pass derives its CSVs as before."""
    day = dt.date.today().isoformat()
    monkeypatch.setattr(frankfurter, "_get_json",
                        lambda session, url, tries=5: {"rates": {day: {"USD": 1.3, "GBP": 0.87}}})
    res = frankfurter.update(_unit(env), None)
    assert env.calls["merge"] == 1
    assert res.status == "ok"
    assert res.merged_rows is None, "a merging pass must not claim zero"
    assert set(res.series_cursors) == {"EURUSD", "EURGBP"}


# ---- the orchestrator's no-cursors branch ------------------------------------------------------------------

def test_the_no_fetch_pass_books_no_rederive_note(env):
    """A cloud-route unit with no accounted turn in state: the store check cannot clear it, so only the
    fetcher's own statement stops the debt."""
    store = StateStore(path=str(env.tmp / "state.db"))
    unit = _unit(env)
    res = frankfurter.update(unit, None)
    failed, note, deferred, reasons = _derive(unit, res, store)
    assert note is None, note
    assert failed == [] and deferred == [] and reasons == {}
    # negative control: the same Result without the statement books, so this seam can fail
    _, booked, _, _ = _derive(unit, dataclasses.replace(res, merged_rows=None), store)
    assert _books(booked)


# ---- through the real run_once -----------------------------------------------------------------------------

class _Strat(Strategy):
    name = "sim"

    def __init__(self, fn):
        self.fn = fn

    def detect_change(self, unit, us):
        return "v-new"

    def run(self, unit, since=None):
        return self.fn(unit, since)


def _run_once(env, monkeypatch, fn):
    unit = Unit(source_id=frankfurter.SOURCE, unit_id="_all", strategy="sim", cadence="daily",
                out_paths=[env.dir], config={"run_location": "local", "live": True})
    for k in ("AQUEDUCT_LIVE_ONLY", "GITHUB_ACTIONS", "AQUEDUCT_UNIT_TIMEOUT_MIN"):
        monkeypatch.delenv(k, raising=False)
    mp = monkeypatch
    mp.setattr(orchestrate, "_RUN_DEADLINE_TS", None)
    mp.setattr(registry, "validate", lambda *a, **k: [])
    mp.setattr(registry, "all_units", lambda *a, **k: [unit])
    mp.setattr(fetchers, "get", lambda s: types.SimpleNamespace())
    mp.setattr(orchestrate, "_has_adapter", lambda u: True)
    mp.setattr(orchestrate, "_wrong_location", lambda u: False)
    mp.setattr(orchestrate, "_protected", lambda u: False)
    mp.setattr(orchestrate, "_is_live", lambda u: True)
    mp.setattr(orchestrate, "_served_by_lane", lambda s: False)
    mp.setattr(orchestrate, "_catalog_series_count", lambda s: 46, raising=False)
    mp.setattr(orchestrate, "_drain_csv_retry_queue", lambda *a, **k: None)
    mp.setattr(orchestrate, "_drain_leftover_retries", lambda *a, **k: None)
    strat = _Strat(fn)
    mp.setattr(orchestrate, "get_strategy", lambda name: strat)
    store = StateStore(str(env.tmp / "state.db"))
    orchestrate.run_once(store=store, force=True)
    return store


def _owed(store):
    return [r for r in store.full_rederives_owed() if r["source_id"] == frankfurter.SOURCE]


def _last_run(store):
    return store.db.execute("SELECT status, note FROM runs WHERE source_id=? ORDER BY id DESC LIMIT 1",
                            (frankfurter.SOURCE,)).fetchone()


def test_run_once_a_no_fetch_pass_books_no_full_rederive_owed(env, monkeypatch):
    store = _run_once(env, monkeypatch, frankfurter.update)
    status, note = _last_run(store)
    assert status == "partial" and "transient-failed" in note, (status, note)
    assert env.calls["merge"] == 0
    assert _owed(store) == [], "a pass that merged nothing must not owe a full re-derive"


def test_run_once_negative_control_without_the_statement_the_same_pass_books(env, monkeypatch):
    """The same pass with merged_rows not reported (the code before this fix) books the debt: no accounted
    turn is in state, so the store check answers 'cannot tell'. This shows the test above can fail."""
    def unfixed(unit, since):
        return dataclasses.replace(frankfurter.update(unit, since), merged_rows=None)
    store = _run_once(env, monkeypatch, unfixed)
    assert len(_owed(store)) == 1
