"""A pip pass that fetched no rows merges nothing, and must say so.

THE DEFECT (daily run of 2026-12-06). The one request for the versions catalog failed. `pip.update`
returned before `merge.merge_and_write`, but it reported neither `series_cursors` nor `merged_rows`.
The orchestrator's no-cursors branch then could not tell "nothing merged" from "merged, series unknown":
it booked a `full_rederive_owed` row, and pip joined the health gate for a pass that wrote nothing.
Same class as frankfurter (tests/test_frankfurter_no_fetch_no_debt.py). pip has two such returns: no
release readable, and every poverty line failed.

Each no-fetch case has its negative control: the same Result with `merged_rows` not reported books.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import os
import types
import unittest.mock as mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from updater import config, merge, orchestrate
from updater.errors import DefinitiveError
from updater.state import StateStore
from updater.strategies.base import Unit
from updater.strategies.fetchers import pip

RELEASE = "20260324_2017_01_02_PROD"


class _Resp:
    def __init__(self, status, payload=None):
        self.status_code = status
        self._payload = payload
        self.content = b"x"

    def json(self):
        if self._payload is None:
            raise ValueError("no JSON")
        return self._payload


@pytest.fixture
def env(tmp_path, monkeypatch):
    """A small pip store, a merge that counts its calls, and no request to the publisher."""
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    root = str(tmp_path / "store")
    monkeypatch.setattr(config, "source_dir", lambda sid: os.path.join(root, sid))
    d = os.path.join(root, pip.SOURCE)
    os.makedirs(d)
    path = os.path.join(d, "pip.parquet")
    pq.write_table(pa.table({
        "series_key": pa.array(["PIP:headcount:AAA:215"], pa.string()),
        "obs_date": pa.array([dt.date(2019, 12, 31)], pa.date32()),
        "value": pa.array([0.5], pa.float64()),
    }), path)
    calls = {"merge": 0}
    real_merge = merge.merge_and_write

    def counting_merge(*a, **k):
        calls["merge"] += 1
        return real_merge(*a, **k)

    monkeypatch.setattr(merge, "merge_and_write", counting_merge)
    monkeypatch.setattr(pip.time, "sleep", lambda s: None)
    unit = Unit(source_id=pip.SOURCE, unit_id="_all", strategy="extend_by_date", cadence="irregular",
                out_paths=[d], config={"run_location": "any", "live": True})
    return types.SimpleNamespace(path=path, calls=calls, unit=unit, tmp=tmp_path)


def _no_release(monkeypatch):
    monkeypatch.setattr(pip, "_current_release_for_ppp", lambda *a, **k: None)


def _every_line_503(monkeypatch):
    monkeypatch.setattr(pip, "_current_release_for_ppp", lambda *a, **k: RELEASE)
    monkeypatch.setattr(pip.requests, "get", lambda *a, **k: _Resp(503))


NO_FETCH = {"versions catalog unreadable": _no_release, "every poverty line fails": _every_line_503}


def _derive_note(env, res):
    store = StateStore(path=str(env.tmp / "state.db"))
    try:
        with mock.patch.object(orchestrate, "_catalog_series_count", return_value=1, create=True):
            return orchestrate._derive_changed_csvs(env.unit, res, blob=None, store=store)[1]
    finally:
        store.db.close()


@pytest.mark.parametrize("case", sorted(NO_FETCH))
def test_a_no_fetch_pass_reports_that_it_merged_nothing(env, monkeypatch, case):
    NO_FETCH[case](monkeypatch)
    with open(env.path, "rb") as f:
        before = f.read()
    res = pip.update(env.unit, None)
    assert env.calls["merge"] == 0, "precondition: this path does not call merge_and_write"
    with open(env.path, "rb") as f:
        assert f.read() == before, "precondition: the store file is untouched"
    assert res.status == "partial" and "transient-failed" in res.error, "the failure is still reported"
    assert res.obs == 1, "obs is the store total, which is why the orchestrator cannot use it"
    assert res.merged_rows == 0


@pytest.mark.parametrize("case", sorted(NO_FETCH))
def test_a_no_fetch_pass_books_no_rederive_debt(env, monkeypatch, case):
    NO_FETCH[case](monkeypatch)
    res = pip.update(env.unit, None)
    assert _derive_note(env, res) is None
    # negative control: the same Result without the statement books, so the line above can fail
    note = _derive_note(env, dataclasses.replace(res, merged_rows=None))
    assert note is not None and note.startswith(orchestrate._NO_CURSORS_NOTE)


def test_a_pass_that_merged_does_not_claim_zero(env, monkeypatch):
    """Control: nine lines answer and one fails. Rows are merged, so the pass reports its cursors and
    does not say that nothing was merged."""
    monkeypatch.setattr(pip, "_current_release_for_ppp", lambda *a, **k: RELEASE)
    bad = pip.POV_LINES[-1]

    def get(url, params=None, **k):
        if params["povline"] == bad:
            return _Resp(503)
        return _Resp(200, [{"country_code": "AAA", "reporting_year": 2020, "headcount": 0.4}])

    monkeypatch.setattr(pip.requests, "get", get)
    res = pip.update(env.unit, None)
    assert env.calls["merge"] == 1
    assert res.status == "partial"
    assert res.merged_rows is None
    assert res.series_cursors


def test_a_structural_break_still_raises(env, monkeypatch):
    """The statement does not hide a real break: a removed release (HTTP 404) is still definitive."""
    monkeypatch.setattr(pip, "_current_release_for_ppp", lambda *a, **k: RELEASE)
    monkeypatch.setattr(pip.requests, "get", lambda *a, **k: _Resp(404))
    with pytest.raises(DefinitiveError):
        pip.update(env.unit, None)
