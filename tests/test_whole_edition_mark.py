"""The real run_once gives an edition its mark after the CSV step, and only then (updater/edition.py)."""
import types

import pytest

from updater import edition, health, orchestrate, registry
from updater.state import StateStore
from updater.strategies import fetchers
from updater.strategies.base import Result, Strategy, Unit


@pytest.fixture
def one_pass(tmp_path, monkeypatch):
    store = StateStore(str(tmp_path / "state.db"))
    unit = Unit(source_id="simsrc", unit_id="_all", strategy="sim", cadence="monthly", out_paths=[],
                config={"run_location": "local", "live": True})
    for k in ("AQUEDUCT_LIVE_ONLY", "GITHUB_ACTIONS", "AQUEDUCT_UNIT_TIMEOUT_MIN"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "600")
    csv = {"answer": ([], None, [], {})}
    calls = []

    def finish(marks, made):
        assert csv.get("done"), "before the CSV step"
        calls.append((marks, made))
        return None if made else "EDITION OPEN: x"

    def derive(*_a):
        csv["done"] = True
        if isinstance(csv["answer"], BaseException):
            raise csv["answer"]
        return csv["answer"]
    for name, value in (("_RUN_DEADLINE_TS", None), ("_has_adapter", lambda u: True), ("_wrong_location", lambda u: False),
                        ("_protected", lambda u: False), ("_is_live", lambda u: True), ("_served_by_lane", lambda sid: False),
                        ("_derive_changed_csvs", derive), ("_drain_csv_retry_queue", lambda *a, **k: None),
                        ("_drain_leftover_retries", lambda *a, **k: None)):
        monkeypatch.setattr(orchestrate, name, value)
    monkeypatch.setattr(registry, "validate", lambda *a, **k: [])
    monkeypatch.setattr(registry, "all_units", lambda *a, **k: [unit])
    monkeypatch.setattr(fetchers, "get", lambda sid: types.SimpleNamespace())
    monkeypatch.setattr(edition, "finish", finish)

    def go(result, answer=None):
        class S(Strategy):
            name = "sim"

            def detect_change(self, unit, us):
                return "v"

            def run(self, unit, since=None):
                return result
        monkeypatch.setattr(orchestrate, "get_strategy", lambda name: S())
        if answer is not None:
            csv["answer"] = answer
        orchestrate.run_once(store=store, force=True)
        return calls, store.get_unit("simsrc", "_all")
    return go


MARKS = {"source": "simsrc", "file": "f.parquet", "done": [["e1", "0" * 12, 1]], "notused": [], "csvs": True}


def _res(**kw):
    return Result(**{"status": "ok", "obs": 10, "new_vintage": "v", "merged_rows": 1, "changed_keys": {"A": "2026-12-31"}, "error": "note", **kw})


def test_all_csvs_made(one_pass):
    calls, us = one_pass(_res(edition=MARKS))
    assert calls == [(MARKS, True)] and us["status"] == "ok"


@pytest.mark.parametrize("answer", [(["A"], "1 CSV failed", [], {}), ([], None, ["A"], {}), ([], "csv_derive crashed: x", [], {}),
                                    orchestrate.UnitTimeout("csv phase")])
def test_a_csv_that_is_not_made_leaves_the_edition_open(one_pass, answer):
    calls, us = one_pass(_res(edition=MARKS), answer)
    assert calls == [(MARKS, False)] and us["status"] == "partial" and "EDITION OPEN" in us["last_error"]


def test_a_note_on_series_without_a_page_does_not_leave_it_open(one_pass):
    calls, us = one_pass(_res(edition=MARKS), ([], "csv coverage note: 3 changed keys have no catalogue row", [], {}))
    assert calls == [(MARKS, True)] and us["status"] == "ok"


def test_without_an_edition_nothing_is_asked(one_pass):
    calls, us = one_pass(_res())
    assert calls == [] and us["status"] == "ok"


def test_the_health_report_asks_only_for_a_source_with_a_permission(monkeypatch):
    import inspect
    src = inspect.getsource(health.assess)
    assert '(e.get("whole_edition") or {}).get("allow")' in src and "edition.permission_open(sid" in src
    monkeypatch.setattr(edition, "_Records", lambda *a: pytest.fail("the store was asked"))
    assert edition.permission_open("x", None) is None and edition.permission_open("x", {"file": "f.parquet"}) is None
