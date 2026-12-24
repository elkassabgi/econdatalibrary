"""An id the pass's own retry drain has just derived is not queued again, and a booking keeps the age of its debt.

THE DEFECT (run 51341499501, 2026-12-23). run_once drains the queue after the fresh derive and queued that derive's
budget-deferred ids after the drain. insee_bdm: 31,856 queued, "cleared 20,000", 38,436 at the end - the whole
deferred set, the drained ids included. And each such booking reset enqueued_utc, so the source read 0 days old.
"""
from __future__ import annotations

import pytest

from tests.test_drain_retry_on_no_change import SRC, _ids, _Strategy, rig  # noqa: F401 - rig is a fixture
from updater import derive, orchestrate
from updater.state import StateStore
from updater.strategies.base import Result

OLD = "2026-11-27T00:00:00+00:00"


def _merged(ids):
    keys = {s.split(":", 1)[1]: "2026-01-01" for s in ids}
    return Result(status="ok", obs=len(ids), new_vintage="v2", series_cursors=keys, changed_keys=keys)


@pytest.fixture
def two_phase(rig, monkeypatch):  # noqa: F811
    """run(queued, fresh, reach): the fresh derive PUTs the first `reach` changed ids and defers the rest; the drain
    derives every id it is given except `rig.fail`. Both go through run_once's real call sites."""
    real = derive.derive_and_put
    calls = []
    monkeypatch.setattr(orchestrate, "_map_changed",
                        lambda s, changed, merge_measured: ([f"{s}:{k}" for k in changed], []))

    def run(queued, fresh, reach, cap=None):
        rig.seed(SRC, queued, when=OLD)
        if cap is not None:
            monkeypatch.setattr(orchestrate, "_CSV_RETRY_CAP", cap)

        def fake(series_ids, blob, budget_min=None, **kw):
            calls.append(list(series_ids))
            if len(calls) > 1:
                return real(series_ids, blob, budget_min, **kw)
            out = real(series_ids[:reach], blob, budget_min, **kw)
            rest = list(series_ids[reach:])
            out.update(deferred=len(rest), deferred_ids=rest, failed=list(out["failed"]) + rest)
            return out
        monkeypatch.setattr(derive, "derive_and_put", fake)
        rig.run(strategy=_Strategy(result=_merged(fresh), vintage="v2"))
        return calls
    return run


def test_a_drained_id_is_not_queued_again(rig, two_phase, capsys):  # noqa: F811
    ids = _ids(10)
    calls = two_phase(queued=ids[6:], fresh=ids, reach=4)               # deferred: 4..9; queued and drained: 6..9
    assert calls[0] == ids and sorted(calls[1]) == ids[6:], "fresh derive, then the drain of the old queue"
    assert set(rig.queue()) == {ids[4], ids[5]}, "only the ids nobody derived in this pass"
    assert "4 of 6 budget-deferred id(s) were derived by this pass's retry drain - not queued again" \
        in capsys.readouterr().out


def test_an_id_past_the_cap_or_refailed_stays_queued_with_its_age(rig, two_phase, capsys):  # noqa: F811
    ids = _ids(10)
    rig.fail = {ids[6]}
    two_phase(queued=ids[6:], fresh=ids, reach=4, cap=2)                # the drain takes 6 (fails) and 7 (derived)
    q = rig.queue()
    assert set(q) == set(ids[4:]) - {ids[7]}
    assert {s: q[s]["enqueued_utc"] == OLD for s in q} == {s: s in ids[6:] for s in q}, \
        "an id queued before keeps its first booking; a new one is stamped now"
    assert "1 of 6 budget-deferred id(s) were derived" in capsys.readouterr().out, "cleared, not attempted"


def test_with_no_deferral_nothing_changes(rig, two_phase, capsys):  # noqa: F811
    ids = _ids(4)
    two_phase(queued=ids[2:], fresh=ids, reach=4)
    assert rig.queue() == {} and "not queued again" not in capsys.readouterr().out


@pytest.mark.parametrize("summary", [None, {}, {"cleared_ids": []}, "not a summary"])
def test_a_drain_that_reports_nothing_removes_nothing(summary):
    assert orchestrate._without_drained(["s:1", "s:2"], summary) == ["s:1", "s:2"]


def test_the_age_is_the_age_of_the_first_booking(tmp_path):
    st = StateStore(path=str(tmp_path / "state.db"))
    st.enqueue_csv_retry("src", ["src:a", "src:b"], "first")
    st.db.execute("UPDATE csv_retry_queue SET enqueued_utc=? WHERE series_id='src:a'", (OLD,))
    st.db.execute("UPDATE csv_retry_queue SET enqueued_utc=NULL WHERE series_id='src:b'")
    st.db.commit()
    st.enqueue_csv_retry("src", ["src:a", "src:b"], "again")
    q = {r["series_id"]: r for r in st.csv_retries("src")}
    assert (q["src:a"]["enqueued_utc"], q["src:a"]["attempts"], q["src:a"]["last_error"]) == (OLD, 2, "again")
    assert q["src:b"]["enqueued_utc"], "a row with no stamp gets one, as before"
    assert st.csv_retry_backlog()["src"][1] == OLD, "the health signal reads the real age"
    st.clear_csv_retries(["src:a"])
    st.enqueue_csv_retry("src", ["src:a"], "new debt")
    assert {r["series_id"]: r for r in st.csv_retries("src")}["src:a"]["enqueued_utc"] > OLD, \
        "a paid debt that comes back is a new debt"
    st.close()
