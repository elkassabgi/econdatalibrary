"""treasury: a table that the publisher stopped updating is named in the mail.

A stopped table still answers with its old rows, so a pass ends well and brings nothing (2026-10-16: the auction, FRN and TIPS
tables got successors with a new address, and nobody saw it for ten weeks)."""
import datetime as dt
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

import updater.send_digest as sd
from updater import health
from updater.errors import TransientError
from updater.notes import REST_NOTE, STOPPED_NOTE
from updater.orchestrate import UnitTimeout
from updater.strategies.base import NON_FAILURE_NOTES, Unit
from updater.strategies.fetchers import treasury as t

from test_digest_fallback_route import MAIL_CASES, SHOWN, T2, T3, _add_run, _gate, _run, _send, _write_state

TODAY = dt.date(2026, 12, 24)
P = "v1/accounting/od/"


def _set(*apis, title="Some Data"):
    return {"title": title, "apis": [{"endpoint_txt": f"/services/api/fiscal_service/{P}{leaf}", "last_updated": day,
                                      "update_frequency": f} for leaf, f, day in apis]}


def _names(listed, *held):
    return t._stopped(listed, [P + h for h in held], TODAY)


@pytest.mark.parametrize("rhythm, day, still", [
    ("Daily", "2026-12-10", False), ("Daily", "2026-12-09", True), ("Weekly", "2026-11-26", False), ("Weekly", "2026-11-25", True),
    ("Monthly", "2026-10-23", False), ("Monthly", "2026-10-22", True), ("Quarterly", "2026-08-06", False),
    ("Quarterly", "2026-08-05", True), ("Semi-Annually", "2026-03-19", False), ("Semi-Annually", "2026-03-18", True),
    ("Annually", "2025-10-20", False), ("Annually", "2025-10-19", True),
    ("As Needed", "2001-01-01", False), ("Daily (Discontinued)", "2020-07-02", False)])
def test_the_last_update_is_compared_with_the_rhythm(rhythm, day, still):
    assert _names([_set(("a", rhythm, day))], "a") == ([f"a ({day})"] if still else [], [])


def test_a_later_version_in_the_same_dataset_stops_a_table_without_a_rhythm():
    old = ("upcoming", "As Needed", "2026-10-16")
    assert _names([_set(old, ("upcoming_v2", "As Needed", "2026-12-18"))], "upcoming")[0] == ["upcoming (2026-10-16)"]
    assert _names([_set(old, ("upcoming_v2", "As Needed", "2026-10-01"))], "upcoming")[0] == []
    assert _names([_set(old, ("upcoming_v2", "As Needed", "2026-11-12"))], "upcoming")[0] == [], "27 days: both can live"
    assert _names([_set(old, ("upcoming_v2", "As Needed", "2026-11-13"))], "upcoming")[0] == ["upcoming (2026-10-16)"]
    assert _names([_set(old, ("upcoming_volume", "As Needed", "2026-12-18"))], "upcoming")[0] == [], "no version"
    assert _names([_set(old), _set(("upcoming_v2", "As Needed", "2026-12-18"))], "upcoming")[0] == [], "another dataset"
    assert _names([_set(old, ("upcoming_other", "As Needed", "2026-12-18"))], "upcoming")[0] == []


def test_what_the_publisher_calls_discontinued_is_not_named_and_what_left_the_list_is():
    listed = [_set(("a", "Monthly", "2022-07-25"), title="Bonds (Discontinued)"), {"title": None, "apis": None},
              {"title": "x", "apis": [{"endpoint_txt": None, "last_updated": "2026-01-01"}]}]
    assert _names(listed, "a", "b") == ([], [P + "b"])
    assert _names([_set(("c", "Daily (Discontinued)", "2020-07-02"), ("c_v2", "Daily", "2026-12-23"))], "c") == ([], [])


def test_a_list_without_tables_is_no_list():
    with pytest.raises(TransientError):
        _names([], "a")


# ------------------------------------------------------------------------------------------------------- a whole pass
@pytest.fixture
def one(tmp_path, monkeypatch):
    f = tmp_path / "slug__a.parquet"
    pq.write_table(pa.table({"series_key": [P + "a"], "obs_date": pa.array([dt.date(2026, 10, 16)], pa.date32()),
                             "record_date": ["2026-10-16"], "x_amt": ["1"]}), f)
    monkeypatch.setattr(t.config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(t, "_load_catalog", lambda d: ({}, {f.name: P + "a"}))
    monkeypatch.setattr(t.time, "sleep", lambda s: None)
    monkeypatch.setattr(t.blob, "list_parquets", lambda d: [f.name])

    def run(meta):
        class Session:
            asked = []

            def get(self, url, timeout):
                self.asked.append((url, timeout))
                if isinstance(meta, Exception):
                    raise meta
                r = requests.Response()
                r.status_code, r._content = meta if isinstance(meta, tuple) else (200, json.dumps(meta).encode())
                return r
        run.session = Session()
        monkeypatch.setattr(t, "_session", lambda: run.session)
        monkeypatch.setattr(t, "_request", lambda *a: {"data": [], "meta": {"total-pages": 1, "total-count": 0}})
        return t.update(Unit("treasury", "_all", "extend_by_date"), None)
    return run


def test_a_pass_that_brings_nothing_names_the_stopped_table_and_stays_no_change(one):
    res = one([_set(("a", "Daily", "2020-01-01"))])
    assert res.status == "no_change" and res.error == f"no new rows; {STOPPED_NOTE} 1 of 1 tables, last updated on: a (2020-01-01)"


def test_a_pass_with_living_tables_says_nothing(one):
    res = one([_set(("a", "Daily", str(dt.date.today())))])
    assert res.error == "no new rows"


@pytest.mark.parametrize("answer, said", [
    (requests.Timeout("x"), "Timeout"), ((503, b""), "HTTPError"), ((200, b"<html>"), "JSONDecodeError"),
    ({"error": "x"}, "AttributeError"), (5, "TypeError"), ([], "TransientError")])
def test_a_list_that_does_not_come_is_said_and_costs_no_rows(one, answer, said):
    res = one(answer)
    assert res.status == "no_change" and f"{STOPPED_NOTE} the publisher's list of tables could not be read ({said})" in res.error
    assert one.session.asked == [(t.META_URL, (10, 30))], "one try, at most 40 seconds of silence"


def test_the_hard_limit_of_the_unit_goes_through(one):
    with pytest.raises(UnitTimeout):
        one(UnitTimeout("45 minutes"))


def test_a_held_table_that_is_not_in_the_list_is_counted(one):
    res = one([_set(("b", "Daily", str(dt.date.today())))])
    assert "list note: 1 held, not in the publisher's list" in res.error


# ----------------------------------------------------------------------------------------------------------- the mail
NOTE = f"{STOPPED_NOTE} 2 of 180 tables, last updated on: a (2026-10-16), b (2026-10-15)"


def test_the_note_is_no_failure():
    assert STOPPED_NOTE in NON_FAILURE_NOTES
    clean = "3 sub-unit(s) attempted, none failed; 2 deferred by budget, not reached in this pass [x, y]"
    assert health._is_clean_deferral_note(f"{clean}; {NOTE}")


def test_the_mail_prints_the_names_of_an_ok_pass_beside_a_rest(tmp_path, monkeypatch, capsys):
    _write_state(tmp_path, MAIL_CASES)
    _add_run(tmp_path, T3, "ok", f"no new rows; {NOTE}; {REST_NOTE} 1 units not asked until 2027-01-17")
    _gate(tmp_path, monkeypatch, capsys)
    sent = _send(tmp_path, monkeypatch, capsys)
    for part in (sd.STOPPED_HEAD, "2 of 180 tables, last updated on: a (2026-10-16), b (2026-10-15)", sd.REST_HEAD):
        assert part in sent["body"]
    assert "2 of 180 tables" in sent["html"]


def test_many_names_are_not_cut_at_150_signs_and_no_note_gives_no_heading():
    long = f"{STOPPED_NOTE} " + "x" * 800
    got = sd.stopped_lines([_run(T2, note=long)], SHOWN, STOPPED_NOTE)
    assert got[0] == sd.STOPPED_HEAD and got[1].endswith("x" * 800) and len(got) == 3
    assert sd.stopped_lines([_run(T2, note="+1 new rows")], SHOWN, STOPPED_NOTE) == []
