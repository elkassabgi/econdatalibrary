"""insee_bdm asks each flow for its full history when the last full answer is FULL_DAYS old, so a revised old year arrives.

The same rig as test_insee_bdm_changed_keys (the real run_once, update(), merge, owed mark and state store), but INSEE
answers here as it does in life: with ?startPeriod=<year> it leaves the earlier years out.
"""
from __future__ import annotations

import datetime as dt
import json
import os

import pytest

pytest.importorskip("pyarrow")

import requests  # noqa: E402

from tests.test_drain_retry_on_no_change import SRC, rig  # noqa: E402,F401 - rig is a fixture
from tests.test_insee_bdm_changed_keys import Insee  # noqa: E402
from updater.errors import TransientError  # noqa: E402
from updater.strategies.fetchers import insee_bdm as M  # noqa: E402

TODAY = dt.date.today()
Y = TODAY.year


class Real(Insee):
    def __init__(self, rig, mp):  # noqa: F811
        self.urls, self.no_full = [], set()
        super().__init__(rig, mp)

    def _get(self, sess, url, *a):
        f, _, start = url.split("/data/")[1].partition("?startPeriod=")
        self.urls.append((f, start))
        if not start and f in self.no_full:
            raise TransientError("the answer broke off")
        root = super()._get(sess, url)
        for s in list(root) if start else []:
            for o in list(s):
                if o.get("TIME_PERIOD")[:4] < start:
                    s.remove(o)
        return root

    def full_file(self):
        return os.path.join(self.dir, M.FULL_HISTORY)

    def days(self, day=None):
        if day is not None:
            with open(self.full_file(), "w") as fh:
                json.dump({f: day for f in ("F1", "F2")}, fh)
        with open(self.full_file()) as fh:
            return json.load(fh)

    def value(self, f, key, date):
        t = M.blob.read_table(self.file(f)).to_pylist()
        return next(r["value"] for r in t if r["idbank"] == key and str(r["obs_date"])[:7] == date)


@pytest.fixture
def insee(rig, monkeypatch):  # noqa: F811
    from tests import test_insee_bdm_changed_keys as T
    monkeypatch.setattr(T, "BASE", {"F1": {"A": {"1994-02": 1.0, f"{Y}-01": 1.0}, "B": {"1994-02": 1.0, f"{Y}-01": 1.0}},
                                    "F2": {"C": {"1994-02": 1.0, f"{Y}-01": 1.0}}})
    x = Real(rig, monkeypatch)
    x.recorded()
    return x


def test_1_a_revised_old_year_reaches_the_store_and_the_csv_step(insee):
    insee.data["F1"]["A"]["1994-02"] = 7.0
    assert insee.turn() == ("ok", {"A"})
    assert insee.urls == [("F1", ""), ("F2", "")], "one request for each flow, in full"
    assert insee.value("F1", "A", "1994-02") == 7.0
    assert insee.days() == {"F1": TODAY.isoformat(), "F2": TODAY.isoformat()}


def test_2_soon_after_only_the_newest_year_is_asked(insee):
    insee.turn()
    insee.urls.clear()
    insee.data["F1"]["A"]["1994-02"] = 7.0
    insee.data["F2"]["C"][f"{Y}-01"] = 3.0
    assert insee.turn() == ("ok", {"C"})
    assert insee.urls == [("F1", str(Y)), ("F2", str(Y))]


@pytest.mark.parametrize("age, start", [(M.FULL_DAYS - 1, str(Y)), (M.FULL_DAYS, ""), (-2, "")])
def test_3_the_age_decides(insee, age, start):
    insee.days((TODAY - dt.timedelta(days=age)).isoformat())
    insee.turn()
    assert insee.urls == [("F1", start), ("F2", start)]


@pytest.mark.parametrize("text", ["", "{", "[]", "null", '{"F1": 5, "F2": null}', '{"F1": "soon"}'])
def test_4_a_file_that_cannot_be_used_means_in_full(insee, text):
    with open(insee.full_file(), "w") as fh:
        fh.write(text)
    assert insee.turn()[0] == "ok"
    assert insee.urls == [("F1", ""), ("F2", "")]


def test_5_no_full_answer_the_tail_is_merged_the_pass_is_partial_and_the_full_one_stays_due(insee):
    insee.no_full = {"F1"}
    insee.data["F1"]["A"].update({"1994-02": 7.0, f"{Y}-01": 2.0})
    assert insee.turn() == ("partial", {"A"})
    assert insee.urls == [("F1", ""), ("F1", str(Y)), ("F2", "")]
    assert insee.value("F1", "A", f"{Y}-01") == 2.0 and insee.value("F1", "A", "1994-02") == 1.0
    assert "F1: full history not received" in insee.rig.state.get_unit(SRC, "_all")["last_error"]
    assert set(insee.days()) == {"F2"}
    insee.no_full = set()
    insee.urls.clear()
    assert insee.turn() == ("ok", {"A"})
    assert insee.urls == [("F1", ""), ("F2", str(Y))], "only the flow that is still due is asked in full"
    assert insee.value("F1", "A", "1994-02") == 7.0


def test_5b_when_the_time_for_full_answers_is_over_the_rest_gets_the_tail_and_is_asked_in_full_next(insee, monkeypatch):
    spent = iter([False, True])
    monkeypatch.setattr(M.Deadline, "spent", lambda self: next(spent, False))
    insee.data["F1"]["A"]["1994-02"] = insee.data["F2"]["C"]["1994-02"] = 7.0
    insee.data["F2"]["C"][f"{Y}-01"] = 2.0
    assert insee.turn() == ("partial", {"A", "C"})
    assert insee.urls == [("F1", ""), ("F2", str(Y))]
    assert insee.value("F2", "C", "1994-02") == 1.0 and insee.value("F2", "C", f"{Y}-01") == 2.0
    assert "deferred" in insee.rig.state.get_unit(SRC, "_all")["last_error"]
    insee.urls.clear()
    assert insee.turn() == ("ok", {"C"})
    assert insee.urls == [("F1", str(Y)), ("F2", "")]
    assert insee.value("F2", "C", "1994-02") == 7.0


def test_6_killed_in_the_merge_the_full_answer_is_not_booked(insee, monkeypatch):
    def die(*a, **k):
        raise KeyboardInterrupt
    with monkeypatch.context() as m:
        m.setattr(M.merge, "merge_and_write", die)
        with pytest.raises(KeyboardInterrupt):
            M.update(None, None)
    assert not os.path.exists(insee.full_file())


def test_7_a_value_dated_in_a_later_year_does_not_hide_this_year(insee):
    insee.data["F1"]["A"][f"{Y + 1}-12"] = 1.0
    insee.turn()
    insee.urls.clear()
    insee.data["F1"]["A"][f"{Y}-01"] = 4.0
    assert insee.turn() == ("ok", {"A"})
    assert insee.urls[0] == ("F1", str(Y))


def test_8_a_stored_row_that_insee_no_longer_gives_is_kept_and_counted(insee, capsys):
    del insee.data["F1"]["A"]["1994-02"]
    n = insee.rows()
    assert insee.turn() == ("ok", set()) and insee.rows() == n
    assert "2 of 2 flows answered in full; 1 stored rows are not in those answers" in capsys.readouterr().out


@pytest.mark.parametrize("error", [requests.exceptions.ChunkedEncodingError, requests.exceptions.ContentDecodingError])
def test_9_an_answer_that_breaks_off_is_transient_and_the_number_of_tries_is_kept(monkeypatch, error):
    monkeypatch.setattr(M.time, "sleep", lambda s: None)
    tries = []

    class S:
        def get(self, *a, **k):
            tries.append(1)
            raise error("broken")
    with pytest.raises(TransientError):
        M._get_xml(S(), "u", 2)
    assert len(tries) == 2
