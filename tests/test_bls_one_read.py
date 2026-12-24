"""After T0 tools/bls_publish.py sync makes the bls CSVs that the updater leaves on the owed mark (updater/bls_waiting.py): the
order, a time that ends, a kill, two releases before one sync, the queues of before T0, and what health, the mail and the
launcher say. No network and no real store."""
import contextlib
import datetime as dt
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for p in (ROOT, os.path.join(ROOT, "tools"), os.path.join(ROOT, "tests"), os.path.join(ROOT, "clients", "python")):
    if p not in sys.path:
        sys.path.insert(0, p)
from test_bls_publish import CU, UNITS, bp, end_of, w, write_store  # noqa: E402,F401
from test_bls_public_series import PUBLIC, bls, rig  # noqa: E402,F401
from core import derive_csv  # noqa: E402
from updater import bls_waiting, config, health, orchestrate, send_digest  # noqa: E402
from updater.state import StateStore  # noqa: E402

NEWS = CU + [("CUSR0000SA0", "2024-01-01", 309.685, "M01"), ("CUUR0000SA0", "2024-03-01", 312.332, "M03"),
             ("CUUA0000XX1", "2023-12-31", 6.0, "A01")]
OWED = ["CUSR0000SA0", "CUUA0000XX1", "CUUR0000SA0"]
T1, T2 = "2027-01-08T10:00:00Z", "2027-02-08T10:00:00Z"


@pytest.fixture
def after(monkeypatch):
    monkeypatch.setattr(bls_waiting, "on", lambda: True)


@pytest.fixture
def news(w, after):  # noqa: F811
    """A public survey whose file has news, and the three ids of it on the mark."""
    w.publish()
    write_store(w.store, "cu", NEWS)
    w.owe({"source": "bls", "form": "owed", "keys": OWED, "utc": T2, "since": {T1: ["CUUR0000SA0"], T2: ["CUSR0000SA0"]}})
    return w


def mark(w):  # noqa: F811
    return json.loads((w.store / "_owed_keys.json").read_text(encoding="utf-8"))


def fresh(w, unit):  # noqa: F811
    return w.csv(unit) == derive_csv._series_csv_bytes("bls:" + unit)


# ---- sync pays ----------------------------------------------------------------------------------------------------
def test_sync_makes_the_owed_csvs_moves_the_dates_and_empties_the_mark(news, capsys):
    assert not any(fresh(news, u) for u in OWED)
    assert news.run("sync") == 0
    assert all(fresh(news, u) for u in OWED) and mark(news) == {}
    assert end_of(news, "CUSR0000SA0") == "2024-01-01" and "3 owed CSV(s) made, 0 still owed" in capsys.readouterr().out
    assert news.run("sync") == 0 and "sync: cu" not in capsys.readouterr().out


def test_before_t0_sync_leaves_the_mark_to_the_updater(news, monkeypatch):
    monkeypatch.setattr(bls_waiting, "on", lambda: False)
    before = mark(news)
    assert news.run("sync") == 0 and mark(news) == before and not fresh(news, "CUSR0000SA0")


def puts(monkeypatch, stop_after=None, how=TimeoutError):
    """The units in the order in which their CSVs reach the store; `how` is raised in place of one more."""
    real, order = derive_csv._put_with_backoff, []

    def put(store, key, body):
        if stop_after is not None and len(order) == stop_after:
            raise how("planted")
        order.append(bp.unit_of_key(key))
        return real(store, key, body)
    monkeypatch.setattr(derive_csv, "_put_with_backoff", put)
    return order


def test_the_headline_series_are_first_then_the_new_ones(news, monkeypatch):
    write_store(news.store, "cu", NEWS + [("CUUR0000SA1", "2024-01-01", 7.0, "M01")])
    order = puts(monkeypatch)
    news.run("sync")
    assert order == ["CUSR0000SA0", "CUUR0000SA0", "CUUR0000SA1", "CUUA0000XX1"]


@pytest.mark.parametrize("n,left", [(0, OWED), (1, ["CUUA0000XX1", "CUUR0000SA0"]), (2, ["CUUA0000XX1"])])
def test_a_time_that_ends_keeps_the_rest_owed_and_says_so(news, monkeypatch, capsys, n, left):
    with monkeypatch.context() as m:
        puts(m, n)
        assert news.run("sync") == 5
    got = mark(news)
    assert sorted(got["keys"]) == left and f"{len(left)} still owed" in capsys.readouterr().out
    assert got["since"].get(T1, []) == (["CUUR0000SA0"] if "CUUR0000SA0" in left else [])
    assert end_of(news, "CUUA0000XX1") == "2022-12-31", "no new date over an old download"
    assert news.run("sync") == 0 and mark(news) == {} and all(fresh(news, u) for u in OWED)
    assert end_of(news, "CUUA0000XX1") == "2023-12-31"


def test_a_kill_loses_nothing(news, monkeypatch):
    """PART = 1: the mark is written after each CSV. The kill comes at the second one, and no `finally` runs."""
    monkeypatch.setattr(bp, "PART", 1)
    real = bp.Paid.flush
    with monkeypatch.context() as m:
        puts(m, 1, KeyboardInterrupt)
        m.setattr(bp.Paid, "flush", lambda self: None if sys.exc_info()[0] else real(self))    # a kill runs no clean-up
        with pytest.raises(KeyboardInterrupt):
            news.run("sync")
    assert sorted(mark(news)["keys"]) == ["CUUA0000XX1", "CUUR0000SA0"] and fresh(news, "CUSR0000SA0")
    assert news.run("sync") == 0 and mark(news) == {}


def test_a_csv_that_the_store_refuses_stays_owed(news, monkeypatch):
    with monkeypatch.context() as m:
        puts(m, 2, OSError)
        assert news.run("sync") == 1
    assert mark(news)["keys"] == ["CUUA0000XX1"]


def test_a_store_file_that_changed_during_the_read_pays_nothing(news, monkeypatch):
    real = bp.read_survey

    def read(con, sv, path, e):
        got = real(con, sv, path, e)
        write_store(news.store, "cu", [*NEWS, ("CUSR0000SA0", "2024-02-01", 1.0, "M02")])
        return got
    with monkeypatch.context() as m:
        m.setattr(bp, "read_survey", read)
        assert news.run("sync") == 1
    assert sorted(mark(news)["keys"]) == OWED


def test_a_store_file_that_changed_while_the_csvs_were_made_pays_nothing(news, monkeypatch):
    real = bp.make_csvs

    def make(*a, **k):
        real(*a, **k)
        write_store(news.store, "cu", [*NEWS, ("CUSR0000SA0", "2024-02-01", 1.0, "M02")])
    with monkeypatch.context() as m:
        m.setattr(bp, "make_csvs", make)
        assert news.run("sync") == 1
    assert sorted(mark(news)["keys"]) == OWED


def test_a_new_series_without_its_csv_gets_no_row(news, monkeypatch):
    write_store(news.store, "cu", NEWS + [("CUUR0000SA1", "2024-01-01", 7.0, "M01")])
    before = news.rows()
    with monkeypatch.context() as m:
        puts(m, 2)                                                        # the two headline series, then the time ends
        assert news.run("sync") == 5
    assert [r["series_id"] for r in news.rows()] == [r["series_id"] for r in before]
    assert news.run("sync") == 3 and fresh(news, "CUUR0000SA1"), "BLS gives no words for it: a person looks"
    assert mark(news) == {} and len(news.rows()) == len(before) + 1


def test_two_values_on_one_date_stay_owed_and_are_a_failure(news):
    write_store(news.store, "cu", NEWS + [("CUSR0000SA0", "2023-12-01", 1.0, "M12")])
    old = news.csv("CUSR0000SA0")
    assert news.run("sync") == 1 and mark(news)["keys"] == ["CUSR0000SA0"] and news.csv("CUSR0000SA0") == old


def test_every_key_owed_makes_every_public_csv(news):
    news.owe({"source": "bls", "form": "merging", "keys": None, "utc": T1})
    for u in UNITS:
        (news.tmp / "csv" / bp.csv_key(u)).write_bytes(b"old")
    assert news.run("sync") == 0 and mark(news) == {}
    assert all(fresh(news, u) for u in UNITS)


def test_an_owed_series_of_a_survey_that_is_not_published_by_this_tool(w, after):  # noqa: F811
    """The series of today: they are public, and nobody has decided their survey here."""
    w.decide({"cu": {"decided": False, "grain": "series", "name": "CPI"}, "ch": {"decided": False, "grain": "table"}})
    w.owe({"source": "bls", "form": "owed", "keys": ["CUUR0000SA0"], "utc": T1})
    n = len(w.rows())
    assert w.run("sync") == 0 and fresh(w, "CUUR0000SA0") and mark(w) == {}
    assert end_of(w, "CUUR0000SA0") == "2023-12-01" and len(w.rows()) == n, "no new row"


def test_an_owed_id_without_a_row_stays_and_is_named(news):
    news.owe({"source": "bls", "form": "owed", "keys": ["CUUR0000SA0"], "utc": T1})
    write_store(news.store, "cu", [r for r in NEWS if r[0] != "CUUR0000SA0"])
    news.run("sync")
    got = mark(news)
    assert got["keys"] == ["CUUR0000SA0"] and got["unread"]["CUUR0000SA0"] == {"since": T1, "why": "its survey holds no row of it"}


def test_the_survey_with_a_headline_series_goes_first(news, monkeypatch):
    order = []
    monkeypatch.setattr(bp, "sync_survey", lambda a, con, sv, *more: order.append(sv) or 0)
    news.owe({"source": "bls", "form": "owed", "keys": ["table:ch:CHU00", "CUUR0000SA0"], "utc": T1})
    news.run("sync")
    os.makedirs(news.tmp / "out", exist_ok=True)
    (news.tmp / "out" / "sync_state.staging.json.tries").write_text(json.dumps({"cu": [9, True], "ch": [1, True]}), encoding="utf-8")
    news.run("sync")
    assert order == ["cu", "ch", "cu", "ch"]


def test_a_headline_survey_that_did_not_finish_loses_the_first_place_once(news, monkeypatch):
    news.owe({"source": "bls", "form": "owed", "keys": ["table:ch:CHU00", "CUUR0000SA0"], "utc": T1})
    order, code = [], [5]

    def survey(a, con, sv, *more):
        order.append(sv)
        if code[0] is KeyboardInterrupt and sv == "cu":
            raise KeyboardInterrupt
        return code[0] if sv == "cu" else 0
    monkeypatch.setattr(bp, "sync_survey", survey)
    assert news.run("sync") == 5 and order == ["cu", "ch"]
    code[0] = 0
    news.run("sync")
    assert order[2:] == ["ch", "cu"]
    order.clear()
    code[0] = KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):                                # the runner kills it
        news.run("sync")
    code[0] = 0
    news.run("sync")
    news.run("sync")
    assert order == ["cu", "ch", "cu", "cu", "ch"], "the other one first, one time"


def test_the_tables_of_a_survey_that_is_not_public_stay_owed(news, monkeypatch):
    """It is read as single series then, and that must not say that its tables have no row."""
    unit = "table:ch:CHU00"
    p = news.tmp / "out" / "sync_state.staging.json"
    state = json.loads(p.read_text(encoding="utf-8"))
    keep = state["ch"][0]
    state["ch"][0] = bp.REMOVED
    p.write_text(json.dumps(state), encoding="utf-8")
    news.owe({"source": "bls", "form": "owed", "keys": [unit], "utc": T1})
    old, read = news.csv(unit), []
    with monkeypatch.context() as m:
        m.setattr(bp, "read_survey", lambda con, sv, *x, real=bp.read_survey: read.append(sv) or real(con, sv, *x))
        assert news.run("sync") == 3 and read == ["cu"], "cu has news; a read of ch is for nothing"
    assert mark(news)["keys"] == [unit] and not mark(news).get("unread") and news.csv(unit) == old
    state["ch"][0] = keep                                                 # published again
    p.write_text(json.dumps(state), encoding="utf-8")
    assert news.run("sync") == 0 and mark(news) == {}


def test_an_owed_series_beside_an_owed_table_of_a_survey_that_is_not_public(news):
    """The series is made. The table stays owed, and nobody says that it has no row."""
    news.decide({"cu": {"decided": True, "grain": "series", "name": "CPI"}, "ch": {"decided": False, "grain": "table", "prefix": 5}})
    p = news.tmp / "out" / "sync_state.staging.json"
    state = json.loads(p.read_text(encoding="utf-8"))
    state["ch"][0] = bp.REMOVED
    p.write_text(json.dumps(state), encoding="utf-8")
    with contextlib.closing(sqlite3.connect(news.db)) as con, con:         # a series that is public from before
        con.execute("INSERT INTO series(series_id,source_id,title) VALUES('bls:CHU00X_A1','bls','by hand')")
    news.owe({"source": "bls", "form": "owed", "keys": ["table:ch:CHU00", "CHU00X_A1"], "utc": T1})
    news.run("sync")
    assert fresh(news, "CHU00X_A1") and mark(news)["keys"] == ["table:ch:CHU00"] and not mark(news).get("unread")


def test_the_first_place_comes_back_after_a_sync_that_did_not_reach_it(news, monkeypatch):
    news.owe({"source": "bls", "form": "owed", "keys": ["table:ch:CHU00", "CUUR0000SA0"], "utc": T1})
    order, code = [], [5]
    monkeypatch.setattr(bp, "sync_survey", lambda a, con, sv, *more: order.append(sv) or (code[0] if sv == "cu" else 0))
    news.run("sync")
    assert news.run("sync", "--minutes", "0") == 5 and order == ["cu", "ch"], "no time: nothing is read"
    code[0] = 0
    news.run("sync")
    assert order[2:] == ["cu", "ch"], "it lost the first place one time only"


@pytest.mark.parametrize("keys", [None, ["CUUR0000SA0"]])
def test_a_mark_in_the_middle_of_a_merge_owes_every_series(news, keys):
    news.owe({"source": "bls", "form": "merging", "keys": keys, "utc": T1})
    assert bls_waiting.owed_now(str(news.store))[0] is None


def test_the_live_mark_is_not_touched_by_a_rehearsal(news, monkeypatch):
    monkeypatch.setattr(bp, "same_folder", lambda x, y: str(news.store) == str(x))
    before = mark(news)
    news.run("sync")
    assert mark(news) == before


def test_the_headline_rules_name_real_forms():
    first = bp.headline()
    for u in ("CUUR0000SA0", "CUSR0000SA0L1E", "LNS14000000", "CES0000000001", "CES0500000001", "SMS01000000000000001",
              "SMU06000000500000001", "LASST010000000000003", "LAUST060000000000003", "JTS000000000000000JOL",
              "WPU00000000", "WPUFD4", "WPSFD4"):
        assert first(u), u
    for u in ("CUUR0100SA0", "LNU04000000", "LAUCN010010000000003", "table:cu:other", "CES0000000002", "WPU01", "WPS00000000"):
        assert not first(u), u


@pytest.mark.parametrize("codes,want", [([], 0), ([0, 5], 5), ([5, 3, 0], 3), ([3, 5, 1], 1), ([0, 0], 0)])
def test_the_worst_code_counts(codes, want):
    assert bp.worst(codes) == want


# ---- the queues of before T0 ----------------------------------------------------------------------------------------
@pytest.fixture
def state(tmp_path, monkeypatch):
    p = str(tmp_path / "state.db")
    monkeypatch.setattr(config, "STATE_DB", p)
    s = StateStore(p)
    monkeypatch.setattr(sys.modules["updater.state"], "StateStore", lambda *a: StateStore(p))
    yield s
    s.close()


def debt_of(w, state):  # noqa: F811
    class A:
        apply, staging, store, catalogue = True, None, str(w.store), str(w.db)
    return bp.Debt(A)


def test_the_queue_moves_to_the_mark_and_a_kill_between_leaves_it_in_both(news, state, monkeypatch):
    news.owe({})
    state.enqueue_csv_retry("bls", ["bls:CUUR0000SA0", "bls:GONE00000001"], "x")
    state.note_csv_desktop_owed("bls", [("bls:CUSR0000SA0", 1, "x")])
    state.enqueue_csv_retry("cbs", ["cbs:A"], "x")
    queue = bls_waiting.queued(state.db)
    with monkeypatch.context() as m:
        m.setattr(StateStore, "clear_csv_retries", lambda *a: (_ for _ in ()).throw(KeyboardInterrupt()))
        with pytest.raises(KeyboardInterrupt):
            debt_of(news, state).take_queue()
    assert mark(news)["keys"] == ["CUSR0000SA0", "CUUR0000SA0"], "the mark is first"
    assert bls_waiting.queued(state.db) == queue
    debt_of(news, state).take_queue()
    assert bls_waiting.queued(state.db) == {} and [r["series_id"] for r in state.csv_retries()] == ["cbs:A"]
    got = mark(news)
    assert {k for ks in got["since"].values() for k in ks} == {"CUSR0000SA0", "CUUR0000SA0"}
    assert queue["CUUR0000SA0"] in got["since"], "the age of the debt is the age in the queue"


def test_sync_pays_what_waits_in_the_queue_from_before_t0(news, state, monkeypatch):
    news.owe({})
    state.enqueue_csv_retry("bls", ["bls:CUUR0000SA0"], "x")
    real = bp.Debt.take_queue

    def take(self):                                                       # a staging run leaves the live queue alone: not one here
        self.a.staging, keep = None, self.a.staging
        try:
            real(self)
        finally:
            self.a.staging = keep
    monkeypatch.setattr(bp.Debt, "take_queue", take)
    assert not fresh(news, "CUUR0000SA0")
    assert news.run("sync") == 0 and fresh(news, "CUUR0000SA0")
    assert bls_waiting.queued(state.db) == {} and mark(news) == {}


def test_a_mark_that_cannot_be_stored_keeps_the_queue(news, state, monkeypatch):
    state.enqueue_csv_retry("bls", ["bls:CUUR0000SA0"], "x")
    from updater.strategies.fetchers import _owed_mark as om
    monkeypatch.setattr(om.OwedMark, "restore", lambda self, m: False)
    with pytest.raises(RuntimeError, match="could not be stored"):
        debt_of(news, state).take_queue()
    assert bls_waiting.queued(state.db)


def test_the_updater_makes_no_bls_csv_after_t0(monkeypatch):
    for on in (True, False):
        monkeypatch.setattr(bls_waiting, "on", lambda on=on: on)
        assert orchestrate._served_by_lane("bls") is on
    assert orchestrate._served_by_lane("fhfa") is False


# ---- the fetcher ----------------------------------------------------------------------------------------------------
def keys_of(b):
    with open(b.mark, encoding="utf-8") as fh:
        return json.load(fh)


def test_two_releases_before_one_sync_are_both_owed(bls, monkeypatch):  # noqa: F811
    assert bls.turn() == ("ok", PUBLIC) and bls.turn()[0] == "no_change"
    monkeypatch.setattr(bls_waiting, "on", lambda: True)
    bls.publish("cu", {("CUUR0000SA0", 2026, 11): 111.0})
    status, made = bls.turn()
    assert (status, made) == ("ok", set()), "the updater makes no CSV"
    first = keys_of(bls)
    assert first["form"] == "owed" and first["keys"] == ["CUUR0000SA0"]
    monkeypatch.setattr(sys.modules["updater.strategies.fetchers.bls"], "_now", lambda: "2099-01-01T00:00:00Z")
    bls.publish("ce", {("CES0000000001", 2026, 11): 111.0})
    status, made = bls.turn()
    got = keys_of(bls)
    assert (status, made) == ("ok", set()) and got["keys"] == ["CES0000000001", "CUUR0000SA0"], "joined, not replaced"
    assert got["since"] == {**first["since"], "2099-01-01T00:00:00Z": ["CES0000000001"]}, "each keeps its own time"
    assert bls.reads == ["ce"], "a debt that waits for sync is no reason to read a survey again"
    assert bls.turn() == ("no_change", set()) and keys_of(bls)["keys"] == got["keys"], "a pass without news keeps it"


def test_a_series_that_changes_again_keeps_the_age_of_its_debt(bls, monkeypatch):  # noqa: F811
    bls.turn()
    bls.turn()
    monkeypatch.setattr(bls_waiting, "on", lambda: True)
    bls.publish("cu", {("CUUR0000SA0", 2026, 11): 111.0})
    bls.turn()
    first = keys_of(bls)["since"]
    monkeypatch.setattr(sys.modules["updater.strategies.fetchers.bls"], "_now", lambda: "2099-01-01T00:00:00Z")
    bls.publish("cu", {("CUUR0000SA0", 2026, 11): 112.0})
    assert bls.turn() == ("ok", set()) and keys_of(bls)["keys"] == ["CUUR0000SA0"] and keys_of(bls)["since"] == first


def test_a_kill_after_one_survey_keeps_the_debt_of_the_other(bls, monkeypatch):  # noqa: F811
    """The mark in the middle of a pass holds what waits for sync too."""
    bls.turn()
    bls.turn()
    monkeypatch.setattr(bls_waiting, "on", lambda: True)
    bls.publish("cu", {("CUUR0000SA0", 2026, 11): 111.0})
    bls.turn()
    mod = sys.modules["updater.strategies.fetchers.bls"]
    real = mod.keep

    def killed(*a):
        real(*a)
        raise RuntimeError("planted kill")
    bls.publish("ce", {("CES0000000001", 2026, 11): 111.0})
    with monkeypatch.context() as m:
        m.setattr(mod, "keep", killed)
        bls.turn()
    assert (keys_of(bls)["form"], keys_of(bls)["keys"]) == ("owed", ["CES0000000001", "CUUR0000SA0"])


def test_a_kill_after_the_merge_owes_every_public_series_after_t0(bls, monkeypatch):  # noqa: F811
    bls.turn()
    bls.turn()
    monkeypatch.setattr(bls_waiting, "on", lambda: True)
    mod = sys.modules["updater.strategies.fetchers.bls"]
    bls.publish("cu", {("CUUR0000SA0", 2026, 11): 111.0})
    with monkeypatch.context() as m:
        m.setattr(mod, "_changed_public", lambda *a: (_ for _ in ()).throw(RuntimeError("planted kill")))
        bls.turn()
    assert keys_of(bls)["form"] == "merging"
    bls.turn()
    assert set(keys_of(bls)["keys"]) == PUBLIC


# ---- what people see ------------------------------------------------------------------------------------------------
NOW = dt.datetime(2027, 2, 10, tzinfo=dt.timezone.utc)


def test_the_report_reads_the_mark_and_the_queue(news, state, monkeypatch):
    state.enqueue_csv_retry("bls", ["bls:CUUR0000SA0", "bls:CUUS0000SA0"], "x")
    state.db.execute("UPDATE csv_retry_queue SET enqueued_utc='2027-01-01T00:00:00+00:00'")
    got = bls_waiting.report(str(news.store), state.db, NOW)
    assert (got["ids"], got["since"][:10]) == (4, "2027-01-01"), "an id in both places counts one time"
    assert "PUBLIC CSVS OWED: 4, the oldest at least since 2027-01-01 (40 days)" in got["text"]
    state.clear_csv_retries(["bls:CUUR0000SA0", "bls:CUUS0000SA0"])
    assert bls_waiting.report(str(news.store), state.db, NOW)["ids"] == 3
    news.owe({"source": "bls", "form": "merging", "keys": None, "utc": T2, "since": {T1: []}})
    got = bls_waiting.report(str(news.store), state.db, NOW)
    assert got["ids"] is None and "every public CSV, the oldest at least since 2027-01-08" in got["text"]
    news.owe({"source": "bls", "form": "owed", "keys": ["A"], "utc": T1, "unread": {"A": {"since": T1, "why": "x"}}})
    assert bls_waiting.report(str(news.store), state.db, NOW) is None, "CATALOGUED WITHOUT DATA names it"
    news.owe({})
    assert bls_waiting.report(str(news.store), state.db, NOW) is None
    (news.store / "_owed_keys.json").write_text("{", encoding="utf-8")
    assert "UNKNOWN" in bls_waiting.report(str(news.store), state.db, NOW)["text"]
    monkeypatch.setattr(bls_waiting, "on", lambda: False)
    assert bls_waiting.report(str(news.store), state.db, NOW) is None


def test_health_and_the_mail_name_what_is_owed(news, state, monkeypatch):
    monkeypatch.setattr(config, "source_dir", lambda sid: str(news.store) if sid == "bls" else str(news.tmp / sid))
    row = next(r for r in health.assess(state)["sources"] if r["source"] == "bls")
    assert row["csvs_waiting"]["ids"] == 3 and row["health"] not in ("OK", "ROTATING")
    assert any("PUBLIC CSVS OWED: 3" in x for x in row["attention"])
    assert "PUBLIC CSVS OWED: 3" in send_digest.csvs_waiting_lines(config.STATE_DB)[0]
    news.owe({})
    row = next(r for r in health.assess(state)["sources"] if r["source"] == "bls")
    assert row["csvs_waiting"] is None and send_digest.csvs_waiting_lines(config.STATE_DB) == []


# ---- the launcher's step --------------------------------------------------------------------------------------------
def alive(pid: str) -> bool:
    return "python" in subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/NH"], capture_output=True, text=True, timeout=60).stdout.lower()


@pytest.mark.skipif(not shutil.which("powershell"), reason="Windows PowerShell")
@pytest.mark.parametrize("code,says", [(0, "every owed CSV is made"), (5, "NOT FINISHED in its time"), (3, "NEEDS A PERSON"),
                                       (1, "BLS SYNC FAILED (code 1)"), ("hang", "WAS KILLED at its hard limit"),
                                       ("none", "BLS SYNC FAILED (code -1)")])
def test_the_step_of_the_launcher_says_each_code(tmp_path, code, says):
    tool = tmp_path / "a folder" / "bls_publish.py"
    tool.parent.mkdir()
    tool.write_text(f"import os, sys, time\nwith open(r'{tmp_path / 'last'}') as fh:\n    began = fh.read().strip()\n"
                    "sys.stdout.write('BEGAN ' + began + '\\nARGS ' + ' '.join(sys.argv[1:]) + '\\nPID ' + str(os.getpid()) + '\\n')\nsys.stdout.flush()\n" +
                    ("time.sleep(300)" if code == "hang" else f"sys.exit({code if code != 'none' else 0})"), encoding="utf-8")
    exe = str(tmp_path / "no_python.exe") if code == "none" else sys.executable
    tools = os.path.join(ROOT, "tools")
    ps = (f". '{tools}\\pass_priority.ps1'; . '{tools}\\bls_sync_step.ps1'\n"
          "function Say($msg) { Write-Output ('SAID ' + $msg); Add-Content -Path '" + str(tmp_path / "log.txt") + "' -Value $msg }\n"
          f"$rc = Invoke-BlsSync -Exe '{exe}' -Script '{tool}' -LogFile '{tmp_path / 'sync.log'}' -Say ${{function:Say}} "
          f"-Minutes 7 -HardSeconds {20 if code == 'hang' else 100} -ResultFile '{tmp_path / 'last'}'\n'RC=' + $rc + ' n=' + @($rc).Count")
    (tmp_path / "t.ps1").write_text(ps, encoding="ascii")
    out = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(tmp_path / "t.ps1")],
                         capture_output=True, text=True, timeout=240).stdout                 # the tool that hangs lives 300 s
    want = {"hang": 124, "none": -1}.get(code, code)
    assert f"RC={want} n=1" in out, out
    assert re.fullmatch(rf"20\S+Z,20\S+Z,{want},", (tmp_path / "last").read_text(encoding="ascii").strip())
    log = (tmp_path / "log.txt").read_text(encoding="ascii")
    assert code in ("none", "hang") or re.search(r"BEGAN 20\S+Z,,,\n", log), "the start is on the disk before the tool runs"
    assert says in log and (code == "none" or "bls_publish: ARGS sync --apply --minutes 7" in log), log
    if code == "hang":
        assert not alive(re.search(r"PID (\d+)", log).group(1)), "the program that hung is gone"


PLAN = ("$ErrorActionPreference = 'Stop'; $c = [Globalization.CultureInfo]::InvariantCulture\n"
        "$u = [Globalization.DateTimeStyles]::RoundtripKind; function T($x) { [DateTime]::Parse($x, $c, $u) }\n" +
        "".join(f". '{os.path.join(ROOT, 'tools', f)}'\n" for f in ("cadence_decision.ps1", "pass_priority.ps1", "desktop_pass_plan.ps1",
                                                                  "bls_sync_step.ps1")) +
        f"$s = Get-PassSettings -Path '{os.path.join(ROOT, 'configs', 'desktop_passes.json')}'\n"
        "$z = Get-PassTimeZone -Name $s.timezone; function SmallEnd($d) { Get-PassClock -Day $d -Clock $s.small.end -Zone $z }\n")


def powershell(tmp_path, text, limit=300):
    (tmp_path / "t.ps1").write_text(text, encoding="ascii")
    r = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(tmp_path / "t.ps1")],
                       capture_output=True, text=True, timeout=limit)
    return r.stdout + r.stderr


@pytest.mark.skipif(not shutil.which("powershell"), reason="Windows PowerShell")
def test_the_time_ends_with_the_small_pass_of_the_plan(tmp_path):
    """small.end is 14:00 in Chicago: 20:00Z in winter, 19:00Z in summer. The two days on which the clock changes are here too."""
    cases = [("2027-01-15", "T14:00:00Z", 1, 45), ("2027-01-15", "T19:00:00Z", 1, 45), ("2027-01-15", "T19:00:01Z", 1, 44),
             ("2027-01-15", "T19:30:00Z", 1, 15), ("2027-01-15", "T19:35:00Z", 1, 10), ("2027-01-15", "T19:35:01Z", 1, 0),
             ("2027-01-15", "T20:00:00Z", 1, 0), ("2027-01-15", "T20:05:00Z", 1, 0),
             ("2027-01-15", "T14:00:00Z", 0, 0),                          # not done: the next tick goes on with it
             ("2027-07-15", "T18:00:00Z", 1, 45), ("2027-07-15", "T18:35:00Z", 1, 10), ("2027-07-15", "T18:36:00Z", 1, 0),
             ("2027-03-13", "T19:35:00Z", 1, 10), ("2027-03-14", "T18:35:00Z", 1, 10), ("2027-03-14", "T19:35:00Z", 1, 0),
             ("2027-11-06", "T18:35:00Z", 1, 10), ("2027-11-07", "T19:35:00Z", 1, 10)]
    ps = [f"'M=' + (Get-BlsSyncMinutes -NowUtc (T '{d}{t}') -Done ${'true' if done else 'false'} -EndUtc (SmallEnd '{d}'))"
          for d, t, done, _w in cases]
    ps += [f"Write-BlsSyncLate -Path '{tmp_path / 'last'}' -Say {{ param($m) Set-Content '{tmp_path / 'said'}' $m }}"]
    out = powershell(tmp_path, PLAN + "\n".join(ps))
    assert [int(x[2:]) for x in out.splitlines() if x.startswith("M=")] == [w for *_x, w in cases], out
    assert "NOT STARTED" in (tmp_path / "said").read_text()
    assert re.fullmatch(r"20\S+Z,", (tmp_path / "last.late").read_text().strip()) and not (tmp_path / "last").exists()


@pytest.mark.skipif(not shutil.which("powershell"), reason="Windows PowerShell")
def test_old_debt_gets_no_time_that_reaches_turn_2(tmp_path):
    """second.start is 18:00 in Chicago: 24:00Z in winter, 23:00Z in summer; the hard limit of the sync is 60 minutes."""
    tool = tmp_path / "tool.py"
    tool.write_text("print('OLD')\n", encoding="utf-8")
    cases = [("2027-01-15", "T20:05:00Z", 45), ("2027-01-15", "T23:00:00Z", 45), ("2027-01-15", "T23:00:01Z", 0),
             ("2027-07-15", "T22:00:00Z", 45), ("2027-07-15", "T22:00:01Z", 0)]
    ps = [f"'S=' + (Get-BlsSyncPlan -NowUtc (T '{d}{t}') -Done $true -EndUtc (SmallEnd '{d}') -Day '{d}' -Settings $s -Say {{ param($m) }} "
          f"-Exe '{sys.executable}' -Script '{tool}' -OverdueFile '{tmp_path / f'over{i}'}' -HardStopped $false -UpdaterId 0 "
          f"-SinceUtc (T '{d}{t}'))" for i, (d, t, _w) in enumerate(cases)]
    out = powershell(tmp_path, PLAN + "\n".join(ps))
    assert [int(x[2:]) for x in out.splitlines() if x.startswith("S=")] == [w for *_x, w in cases], out


def step_of_the_launcher() -> str:
    """The lines of tools/run_local_heavy.ps1 from the step to the release of the lock, with their own folder written out."""
    with open(os.path.join(ROOT, "tools", "run_local_heavy.ps1"), encoding="utf-8-sig") as fh:
        src = fh.read()
    a = src.rindex("\nif ($selfHosted) {\n    if ($IfDue -or $BlsSync) {\n")
    return src[a:src.index("\nRelease-LocalHeavyLock\n", a)].replace("$PSScriptRoot", f"'{os.path.join(ROOT, 'tools')}'")


@pytest.mark.skipif(not shutil.which("powershell"), reason="Windows PowerShell")
def test_the_launcher_starts_the_step_after_the_small_pass_only(tmp_path):
    """The launcher's own lines, with a tool of the test. After the big pass and turn 2: no start, one line that says why, and no
    note for the mail, because that is every day so."""
    tool, body = tmp_path / "tool.py", step_of_the_launcher()
    tool.write_text(f"import sys\nwith open(r'{tmp_path / 'ran'}', 'a') as fh:\n    fh.write(sys.argv[1] + ' ')\n", encoding="utf-8")
    assert body.count("(Join-Path '" + os.path.join(ROOT, "tools") + "' 'bls_publish.py')") == 2
    body = body.replace("(Join-Path '" + os.path.join(ROOT, "tools") + "' 'bls_publish.py')", f"'{tool}'")
    #        pass      T0  IfDue BlsSync done   what is said                                       starts, note
    cases = [("small", 1, 1, 0, 1, "every owed CSV is made", 1, 0), ("small", 1, 0, 1, 1, "every owed CSV is made", 1, 0),
             ("small", 1, 0, 0, 1, None, 0, 0), ("small", 0, 1, 1, 1, None, 0, 0),
             ("big", 1, 1, 0, 1, "not after the big pass, only after the small pass", 0, 0),
             ("big", 1, 0, 1, 1, "not after the big pass, only after the small pass", 0, 0),
             ("second", 1, 1, 0, 1, "not after the second pass, only after the small pass", 0, 0),
             ("manual", 1, 0, 1, 1, "not after the manual pass, only after the small pass", 0, 0),
             ("", 1, 1, 0, 1, "this launcher has no plan of the passes", 0, 0)]
    ps = [PLAN, f"function Say($m) {{ Add-Content '{tmp_path / 'said'}' ('SAID ' + $n + ' ' + $m) }}", f"$pythonExe = '{sys.executable}'; $Priority = 'BelowNormal'",
          "$hardStopped = $false; $updaterStart = [DateTime]::UtcNow; $proc = Get-Process -Id $PID; $lockText = '1,2'",
          "$hardDeadlineUtc = [DateTime]::UtcNow.AddHours(3); $passEnd = $hardDeadlineUtc; $passSettings = $s; $passDay = '2027-01-15'"]
    for i, (name, t0, due, sync, done, *_r) in enumerate(cases):
        log = tmp_path / f"logs{i}"
        log.mkdir()
        ps += [f"$n = {i}; $passName = '{name}'; $selfHosted = ${bool(t0)}; $IfDue = ${bool(due)}; $BlsSync = ${bool(sync)}",
               f"$passRec = [pscustomobject]@{{ done = ${bool(done)} }}; $logDir = '{log}'; $deadlineFile = '{log / 'deadline'}'", body]
    out = powershell(tmp_path, "\n".join(ps))
    ran = (tmp_path / "ran").read_text().split() if (tmp_path / "ran").exists() else []
    assert ran == ["sync"] * sum(c[6] for c in cases), out
    for i, (*_x, says, starts, note) in enumerate(cases):
        said = [x for x in (tmp_path / "said").read_text().splitlines() if x.startswith(f"SAID {i} ") and "bls_publish" not in x]
        log = tmp_path / f"logs{i}"
        assert (len(said) == 1 and says in said[0]) if says else not said, (cases[i], out)
        assert (log / "bls_sync.last").exists() is bool(starts) and (log / "bls_sync.last.late").exists() is bool(note), cases[i]
        assert not (log / "deadline").exists(), "it ends before the hard stop of the pass"


def test_the_step_holds_no_hour_of_its_own():
    """All times of the passes are in configs/desktop_passes.json."""
    with open(os.path.join(ROOT, "tools", "bls_sync_step.ps1"), encoding="ascii") as fh:
        src = fh.read()
    assert not re.search(r"\b[0-2]?\d:[0-5]\d\b", src) and "America/Chicago" not in src
    assert "$Settings.second.start" in src and "Get-BackupWindowHold" not in src and "MinHours" not in src


D9 = "2027-02-09T"


@pytest.mark.parametrize("line,says", [
    (f"{D9}20:00:00Z,{D9}20:09:00Z,0,", None), (f"{D9}20:00:00Z,{D9}20:45:00Z,5,", None), (f"{D9}23:00:00Z,,,", None),
    (f"{D9}21:00:00Z,,,", "DID NOT END"), (f"{D9}20:00:00Z,{D9}20:09:00Z,3,", "NEEDS A PERSON"),
    (f"{D9}20:00:00Z,{D9}20:09:00Z,1,", "FAILED (code 1)"), (f"{D9}20:00:00Z,{D9}20:09:00Z,-1,", "FAILED (code -1)"),
    (f"{D9}20:00:00Z,{D9}21:00:00Z,124,", "WAS KILLED"), (f"{D9}20:00:00Z,{D9}20:09:00Z,0,overdue", "with no time left in the small pass"),
    (f"{D9}20:00:00Z,{D9}20:09:00Z,1,overdue", "FAILED (code 1)"), ("", "UNKNOWN"), ("x,y,0,", "UNKNOWN")])
def test_health_and_the_mail_say_a_last_sync_that_needs_a_look(news, state, monkeypatch, line, says):
    """Nothing is owed here: codes 1 and 3 can owe no CSV."""
    monkeypatch.setattr(config, "source_dir", lambda sid: str(news.store) if sid == "bls" else str(news.tmp / sid))
    monkeypatch.setattr(config, "ROOT", str(news.tmp))
    news.owe({})
    real = bls_waiting.last_sync
    monkeypatch.setattr(bls_waiting, "last_sync", lambda: real(NOW))
    assert send_digest.csvs_waiting_lines(config.STATE_DB) == [], "no file: no sync yet"
    (news.tmp / "logs").mkdir(exist_ok=True)
    (news.tmp / "logs" / "bls_sync.last").write_text(line + "\n", encoding="ascii")
    got = send_digest.csvs_waiting_lines(config.STATE_DB)
    row = next(r for r in health.assess(state)["sources"] if r["source"] == "bls")
    if says is None:
        assert got == [] and not any("CSV SYNC" in x for x in row["attention"])
    else:
        assert says in got[0] and any(says in x for x in row["attention"]) and row["health"] not in ("OK", "ROTATING")
    (news.tmp / "logs" / "bls_sync.last.late").write_text("2027-02-09T22:00:00Z,\n", encoding="ascii")
    got = send_digest.csvs_waiting_lines(config.STATE_DB)[0]
    assert "WAS NOT STARTED at 2027-02-09T22:00:00Z: too little time" in got and (says is None or says in got), "it hides no result"
    for why, text in (("alive", "a process of it still lived"), ("hung", "had no answer in 2 minutes"),
                      ("unasked", "gave no usable answer")):
        (news.tmp / "logs" / "bls_sync.last.late").write_text(f"2027-02-09T22:00:00Z,{why}\n", encoding="ascii")
        assert text in send_digest.csvs_waiting_lines(config.STATE_DB)[0]
    monkeypatch.setattr(bls_waiting, "on", lambda: False)
    assert send_digest.csvs_waiting_lines(config.STATE_DB) == []


@pytest.mark.parametrize("m,old", [
    ({}, False), ({"keys": ["A"], "utc": "2027-02-08T01:00:00Z"}, False), ({"keys": ["A"], "utc": "2027-02-07T23:00:00Z"}, True),
    ({"keys": ["A", "B"], "utc": "2027-02-09T00:00:00Z", "since": {"2027-02-01T00:00:00Z": ["A"]}}, True),
    ({"keys": None, "utc": "2027-02-09T00:00:00Z"}, False), ({"keys": ["A"], "utc": "x"}, True)])
def test_a_debt_is_old_after_48_hours(news, state, m, old):
    news.owe({"source": "bls", "form": "owed", **m} if m else {})
    assert bls_waiting.overdue(str(news.store), state.db, NOW) is old


@pytest.mark.parametrize("hours,word", [(1, "NOT OLD"), (49, "OLD")])
def test_the_launcher_gets_one_word(news, state, capsys, hours, word):
    at = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=hours)
    news.owe({"source": "bls", "form": "owed", "keys": ["CUUR0000SA0"], "utc": at.strftime("%Y-%m-%dT%H:%M:%SZ")})
    before = mark(news)
    capsys.readouterr()
    assert bp.main(["owed", "--store", str(news.store), "--out", str(news.tmp / "out")]) == 0
    assert capsys.readouterr().out == word + "\n" and mark(news) == before


@pytest.mark.skipif(not shutil.which("powershell"), reason="Windows PowerShell")
def test_old_debt_starts_one_sync_a_day_when_the_small_pass_is_not_done(tmp_path):
    """The tool says OLD or not, and its sync crashes. S = the minutes, W = why."""
    tool, over = tmp_path / "tool.py", tmp_path / "overdue"
    tool.write_text(f"import os, sys\nif sys.argv[1] == 'owed':\n    print(open(r'{tmp_path / 'says'}').read().strip())\nelse:\n"
                    f"    with open(r'{tmp_path / 'syncs'}', 'a') as fh:\n        fh.write('x' if os.path.exists(r'{over}') else '-')\n"
                    "    os._exit(9)\n", encoding="utf-8")
    go = [("2027-01-15T15:00:00Z", "false", "NOT OLD", "S=0 W="), ("2027-01-15T15:05:00Z", "false", "OLD", "S=45 W=overdue"),
          ("2027-01-15T15:10:00Z", "false", "OLD", "S=0 W="), ("2027-01-16T11:04:00Z", "false", "OLD", "S=0 W="),
          ("2027-01-16T15:04:00Z", "false", "OLD", "S=45 W=overdue"),     # 23 h 59 min after the last one: the next day
          ("2027-01-16T15:06:00Z", "true", "OLD", "S=45 W="),
          ("2027-01-19T15:05:00Z", "false", "OLD", "S=0 W=")]             # the last one: its mark cannot be written
    ps = [PLAN, "$say = { param($m) }",
          "function Go($at, $done, $says) {", f"    Set-Content '{tmp_path / 'says'}' $says; $d = $at.Substring(0, 10)",
          "    $n = Get-BlsSyncPlan -NowUtc (T $at) -Done $done -EndUtc (SmallEnd $d) -Day $d -Settings $s "
          f"-Exe '{sys.executable}' -Script '{tool}' -OverdueFile '{over}' -Say $say -HardStopped $false -UpdaterId 0 -SinceUtc $at",
          "    'S=' + $n + ' W=' + $script:BlsSyncWhy",
          f"    if ($n -gt 0) {{ $null = Invoke-BlsSync -Exe '{sys.executable}' -Script '{tool}' -LogFile '{tmp_path / 'sync.log'}' "
          f"-ResultFile '{tmp_path / 'last'}' -Say $say -Minutes $n -HardSeconds 60 }}", "}"]
    calls = [f"Go '{at}' ${done} '{says}'" for at, done, says, _w in go]
    ps += [*calls[:-1], f"Remove-Item '{over}'; $null = New-Item -ItemType Directory '{over}'", calls[-1]]
    (tmp_path / "t.ps1").write_text("\n".join(ps), encoding="ascii")
    r = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(tmp_path / "t.ps1")],
                       capture_output=True, text=True, timeout=300)
    assert [x for x in r.stdout.splitlines() if x.startswith("S=")] == [w for *_x, w in go], r.stdout + r.stderr
    assert (tmp_path / "syncs").read_text() == "xxx", "the mark was there before each start, and a crash gave no second one"
    assert (tmp_path / "last").read_text().strip().endswith(",9,"), "the last sync was a usual one"


@pytest.mark.skipif(not shutil.which("powershell"), reason="Windows PowerShell")
def test_no_sync_while_a_killed_pass_still_lives_or_holds_the_writer_lock(tmp_path):
    """The updater starts a child that holds the lock, and dies without it. The child lives and holds the lock; it lives and holds
    nothing; another program holds the lock. Then nothing is left, and the usual rule counts."""
    lock, tool, pid, stop = tmp_path / "lock", tmp_path / "tool.py", tmp_path / "pid", tmp_path / "stop"
    lock.write_text("x")
    take = f"import msvcrt, os, sys, time\nfh = open(r'{lock}', 'r+b')\n"
    (tmp_path / "child.py").write_text(take + "if sys.argv[1] == 'hold':\n    msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)\n"
                                       f"with open(r'{pid}.tmp', 'w') as out:\n    out.write(str(os.getpid()))\n"
                                       f"os.replace(r'{pid}.tmp', r'{pid}')\n"
                                       f"for _ in range(600):\n    if os.path.exists(r'{stop}'):\n        break\n    time.sleep(0.5)\n", encoding="utf-8")
    (tmp_path / "updater.py").write_text("import subprocess, sys, time\n"
                                         f"subprocess.Popen([sys.executable, r'{tmp_path / 'child.py'}', sys.argv[1]])\n"
                                         "time.sleep(300)\n", encoding="utf-8")
    tool.write_text(take + "try:\n    msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)\nexcept OSError:\n    print('HELD')\n"
                    "else:\n    print('FREE')\n", encoding="utf-8")

    def plan(updater_id, stopped="true"):
        got = ask(tmp_path, tool, f"-Done $true -HardStopped ${stopped} -UpdaterId {updater_id}")
        said.append(got[1])
        return got[0]

    def orphan(how):
        """(the id of the dead updater, its child that lives)"""
        pid.unlink(missing_ok=True)
        up = subprocess.Popen([sys.executable, str(tmp_path / "updater.py"), how])
        held.append(up)          # like the launcher: while its handle is open, no other program can get its number
        try:
            for _ in range(2400):                                         # a loaded computer starts two programs slowly
                with contextlib.suppress(OSError):                        # not there yet, or for a moment not readable
                    children.append(int(pid.read_text()))
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("the child did not start")
        finally:
            up.kill()                                                     # the updater only, not its child
            up.wait(30)
        return up.pid, children[-1]

    def end(child):
        r = subprocess.run(["taskkill", "/PID", str(child), "/F"], capture_output=True, text=True, timeout=60)
        said.append(f"taskkill {child}: {r.stdout}{r.stderr}")
        for _ in range(100):
            if not alive(str(child)):
                break
            time.sleep(0.1)
    children, said, held = [], [], []
    try:
        dead, child = orphan("hold")
        assert plan(dead) == "S=0 W=alive"
        assert re.fullmatch(r"20\S+Z,alive", (tmp_path / "last.late").read_text().strip())
        end(child)
        dead, child = orphan("no")
        assert plan(dead) == "S=0 W=alive", "a process that lives is enough"
        end(child)
        _other, child = orphan("hold")                                    # it does not belong to the pass that is asked
        assert plan(dead) == "S=0 W=alive", "a lock that is held is enough"
        assert plan(dead, "false") == "S=45 W=", "only a killed pass is asked"
        end(child)
        assert plan(dead) == "S=45 W=", f"nothing is left of {dead}, {children}: {said[-2:]}"
    finally:
        stop.write_text("x")                                              # also for a child that came too late to have a name here
        for child in children:
            end(child)


def ask(tmp_path, tool, how, seconds=120, now="([DateTime]::UtcNow)"):
    """Get-BlsSyncPlan with a tool of the test, and the note when it says 0: (the answer, what was said)."""
    ps = (PLAN + f"$script:BlsWordSeconds = {seconds}\n$say = {{ param($m) Write-Host ('SAID ' + $m) }}\n"
          f"$n = Get-BlsSyncPlan -NowUtc {now} -EndUtc {now}.AddHours(4) -Day '2027-01-15' -Settings $s -SinceUtc ([DateTime]::UtcNow.AddMinutes(-10)) -Exe '{sys.executable}' "
          f"-Script '{tool}' -OverdueFile '{tmp_path / 'overdue'}' -Say $say {how}\n'S=' + $n + ' W=' + $script:BlsSyncWhy\n"
          f"if ($n -eq 0) {{ Write-BlsSyncLate -Path '{tmp_path / 'last'}' -Say $say }}")
    (tmp_path / "t.ps1").write_text(ps, encoding="ascii")
    r = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(tmp_path / "t.ps1")],
                       capture_output=True, text=True, timeout=300)
    return next((x for x in r.stdout.splitlines() if x.startswith("S=")), r.stdout + r.stderr), r.stdout


@pytest.mark.skipif(not shutil.which("powershell"), reason="Windows PowerShell")
@pytest.mark.parametrize("how", ["-Done $false -HardStopped $false -UpdaterId 0",
                                 "-Done $true -HardStopped $true -UpdaterId 999999"])
def test_a_question_that_hangs_is_killed_and_no_sync_starts(tmp_path, how):
    """The lock of the pass is held during the question."""
    tool, pid = tmp_path / "tool.py", tmp_path / "pid"
    tool.write_text(f"import os, time\nwith open(r'{pid}', 'w') as fh:\n    fh.write(str(os.getpid()))\ntime.sleep(300)\n", encoding="utf-8")
    began = time.monotonic()
    got, said = ask(tmp_path, tool, how, 20, "([DateTime]::Parse('2027-01-15T15:00:00Z').ToUniversalTime())")
    assert got == "S=0 W=hung" and "had no answer in 20 s and was killed" in said and time.monotonic() - began < 280
    assert "NOT STARTED: a question to its tool hung" in said and not (tmp_path / "overdue").exists()
    assert re.fullmatch(r"20\S+Z,hung", (tmp_path / "last.late").read_text().strip())
    assert not alive(pid.read_text()), "the program that hung is gone"


@pytest.mark.skipif(not shutil.which("powershell"), reason="Windows PowerShell")
@pytest.mark.parametrize("body", ["raise SystemExit('no state')", "print('something else')"])
def test_a_question_without_a_usable_answer_is_not_called_a_lack_of_time(tmp_path, body):
    tool = tmp_path / "tool.py"
    tool.write_text(body + "\n", encoding="utf-8")
    got, said = ask(tmp_path, tool, "-Done $false -HardStopped $false -UpdaterId 0",
                    now="([DateTime]::Parse('2027-01-15T15:00:00Z').ToUniversalTime())")
    assert got == "S=0 W=unasked" and "gave no usable answer" in said and not (tmp_path / "overdue").exists()
    assert re.fullmatch(r"20\S+Z,unasked", (tmp_path / "last.late").read_text().strip())


@pytest.mark.parametrize("held,word", [(False, "FREE"), (True, "HELD")])
def test_the_word_about_the_writer_lock(w, monkeypatch, capsys, held, word):  # noqa: F811
    @contextlib.contextmanager
    def session():
        if held:
            raise bp.catalog_path.CutoverRefused("refused: another process holds the catalogue writer lock")
        yield
    monkeypatch.setattr(bp.catalog_path, "write_session", session)
    capsys.readouterr()
    assert bp.main(["free", "--store", str(w.store), "--out", str(w.tmp / "out")]) == 0
    assert capsys.readouterr().out.splitlines()[-1] == word


def test_the_launcher_runs_the_step_inside_the_lock_and_only_after_t0():
    with open(os.path.join(ROOT, "tools", "run_local_heavy.ps1"), encoding="utf-8-sig") as fh:
        src = fh.read()
    i = src.index("$null = Invoke-BlsSync")
    assert src.count("Invoke-BlsSync") == 1
    gate = src.rindex("\nif (", 0, i)
    assert "$syncMin = Get-BlsSyncPlan -NowUtc ([DateTime]::UtcNow) `\n" in src[gate:i]
    assert "-Done $passRec.done -EndUtc $passEnd -Day $passDay -Settings $passSettings `\n" in src[gate:i]
    assert "-HardStopped $hardStopped -UpdaterId $proc.Id -SinceUtc $updaterStart `\n" in src[gate:i]
    assert "            } elseif ($syncMin -gt 0) {\n" in src[gate:i]
    assert "            } else {\n                Write-BlsSyncLate -Path $syncResult " in src[i:]
    assert src[gate + 1:].startswith("if ($selfHosted) {\n    if ($IfDue -or $BlsSync) {\n        try {\n")
    assert src.index("Set-Content -Path $stampFile", src.index("$decision = ")) < i < src.rindex("\nRelease-LocalHeavyLock\n")
    assert src.count("\n}\nRelease-LocalHeavyLock\n", gate) == 1, "the lock is released right after the step"
