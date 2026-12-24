"""After T0 tools/bls_publish.py sync makes the bls CSVs that the updater leaves on the owed mark (updater/bls_waiting.py): the
order, a time that ends, a kill, two releases before one sync, the queues of before T0, and what health, the mail and the
launcher say. No network and no real store."""
import datetime as dt
import json
import os
import shutil
import subprocess
import sys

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
        m.setattr(bp.Paid, "flush", lambda self: real(self) if self.ids else None)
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
    (news.tmp / "out" / "sync_state.staging.json.tries").write_text(json.dumps({"cu": 9, "ch": 1}), encoding="utf-8")
    news.run("sync")
    assert order == ["cu", "ch", "cu", "ch"]


def test_the_live_mark_is_not_touched_by_a_rehearsal(news, monkeypatch):
    monkeypatch.setattr(bp, "same_folder", lambda x, y: str(news.store) == str(x))
    before = mark(news)
    news.run("sync")
    assert mark(news) == before


def test_the_headline_rules_name_real_forms():
    first = bp.headline()
    for u in ("CUUR0000SA0", "CUSR0000SA0L1E", "LNS14000000", "CES0000000001", "CES0500000001", "SMS01000000000000001",
              "SMU06000000500000001", "LASST010000000000003", "LAUST060000000000003", "JTS000000000000000JOL"):
        assert first(u), u
    for u in ("CUUR0100SA0", "LNU04000000", "LAUCN010010000000003", "table:cu:other", "CES0000000002"):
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
@pytest.mark.skipif(not shutil.which("powershell"), reason="Windows PowerShell")
@pytest.mark.parametrize("code,says", [(0, "every owed CSV is made"), (5, "NOT FINISHED in its time"), (3, "NEEDS A PERSON"),
                                       (1, "BLS SYNC FAILED (code 1)"), ("hang", "WAS KILLED at its hard limit"),
                                       ("none", "BLS SYNC FAILED (code -1)")])
def test_the_step_of_the_launcher_says_each_code(tmp_path, code, says):
    tool = tmp_path / "a folder" / "bls_publish.py"
    tool.parent.mkdir()
    tool.write_text("import sys, time\nprint('ARGS', *sys.argv[1:], flush=True)\n" +
                    ("time.sleep(60)" if code == "hang" else f"sys.exit({code if code != 'none' else 0})"), encoding="utf-8")
    exe = str(tmp_path / "no_python.exe") if code == "none" else sys.executable
    tools = os.path.join(ROOT, "tools")
    ps = (f". '{tools}\\pass_priority.ps1'; . '{tools}\\bls_sync_step.ps1'\n"
          "function Say($msg) { Write-Output ('SAID ' + $msg); Add-Content -Path '" + str(tmp_path / "log.txt") + "' -Value $msg }\n"
          f"$rc = Invoke-BlsSync -Exe '{exe}' -Script '{tool}' -LogFile '{tmp_path / 'sync.log'}' -Say ${{function:Say}} "
          f"-Minutes 7 -HardSeconds {5 if code == 'hang' else 60}\n'RC=' + $rc + ' n=' + @($rc).Count")
    (tmp_path / "t.ps1").write_text(ps, encoding="ascii")
    out = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(tmp_path / "t.ps1")],
                         capture_output=True, text=True, timeout=120).stdout
    want = {"hang": 124, "none": -1}.get(code, code)
    assert f"RC={want} n=1" in out, out
    log = (tmp_path / "log.txt").read_text(encoding="ascii")
    assert says in log and (code == "none" or "bls_publish: ARGS sync --apply --minutes 7" in log), log


def test_the_launcher_runs_the_step_inside_the_lock_and_only_after_t0():
    with open(os.path.join(ROOT, "tools", "run_local_heavy.ps1"), encoding="utf-8-sig") as fh:
        src = fh.read()
    i = src.index("$null = Invoke-BlsSync")
    assert src.count("Invoke-BlsSync") == 1
    gate = src.rindex("\nif (", 0, i)
    assert src[gate + 1:].startswith("if ($selfHosted) {\n    if (-not $hardStopped) {\n        try {\n")
    assert src.index("Set-Content -Path $stampFile", src.index("$decision = ")) < i < src.rindex("\nRelease-LocalHeavyLock\n")
    assert src.count("\n}\nRelease-LocalHeavyLock\n", gate) == 1, "the lock is released right after the step"
