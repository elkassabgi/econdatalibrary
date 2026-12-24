"""A pass that dies after it stored new values: its CSVs are made by the next pass (updater/unrecorded.py).

The kill tests end a real process (SIGKILL, on Windows TerminateProcess) inside a real run_once pass over a store in
tmp_path. Replaced are the fetcher, the catalogue lookup and the CSV upload."""
import datetime as dt
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import blob, config, merge, unrecorded  # noqa: E402
from updater.errors import TransientError  # noqa: E402
from tests import test_state_push_conditional as push  # noqa: E402
from tests.test_state_push_conditional import cas  # noqa: E402,F401 - a fixture

# One pass in a process of its own: argv = root, repository, where to die, the value, what the fetcher does.
PASS = r'''
import datetime as dt, json, os, signal, sys
root, repo, die, value, mode = sys.argv[1:6]
os.environ.update(AQUEDUCT_BACKEND="local", AQUEDUCT_DATA_ROOT=os.path.join(root, "data", "clean_full"),
                  AQUEDUCT_STATE_DIR=os.path.join(root, "data", "_aqueduct"))
sys.path[:0] = [repo, os.path.join(repo, "clients", "python")]
import pyarrow as pa
from updater import blob, config, derive, merge, orchestrate, unrecorded
from updater.state import StateStore
from updater.strategies.base import Result

SRC = "cnb"
path = os.path.join(config.DATA_ROOT, SRC, "T.parquet")


def dies(*_a, **_k):
    sys.stdout.flush()
    os.kill(os.getpid(), signal.SIGTERM if os.name == "nt" else signal.SIGKILL)


class Fetcher:
    def is_due(self, *a, **k):
        return True

    def detect_change(self, unit, us):
        self._cur = "v2"
        return None if mode == "quiet" else "v3"

    def run(self, unit, since=None):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        keys = ["A", "B", "C"]
        vals = [1.0, float(value), 3.0]                            # only the series B moves
        t = pa.table({"series_key": keys, "obs_date": pa.array([dt.date(2026, 1, 1)] * 3, pa.date32()), "value": vals})
        merge.merge_and_write(path, t, mode="merge", dedup_keys=["series_key", "obs_date"])
        if mode == "raises":
            raise RuntimeError("after the merge")
        rep = merge.change_report()
        moved = rep["added"] | rep["revised"]
        return Result(status="ok" if moved else "no_change", obs=3, new_vintage="v2",
                      series_cursors=dict.fromkeys(keys, "2026-01-01"), changed_keys=dict.fromkeys(moved, "2026-01-01"))


made = []
derive._series_csv_bytes = lambda sid: (made.append(sid), b"series_id,obs_date,value\nx,2026-01-01,1.0\n")[1]
def mapped(s, ks, merge_measured):
    if mode == "map crashes":
        raise RuntimeError("planted")
    return (([] if mode == "unmapped" else [f"{s}:{k}" for k in ks]), (list(ks) if mode == "unmapped" else []))


orchestrate._map_changed = mapped
orchestrate._catalog_series_count = lambda s: 0 if mode == "no series" else 1
orchestrate.get_strategy = lambda name: Fetcher()
store = StateStore(config.STATE_DB)
store.db.execute("DELETE FROM leases")                         # the lease of a killed pass has run out
store.db.commit()
if die == "before the replace":
    blob.os.replace = dies
elif die == "after the replace":
    merge._commit_changes = dies
elif die == "after the record":
    unrecorded.end = dies


class Csv:
    def put_atomic(self, key, data, plain=False):
        pass

    def get(self, key):
        return None


out = orchestrate.run_once(sources=[SRC], store=store, blob=Csv())
row = store.get_unit(SRC, "_all")
print("RESULT " + json.dumps({
    "made": sorted(made), "status": out[0][1], "error": row["last_error"],
    "queue": sorted(r["series_id"] for r in store.csv_retries(SRC)),
    "full": [r["note"] for r in store.full_rederives_owed()],
    "notes": sorted(os.listdir(unrecorded._folder())) if os.path.isdir(unrecorded._folder()) else []}))
'''


@pytest.fixture(params=["local", "cloud"])                         # a runner has no drain after the loop
def run(tmp_path, request):
    env = {**os.environ, "AQUEDUCT_RUN_LOCATION": request.param}
    script = tmp_path / "one_pass.py"
    script.write_text(PASS, encoding="utf-8")

    def one(value, die="", mode=""):
        r = subprocess.run([sys.executable, "-B", str(script), str(tmp_path), ROOT, die, str(value), mode],
                           capture_output=True, text=True, timeout=300, encoding="utf-8", errors="replace", env=env)
        lines = [x for x in r.stdout.splitlines() if x.startswith("RESULT ")]
        if die:
            assert r.returncode != 0 and not lines, r.stdout[-2000:] + r.stderr[-2000:]
            return None
        assert lines, r.stdout[-3000:] + r.stderr[-3000:]
        return json.loads(lines[0][len("RESULT "):])
    return one


def _notes(tmp_path):
    return sorted((tmp_path / "data" / "_aqueduct" / "unrecorded").glob("*"))


# ---- the three points of the coordinator's order

def test_killed_before_the_replace(run, tmp_path):
    assert run(2)["made"] == ["cnb:A", "cnb:B", "cnb:C"] and not _notes(tmp_path)
    run(9, die="before the replace")
    [note] = _notes(tmp_path)
    assert note.name.startswith("cnb___all__")
    assert json.loads(note.read_text(encoding="utf-8")) == {"file": "clean_full/cnb/T.parquet", "keys": ["B"]}
    got = run(9)                                        # the merge of this pass finds the change itself
    assert set(got["made"]) == {"cnb:B"} and got["queue"] == [] and not got["notes"]


def test_killed_after_the_replace(run, tmp_path):
    run(2)
    run(9, die="after the replace")
    got = run(9)                                        # the store holds the 9 already: this merge changes nothing
    assert set(got["made"]) == {"cnb:B"}, "the new value of B stays without a CSV"
    assert got["queue"] == [] and got["full"] == [] and not got["notes"]
    assert run(9)["made"] == [], "the debt is paid once"


def test_killed_after_the_record(run, tmp_path):
    run(2)
    run(9, die="after the record")
    assert len(_notes(tmp_path)) == 1                   # a note too many: the same CSV is made again
    got = run(9)
    assert set(got["made"]) <= {"cnb:B"} and got["queue"] == [] and got["full"] == [] and not got["notes"]


# ---- the other ways out

def test_an_error_after_a_merge_leaves_the_note_too(run, tmp_path):
    run(2)
    got = run(9, mode="raises")
    assert got["status"] == "error" and got["made"] == [] and got["notes"]
    assert set(run(9)["made"]) == {"cnb:B"}


def test_the_unit_gets_its_turn_when_the_publisher_has_nothing_new(run, tmp_path):
    run(2)
    assert run(9, mode="quiet")["made"] == []           # detect_change says unchanged: no fetch
    run(9, die="after the replace")
    assert set(run(9, mode="quiet")["made"]) == {"cnb:B"}


def test_a_store_without_catalogue_names_owes_the_whole_source_and_says_which_file(run, tmp_path):
    run(2)
    run(9, die="after the replace")
    got = run(9, mode="unmapped")
    assert len(got["full"]) == 1 and "T.parquet" in got["full"][0] and not got["notes"]


def test_a_source_without_a_series_owes_nothing(run, tmp_path):
    run(2)
    run(9, die="after the replace")
    got = run(9, mode="no series")
    assert got["made"] == [] and got["full"] == [] and got["queue"] == [] and not got["notes"]


# ---- the note itself

@pytest.fixture
def paying(tmp_path, monkeypatch):
    """_pay_dead_pass over a real state, and the ids that the derive was asked for."""
    from updater import derive, orchestrate
    from updater.state import StateStore
    asked, store = [], StateStore(str(tmp_path / "state.db"))
    unit = SimpleNamespace(source_id="cnb", unit_id="_all", key="cnb/_all")
    store.enqueue_csv_retry("cnb", ["cnb:OLD", "cnb:B", "cnb:C"], "planted")
    yield SimpleNamespace(
        store=store, asked=asked, pay=lambda ids: orchestrate._pay_dead_pass(unit, object(), store, ids),
        derive=lambda f: monkeypatch.setattr(derive, "derive_and_put", lambda ids, *_a, **_k: asked.append(list(ids)) or f(ids)),
        queue=lambda: {r["series_id"]: r["attempts"] for r in store.csv_retries("cnb")})
    store.close()


def test_a_runner_pays_the_dead_pass_and_leaves_the_other_queued_ids(paying, monkeypatch):
    """Their files are not on the runner: a try there only counts a failure."""
    from updater import orchestrate
    before = paying.queue()
    paying.derive(lambda ids: {"put": 1, "put_ids": ["cnb:B"], "failed": ["cnb:C"], "failed_reasons": {"cnb:C": "planted"}})
    paying.pay({"cnb:B", "cnb:C"})
    assert paying.asked == [["cnb:B", "cnb:C"]]
    assert paying.queue() == {"cnb:OLD": before["cnb:OLD"], "cnb:C": before["cnb:C"] + 1}
    paying.pay(set())
    assert len(paying.asked) == 1, "a full re-derive names no id"
    monkeypatch.setattr(orchestrate, "_served_by_lane", lambda s: s == "cnb")
    paying.pay({"cnb:C"})
    assert len(paying.asked) == 1, "a lane makes the CSVs of its source"


def test_that_payment_finds_its_ids_behind_a_long_queue_and_keeps_the_cap(paying, monkeypatch):
    from updater import orchestrate
    monkeypatch.setattr(orchestrate, "_CSV_RETRY_CAP", 1)
    order = list(paying.queue())
    paying.derive(lambda ids: {"put": len(ids), "put_ids": ids, "failed": []})
    paying.pay(set(order[1:]))
    assert paying.asked == [[order[1]]] and list(paying.queue()) == [order[0], order[2]]


def test_a_crash_of_that_payment_keeps_the_queue_and_the_turn(paying, capsys):
    before = paying.queue()

    def crash(_ids):
        raise RuntimeError("planted")
    paying.derive(crash)
    paying.pay({"cnb:B"})
    assert paying.queue() == before and "stay queued" in capsys.readouterr().out
    assert [r["source_id"] for r in paying.store.csv_drain_crashes()] == ["cnb"]


@pytest.mark.parametrize("bad", [None, "BAD", "GONE"])
def test_the_files_of_the_note_are_fetched_when_the_store_is_r2(tmp_path, monkeypatch, capsys, bad):
    """The turn makes the CSVs only when each file is here: an older copy would give an old CSV and end the debt."""
    from updater import orchestrate
    from updater.strategies.fetchers import _csv_pending
    root = tmp_path / "data"
    monkeypatch.setattr(config, "DATA_ROOT", str(root / "clean_full"))
    monkeypatch.setattr(blob, "_r2_routed", lambda: object())
    monkeypatch.setattr(orchestrate, "_catalog_series_count", lambda s: 1)
    monkeypatch.setattr(orchestrate, "_map_changed", lambda s, ks, m: ([f"{s}:{k}" for k in ks], []))
    monkeypatch.setattr(_csv_pending, "not_the_stored_file", lambda p: "" if p.endswith("HERE.parquet") else "absent")

    def copy(path):
        if path.endswith("BAD.parquet"):
            raise OSError("planted")
        if path.endswith("GONE.parquet"):
            return None
        assert not path.endswith("HERE.parquet"), "it is here already"
        got = tmp_path / "copy.src"
        got.write_bytes(b"stored")
        return str(got), True
    monkeypatch.setattr(blob, "local_copy", copy)
    queued = []
    store = SimpleNamespace(enqueue_csv_retry=lambda s, ids, why: queued.extend(ids))
    files = [f"clean_full/cnb/{n}.parquet" for n in ([bad] if bad else []) + ["HERE", "T"]]
    dead = {"files": files, "keys": {(files[-1], "B")}, "all_named": True, "notes": []}
    unit = SimpleNamespace(source_id="cnb", unit_id="_all", key="cnb/_all")
    assert orchestrate._book_dead_pass(unit, store, dead) == (set() if bad else {"cnb:B"}) and queued == ["cnb:B"]
    assert (root / "clean_full" / "cnb" / "T.parquet").read_bytes() == b"stored"
    assert ("BAD.parquet could not be fetched" in capsys.readouterr().out) == (bad == "BAD")


def test_the_fetch_of_those_files_has_a_time_limit_and_the_debt_stays(tmp_path, monkeypatch, capsys):
    """The alarm of the limit is raised inside the download: no other file is fetched, nothing is paid, and the turn goes on."""
    from updater import orchestrate
    from updater.strategies.fetchers import _csv_pending
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path / "data" / "clean_full"))
    monkeypatch.setattr(blob, "_r2_routed", lambda: object())
    monkeypatch.setattr(orchestrate, "_catalog_series_count", lambda s: 1)
    monkeypatch.setattr(orchestrate, "_map_changed", lambda s, ks, m: ([f"{s}:{k}" for k in ks], []))
    monkeypatch.setattr(orchestrate, "_csv_fence_min", lambda: 7.5)
    monkeypatch.setattr(_csv_pending, "not_the_stored_file", lambda p: "absent")
    limits, asked, queued = [], [], []

    class Limit:
        def __init__(self, key, minutes):
            limits.append(("open", key, minutes))

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            limits.append(("closed",))
    monkeypatch.setattr(orchestrate, "_unit_deadline", Limit)

    def copy(path):
        assert limits[-1][0] == "open", "outside the limit"
        asked.append(path)
        raise orchestrate.UnitTimeout("planted")
    monkeypatch.setattr(blob, "local_copy", copy)
    files = [f"clean_full/cnb/{n}.parquet" for n in "AB"]
    unit = SimpleNamespace(source_id="cnb", unit_id="_all", key="cnb/_all")
    got = orchestrate._book_dead_pass(unit, SimpleNamespace(enqueue_csv_retry=lambda s, ids, why: queued.extend(ids)),
                                      {"files": files, "keys": {(files[0], "B")}, "all_named": True, "notes": []})
    assert got == set() and queued == ["cnb:B"] and len(asked) == 1
    assert [x[2] for x in limits if x[0] == "open"] == [7.5] and limits[-1] == ("closed",)
    assert "not all fetched in time" in capsys.readouterr().out


@pytest.mark.parametrize("where", ["compare", "download"])
def test_the_fetch_of_those_files_ends_when_the_alarm_is_swallowed(tmp_path, monkeypatch, capsys, where):
    """The alarm comes one time. In the comparison with R2 (the real one) every error becomes a verdict, so it is lost there."""
    from updater import orchestrate
    root = tmp_path / "data" / "clean_full"
    (root / "cnb").mkdir(parents=True)
    for n in "AB":
        (root / "cnb" / f"{n}.parquet").write_bytes(b"an older copy")
    monkeypatch.setattr(config, "DATA_ROOT", str(root))
    monkeypatch.setattr(orchestrate, "_catalog_series_count", lambda s: 1)
    monkeypatch.setattr(orchestrate, "_map_changed", lambda s, ks, m: ([f"{s}:{k}" for k in ks], []))
    heads, copies, queued = [], [], []

    def head_object(Bucket, Key):
        heads.append(Key)
        if where == "compare":
            orchestrate._deliver_alarm("cnb/_all", 7.5)
        raise OSError("no answer")

    def copy(path):
        copies.append(path)
        try:
            orchestrate._deliver_alarm("cnb/_all", 7.5)
        except orchestrate.UnitTimeout:
            return None
    monkeypatch.setattr(blob, "_r2_routed", lambda: SimpleNamespace(client=SimpleNamespace(head_object=head_object), bucket="b"))
    monkeypatch.setattr(blob, "local_copy", copy)
    files = [f"clean_full/cnb/{n}.parquet" for n in "AB"]
    unit = SimpleNamespace(source_id="cnb", unit_id="_all", key="cnb/_all")
    got = orchestrate._book_dead_pass(unit, SimpleNamespace(enqueue_csv_retry=lambda s, ids, why: queued.extend(ids)),
                                      {"files": files, "keys": {(files[0], "B")}, "all_named": True, "notes": []})
    assert got == set() and queued == ["cnb:B"] and heads == [files[0]]
    assert len(copies) == (0 if where == "compare" else 1)
    assert "not all fetched in time" in capsys.readouterr().out and orchestrate.UNIT_TIMEOUT_FIRED is False


@pytest.fixture
def notes(tmp_path, monkeypatch):
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    monkeypatch.setattr(config, "STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(config, "STATE_DB", str(tmp_path / "state" / "state.db"))
    yield tmp_path / "state" / "unrecorded"
    unrecorded.end(recorded=False)


def _changes(revised=(), added=(), named=True):
    return {"all_named": named, "revised_rows": len(revised), "revised": set(revised), "added": set(added)}


P = "F:/x/data/clean_full/src/T.parquet"


def test_nothing_changed_writes_nothing(notes):
    unrecorded.begin("src", "_all")
    unrecorded.before_write(P, _changes())
    assert unrecorded.read("src", "_all") is None


def test_the_names_of_more_than_one_file(notes):
    unrecorded.begin("src", "_all")
    unrecorded.before_write(P, _changes(["b"], ["a"]))
    unrecorded.before_write(P.replace("T.", "U."), _changes(["c"]))
    unrecorded.end(recorded=False)
    dead = unrecorded.read("src", "_all")
    assert {k: v for k, v in dead.items() if k != "notes"} == {
        "files": ["clean_full/src/T.parquet", "clean_full/src/U.parquet"], "all_named": True,
        "keys": {("clean_full/src/T.parquet", "a"), ("clean_full/src/T.parquet", "b"), ("clean_full/src/U.parquet", "c")}}
    assert unrecorded.read("src", "other") is None and unrecorded.read("sr", "c__all") is None
    unrecorded.booked(dead)
    assert unrecorded.read("src", "_all") is None


def test_the_name_of_a_note_gives_back_its_unit(notes):
    for unit in (("src", "_all"), ("a_b", "x__y"), ("src", "a/b c%"), ("src", "u_")):
        unrecorded.begin(*unit)
        unrecorded.before_write(P, _changes(["a"]))
        unrecorded.end(recorded=False)
        assert unrecorded.read(*unit)
    assert len(list(notes.iterdir())) == 4 and unrecorded.read("src", "x") is None


@pytest.mark.parametrize("changes", [None, _changes(["a"], named=False), _changes([str(i) for i in range(6)])])
def test_names_that_are_not_known_or_too_many(notes, monkeypatch, changes):
    monkeypatch.setattr(unrecorded, "NAMES_MAX", 5)
    unrecorded.begin("src", "_all")
    for _ in range(3):
        unrecorded.before_write(P, changes)
    [f] = notes.iterdir()
    assert len(f.read_text().splitlines()) == 1        # one line for a file, not one for a merge
    got = unrecorded.read("src", "_all")
    assert got["files"] == ["clean_full/src/T.parquet"] and not got["all_named"]


def test_the_names_of_all_files_together_have_the_limit(notes, monkeypatch):
    monkeypatch.setattr(unrecorded, "NAMES_MAX", 5)
    unrecorded.begin("src", "_all")
    for i in range(3):
        unrecorded.before_write(P.replace("T.", f"T{i}."), _changes([f"{i}a", f"{i}b"]))
    got = unrecorded.read("src", "_all")
    assert len(got["keys"]) == 4 and not got["all_named"] and len(got["files"]) == 3


def test_a_cut_last_line_says_nothing_and_a_damaged_one_says_unknown(notes):
    unrecorded.begin("src", "_all")
    unrecorded.before_write(P, _changes(["a"]))
    unrecorded.end(recorded=False)
    [f] = notes.iterdir()
    whole = f.read_text()
    f.write_text(whole + '{"file": "clean_full/src/U.par')
    got = unrecorded.read("src", "_all")
    assert got["files"] == ["clean_full/src/T.parquet"] and got["all_named"] and len(got["keys"]) == 1
    f.write_text(whole + "\x00\x00\n")
    assert not unrecorded.read("src", "_all")["all_named"]


def test_no_note_no_write(notes, tmp_path, monkeypatch):
    """The note comes first: when it cannot be stored, the store file stays."""
    import pyarrow as pa
    p = tmp_path / "data" / "clean_full" / "src" / "T.parquet"
    p.parent.mkdir(parents=True)
    t = pa.table({"series_key": ["a"], "obs_date": pa.array([dt.date(2026, 1, 1)], pa.date32()), "value": [1.0]})
    merge.merge_and_write(str(p), t, mode="merge", dedup_keys=["series_key", "obs_date"])
    before = p.read_bytes()
    notes.parent.mkdir()
    notes.write_text("a file where the folder should be")
    unrecorded.begin("src", "_all")
    for m in (merge.merge_and_write, lambda *a, mode, **k: merge.merge_and_write_bounded(
            *a, in_memory_max_bytes=1, in_memory_max_new_rows=0, **k)):
        with pytest.raises(TransientError):
            m(str(p), t.set_column(2, "value", pa.array([2.0])), mode="merge", dedup_keys=["series_key", "obs_date"])
        assert p.read_bytes() == before


def test_the_state_is_on_the_disk_before_the_note_goes(notes, tmp_path, monkeypatch):
    """A loss of power at the moment when the note goes: what was flushed by then holds the row that takes its place."""
    from updater.state import StateStore
    store, flushed, removed = StateStore(config.STATE_DB), {}, []
    real_sync, real_remove = os.fsync, os.remove

    def sync(fd):
        real_sync(fd)
        for end in ("", "-wal"):
            with open(config.STATE_DB + end, "rb") as f:
                flushed[end] = f.read()

    def remove(p):
        if str(p).endswith(".jsonl"):
            for end, body in flushed.items():
                (tmp_path / f"after.db{end}").write_bytes(body)
            con = sqlite3.connect(tmp_path / "after.db")
            removed.append(con.execute("SELECT COUNT(*) FROM runs").fetchone()[0])
            con.close()
        real_remove(p)
    _dies("a")
    dead = unrecorded.read("src", "_all")
    store.log_run("src", "_all", "ok")
    monkeypatch.setattr(os, "fsync", sync)
    monkeypatch.setattr(os, "remove", remove)
    unrecorded.booked(dead)
    assert removed == [1]
    unrecorded.begin("src", "_all")
    unrecorded.before_write(P, _changes(["a"]))
    store.log_run("src", "_all", "ok")
    unrecorded.end(recorded=True)
    assert removed == [1, 2]
    store.close()


def test_a_state_that_cannot_be_flushed_keeps_the_note(notes, monkeypatch):
    def full(_path):
        raise OSError(28, "no space")
    _dies("a")
    monkeypatch.setattr(unrecorded, "commits_to_disk", full)
    unrecorded.booked(unrecorded.read("src", "_all"))
    assert unrecorded.read("src", "_all")


def test_a_note_that_cannot_be_removed_stays_and_raises_nothing(notes, monkeypatch, capsys):
    """end() runs after the unit is recorded: an error there would turn a good record into a failed one."""
    def held(_path):
        raise PermissionError(13, "a scanner has it")
    unrecorded.pass_begins()
    unrecorded.begin("src", "_all")
    unrecorded.before_write(P, _changes(["a"]))
    with monkeypatch.context() as m:
        m.setattr(os, "remove", held)
        unrecorded.end(recorded=True)
    assert "stay" in capsys.readouterr().out and "notes removed 0" in unrecorded.summary()
    assert unrecorded.read("src", "_all")


@pytest.mark.parametrize("source", ["bea", "wid", "statcan", "unctad_gni"])
def test_a_source_with_a_mark_of_its_own_gets_no_second_one(notes, source):
    unrecorded.begin(source, "_all")
    unrecorded.before_write(P, None)
    assert not notes.exists() and unrecorded.read(source, "_all") is None


def test_the_two_shared_marks_turn_the_note_off(notes, tmp_path):
    from updater.strategies.fetchers import _csv_pending, _owed_mark
    for opens in (lambda: _owed_mark.OwedMark(str(tmp_path), "bls"), lambda: _csv_pending.CsvPending(str(tmp_path), "eia")):
        unrecorded.begin("bls", "_all")
        opens()
        unrecorded.before_write(P, None)
        assert not notes.exists()


def test_the_list_of_own_marks_is_the_fetchers_that_have_one():
    """A fetcher that loses its mark must leave the list, or nobody would owe its CSVs."""
    words = {"bea": "_changed_keys", "census": "_census_owed.json", "fhfa": "build_receipt", "imf_imts_direct": "_owed_path",
             "insee_melodi": "csv_owed", "oecd": "owed_marks=True", "statcan": "statcan_lane", "usda": "usda_csv_batch",
             "wid": "|owed"}
    assert set(words) == unrecorded.OWN_MARK
    for sid, word in words.items():
        with open(os.path.join(ROOT, "updater", "strategies", "fetchers", sid + ".py"), encoding="utf-8") as f:
            assert word in f.read(), sid


class _R2:
    """The five calls of R2Blob that are used, over a dict."""
    def __init__(self):
        self.held, self.lists, self.sent, self.age_h = {}, 0, [], 24.0

    def put_atomic(self, key, data, **_k):
        self.held[key] = data
        self.sent.append(len(data))

    def get(self, key):
        return self.held.get(key)

    def delete(self, key):
        del self.held[key]

    def etag(self, key):
        return hashlib.md5(self.held[key]).hexdigest() if key in self.held else None

    def list_modified(self, prefix):
        self.lists += 1
        return [(k, dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=self.age_h)) for k in sorted(self.held) if k.startswith(prefix)]


@pytest.fixture
def r2(notes, monkeypatch):
    fake = _R2()
    monkeypatch.setattr(blob, "_r2_routed", lambda: fake)
    unrecorded.pass_begins()
    yield fake
    unrecorded.end(recorded=False)
    unrecorded.pass_begins()


def _dies(*names):
    """A turn of src/_all that stores a change of each of these series and ends without a record."""
    unrecorded.begin("src", "_all")
    for i, n in enumerate(names):
        unrecorded.before_write(P.replace("T.", f"T{i}."), _changes([n]))
    unrecorded.end(recorded=False)


def test_on_r2_a_note_goes_only_after_the_state_is_saved(r2, notes):
    _dies("a", "b")
    assert not notes.exists() and len(r2.held) == 1 and next(iter(r2.held)).startswith("_aqueduct/unrecorded/src___all__")
    unrecorded.pass_begins()
    dead = unrecorded.read("src", "_all")
    assert {k for _f, k in dead["keys"]} == {"a", "b"}
    unrecorded.booked(dead)
    unrecorded.begin("src", "_all")                      # the same turn stores more, and is recorded
    unrecorded.before_write(P, _changes(["c"]))
    unrecorded.end(recorded=True)
    assert len(r2.held) == 2, "the state of this run is not saved yet"
    unrecorded.state_replaced()                          # it never was: the next run fetched the older state
    unrecorded.state_saved(r2)
    assert len(r2.held) == 2
    unrecorded.pass_begins()
    dead = unrecorded.read("src", "_all")
    assert {k for _f, k in dead["keys"]} == {"a", "b", "c"}
    unrecorded.booked(dead)
    unrecorded.state_saved(r2)
    assert not r2.held
    unrecorded.state_saved(r2)                           # nothing to do


def test_on_r2_a_paid_list_that_cannot_be_written_raises_nothing(r2, notes, capsys):
    notes.mkdir(parents=True)
    (notes / "paid_on_r2.txt").mkdir()
    unrecorded.begin("src", "_all")
    unrecorded.before_write(P, _changes(["a"]))
    unrecorded.end(recorded=True)
    assert "stay" in capsys.readouterr().out and len(r2.held) == 1 and "saved 0" in unrecorded.summary()


def test_two_runs_on_one_unit_do_not_write_one_object(r2):
    unrecorded.begin("src", "_all")
    unrecorded.before_write(P, _changes(["a"]))
    ours = dict(unrecorded._now)
    _dies("b")                                           # another run, at the same time
    unrecorded._now.update(ours)
    unrecorded.end(recorded=True)
    unrecorded.state_saved(r2)
    unrecorded.pass_begins()
    assert {k for _f, k in unrecorded.read("src", "_all")["keys"]} == {"b"}


def test_a_note_of_another_run_that_got_more_lines_is_not_removed(r2):
    _dies("a")
    unrecorded.pass_begins()
    unrecorded.booked(unrecorded.read("src", "_all"))
    [name] = r2.held
    r2.held[name] += b'{"file": "clean_full/src/U.parquet", "keys": ["late"]}\n'
    unrecorded.state_saved(r2)
    assert list(r2.held) == [name]


def test_a_note_that_its_own_run_paid_meanwhile_is_no_debt(r2):
    _dies("a")
    unrecorded.pass_begins()
    assert unrecorded.read("src", "_all")
    r2.held.clear()
    assert unrecorded.read("src", "_all") is None


def test_the_note_of_a_run_that_can_still_live_is_not_read(r2, tmp_path):
    _dies("a")
    for r2.age_h, seen in ((unrecorded.LIVE_H - 0.1, False), (unrecorded.LIVE_H + 0.1, True)):
        unrecorded.pass_begins()
        assert bool(unrecorded.read("src", "_all")) is seen


def test_the_mail_counts_no_turn_that_could_not_read_a_note_of_r2(r2, tmp_path):
    from updater.state import StateStore
    _dies("a")
    state = StateStore(str(tmp_path / "state.db"))
    state.log_run("src", "_all", "ok")
    state.log_run("src", "_all", "ok")
    state.close()
    r2.age_h = 1.0
    assert unrecorded.mail_lines(str(tmp_path / "state.db"))[0] == []
    r2.age_h = unrecorded.LIVE_H + 1
    assert unrecorded.mail_lines(str(tmp_path / "state.db"))[0]


def test_many_files_do_not_send_the_whole_note_each_time(r2):
    unrecorded.begin("src", "_all")
    for i in range(1000):
        unrecorded.before_write(P.replace("T.", f"T{i:04}."), _changes([f"a series name of the usual length {i}"]))
    whole = sum(map(len, r2.held.values()))
    assert len(r2.sent) == 1000 and max(r2.sent) < unrecorded.PART_BYTES + 200
    assert 3 < len(r2.held) < 12 and sum(r2.sent) < 1000 * unrecorded.PART_BYTES and whole > 5 * unrecorded.PART_BYTES
    unrecorded.end(recorded=False)
    unrecorded.pass_begins()
    dead = unrecorded.read("src", "_all")
    assert len(dead["keys"]) == 1000 and dead["all_named"]
    unrecorded.booked(dead)
    unrecorded.state_saved(r2)
    assert not r2.held


def test_a_pass_lists_the_notes_once(r2):
    for unit in "abc":
        assert unrecorded.read("src", unit) is None
    assert r2.lists == 1


@pytest.mark.parametrize("refused", [False, True])
def test_the_real_state_push(cas, monkeypatch, refused):
    """updater.run.push_state against a store with conditional writes: a refused save leaves the note."""
    monkeypatch.setenv("AQUEDUCT_BACKEND", "r2")
    monkeypatch.setattr(blob, "_r2_routed", blob.R2Blob)
    assert push.runmod.push_state() == 0                 # the seed
    unrecorded.begin("src", "_all")
    unrecorded.before_write(P, _changes(["a"]))
    unrecorded.end(recorded=True)
    mine = [k for k in cas.s3.objs if "/unrecorded/" in k]
    assert len(mine) == 1
    push._touch_state(cas.state_db)
    if refused:
        push._foreign_save_on_next_state_put(cas.s3)
    assert push.runmod.push_state() == (2 if refused else 0)
    assert [k for k in cas.s3.objs if "/unrecorded/" in k] == (mine if refused else [])


def test_a_new_state_forgets_what_the_old_one_paid():
    """pull_state, after the new state.db is in place."""
    with open(os.path.join(ROOT, "updater", "run.py"), encoding="utf-8") as f:
        t = f.read()
    assert t.index("os.replace(tmp, config.STATE_DB)") < t.index("unrecorded.state_replaced()") < t.index("def push_state(")


# ---- a note of R2 that is copied to the server at the switch

def test_a_note_copied_from_r2_is_booked_by_the_first_local_turn(run, tmp_path, r2, monkeypatch):
    run(2)
    run(9, die="after the replace")                      # the store holds the 9, its CSV is old
    [local] = _notes(tmp_path)
    local.unlink()
    monkeypatch.setattr(config, "DATA_ROOT", "/home/runner/work/x/x/data/clean_full")
    unrecorded.begin("cnb", "_all")                      # the same note, written by a cloud runner on R2
    unrecorded.before_write("/home/runner/work/x/x/data/clean_full/cnb/T.parquet", _changes(["B"]))
    unrecorded.end(recorded=False)
    [(key, body)] = r2.held.items()
    assert json.loads(body) == {"file": "clean_full/cnb/T.parquet", "keys": ["B"]}, "nothing of R2 or of the runner"
    folder = tmp_path / "data" / "_aqueduct" / "unrecorded"
    (folder / key.rsplit("/", 1)[1]).write_bytes(body)
    paused = folder / key.rsplit("/", 1)[1].replace("cnb_", "a_paused_source_")
    paused.write_bytes(body)
    got = run(9)
    assert set(got["made"]) == {"cnb:B"} and got["queue"] == [] and got["full"] == []
    assert got["notes"] == [paused.name], "the one is paid; the other waits for a turn of its source"
    assert paused.read_bytes() == body


def test_the_mail_is_red_only_after_two_turns(notes, tmp_path):
    from updater.state import StateStore
    assert unrecorded.mail_lines("no such file") == ([], [])
    for src in ("src", "paused"):
        unrecorded.begin(src, "_all")
        unrecorded.before_write(P, _changes(["a"]))
        unrecorded.end(recorded=False)
    old = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=1)).timestamp()
    for f in notes.iterdir():
        os.utime(f, (old, old))
    state = StateStore(str(tmp_path / "state.db"))
    state.log_run("src", "_all", "transient_fail")
    state.log_run("src", "_all", "locked")               # no turn
    state.log_run("src", "_all", "transient_fail", note="detect:no answer")       # it did not come as far as the note
    red, wait = unrecorded.mail_lines(str(tmp_path / "state.db"))
    assert red == [] and any("src/_all" in x and "1 turn(s)" in x for x in wait)
    state.log_run("src", "_all", "transient_fail")
    red, wait = unrecorded.mail_lines(str(tmp_path / "state.db"))
    assert len(red) == 2 and "src/_all" in red[1]
    assert any("paused/_all" in x for x in wait) and not any("paused" in x for x in red)


def test_the_morning_mail_shows_both(notes, tmp_path, monkeypatch, capsys, healthy_values):
    from tests.test_digest_in_progress import NOTE, _gate, _send, _write_state
    from updater.state import StateStore
    _write_state(tmp_path, [("bls", "ok", 3, None, 1, None), ("abs", "partial", 10, NOTE, 1, None)])
    _gate(tmp_path, monkeypatch, capsys)
    for src in ("abs", "cnb"):
        unrecorded.begin(src, "_all")
        unrecorded.before_write(P, _changes(["a"]))
        unrecorded.end(recorded=False)
    calm = _send(tmp_path, monkeypatch, capsys, run_status="success")
    assert "NOT BOOKED" not in calm["body"] + calm["html"] and ": OK" in calm["subject"]
    assert "cnb/_all: since" in calm["body"] and "cnb/_all: since" in calm["html"]
    old = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=1)).timestamp()
    for f in (tmp_path / "unrecorded").iterdir():        # _gate puts the state folder there
        os.utime(f, (old, old))
    state = StateStore(str(tmp_path / "state.db"))
    for _ in range(2):
        state.log_run("abs", "_all", "transient_fail")
    state.close()
    red = _send(tmp_path, monkeypatch, capsys, run_status="success")
    assert "ATTENTION" in red["subject"]
    for body in (red["body"], red["html"]):
        assert "ITS CSVs ARE NOT BOOKED" in body and "abs/_all: since" in body


def test_a_lost_csv_step_leaves_the_note(run, tmp_path):
    """The mapping crashes: nothing is queued, so only the note knows what is owed."""
    run(2)
    got = run(9, mode="map crashes")
    assert got["made"] == [] and got["queue"] == [] and len(got["notes"]) == 1
    assert set(run(9)["made"]) == {"cnb:B"}


def test_the_mail_counts_from_the_oldest_part_of_a_unit(notes, tmp_path):
    from updater.state import StateStore
    now = dt.datetime.now(dt.timezone.utc)
    for _ in range(3):
        _dies("a")
    for hours, f in zip((2, 5, 0), sorted(notes.iterdir())):   # neither the first nor the last of the list is the oldest
        os.utime(f, ((now - dt.timedelta(hours=hours) + dt.timedelta(minutes=5)).timestamp(),) * 2)
    state = StateStore(str(tmp_path / "state.db"))
    state.log_run("src", "_all", "ok")
    state.log_run("src", "_all", "ok")
    state.db.execute("UPDATE runs SET ts_utc=?", ((now - dt.timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M:%S+00:00"),))
    state.db.commit()
    state.close()
    red, _wait = unrecorded.mail_lines(str(tmp_path / "state.db"))
    assert len(red) == 2 and "2 turn(s)" in red[1]
