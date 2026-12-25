"""T0 plan, S4 and SB3: tools/selfhost/move_temps.py. Offline."""
import ast
import json
import os
import re
import sys
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "tools", "selfhost")]
import levelkit as K  # noqa: E402
import move_temps as M  # noqa: E402
import take_r2 as T  # noqa: E402
from core import cutover  # noqa: E402

STOP = "2026-12-20T04:00:00Z"
NS = int(K.parse_utc(STOP).timestamp()) * 10**9
TEMPS = {"clean_full/statcan/1.parquet.part": b"a", "clean_full/statcan/_split_map.json.tmp": b"b",
         "clean_full/istat/x.parquet.tmp": b"c", "clean_grouped/istat/f/y.parquet.tmp": b"d",
         "clean_full/cbs_nl/_repull/t.json.tmp": b"e", "clean_full/gus_dbw/_cache/m.json.4711.tmp": b"f",
         "clean_full/gus_dbw/area_7.parquet.refresh.tmp": b"g"}
KEPT = {"clean_full/statcan/2.part3.parquet": b"h", "clean_full/cbs_nl/t.part1.parquet": b"i",
        "clean_full/istat/x.parquet.part": b"j", "clean_full/boe/z.parquet.tmp": b"k", "clean_full/istat/tmp": b"l",
        "clean_full/cso/999_Retired_Upstream.parquet.pre_tlist_repair.bak": b"m",
        "clean_full/istat/y.parquet.pre_x.bak": b"n"}


class Env:
    def __init__(self, t):
        self.t, self.data, self.out, self.st = t, str(t / "data"), str(t / "out"), str(t / "stopped.json")
        os.makedirs(t / "logs")
        for n in ("STOP_DISPATCH", "local_heavy.DONE"):
            (t / "logs" / n).write_text("")
        for k, b in {**TEMPS, **KEPT}.items():
            self.put(k, b)
        self.stopped()

    def p(self, k):
        return os.path.join(self.data, *k.split("/"))

    def put(self, k, b=b"x", ns=NS - 10**9):
        os.makedirs(os.path.dirname(self.p(k)), exist_ok=True)
        with open(self.p(k), "wb") as f:
            f.write(b)
        os.utime(self.p(k), ns=(ns, ns))

    def stopped(self, **kw):
        K.write_json(self.st, {"stopped_utc": STOP, "programs": {s: "no process, log ends" for s in M.SUFFIXES}, **kw})

    def run(self, *a):
        return M.main(["--data", self.data, "--stopped", self.st, "--out", self.out, *a])

    def here(self):
        return {k for k in {**TEMPS, **KEPT} if os.path.exists(self.p(k))}


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no" / "CUTOVER"))
    monkeypatch.setattr(T, "command_lines", lambda: [])
    return Env(tmp_path)


def test_the_dry_run_moves_nothing(env):
    assert env.run() == 0 and env.here() == {*TEMPS, *KEPT}
    assert K.read_json(os.path.join(env.out, "temps.plan.json"))["found"] == sorted(TEMPS)


def test_the_temporary_files_go_out_and_all_others_stay(env, capsys):
    assert env.run("--apply") == 0 and env.here() == set(KEPT)
    for k, b in TEMPS.items():
        with open(os.path.join(env.out, *k.split("/")), "rb") as f:
            assert f.read() == b
    rec = K.read_json(os.path.join(env.out, "temps.apply.json"))
    assert {r["key"] for r in rec["moved"]} == set(TEMPS) and rec["left"] == [] and rec["seconds"] >= 0
    assert re.search(r"7 moved .* 0 in the store after the step; [\d.]+ s", capsys.readouterr().out)
    assert env.run("--apply") == 0


@pytest.mark.parametrize("ns", [NS, NS + 1])
def test_a_file_written_at_or_after_the_stop_stops_the_step(env, ns):
    env.put("clean_full/statcan/late.parquet.part", ns=ns)
    assert env.run("--apply") == 2 and env.here() == {*TEMPS, *KEPT}


@pytest.mark.parametrize("bad", [{"programs": {"statcan": "x"}}, {"programs": {s: " " for s in M.SUFFIXES}},
                                 {"programs": {**{s: "x" for s in M.SUFFIXES}, "boe": "x"}},
                                 {"stopped_utc": "2099-01-01T00:00:00Z"}])
def test_no_whole_proof_of_the_stop(env, bad):
    env.stopped(**bad)
    assert env.run("--apply") == 2 and env.here() == {*TEMPS, *KEPT}


def test_the_hold_must_stand_and_no_program_may_run(env, monkeypatch):
    monkeypatch.setattr(T, "command_lines", lambda: [(5, "python jobs/ingest_cbs_nl.py")])
    assert env.run("--apply") == 2
    monkeypatch.setattr(T, "command_lines", lambda: [])
    os.remove(env.t / "logs" / "STOP_DISPATCH")
    assert env.run("--apply") == 2 and env.here() == {*TEMPS, *KEPT}


def test_a_process_that_has_ended_stops_this_tool_too(env, monkeypatch):
    """take_r2 can let such a process pass when a person names it. Here nobody can: no number passes."""
    monkeypatch.setattr(T, "command_lines", lambda: [(5, "python jobs/ingest_cbs_nl.py")])
    monkeypatch.setattr(T, "ended", lambda pid: True)
    assert env.run("--apply") == 2 and env.here() == {*TEMPS, *KEPT}


def test_a_service_that_shows_no_command_line_passes_when_a_person_names_it(env, monkeypatch):
    monkeypatch.setattr(T, "command_lines", lambda: [(4321, None)])
    monkeypatch.setattr(T, "who", lambda pid: ("2026-12-24T10:00:00Z", "python.exe"))
    assert env.run("--apply") == 2 and env.run("--apply", "--not-a-writer", "4321@2026-12-24T10:00:01Z") == 2 and env.here() == {*TEMPS, *KEPT}
    assert env.run("--apply", "--not-a-writer", "4321@2026-12-24T10:00:00Z") == 0 and env.here() == {*KEPT}


def sb3(env, age=0):
    """SB3: the two files of the switch are not there, the four marks are."""
    logs = env.t / "logs"
    for n in ("STOP_DISPATCH", "local_heavy.DONE"):
        os.remove(logs / n)
    for n in M.PAUSED:
        (logs / f"{n}.PAUSED").write_text("")
        t = time.time() - age * 60
        os.utime(logs / f"{n}.PAUSED", (t, t))
    return logs


def test_sb3_asks_for_the_four_marks_in_place_of_the_two_files(env):
    sb3(env, M.PAUSE_MAX_MIN - 1)
    assert env.run("--apply") == 2 and env.here() == {*TEMPS, *KEPT}
    assert env.run("--pause") == 0 and env.here() == {*TEMPS, *KEPT}
    assert env.run("--pause", "--apply") == 0 and env.here() == set(KEPT)


@pytest.mark.parametrize("name", M.PAUSED)
@pytest.mark.parametrize("fault", ["missing", "old", "future"])
def test_one_mark_that_does_not_hold_stops_the_step(env, name, fault):
    mark = sb3(env) / f"{name}.PAUSED"
    if fault == "missing":
        os.remove(mark)
    else:
        t = time.time() + (600 if fault == "future" else -60 * M.PAUSE_MAX_MIN)
        os.utime(mark, (t, t))
    assert env.run("--pause", "--apply") == 2 and env.here() == {*TEMPS, *KEPT}


def after_the_first(monkeypatch, act):
    real, n = M.move, []

    def move(*a):
        r = real(*a)
        n.append(1)
        if len(n) == 1:
            act()
        return r
    monkeypatch.setattr(M, "move", move)


@pytest.mark.parametrize("pause", [True, False])
@pytest.mark.parametrize("fault", ["mark", "local_heavy.lock", "statcan_writer.lock"])
def test_a_hold_that_goes_during_the_step_stops_the_rest(env, monkeypatch, pause, fault):
    logs = sb3(env) if pause else env.t / "logs"
    mark = logs / ("gus_dbw.PAUSED" if pause else "STOP_DISPATCH")
    after_the_first(monkeypatch, lambda: os.remove(mark) if fault == "mark" else (logs / fault).write_text(""))
    assert env.run(*(["--pause"] if pause else []), "--apply") == 1
    assert len(env.here()) == len(TEMPS) + len(KEPT) - 1


def test_a_temporary_file_that_is_written_again_during_the_step_stays(env, monkeypatch, capsys):
    last = sorted(TEMPS)[-1]
    after_the_first(monkeypatch, lambda: env.put(last, b"new", NS))
    assert env.run("--apply") == 1 and env.here() == {last, *KEPT} and "a program still writes" in capsys.readouterr().out
    assert not os.path.exists(os.path.join(env.out, *last.split("/")))


def test_a_program_that_runs_at_the_end_is_said(env, monkeypatch, capsys):
    after_the_first(monkeypatch, lambda: monkeypatch.setattr(T, "command_lines", lambda: [(5, "python jobs/ingest_cbs_nl.py")]))
    assert env.run("--apply") == 1 and "AFTER THE STEP" in capsys.readouterr().out


def test_a_program_that_starts_before_the_next_store_keeps_that_store(env, monkeypatch):
    after_the_first(monkeypatch, lambda: monkeypatch.setattr(T, "command_lines", lambda: [(5, "python jobs/statcan_lane.py")]))
    assert env.run("--apply") == 1
    assert {k for k in env.here() if k in TEMPS} == {k for k in TEMPS if "/statcan/" in k}


@pytest.mark.skipif(os.name != "nt", reason="junctions are a thing of Windows")
def test_a_true_junction_is_seen_without_os_path_isjunction(env, monkeypatch):
    """Python 3.11, which CI has, does not know os.path.isjunction."""
    import _winapi
    monkeypatch.delattr(M.os.path, "isjunction", raising=False)
    os.makedirs(env.t / "elsewhere")
    assert env.run() == 0
    _winapi.CreateJunction(str(env.t / "elsewhere"), env.p("clean_full/istat/j"))
    assert M.is_link(env.p("clean_full/istat/j")) and not M.is_link(env.p("clean_full/istat")) and env.run() == 2
    os.rmdir(env.p("clean_full/istat/j"))


@pytest.mark.parametrize("lock", ["local_heavy.lock", "statcan_writer.lock"])
def test_sb3_still_stops_at_a_lock_and_at_a_program(env, monkeypatch, lock):
    logs = sb3(env)
    (logs / lock).write_text("")
    assert env.run("--pause", "--apply") == 2
    os.remove(logs / lock)
    monkeypatch.setattr(T, "command_lines", lambda: [(5, "python jobs/ingest_cbs_nl.py")])
    assert env.run("--pause", "--apply") == 2 and env.here() == {*TEMPS, *KEPT}


def test_the_marks_are_those_of_the_guard():
    with open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tools", "machine",
                           "RELAUNCH_GUARD.ps1.workstation-copy"),
              encoding="utf-8", errors="replace") as f:
        ps1 = f.read()
    assert set(M.PAUSED) <= set(re.findall(r"(?m)^\s*@\{ n = '(\w+)'", ps1)), "the guard names its jobs in another way"
    assert int(re.search(r"\$PAUSE_MAX_MIN = (\d+)", ps1).group(1)) == M.PAUSE_MAX_MIN


def test_refused_after_the_flag_and_with_a_wrong_place(env, monkeypatch):
    env.out = os.path.join(env.data, "_tmp")
    assert env.run("--apply") == 2
    flag = env.t / "CUTOVER"
    flag.write_text("")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(flag))
    env.out = str(env.t / "out")
    with pytest.raises(cutover.CutoverRefused):
        env.run("--apply")
    assert env.here() == {*TEMPS, *KEPT}


def test_a_store_that_is_not_there_is_no_empty_store(env):
    env.data = str(env.t / "wrong" / "data")
    os.makedirs(env.data)
    os.makedirs(env.t / "wrong" / "logs")
    for n in ("STOP_DISPATCH", "local_heavy.DONE"):
        (env.t / "wrong" / "logs" / n).write_text("")
    assert env.run("--apply") == 2


def test_a_folder_that_cannot_be_read_stops_the_step(env, monkeypatch):
    def walk(top, onerror=None):
        onerror(PermissionError())
        return iter(())
    monkeypatch.setattr(M.os, "walk", walk)
    assert env.run("--apply") == 2


def test_a_link_stops_the_step(env, monkeypatch):
    monkeypatch.setattr(M, "is_link", lambda p: p.endswith("_repull"))
    assert env.run("--apply") == 2
    monkeypatch.setattr(M, "is_link", lambda p: p.endswith("x.parquet.tmp"))
    assert env.run("--apply") == 2 and env.here() == {*TEMPS, *KEPT}


def test_a_new_file_after_the_step_is_a_failure(env, monkeypatch):
    real = M.move

    def move(src, *a):
        env.put("clean_full/istat/new.parquet.tmp")
        return real(src, *a)
    monkeypatch.setattr(M, "move", move)
    assert env.run("--apply") == 1
    assert K.read_json(os.path.join(env.out, "temps.apply.json"))["left"] == ["clean_full/istat/new.parquet.tmp"]


KEY = "clean_full/istat/x.parquet.tmp"


def test_a_bad_copy_leaves_the_file(env, monkeypatch):
    real = M.shutil.copy2

    def copy(a, b):
        real(a, b)
        with open(b, "ab") as f:
            f.write(b"!")
    monkeypatch.setattr(M.shutil, "copy2", copy)
    assert env.run("--apply") == 1 and env.here() == {*TEMPS, *KEPT}


def test_a_file_that_is_written_during_the_step_stays(env, monkeypatch):
    real = M.shutil.copy2

    def copy(a, b):
        real(a, b)
        if a == env.p(KEY):
            env.put(KEY, b"c", ns=NS - 5)                                          # the same bytes, another time
    monkeypatch.setattr(M.shutil, "copy2", copy)
    assert env.run("--apply") == 1 and env.here() == {KEY, *KEPT}


def test_another_file_has_the_place(env):
    p = os.path.join(env.out, *KEY.split("/"))
    os.makedirs(os.path.dirname(p))
    with open(p, "wb") as f:
        f.write(b"other")
    assert env.run("--apply") == 1 and env.here() == {KEY, *KEPT}
    with open(p, "rb") as f:
        assert f.read() == b"other"


@pytest.mark.parametrize("cut", ["copy", "rename", "remove"])
def test_a_cut_is_finished_by_the_second_run(env, monkeypatch, cut):
    class Cut(BaseException):
        pass

    def stop(*a):
        raise Cut
    with monkeypatch.context() as m:
        m.setattr(*{"copy": (M.shutil, "copy2"), "rename": (M.os, "rename"), "remove": (M.os, "remove")}[cut], stop)
        with pytest.raises(Cut):
            env.run("--apply")
    assert env.here() == {*TEMPS, *KEPT}
    assert env.run("--apply") == 0 and env.here() == set(KEPT)
    with open(os.path.join(env.out, "temps.jsonl")) as f:
        assert {json.loads(x)["key"] for x in f if '"moved"' in x} == set(TEMPS)


def ends_a_name(tree) -> list:
    """The text constants that can be the END of a name: not the left side of a +, not the middle of an f-string."""
    inner = set()
    for x in ast.walk(tree):
        if isinstance(x, ast.JoinedStr):
            inner |= {id(v) for v in x.values[:-1]}
        n = x.left if isinstance(x, ast.BinOp) and isinstance(x.op, ast.Add) else None
        while n is not None:
            inner |= {id(n), id(getattr(n, "right", None))}
            n = n.left if isinstance(n, ast.BinOp) else None
    return [x.value for x in ast.walk(tree) if isinstance(x, ast.Constant) and isinstance(x.value, str) and id(x) not in inner]


def test_what_ends_a_name():
    src = 'a = p + ".tmp"; b = t + ".part" + str(i) + ".parquet"; c = f"{x}.{y}.wip"; d = f"{x}.new{y}"; e = ".old"'
    assert set(ends_a_name(ast.parse(src))) == {".tmp", ".parquet", ".wip", ".old"}


def test_the_suffixes_are_those_that_the_code_can_write():
    """Each text of a program that ends like a temporary name. A new suffix in the code must come into SUFFIXES."""
    files = {"cbs_nl": ("ingest_cbs_nl",), "gus_dbw": ("ingest_gus_dbw", "gus_dbw_refresh"),
             "istat": ("ingest_istat_sliced",), "statcan": ("statcan_lane", "statcan_selfhost_lane", "ingest_statcan")}
    assert {k: set(v) for k, v in files.items()} == {k: set(T.PROGRAMS[k]) for k in M.SUFFIXES}
    end = re.compile(r"\.(tmp|temp|part|partial|new|wip|download|copying|incomplete|crdownload)$")
    for st, names in files.items():
        got = set()
        for n in names:
            with open(os.path.join(ROOT, "jobs", n + ".py"), encoding="utf-8") as f:
                tree = ast.parse(f.read())
            got |= {m[0] for x in ends_a_name(tree) if len(x) < 60 and (m := end.search(x))}
        assert got == set(M.SUFFIXES[st]), st
