"""The two legacy registry seeders refuse to run, before and after T0 (T0 plan ruling w5, build item B34 part 1).

core/build_registry.py deleted and re-seeded the whole licence table from configs/sources.yaml; core/apply_stage0b.py
inserted licence rows and overwrote source rows from a one-off result file. The catalogue is not reproducible from
those inputs (ledger R20), so a run would restore licence rows removed on purpose. "Never run" holds for good.

RUN, not read: each script is executed the three ways a person would start it (as a script, as `python -m`, and by
importing it and calling main()), with an audit hook that records every file open for writing, every open of a
catalogue-shaped or seed file, and every sqlite3.connect. A refusal that happens AFTER the first read is not a
refusal. A static ratchet then pins that neither module has a write path left to reach, with a negative control.
"""
import ast
import importlib.util
import os
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SEEDERS = ["core/build_registry.py", "core/apply_stage0b.py"]
EXIT_REFUSED = 3

# The child installs an audit hook BEFORE the seeder's code runs, then starts it the way argv[1] says. It prints one
# line per recorded event (TOUCH <what>) and finally EXIT <code>. It never writes a file.
_CHILD = r"""
import os, runpy, sys
seen = []
how, target = sys.argv[1], sys.argv[2]
def _n(p):
    return os.path.normcase(os.path.abspath(p))
# What the interpreter itself opens to load the seeder is not the seeder's doing: files under the interpreter's
# prefixes, the seeder's own .py, the core/ package's __init__.py, compiled caches, and the import system's listing
# of sys.path entries and of core/. EVERY other open (read or write) and every other directory listing is recorded.
ROOT = os.getcwd() if how == "module" else os.path.dirname(os.path.dirname(target))
PREFIXES = tuple({_n(p) + os.sep for p in (sys.prefix, sys.base_prefix, sys.exec_prefix, sys.base_exec_prefix)})
OWN = {_n(os.path.join(ROOT, *target.split(".")) + ".py") if how == "module" else _n(target),
       _n(os.path.join(ROOT, "core", "__init__.py"))}
LISTED_OK = {_n(p or ".") for p in sys.path} | {_n(ROOT), _n(os.path.join(ROOT, "core"))}
def _ours(p):
    q = _n(p)
    return q in OWN or q.startswith(PREFIXES) or q.endswith(".pyc") or (os.sep + "__pycache__" + os.sep) in q
def hook(event, args):
    if event == "open" and args and isinstance(args[0], (str, bytes, os.PathLike)):
        path, mode = os.fsdecode(args[0]), args[1]
        flags = args[2] if len(args) > 2 else 0
        writing = (isinstance(mode, str) and any(c in mode for c in "wax+")) or \
                  (isinstance(flags, int) and flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND))
        if writing or not _ours(path):
            seen.append("open " + ("write " if writing else "read ") + os.path.basename(path))
    elif event in ("os.listdir", "os.scandir", "glob.glob", "os.walk"):
        p = args[0] if args else "."
        p = os.fsdecode(p) if isinstance(p, (str, bytes, os.PathLike)) else "."
        if _n(p or ".") not in LISTED_OK and not _ours(p or "."):
            seen.append(event + " " + os.path.basename(_n(p or ".")))
    elif event == "sqlite3.connect":
        seen.append("sqlite3.connect")
    elif event in ("os.mkdir", "os.remove", "os.rename", "shutil.rmtree", "os.replace", "os.rmdir", "os.truncate",
                   "shutil.copyfile", "shutil.move"):
        seen.append(event)
sys.addaudithook(hook)
sys.argv = [target] + sys.argv[3:]
code = None
try:
    if how == "script":
        runpy.run_path(target, run_name="__main__")
    elif how == "module":
        runpy.run_module(target, run_name="__main__", alter_sys=True)
    else:
        sys.path.insert(0, os.path.dirname(os.path.dirname(target)))
        import importlib.util as u
        spec = u.spec_from_file_location("seeder_under_test", target)
        m = u.module_from_spec(spec)
        spec.loader.exec_module(m)
        code = m.main([])
except SystemExit as e:
    code = e.code
for s in seen:
    print("TOUCH " + s)
print("EXIT " + repr(code))
"""


def _env():
    env = {k: v for k, v in os.environ.items() if not k.startswith("PYTHON")}
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def _run(how, rel, tmp_path, extra=()):
    target = os.path.join(ROOT, rel) if how != "module" else rel[:-3].replace("/", ".")
    before = sorted(os.listdir(tmp_path))
    r = subprocess.run([sys.executable, "-c", _CHILD, how, target, *extra], cwd=str(ROOT if how == "module" else tmp_path),
                       capture_output=True, text=True, env=_env(), timeout=120)
    assert sorted(os.listdir(tmp_path)) == before, f"{rel} ({how}): something was created in the working folder"
    return r


@pytest.mark.parametrize("how", ["script", "module", "import"])
@pytest.mark.parametrize("rel", SEEDERS)
def test_a_seeder_refuses_before_it_reads_or_writes_anything(tmp_path, rel, how):
    planted = tmp_path / "planted_result.json"
    planted.write_text('{"results": [{"id": "zz_src", "license_id": "zz-lic", "confidence": "high"}]}',
                       encoding="utf-8")
    before = planted.read_bytes()
    r = _run(how, rel, tmp_path, extra=[str(planted)])
    out = r.stdout.splitlines()
    assert out and out[-1] == f"EXIT {EXIT_REFUSED}", f"{rel} ({how}): did not exit {EXIT_REFUSED}: {r.stdout!r} {r.stderr!r}"
    touched = [ln for ln in out if ln.startswith("TOUCH ")]
    assert touched == [], f"{rel} ({how}) touched files or a database before refusing: {touched}"
    assert "REFUSED" in r.stderr and "RETIRED" in r.stderr and "w5" in r.stderr, r.stderr
    assert planted.read_bytes() == before


def test_the_child_hook_can_fail(tmp_path):
    """Negative control: the same child, pointed at a script that opens a catalogue-shaped file and connects to
    SQLite, MUST record both - else an empty TOUCH list above proves nothing."""
    bad = tmp_path / "bad_seeder.py"
    db = tmp_path / "zz_catalog.db"
    seed = tmp_path / "sources.yaml"
    seed.write_text("licenses: {}\n", encoding="utf-8")
    other = tmp_path / "registry.yaml"                           # a name no suffix list would think of
    other.write_text("sources: []\n", encoding="utf-8")
    (tmp_path / "data_dir").mkdir()
    bad.write_text("import os, sqlite3, sys\n"
                   f"open({str(seed)!r}, encoding='utf-8').read()\n"
                   f"open({str(other)!r}, encoding='utf-8').read()\n"
                   f"os.listdir({str(tmp_path / 'data_dir')!r})\n"
                   f"c = sqlite3.connect({str(db)!r}); c.close()\n"
                   f"open({str(tmp_path / 'side.txt')!r}, 'w').close()\n"
                   "sys.exit(3)\n", encoding="utf-8")
    r = subprocess.run([sys.executable, "-c", _CHILD, "script", str(bad)], cwd=str(tmp_path), capture_output=True,
                       text=True, env=_env(), timeout=120)
    out = r.stdout.splitlines()
    assert out[-1] == "EXIT 3"
    assert "TOUCH open read sources.yaml" in out, out           # a seed file READ before refusing is caught
    assert "TOUCH open read registry.yaml" in out, out          # ... and ANY other file read
    assert "TOUCH os.listdir data_dir" in out, out              # a directory listing is caught
    assert "TOUCH sqlite3.connect" in out, out                  # a catalogue connect is caught
    assert "TOUCH open write side.txt" in out, out              # any file written is caught


def _load(rel):
    spec = importlib.util.spec_from_file_location("seeder_" + os.path.basename(rel)[:-3], os.path.join(ROOT, rel))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


@pytest.mark.parametrize("rel", SEEDERS)
def test_main_returns_the_refusal_code_and_says_why(rel, capsys):
    m = _load(rel)
    assert m.main([]) == EXIT_REFUSED
    assert m.main(["anything", "--force"]) == EXIT_REFUSED
    err = capsys.readouterr().err
    assert err.count("REFUSED") == 2 and rel in err


_WRITE_SQL = ("insert into", "insert or replace into", "insert or ignore into", "delete from", "update ", "replace into",
              "create table", "drop table")
# An ALLOW-list, not a deny-list: a retired seeder needs nothing beyond these, and any other import (sqlite3, the
# catalogue library, yaml, pathlib, importlib, subprocess, shutil, ...) is a road back to a write.
_ALLOWED_IMPORTS = {"__future__", "json", "os", "sys"}
# method names that write whatever object they are called on (str.replace is NOT here: discover() uses it)
_WRITE_ATTRS = {"write_text", "write_bytes", "touch", "mkdir", "makedirs", "unlink", "rmdir", "symlink_to",
                "hardlink_to", "executemany", "execute", "executescript", "commit", "dump", "truncate", "writelines"}
# os.<name> calls that write, start a process or open a raw descriptor
_OS_WRITES = {"open", "system", "popen", "link", "symlink", "replace", "rename", "renames", "remove", "unlink",
              "rmdir", "removedirs", "mkdir", "makedirs", "truncate", "write", "chmod", "utime", "startfile"}
_DYNAMIC = {"__import__", "exec", "eval", "compile", "importlib.import_module", "getattr"}


def _write_path_problems(src: str) -> list[str]:
    """What a seeder would need in order to write: a catalogue or SQLite import, an SQL write string, or a call that
    writes a file. [] = no write path left."""
    tree = ast.parse(src)
    docs = set()                                  # docstrings may describe what the seeder USED to do
    for n in ast.walk(tree):
        if isinstance(n, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and n.body \
                and isinstance(n.body[0], ast.Expr) and isinstance(n.body[0].value, ast.Constant):
            docs.add(id(n.body[0].value))
    bad = []
    for n in ast.walk(tree):
        if isinstance(n, ast.Constant) and id(n) in docs:
            continue
        if isinstance(n, ast.Import):
            bad += [f"import {a.name}" for a in n.names if a.name not in _ALLOWED_IMPORTS]
        elif isinstance(n, ast.ImportFrom):
            mod = ("." * n.level) + (n.module or "")
            if n.level or mod not in _ALLOWED_IMPORTS:
                bad.append(f"from {mod} import ...")
        elif isinstance(n, ast.Constant) and isinstance(n.value, str):
            low = " ".join(n.value.lower().split())
            bad += [f"SQL string ({w.strip()})" for w in _WRITE_SQL if w in low and ("?" in low or "values" in low
                                                                                     or "set " in low or "from " in low
                                                                                     or "table" in low)]
        elif isinstance(n, ast.Call):
            f = ast.unparse(n.func)
            last = f.rsplit(".", 1)[-1]
            if last in _WRITE_ATTRS or (f.startswith("os.") and last in _OS_WRITES):
                bad.append(f"call {f}")
            if f in _DYNAMIC or last in ("import_module", "spec_from_file_location", "run_path", "run_module"):
                bad.append(f"dynamic {f}")
            if last == "open" and not f.startswith("os."):
                mode = n.args[1] if len(n.args) > 1 else next((k.value for k in n.keywords if k.arg == "mode"), None)
                if mode is not None and not (isinstance(mode, ast.Constant) and isinstance(mode.value, str)
                                             and not any(c in mode.value for c in "wax+")):
                    bad.append("open for write (or with a mode that is not a read-only constant)")
    return bad


@pytest.mark.parametrize("rel", SEEDERS)
def test_a_seeder_has_no_write_path_left(rel):
    with open(os.path.join(ROOT, rel), encoding="utf-8") as f:
        src = f.read()
    assert _write_path_problems(src) == [], f"{rel} regained a write path - it must stay retired (ruling w5)"
    tree = ast.parse(src)
    mains = [n for n in tree.body if isinstance(n, ast.If) and "__main__" in ast.unparse(n.test)]
    assert len(mains) == 1 and [ast.unparse(s) for s in mains[0].body] == ["sys.exit(main(sys.argv[1:]))"]
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "main")
    body = [s for s in fn.body if not (isinstance(s, ast.Expr) and isinstance(s.value, ast.Constant))]
    assert [ast.unparse(s) for s in body] == ["print(REFUSAL, file=sys.stderr)", "return EXIT_REFUSED"]


def test_the_write_path_ratchet_can_fail():
    """Negative control: the shapes the old seeders had are each caught."""
    for planted in ("import catalog as cat\n",
                    "import sqlite3\n",
                    "from core import catalog_path\n",
                    "import yaml\n",
                    "def f(conn):\n    conn.execute('DELETE FROM license')\n",
                    "rows = 'INSERT OR REPLACE INTO license(license_id) VALUES(?)'\n",
                    "def f(p):\n    open(p, 'w').write('x')\n",
                    "import os\nos.replace('a', 'b')\n",
                    "import json\njson.dump({}, open('x.json', 'w'))\n",
                    "def f(p):\n    open(p, mode='w').close()\n",                 # keyword mode (review F1)
                    "def f(p, m):\n    open(p, m).close()\n",                        # a mode nobody can read
                    "import pathlib\n",
                    "def f(p):\n    p.write_text('x')\n",                            # pathlib-shaped write
                    "def f(p):\n    p.touch()\n",
                    "import importlib\n",
                    "def f():\n    return __import__('sqlite3')\n",                 # dynamic import
                    "def f(m):\n    return m.import_module('sqlite3')\n",
                    "def f(s):\n    exec(s)\n",
                    "import os\nos.open('x', 1)\n",
                    "import os\nos.system('x')\n",
                    "from . import catalog\n"):
        assert _write_path_problems(planted), planted
    # reading stays allowed: discover() opens catalog.json read-only
    assert _write_path_problems("import json\ndef f(p):\n    return json.load(open(p, encoding='utf-8'))\n") == []
    assert _write_path_problems("def f(p):\n    return open(p, 'rb').read()\n") == []
    # a docstring may say what the seeder used to run; the same words as a plain string are a write path
    assert _write_path_problems('"""retired: it ran `DELETE FROM license` once"""\nimport sys\n') == []
    assert _write_path_problems('import sys\nQ = "DELETE FROM license"\n')
