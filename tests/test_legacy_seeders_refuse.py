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
WATCH = (".db", ".sqlite", "sources.yaml", "catalog.json", "_provider.json", ".output", "planted_result.json")
def hook(event, args):
    if event == "open" and args:
        path, mode = str(args[0]), args[1]
        flags = args[2] if len(args) > 2 else 0
        writing = (isinstance(mode, str) and any(c in mode for c in "wax+")) or \
                  (isinstance(flags, int) and flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND))
        if writing or path.endswith(WATCH):
            seen.append("open " + ("write " if writing else "read ") + os.path.basename(path))
    elif event == "sqlite3.connect":
        seen.append("sqlite3.connect")
    elif event in ("os.mkdir", "os.remove", "os.rename", "shutil.rmtree", "os.replace"):
        seen.append(event)
sys.addaudithook(hook)
how, target = sys.argv[1], sys.argv[2]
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
    bad.write_text("import sqlite3, sys\n"
                   f"open({str(seed)!r}, encoding='utf-8').read()\n"
                   f"c = sqlite3.connect({str(db)!r}); c.close()\n"
                   f"open({str(tmp_path / 'side.txt')!r}, 'w').close()\n"
                   "sys.exit(3)\n", encoding="utf-8")
    r = subprocess.run([sys.executable, "-c", _CHILD, "script", str(bad)], cwd=str(tmp_path), capture_output=True,
                       text=True, env=_env(), timeout=120)
    out = r.stdout.splitlines()
    assert out[-1] == "EXIT 3"
    assert "TOUCH open read sources.yaml" in out, out           # a seed file READ before refusing is caught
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
_FORBIDDEN_IMPORTS = {"sqlite3", "catalog", "core.catalog", "core.catalog_path", "catalog_path", "yaml", "shutil"}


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
            bad += [f"import {a.name}" for a in n.names if a.name in _FORBIDDEN_IMPORTS]
        elif isinstance(n, ast.ImportFrom):
            mod = ("." * n.level) + (n.module or "")
            if mod in _FORBIDDEN_IMPORTS or any(f"{mod}.{a.name}".lstrip(".") in _FORBIDDEN_IMPORTS or
                                                a.name in _FORBIDDEN_IMPORTS for a in n.names):
                bad.append(f"from {mod} import ...")
        elif isinstance(n, ast.Constant) and isinstance(n.value, str):
            low = " ".join(n.value.lower().split())
            bad += [f"SQL string ({w.strip()})" for w in _WRITE_SQL if w in low and ("?" in low or "values" in low
                                                                                     or "set " in low or "from " in low
                                                                                     or "table" in low)]
        elif isinstance(n, ast.Call):
            f = ast.unparse(n.func)
            if f in ("os.replace", "os.rename", "os.remove", "os.makedirs", "json.dump") or f.endswith(".executemany") \
                    or f.endswith(".execute") or f.endswith(".commit"):
                bad.append(f"call {f}")
            if f == "open" and len(n.args) > 1 and isinstance(n.args[1], ast.Constant) \
                    and any(c in str(n.args[1].value) for c in "wax+"):
                bad.append("open for write")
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
                    "import json\njson.dump({}, open('x.json', 'w'))\n"):
        assert _write_path_problems(planted), planted
    # a docstring may say what the seeder used to run; the same words as a plain string are a write path
    assert _write_path_problems('"""retired: it ran `DELETE FROM license` once"""\nimport sys\n') == []
    assert _write_path_problems('import sys\nQ = "DELETE FROM license"\n')
