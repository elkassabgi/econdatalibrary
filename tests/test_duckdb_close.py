"""close() of a DuckDB connection waits for the threads of its query. When the unit limit (SIGALRM) ends a query with an
exception, those threads go on, so close() alone makes the limit late by the rest of the query: a CI run stood 80 minutes
in it. In updater/, each close() of a DuckDB connection has interrupt() on the line before it."""
from __future__ import annotations

import ast
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OPENS = {"duckdb.connect", "_duck"}


def _bad(text: str) -> tuple:
    """(connections opened, lines of a close() without an interrupt() just before it)"""
    opened, bad = 0, []
    for fn in ast.walk(ast.parse(text)):
        if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        names = set()
        for n in ast.walk(fn):
            if isinstance(n, ast.Assign) and isinstance(n.value, ast.Call) and ast.unparse(n.value.func) in OPENS:
                t = n.targets[0]
                names.add(ast.unparse(t.elts[0] if isinstance(t, ast.Tuple) else t))
        opened += len(names)
        for n in ast.walk(fn):
            for block in (getattr(n, a, None) for a in ("body", "orelse", "finalbody")):
                if not isinstance(block, list):
                    continue
                for i, s in enumerate(block):
                    for name in names:
                        if ast.unparse(s) == f"{name}.close()" and not (
                                i and ast.unparse(block[i - 1]) == f"{name}.interrupt()"):
                            bad.append(s.lineno)
    return opened, bad


def test_each_duckdb_connection_of_the_updater_is_interrupted_before_it_is_closed():
    opened, bad = 0, []
    for folder, _dirs, files in os.walk(os.path.join(ROOT, "updater")):
        for name in files:
            if name.endswith(".py"):
                path = os.path.join(folder, name)
                with open(path, encoding="utf-8") as fh:
                    n, lines = _bad(fh.read())
                opened += n
                bad += [f"{os.path.relpath(path, ROOT)}:{i}" for i in lines]
    assert opened >= 9, "the search finds the connections that are there"
    assert not bad, "put con.interrupt() on the line before con.close():\n  " + "\n  ".join(bad)


def test_the_search_can_fail():
    text = "def f():\n    con, spill = _duck()\n    try:\n        pass\n    finally:\n        {}con.close()\n"
    assert _bad(text.format("")) == (1, [6])
    assert _bad(text.format("con.interrupt()\n        ")) == (1, [])
    assert _bad(text.replace("_duck()", "sqlite3.connect(p), 1").format("")) == (0, [])
