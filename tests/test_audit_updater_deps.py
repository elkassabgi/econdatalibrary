"""tools/audit_updater_deps.py, the step "Updater dependency preflight": our own modules in tools/selfhost are followed, and a
package that is truly missing is still named. And the two tools that load such a module can load it as they are started."""
from __future__ import annotations

import os
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from tools import audit_updater_deps as A  # noqa: E402

PUT = 'import os, sys\nsys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))\n'


def _tree(tmp_path, monkeypatch, tool, module="import sqlite3\n"):
    """A small repository with one tool and one module in tools/selfhost."""
    for d in ("tools/selfhost", "core", "jobs", "updater/strategies/fetchers"):
        (tmp_path / d).mkdir(parents=True)
    (tmp_path / "requirements-updater.txt").write_text("requests==2.0\n", encoding="utf-8")
    (tmp_path / "tools" / "a_tool.py").write_text(tool, encoding="utf-8")
    (tmp_path / "tools" / "selfhost" / "our_module.py").write_text(module, encoding="utf-8")
    monkeypatch.setattr(A, "ROOT", str(tmp_path))
    monkeypatch.setattr(A, "REQ", str(tmp_path / "requirements-updater.txt"))
    monkeypatch.setattr(A, "FETCHERS", str(tmp_path / "updater" / "strategies" / "fetchers"))


def test_a_module_of_ours_in_tools_selfhost_is_not_a_missing_package(tmp_path, monkeypatch, capsys):
    _tree(tmp_path, monkeypatch, PUT + "import our_module\nimport requests\n")
    assert A.main() == 0, capsys.readouterr().out


@pytest.mark.parametrize("tool, module, name", [
    (PUT + "import not_there\n", "", "not_there"),                              # no such file: a missing package
    ("import our_module\n", "", "our_module"),                                  # the folder is not on this tool's path
    (PUT + "import our_module\n", "import not_there\n", "not_there"),           # the module itself is read too
])
def test_what_is_truly_missing_is_still_named(tmp_path, monkeypatch, capsys, tool, module, name):
    _tree(tmp_path, monkeypatch, tool, module)
    assert A.main() == 1
    assert f"\n  {name}: imported by " in capsys.readouterr().out


def test_the_repository_itself_passes(capsys):
    assert A.main() == 0, capsys.readouterr().out


START = r"""
import runpy, sys, urllib.request
def no_router(*a, **k): raise OSError("no router in a test")
urllib.request.urlopen = no_router
tool = sys.argv[1]
sys.path[0] = sys.argv[2]                       # the tool's own folder: what `python tools\<tool>.py` puts there
sys.argv = [tool]
g = runpy.run_path(tool, run_name="not_main")
from core import cutover
cutover.is_cut_over = lambda: True
"""


@pytest.mark.parametrize("tool, ask", [
    ("guard_heartbeat.py", "print(g['_catalogue_swap_beat']()['unreadable'])"),
    ("probe_csv_freshness.py", "try: g['_Served']()\nexcept Exception as e: print(f'{type(e).__name__}: {e}')"),
])
def test_the_tool_finds_the_module_when_it_is_started_from_another_folder(tmp_path, tool, ask):
    """An import that fails there would be a beat without the shown catalogue."""
    r = subprocess.run([sys.executable, "-B", "-c", START + ask, os.path.join(ROOT, "tools", tool), os.path.join(ROOT, "tools")],
                       cwd=str(tmp_path), capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stderr[-2000:]
    assert r.stdout.strip().splitlines()[-1] == "OSError: no router in a test", "the module was loaded and asked the router"
