"""The line of a unit says the highest memory of the pass, on Windows too (core/process_memory.py)."""
from __future__ import annotations

import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import process_memory as pm  # noqa: E402
from tests.test_drain_retry_on_no_change import SRC, _ids, _Strategy, rig  # noqa: E402,F401 - rig is a fixture
from tools import measure_ci_lag, record_killed_unit  # noqa: E402

GROW = """
import sys
sys.path.insert(0, sys.argv[1])
from core import process_memory as pm
a = pm.peak_mb()
b = bytearray(300 << 20)
for i in range(0, len(b), 4096):
    b[i] = 1
del b
c = pm.peak_mb()
print(*[f"{k} {a[k]:.0f} {c[k]:.0f}" for k in sorted(a)], sep=";")
"""


def test_it_is_the_peak_and_not_the_memory_of_now():
    """300 MB taken and given back: the peak grew by about 300 MB and stays."""
    out = subprocess.run([sys.executable, "-c", GROW, ROOT], capture_output=True, text=True, check=True).stdout.strip()
    got = {p.split()[0]: [float(x) for x in p.split()[1:]] for p in out.split(";")}
    assert set(got) == ({"rss", "commit"} if sys.platform == "win32" else {"rss"})
    for name, (before, after) in got.items():
        assert after >= 300 and before > 1, (name, before, after)
        if sys.platform == "win32":                          # on Linux a child can begin with the peak of its parent
            assert before < 250 and 280 <= after - before <= 340, (name, before, after)


def test_the_words_of_the_line():
    assert re.fullmatch(r", peak_rss=[\d,]+MB(, peak_commit=[\d,]+MB)?", pm.words())


def test_no_number_is_no_word_and_no_error(monkeypatch):
    monkeypatch.setattr(pm, "peak_mb", lambda: {})
    assert pm.words() == ""
    monkeypatch.undo()
    monkeypatch.setattr(pm.sys, "platform", "win32" if sys.platform != "win32" else "linux")   # the other system's calls are not here
    assert pm.peak_mb() == {} and pm.words() == ""


def test_the_programs_that_read_the_line_still_can():
    line = "[orchestrator] <<< eia/_all took 6,129s, peak_rss=12,345MB, peak_commit=13,000MB"
    assert record_killed_unit._DONE.search(line).group(1, 3) == ("eia", "6,129")
    assert measure_ci_lag._TOOK.search(line).group(1, 2) == ("eia", "6,129")


def test_a_pass_prints_it_for_the_unit_and_for_the_drain(rig, capsys, monkeypatch):
    monkeypatch.setattr(pm, "peak_mb", lambda: {"rss": 1234.0, "commit": 2345.0})
    rig.seed(SRC, _ids(2))
    rig.run()                                                # the probe matched: only the drain has a line
    lines = [x for x in capsys.readouterr().out.splitlines() if "<<< " in x]
    assert len(lines) == 1 and "(csv retry drain: " in lines[0] and lines[0].endswith("), peak_rss=1,234MB, peak_commit=2,345MB")
    rig.run(strategy=_Strategy(vintage="v2"))                # a new vintage: the unit runs
    lines = [x for x in capsys.readouterr().out.splitlines() if "<<< " in x]
    assert lines and "s, peak_rss=1,234MB, peak_commit=2,345MB" in lines[0] and "drain" not in lines[0]
