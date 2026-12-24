"""The two repair tools start core.derive_csv for each stale source. It ends with exit 1 when a CSV was not written, and
they ignored that and ended with exit 0."""
import os
import sqlite3
import subprocess
import sys
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import cutover, r2_util  # noqa: E402
from tools import repair_stale_csvs, resync_and_repair  # noqa: E402


def _run(tool, monkeypatch, tmp_path, codes):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no_flag" / "CUTOVER"))
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: None)
    if tool is repair_stale_csvs:
        cat = sqlite3.connect(":memory:")
        cat.execute("CREATE TABLE series (series_id TEXT, source_id TEXT)")
        cat.executemany("INSERT INTO series VALUES (?, ?)", [(f"{s}:x", s) for s in codes])
        monkeypatch.setattr(tool, "_catalogue_ro", lambda path=None: cat)
        monkeypatch.setattr(tool, "_sample_ids", lambda src, k, seed: [f"{src}:x"])
        monkeypatch.setattr(tool, "_stale_count", lambda s3, ids: (1, 1, ids))
        extra = []
    else:
        monkeypatch.setattr(tool, "stale_sample", lambda src, k, seed: (1, 1, f"{src}:x"))
        extra = ["--no-sync"]
    ran = []

    def child(cmd, **k):
        src = cmd[cmd.index("--source") + 1]
        ran.append(src)
        return types.SimpleNamespace(returncode=codes[src], stdout="done", stderr="planted")
    monkeypatch.setattr(subprocess, "run", child)
    monkeypatch.setattr(sys, "argv", ["x", "--apply", *extra, *[a for s in codes for a in ("--source", s)]])
    return tool.main(), ran


@pytest.mark.parametrize("tool", [repair_stale_csvs, resync_and_repair], ids=["repair", "resync"])
def test_a_source_that_was_not_repaired_fails_the_run(tool, monkeypatch, tmp_path, capsys):
    assert _run(tool, monkeypatch, tmp_path, {"zza": 0, "zzb": 0}) == (0, ["zza", "zzb"])
    capsys.readouterr()
    assert _run(tool, monkeypatch, tmp_path, {"zza": 1, "zzb": 0}) == (1, ["zza", "zzb"]), "the others still run"
    assert "NOT REPAIRED: zza" in capsys.readouterr().out
