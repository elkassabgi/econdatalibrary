"""The rules for EVERY registry `paused:` source, not for one pause: the desktop pass's list leaves it out, a start by
hand is refused with its reason, health calls it PAUSED (never red, never OK) and the daily report names it."""
from __future__ import annotations

import os
import shutil
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import health, orchestrate, registry  # noqa: E402
from updater import run as runmod  # noqa: E402
from updater.send_digest import paused_lines  # noqa: E402

ENTRIES = [
    {"source_id": "p_local", "paused": "on hold A", "live": False, "strategy": "s1", "cadence": "monthly"},
    {"source_id": "p_cloud", "paused": "on hold B", "live": False, "strategy": "s2", "cadence": "daily"},
    {"source_id": "runs", "live": True, "strategy": "s1", "cadence": "monthly"}]


def test_the_desktop_list_leaves_out_a_paused_local_source(tmp_path):
    """The REAL script over a planted registry: `a` is the control, `b` differs from it by `paused` alone."""
    (tmp_path / "tools").mkdir()
    (tmp_path / "updater").mkdir()
    script = shutil.copy(os.path.join(ROOT, "tools", "_list_local_sources.py"), tmp_path / "tools")
    (tmp_path / "updater" / "registry.yaml").write_text(
        "sources:\n- source_id: a\n  run_location: local\n- source_id: b\n  run_location: local\n  paused: on hold\n"
        "- source_id: c\n  live: true\n", encoding="utf-8")
    r = subprocess.run([sys.executable, str(script)], capture_output=True, text=True, timeout=120)
    assert r.returncode == 0 and r.stdout.strip() == "a", (r.stdout, r.stderr)


@pytest.mark.parametrize("sources,strategies,cadences,live_only,allowed,want", [
    (["p_local"], None, None, True, None, ["p_local"]),              # --source overrides `live`, so it is refused
    (["runs", "p_cloud"], None, None, True, None, ["p_cloud"]),
    (["runs"], None, None, False, None, []),
    (None, None, None, True, None, []),                              # the cloud daily
    (None, None, None, False, None, ["p_cloud", "p_local"]),
    (None, None, None, False, ["p_cloud"], ["p_local"]),             # the override covers only what it names
    (None, ["s1"], None, False, None, ["p_local"]),
    (None, None, ["daily"], False, None, ["p_cloud"])])
def test_the_paused_sources_a_command_would_run(sources, strategies, cadences, live_only, allowed, want):
    got = runmod.paused_in_scope(ENTRIES, sources, strategies, cadences, live_only, allowed)
    assert sorted(got) == want


def _main(monkeypatch, argv, live_only):
    calls = []
    monkeypatch.setattr(runmod, "_selfhost_preflight", lambda a: False)
    monkeypatch.setattr(registry, "load", lambda *a, **k: {"sources": ENTRIES})
    monkeypatch.setattr(orchestrate, "run_once", lambda **k: calls.append(k["sources"]) or [])
    if live_only:
        monkeypatch.setenv("AQUEDUCT_LIVE_ONLY", "1")
    else:
        monkeypatch.delenv("AQUEDUCT_LIVE_ONLY", raising=False)
    monkeypatch.setattr(sys, "argv", ["updater.run"] + argv)
    try:
        runmod.main()
        return 0, calls
    except SystemExit as e:
        return e.code, calls


BOTH = ["--source", "runs", "--source", "p_cloud"]


@pytest.mark.parametrize("argv,live_only,refused", [
    (BOTH, True, ["p_cloud"]),                                       # as a daily dispatch with source=runs,p_cloud
    (BOTH + ["--dry"], True, ["p_cloud"]),
    (BOTH + ["--allow-paused", "p_local"], True, ["p_cloud"]),       # an override for another source is no override
    ([], False, ["p_cloud", "p_local"])])
def test_a_paused_source_is_refused_with_its_reason_before_anything_runs(monkeypatch, capsys, argv, live_only, refused):
    rc, calls = _main(monkeypatch, argv, live_only)
    err = capsys.readouterr().err
    assert rc == 2 and calls == []
    assert f"REFUSED, nothing ran: {len(refused)} paused source(s)" in err
    for sid in refused:
        assert f"{sid}: on hold {'A' if sid == 'p_local' else 'B'}" in err


@pytest.mark.parametrize("argv,live_only,want", [
    (BOTH + ["--allow-paused", "p_cloud"], True, ["runs", "p_cloud"]), (["--source", "runs"], False, ["runs"]),
    ([], True, None)])
def test_other_commands_run_as_before(monkeypatch, argv, live_only, want):
    assert _main(monkeypatch, argv, live_only) == (0, [want])


def test_health_and_the_report_show_a_pause():
    assert health.paused_reason(ENTRIES[0]) == "on hold A" and health.paused_reason(ENTRIES[2]) is None
    assert health.paused_reason(dict(ENTRIES[0], live=True)) is None, "a live source is never silenced"
    head, *rest = paused_lines(ENTRIES, health.paused_reason)
    assert "paused on purpose (2 source(s))" in head
    assert head.count("wait for a re-derive") == 1 and "not rebuilt by a scheduled run" in head
    assert "p_local" in "\n".join(rest) and "p_cloud" in "\n".join(rest) and "runs" not in "\n".join(rest)
    assert paused_lines(ENTRIES[2:], health.paused_reason) == []
