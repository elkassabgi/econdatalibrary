"""The rules for EVERY registry `paused:` source, not for one pause: the desktop pass's list leaves it out, a start by
hand is refused with its reason, health calls it PAUSED (never red, never OK) and the daily report names it."""
from __future__ import annotations

import json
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


# {source_id: the date and the report of its fold}. jobs/imf_direct_key_dims.json keeps `retired_key_dims` AFTER the fold
# too, because the copy stays in the store, so the pin file cannot say that the fold is done. The person who ends the
# pause says it here, in the same reviewed change.
FOLDED: dict = {}


def _waits_for_its_fold(entries, key_dims, folded) -> list:
    """The sources that may run although the store still needs tools/fold_imf_key_form.py: a new pull comes first then, and
    the tool refuses."""
    retired = {s for s, e in key_dims.items() if isinstance(e, dict) and e.get("retired_key_dims")}
    return sorted(e["source_id"] for e in entries
                  if e["source_id"] in retired and "paused" not in e and not folded.get(e["source_id"]))


def test_a_source_with_a_retired_key_form_stays_paused_until_its_fold_is_named():
    with open(os.path.join(ROOT, "jobs", "imf_direct_key_dims.json"), encoding="utf-8") as fh:
        dims = json.load(fh)
    entries = registry.load()["sources"]
    assert _waits_for_its_fold(entries, dims, FOLDED) == [], "fold the store first, then name the report in FOLDED"
    ended = [{k: v for k, v in e.items() if k != "paused"} for e in entries]
    assert "imf_gfssoo_direct" in _waits_for_its_fold(ended, dims, {}), "control: the pause ends without the fold"
    assert "imf_gfssoo_direct" not in _waits_for_its_fold(ended, dims, {"imf_gfssoo_direct": "2027-01-10, DONE.json"})


def test_no_pass_after_t0_can_be_refused_for_a_paused_source():
    """The launcher gives each pass the ids of pass_plan.ids_of as --source. One paused id there would stop the whole pass."""
    from updater import pass_plan
    entries = registry.load()["sources"]
    for name in (*pass_plan.PASSES, "any"):
        ids = pass_plan.ids_of(entries, name)
        assert ids and runmod.paused_in_scope(entries, ids, None, None, False) == {}, name
    paused = next(e["source_id"] for e in ENTRIES if "paused" in e)
    assert runmod.paused_in_scope(ENTRIES, ["runs", paused], None, None, False), "control: one paused id is refused"


def test_the_error_of_the_owed_texts_is_printed_without_a_key(monkeypatch, capsys):
    import contextlib

    from core import catalog_path
    from updater.strategies.fetchers import cepii_baci

    def fail():
        raise RuntimeError("GET https://host.example/a?apikey=PLANTED123 failed")
    monkeypatch.setattr(runmod, "_selfhost_preflight", lambda a: True)
    monkeypatch.setattr(catalog_path, "writer_lock", contextlib.nullcontext)
    monkeypatch.setattr(orchestrate, "run_once", lambda **k: [])
    monkeypatch.setattr(registry, "load", lambda: {"sources": []})
    monkeypatch.setattr(cepii_baci, "write_owed_texts", fail)
    monkeypatch.setattr(sys, "argv", ["run"])
    runmod.main()
    out = capsys.readouterr().out
    assert "texts: not tried - RuntimeError: GET https://host.example/a" in out and "PLANTED123" not in out
