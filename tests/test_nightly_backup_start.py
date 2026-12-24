"""T0 plan B43: the nightly backup is started after T0, its record is understood by the mail, and the gate can fail.

The runner itself is tested by tools/selfhost/test_nightly_backup.ps1 (Windows PowerShell, no Python, no data)."""
import json
import os
import re
import shutil
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from tools.selfhost import t0_ready as T  # noqa: E402
from updater import backup_state  # noqa: E402

RUNNER = os.path.join(ROOT, "tools", "selfhost", "run_nightly_backup.ps1")
GUARD = "tools/machine/RELAUNCH_GUARD.ps1.post-t0-copy"


def _text(path):
    with open(path, encoding="utf-8-sig") as fh:
        return fh.read()


def _root(tmp_path):
    for rel in (GUARD, "configs/desktop_passes.json", *T.BACKUP_PARTS):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(os.path.join(ROOT, *rel.split("/")), tmp_path / rel)
    return tmp_path


def test_the_gate_for_t0(tmp_path):
    ok, why = T.post_t0_backup(str(_root(tmp_path)))
    assert ok, why
    assert ("post-t0-backup", T.post_t0_backup) in T.CHECKS


@pytest.mark.parametrize("rel,old,new", [
    (GUARD, "$backupRunner,'-IfDue'", "$backupRunner"),
    (GUARD, "$backupRunner = ", "# $backupRunner = "),
    ("configs/desktop_passes.json", '"minutes": null', '"minutes": 10'),
    ("tools/selfhost/run_nightly_backup.ps1", "'--kind', 'nightly'", "'--kind', 'pinned'"),
    ("tools/selfhost/run_nightly_backup.ps1", "'--live', ", ""),
    ("tools/selfhost/run_nightly_backup.ps1", "'nightly_backup.last.json'", "'other.json'"),
    ("tools/selfhost/backup_restore.py", '"--end-by"', '"--end"'),
    ("updater/backup_state.py", '"--json"', '"--text"'),
    ("updater/send_digest.py", "backup_state.check(", "backup_state.other(")])
def test_the_gate_for_t0_can_fail(tmp_path, rel, old, new):
    root = _root(tmp_path)
    text = _text(root / rel)
    assert old in text
    (root / rel).write_text(text.replace(old, new), encoding="utf-8")
    assert T.post_t0_backup(str(root))[0] is False


def test_the_receipt_of_s13_never_says_the_folder(tmp_path):
    guard, settings = os.path.join(ROOT, *GUARD.split("/")), tmp_path / "s.json"
    settings.write_text(json.dumps({"backup_log": "Q:/private/backup_log.jsonl"}))
    assert T.post_t0_backup_runner(guard, lambda: True, str(settings))[0] is True
    without = tmp_path / "guard.ps1"
    without.write_text(_text(guard).replace("$backupRunner,'-IfDue'", "$backupRunner"), encoding="utf-8")
    assert _text(without) != _text(guard)
    for args in ((str(without), lambda: True, str(settings)), (guard, lambda: False, str(settings)),
                 (guard, lambda: True, str(tmp_path / "absent"))):
        ok, why = T.post_t0_backup_runner(*args)
        assert ok is False and "private" not in why


def test_the_runner_and_the_mail_use_the_same_words():
    code = T._guard_code(_text(RUNNER))
    reasons = set(re.findall(r"-Reason '(\w+)'|\$reason = '(\w+)'", code))
    assert {a or b for a, b in reasons} == set(backup_state.REASONS)
    assert set(re.findall(r"-Result '(\w+)'|\$result = '(\w+)'", code)) and \
        {a or b for a, b in re.findall(r"-Result '(\w+)'|\$result = '(\w+)'", code)} == set(backup_state.RESULTS)


def test_the_hours_fit():
    b = json.loads(_text(os.path.join(ROOT, "configs", "desktop_passes.json")))["backup"]
    assert b["last_start"] < b["end_by"] < b["starts"] < b["first_start"]


@pytest.mark.skipif(shutil.which("powershell") is None, reason="needs Windows PowerShell")
@pytest.mark.parametrize("part", ["1", "2"])
def test_the_runner_from_start_to_end(part):
    r = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                        os.path.join(ROOT, "tools", "selfhost", "test_nightly_backup.ps1"), "-Part", part],
                       capture_output=True, text=True, timeout=900)
    assert r.returncode == 0, r.stdout + r.stderr
