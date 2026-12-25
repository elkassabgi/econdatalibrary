"""The parts of the guard that start work only after T0: the nightly backup (B43) and the nightly catalogue swap (B42).

They are in BOTH guard copies, so that the swap at S13 changes only the statcan entry (swap_guard_statcan_s13.ps1,
check 5). The copy without the swap is the live guard BEFORE T0: there each block must do nothing. The first thing it
does is the test of the CUTOVER file; without that file it looks at no other file and starts no program."""
import json
import os
import re
import shutil
import subprocess

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MACHINE = os.path.join(ROOT, "tools", "machine")
COPIES = ("RELAUNCH_GUARD.ps1.workstation-copy", "RELAUNCH_GUARD.ps1.post-t0-copy")
BLOCKS = {"# --- THE NIGHTLY BACKUP, AFTER T0 ": ("backupRunner", "run_nightly_backup.ps1"),
          "# --- THE NIGHTLY CATALOGUE SWAP, AFTER T0 ": ("swapRunner", "run_catalogue_swap.ps1")}
FLAG = r"C:\ProgramData\econ\CUTOVER"
# planted faults: the condition is removed, is not needed, is not the first test, or a start is outside it
FAULTS = {
    "no condition": lambda b, var: b.replace(f"(Test-Path '{FLAG}') -and (", "("),
    "the flag is not needed": lambda b, var: b.replace("CUTOVER') -and (", "CUTOVER') -or ("),
    "the other test comes first": lambda b, var: b.replace(f"(Test-Path '{FLAG}') -and (Test-Path ${var})",
                                                           f"(Test-Path ${var}) -and (Test-Path '{FLAG}')"),
    "a start before the condition": lambda b, var: b.replace("if ((Test", "Start-Process 'powershell.exe'\nif ((Test")}


def _guard(copy):
    with open(os.path.join(MACHINE, copy), encoding="utf-8-sig") as fh:
        return fh.read()


def _block(text, heading):
    assert text.count(heading) == 1, heading
    return re.split(r"\n(?=# --- )", text[text.index(heading):])[0].rstrip("\n") + "\n"


def _with(fault, heading):
    block = _block(_guard(COPIES[0]), heading)
    bad = FAULTS[fault](block, BLOCKS[heading][0])
    assert bad != block, fault
    return bad


def _only_after_the_flag(block, var, runner):
    """The code of a block is exactly: the path of the runner, then ONE start inside the test of the flag."""
    code = [ln for ln in block.splitlines() if ln.strip() and not ln.lstrip().startswith("#")]
    return code == [
        f"${var} = Join-Path (Join-Path (Join-Path $root 'tools') 'selfhost') '{runner}'",
        f"if ((Test-Path '{FLAG}') -and (Test-Path ${var})) {{",
        "  Start-Process 'powershell.exe' `",
        f"    -ArgumentList @('-NoProfile','-ExecutionPolicy','Bypass','-File',${var},'-IfDue') `",
        "    -WorkingDirectory $root -WindowStyle Hidden",
        "}"]


@pytest.mark.parametrize("heading", BLOCKS)
def test_each_block_is_the_same_in_both_copies_and_starts_only_behind_the_flag(heading):
    blocks = [_block(_guard(copy), heading) for copy in COPIES]
    assert blocks[0] == blocks[1]
    assert _only_after_the_flag(blocks[0], *BLOCKS[heading])


@pytest.mark.parametrize("fault", FAULTS)
@pytest.mark.parametrize("heading", BLOCKS)
def test_that_reading_can_fail(heading, fault):
    assert not _only_after_the_flag(_with(fault, heading), *BLOCKS[heading])


# ------------------------------------------------------------------ the same, by running the block in Windows PowerShell

HEAD = """param([string]$root)
$ErrorActionPreference = 'Stop'
$calls = New-Object System.Collections.ArrayList
function Test-Path([string]$Path) {
  [void]$calls.Add('test ' + $Path)
  return (Microsoft.PowerShell.Management\\Test-Path -LiteralPath $Path)
}
function Start-Process($FilePath, $ArgumentList, $WorkingDirectory, $WindowStyle) {
  [void]$calls.Add('start ' + ($ArgumentList -join ' '))
}
"""


def _run(tmp_path, block, flag):
    """The block runs with the flag's path in tmp_path and with both runners there. Test-Path and Start-Process are
    stand-ins that write down each call, so nothing is started."""
    root = tmp_path / "root"
    (root / "tools" / "selfhost").mkdir(parents=True, exist_ok=True)
    for _, runner in BLOCKS.values():
        (root / "tools" / "selfhost" / runner).write_text("exit 9\n", encoding="ascii")
    mark = tmp_path / "CUTOVER"
    if flag:
        mark.write_text("")
    script = tmp_path / "block.ps1"
    script.write_text(HEAD + block.replace(FLAG, str(mark)) + "ConvertTo-Json -Compress -InputObject @($calls)\n",
                      encoding="utf-8-sig")
    before = sorted(str(p) for p in tmp_path.rglob("*"))
    r = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(script),
                        "-root", str(root)], capture_output=True, text=True, timeout=120)
    assert r.returncode == 0 and not r.stderr.strip(), (r.stdout, r.stderr)
    assert sorted(str(p) for p in tmp_path.rglob("*")) == before, "the block itself writes nothing"
    return json.loads(r.stdout), f"test {mark}", str(root / "tools" / "selfhost")


windows = pytest.mark.skipif(os.name != "nt" or shutil.which("powershell") is None, reason="needs Windows PowerShell")


@windows
@pytest.mark.parametrize("copy", COPIES)
@pytest.mark.parametrize("heading", BLOCKS)
def test_without_the_flag_a_block_looks_at_the_flag_and_does_nothing_else(tmp_path, copy, heading):
    block, runner = _block(_guard(copy), heading), BLOCKS[heading][1]
    calls, flag_test, folder = _run(tmp_path, block, flag=False)
    assert calls == [flag_test]
    calls, flag_test, folder = _run(tmp_path, block, flag=True)
    path = os.path.join(folder, runner)
    assert calls == [flag_test, f"test {path}", f"start -NoProfile -ExecutionPolicy Bypass -File {path} -IfDue"]


@windows
@pytest.mark.parametrize("fault", FAULTS)
@pytest.mark.parametrize("heading", BLOCKS)
def test_that_run_can_fail(tmp_path, heading, fault):
    calls, flag_test, _ = _run(tmp_path, _with(fault, heading), flag=False)
    assert calls != [flag_test]
