"""Is econ ready for T0? Run this on the workstation, from the production checkout, IMMEDIATELY before the
machine-wide CUTOVER flag is created (docs/ECON_SELF_HOSTING_PLAN.md step 6a). The flag is created only when
this prints READY (review AR-153: nothing checked that the legacy roads were gone before the switch that
assumes they are).

    python tools/selfhost/t0_ready.py            -> one line per check, then READY (exit 0) or NOT READY (1)

Each check is mechanical and names what fails:
  legacy-catalogue   tests/catalog_db_legacy.txt is empty: every catalogue open goes through
                     core.catalog_path (after T0 a legacy opener writes the build without the writer lock)
  legacy-remote-d1   LEGACY_REMOTE_D1 in tests/test_d1_remote.py is empty: no script reaches remote D1 except
                     through core.d1_remote (after T0 the rest would write the retired copy, or fail)
  ratchets           the four repo ratchets pass (no new catalogue opener, remote-D1 caller, raw boto3 client,
                     or cloud_client caller)
  launcher           once the flag is set, tools/run_local_heavy.ps1 runs the updater self-hosted: AQUEDUCT_BACKEND
                     selfhost, no --pull-state / --push-state (the preflight would refuse every run otherwise).
                     Read from the script's structure by PowerShell's own parser (launcher_probe.ps1, which runs
                     none of it): its pre-T0 road may stay, but only in the else of `if ($selfHosted)`, and
                     $selfHosted must come from core.cutover, once, behind the "not 0 or 1 stops the pass" test
                     and one start of the updater must stand after it; an unknown command fails. This is a help for
                     the reader, not a proof: its docstring says what it cannot see
  launcher-reviewed  run_local_heavy.ps1 and the two files it loads are, byte for byte, the ones a reviewer read
                     (LAUNCHER_REVIEWED): any later change fails until somebody reads it and records it
  preflight          updater/run.py's own post-T0 preflight passes from THIS checkout, run as if cut over
  ci-writers         updater-daily, updater-heavy and sec-edgar-daily are disabled on GitHub (gh workflow list)
  ci-drained         and none of their runs is still queued, pending, waiting or in progress (gh run list):
                     a disabled workflow is not a drained one, and a late run is old code (R1207)
  retired-tools      every file in RETIRE_AT_T0 is gone from THIS checkout. The step is a deletion PR, merged and
                     pulled into the production checkout AFTER ci-writers and ci-drained pass (the CI writers
                     still read what these tools write until then) and BEFORE the flag. Each entry records why.
  thirteen-f         the 13F rename is in THIS checkout (registry: sec_edgar_13f, no sec_edgar) and has run on
                     the live state.db (nothing left under sec_edgar) - by content, not by commit id (R1207)
  edge-state         the deployed edge reports edge_state "users" (plan step 5 is done)
  state-db           the live state.db has unit_state and source_state rows: the origin copies build the
                     freshness projection (/v1/last-updates) from it - the production catalog.db has none of
                     those tables (R1186)
  d1-only-sources    every source whose freshness only D1 holds today (sync_state_d1.DATA_THROUGH_FROM_D1:
                     sec_edgar) has a local writer (LOCAL_FRESHNESS_WRITERS). D1 is frozen after T0, and the
                     catalogue copy is not their truth (R737), so without one their data_through reads null
                     and their state stops moving (R1191)
  sec-edgar-local    the local catalogue's sec_edgar rows ARE the local store's own spans: the receipt of
                     tools/selfhost/sec_edgar_local_check.py is clean (0 differing, 0 store-only, 0
                     catalogue-only, 0 forward, 0 unreadable) and still current (the rows and the store listing
                     are fingerprinted again here). A writer NAMED in LOCAL_FRESHNESS_WRITERS proves nothing
                     about the rows it reads (R1195, AR-194). Fails while SEC_EDGAR_OWED lists unbuilt proofs
  key-records       the key records beside the imf_*_direct stores (`<store>.parquet.dims.json` for each of them in
                    the registry, `_key_tags.json` for the stores sidecar_copy.TAGS_REQUIRED names) are on this
                    machine, usable, and the same bytes as R2's (md5 == ETag). Without one, a changed key is not seen
                    after T0 and a store splits, as imf_gfssoo_direct did. Fix: S5(4), sidecar_copy.py --apply
  statcan-lane      when the registry serves statcan by a lane (served_by: lane), its post-T0 lane - the entry's
                    lane_post_t0 (jobs/statcan_selfhost_lane.py, T0 item B3) - exists and declares one literal
                    POST_T0_READY = True (jobs/statcan_lane.py refuses after T0), and the PREPARED post-T0 guard
                    (tools/machine/RELAUNCH_GUARD.ps1.post-t0-copy) launches it and not jobs/statcan_lane.py. The
                    live guard is swapped to that copy at S13, after READY; its receipt is `--s13` below. The
                    post-T0 readers (guard_heartbeat.check_url, /v1/guard-heartbeat) reporting the lane is proved
                    by heartbeat-reader, which requires the route's statcan_lane_ok
  sec-edgar-runner  the live guard (RELAUNCH_GUARD.ps1) starts tools/selfhost/run_sec_edgar_local.ps1 -IfDue in
                    its code, and the runner exists: after T0 that is sec_edgar's only refresh (AR-210)
  post-t0-schedule  every live source, and every source that updater-heavy or this computer updates today, has exactly one scheduler
                    after T0 (the launcher's pass, or its registry lane) or a written exception, and the daily mail and
                    the health gate have one (T0 item B39). T0 disables the cloud jobs that update most sources
  post-t0-keys      the publisher keys and the mail settings those runs need are present on this machine, by name
  post-t0-swap      the nightly catalogue swap will run after T0: the PREPARED post-T0 guard starts
                    tools/selfhost/run_catalogue_swap.ps1 -IfDue, that runner starts nightly_swap.py, which swaps the
                    resolver's catalogue through the origin service (service=True), and the heartbeat, its route and
                    the daily mail know the record. Without it a new series never reaches a user
  post-t0-backup    the nightly backup will run after T0: the PREPARED post-T0 guard starts
                    tools/selfhost/run_nightly_backup.ps1 -IfDue, that runner starts backup_restore.py as a nightly live
                    backup with an end time, and the daily mail asks the tool and reads the runner's record
  flag              the flag does not exist yet (information: a READY with the flag present is a late check)
Nothing here writes anything.

    python tools/selfhost/t0_ready.py --s13      -> the S13 receipt only: sec-edgar-runner and statcan-runner (the
                                                    LIVE guard launches the post-T0 lane and not the pre-T0 one), on
                                                    the guard just swapped in. Not part of READY: it can only pass
                                                    after the S13 swap, which comes after the flag.
"""
from __future__ import annotations

import ast
import contextlib
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import types

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)
CI_WRITERS = ("updater-daily", "updater-heavy", "sec-edgar-daily")
LAUNCHER = os.path.join(ROOT, "tools", "run_local_heavy.ps1")

# Files deleted AT T0: after ci-writers and ci-drained pass, before the flag. Not earlier, and each reason says why.
# tools/refresh_r2_catalog.py - the owner's decision of 2026-11-17 (retire it, rather than exempt it from the
# catalogue ratchet). It is the only writer of the R2 catalogue copy _aqueduct/catalog.db.zst, which
# updater-daily and updater-heavy pull on every run to map changed store keys to catalogue ids; a source
# catalogued before T0 is unmapped in CI until that copy is refreshed (it was last refreshed by hand on
# 2026-09-30). So it is still needed while those workflows run. After T0 the copy is frozen, the tool refuses
# as its first statement, and it has no work. It is the last line of tests/catalog_db_legacy.txt, so its
# deletion is also what lets legacy-catalogue pass. The deletion PR (only after updater-daily and updater-heavy
# are disabled and drained) deletes or edits: the tool; its line in tests/catalog_db_legacy.txt; its COPY_TOOLS
# entry and --help case in tests/test_retired_at_t0_tools.py; its entries in tests/test_gate_readers_fail_closed.py
# and tests/test_object_writers_ratchet.py; tests/test_refresh_guards_source_table.py; and the "Pull catalog.db"
# steps of both workflows (tests/test_selfhost_t0_ready.py refuses the deletion while a workflow still pulls the
# copy). NEEDLE and ALLOWED in tests/test_catalog_next_steps.py STAY, including the t0_ready.py exception: this
# entry stays (a deleted file passes), and core/cutover.py CLOUD_STEPS and the seven tools' pre-T0 NEXT lines
# still name the tool. Between that pull and the flag those NEXT lines name a deleted tool; the CI writers are
# already off then, so nothing reads the copy and the line is moot.
RETIRE_AT_T0 = {
    "tools/refresh_r2_catalog.py": "the R2 catalogue copy it refreshes is read only by the CI writers",
}


def legacy_catalogue(root: str = ROOT) -> tuple[bool, str]:
    with open(os.path.join(root, "tests", "catalog_db_legacy.txt"), encoding="utf-8") as fh:
        n = [l for l in fh if l.strip() and not l.startswith("#")]
    return not n, f"{len(n)} file(s) still open the catalogue outside core.catalog_path"


NAME = "LEGACY_REMOTE_D1"


def legacy_remote_d1(root: str = ROOT) -> tuple[bool, str]:
    """Read the list only when it is bound EXACTLY ONCE, as a plain set literal or a bare set(), and never
    changed anywhere in the file (no |=, no .add/.update/..., no second assignment). Anything else is
    "cannot tell", never "empty" (R1183: any call read as empty; R1185: a later |= or .add was not seen)."""
    tree = ast.parse(open(os.path.join(root, "tests", "test_d1_remote.py"), encoding="utf-8").read())
    binds, changes = [], []
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == NAME for t in node.targets):
            binds.append(node)
        elif isinstance(node, (ast.AnnAssign, ast.AugAssign)) and getattr(node.target, "id", None) == NAME:
            changes.append(ast.unparse(node)[:60])
        elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
              and getattr(node.func.value, "id", None) == NAME):
            changes.append(ast.unparse(node)[:60])
        elif isinstance(node, (ast.Delete, ast.Global)) and NAME in ast.unparse(node):
            changes.append(ast.unparse(node)[:60])
    if not binds:
        return False, f"{NAME} not found in tests/test_d1_remote.py - cannot tell"
    if len(binds) > 1 or changes:
        return False, (f"{NAME} is bound {len(binds)} times and changed by {changes[:2]} - cannot tell; "
                       "write it once as a set literal")
    v = binds[0].value
    try:
        if isinstance(v, ast.Set):
            value = ast.literal_eval(v)
        elif isinstance(v, ast.Call) and getattr(v.func, "id", None) == "set" and not v.args and not v.keywords:
            value = set()
        else:
            raise ValueError
    except ValueError:                                  # {*X}, frozenset({...}), set([...]), a name ...
        return False, f"{NAME} is written as {ast.unparse(v)[:60]!r} - cannot tell; use a set literal"
    return not value, f"{len(value)} file(s) still call D1 remotely outside core.d1_remote"


def ratchets(root: str = ROOT) -> tuple[bool, str]:
    tests = ["tests/test_repo_walk.py", "tests/test_catalog_path.py", "tests/test_d1_remote.py",
             "tests/test_r2_cutover_guard.py"]
    r = subprocess.run([sys.executable, "-B", "-m", "pytest", "-q", "-p", "no:cacheprovider", *tests], cwd=root,
                       capture_output=True, text=True, env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
    last = (r.stdout.strip().splitlines() or ["no output"])[-1]
    return r.returncode == 0, last


LAUNCHER_PROBE = os.path.join(ROOT, "tools", "selfhost", "launcher_probe.ps1")
# What each of these variables may be set to, whole text, in order. A launcher that says it another way is refused
# until somebody has read it and changed this list.
LAUNCHER_SETS = {
    "repo": ["Equals Split-Path -Parent $PSScriptRoot"],
    "cutOut": ["Equals (Invoke-PassChild -LimitSec 120 -File $pythonExe -c \"import sys; sys.path.insert(0, r'$repo'); from core import cutover; "
               "print(int(cutover.is_cut_over()))\" 2>&1 | Out-String).Trim()"],
    "cutRc": ["Equals $LASTEXITCODE"],
    "selfHosted": ["Equals ($cutOut -eq '1')"],
}
# $passSettings.python: configs/desktop_passes.json, which Get-PassSettings refuses when it is not a full path of a python.exe
PYTHON_EXE = r"""Equals (?:(["'])(?:[A-Za-z]:\\[^"'$]*\\)?python(?:\.exe)?\1|\$passSettings\.python)"""
UPDATER_ARGS = {"Equals @()", "PlusEquals '--source'", "PlusEquals $t", "PlusEquals '--scheduled'",
                "PlusEquals '--force'", "PlusEquals '--desktop-pass'", "PlusEquals $passName", "PlusEquals '--pass-day'",
                "PlusEquals $passDay"}
UPDATER_START = "Start-Process -FilePath $pythonExe -ArgumentList (@('-u','-m','updater.run') + $srcArgs)"
# The second program that it may start, only after the updater: the publish round of the local crawls. Both texts must be
# exactly these.
PUBLISH_START = ("Start-Process -FilePath $pythonExe -ArgumentList $pubArgs -WorkingDirectory $repo -WindowStyle Hidden ` "
                 "-PassThru -RedirectStandardOutput $pubLog -RedirectStandardError ($pubLog + '.err')")
PUBLISH_ARGS = ("Equals @('-u', '-B', 'tools\\publish_local_crawl.py', '--source', 'all', '--round', '--apply', "
                "'--max-hours', $pubHours)")
# The only ways the launcher may start python itself; UPDATER_START is the one that runs the pass. Invoke-PassChild
# (tools/desktop_pass_plan.ps1) starts what it is given, with a time limit, so it is judged by its text like "&".
PYTHON_CALLS = (r"(?:&|Invoke-PassChild -LimitSec \d+ -File) \$pythonExe (?:-m updater\.run --pu(?:ll|sh)-state|\$lister(?: --pass (?:\$passName|any))?|\$gate(?: --until-block)?"
                r"|\(Join-Path \$(?:PSScriptRoot '|repo 'tools\\)\w+\.py'\)(?: [^;|&()@]*)?)(?: 2>&1| 2>\$null)?")
TASKKILL = "Invoke-PassChild -LimitSec 20 -File taskkill /PID $proc.Id /T /F 2>&1"          # it stops the updater
# Commands that cannot change the backend, load other code or start another program, except taskkill (it stops the
# updater) - and .Name is a method call. Anything else is refused by name.
KNOWN_COMMANDS = {
    "add-content", "get-content", "get-date", "get-item", "get-process", "join-path", "new-item", "out-null",
    "out-string", "remove-item", "select-object", "set-content", "set-location", "split-path", "start-process",
    "start-sleep", "taskkill", "test-path", "where-object", "write-output",
    ".addminutes", ".dispose", ".floor", ".getbytes", ".getcurrentprocess", ".max", ".open", ".parse", ".refresh", ".round",
    ".tostring", ".touniversaltime", ".trim", ".tryparse", ".write"}
IN_AN_INCLUDE = (r"AQUEDUCT_BACKEND|--pu(?:ll|sh)|selfHosted|cutOut|cutRc|srcArgs|pythonExe|\benv:"
                 r"|Import-Module|Invoke-Expression|\biex\b|(?<![\w-])exit(?![\w-])|updater\.run")


def launcher(path: str = LAUNCHER) -> tuple[bool, str]:
    """Does the launcher run self-hosted WHEN THE FLAG IS SET? Until 2026-12 this looked for the words 'r2' and
    --pull-state anywhere in the code, so it failed on a launcher that already switches by core.cutover, before
    AND after T0 (T0 plan item B1). It now reads the structure and refuses the plain forms of these faults: another
    backend than selfhost for the T0 case, a state pull or push, no start of the updater or two, an exit in the
    $selfHosted branch or at script level before that start, a command that is not on the list above, a text that
    does not parse.

    A PASS IS NOT A PROOF that the updater runs. The review of 2026-12-23 wrote 37 more broken launchers and 30 of
    them passed. It does NOT see, among others:
    - an exit in a block that is always reached: finally, a loop over one item, while ($true), switch, if (1 -eq 1);
    - a command replaced by another road than a plain function: function global:Start-Process, ${function:...},
      ${alias:...};
    - --dry, or an empty list, that reaches the updater through a variable ($t, $targets, $srcArgs);
    - an endless wait, a throw in a called function, a budget of 0, a deadline in the past;
    - another place or program: $PSScriptRoot, ECONDL_ROOT, PYTHONPATH, -WorkingDirectory, another python.exe;
    - "using module" and #Requires lines; the inside of the tools that the launcher calls; a listed command whose
      target is a variable built from pieces ('en' + 'v:...').
    After the flag updater/run.py refuses a wrong backend and any pull or push (exit 2), so those do no harm to the
    data. The danger is a pass that does nothing. More rules here would not end that list, so the check
    'launcher-reviewed' accepts only the text that a reviewer has read, and the receipt of S14 is one real pass."""
    for shell in ("powershell", "pwsh"):
        try:
            r = subprocess.run([shell, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File",
                                LAUNCHER_PROBE, "-Path", os.path.abspath(path)],
                               capture_output=True, text=True, timeout=120)
            break
        except FileNotFoundError:
            continue
    else:
        return False, "cannot tell: no PowerShell on this machine to parse the launcher with"
    rows = [l.split("|") for l in r.stdout.splitlines() if l.strip()]
    if r.returncode != 0 or not rows or rows[-1] != ["DONE"]:
        return False, f"cannot tell: the probe stopped (exit {r.returncode}): {r.stderr.strip()[-200:]}"
    if rows[0] != ["PARSE_ERRORS", "0"]:
        return False, f"cannot tell: the launcher does not parse ({'|'.join(rows[0])})"

    def of(kind, fields):                   # the last field is free text and may hold "|"
        return [x[1:fields] + ["|".join(x[fields:])] for x in rows if x[0] == kind]

    backends, flags = of("BACKEND", 4), of("FLAG", 3)
    calls, exits = of("CALL", 5), of("EXIT", 4)
    problems = [f"line {line}: not understood: {text[:80]}" for line, text in of("OTHER", 2)]
    assigned = {}
    for name, line, text in of("ASSIGN", 3):
        assigned.setdefault(name, []).append((int(line), text))

    # the one start of the updater, always reached
    starts = [(int(line), place) for _, place, line, _, text in calls
              if text == UPDATER_START or text.startswith(UPDATER_START + " ")]
    if [place for _, place in starts] != ["TOP"]:
        problems.append(f"the updater is not started exactly once where it is always reached: {starts}")
    start = min([line for line, _ in starts], default=0)
    for line, text in assigned.get("srcArgs", []):
        if text not in UPDATER_ARGS:
            problems.append(f"line {line}: the updater gets an argument this does not know: {text[:80]}")
    for branch, place, line, text in exits:
        if int(line) <= start and (branch == "T0" or place == "TOP") or place == "FUNC" and text.startswith("exit"):
            problems.append(f"line {line}: '{text}' can end the pass before the updater runs")

    # the backend
    for branch, _, line, value in backends:
        if branch != "CLOUD" and value != "selfhost":
            problems.append(f"line {line}: AQUEDUCT_BACKEND set to {value!r} after T0")
    if not any((branch, place) in (("T0", "DIRECT"), ("ANY", "TOP")) and value == "selfhost" and int(line) < start
               for branch, place, line, value in backends):
        problems.append("AQUEDUCT_BACKEND is not set to 'selfhost' for the T0 case, always, before the updater starts")
    for branch, line, flag in flags:
        if branch != "CLOUD":
            problems.append(f"line {line}: runs {flag} after T0")

    # the commands
    known = set(KNOWN_COMMANDS)
    funcs = {name.lower() for _, name in of("FUNC", 2)}
    for line, text in of("INCLUDE", 2):
        # a dot-sourced file runs in this script's scope: it may not touch any of these names
        m = re.fullmatch(r"\. \(Join-Path \$PSScriptRoot '([\w.]+)'\)", text)
        try:
            inc = open(os.path.join(os.path.dirname(os.path.abspath(path)), m.group(1)), encoding="utf-8-sig").read()
        except (AttributeError, OSError):
            problems.append(f"line {line}: cannot read the dot-sourced file: {text[:80]}")
            continue
        code = re.sub(r"<#.*?#>", "", inc, flags=re.S)
        code = "\n".join(l for l in code.splitlines() if not l.lstrip().startswith("#"))
        funcs |= {n.lower() for n in re.findall(r"^\s*function\s+([\w-]+)", code, re.M | re.I)}
        hit = re.search(IN_AN_INCLUDE, code, re.I)
        if hit:
            problems.append(f"line {line}: the dot-sourced {m.group(1)} mentions {hit.group(0)}")
    if funcs & known:
        problems.append(f"a function takes the name of a command: {sorted(funcs & known)}")
    question = LAUNCHER_SETS["cutOut"][0][len("Equals ("):-len(" | Out-String).Trim()")]
    for _, _, line, name, text in calls:
        if name:
            ok = name.lower() in known | funcs
            if name.lower() == "start-process":
                ok = (text == UPDATER_START or text.startswith(UPDATER_START + " ")
                      or text == PUBLISH_START and 0 < start < int(line)
                      and [t for _, t in assigned.get("pubArgs", [])] == [PUBLISH_ARGS])
            elif name.lower() == "set-location":
                ok = text == "Set-Location $repo"
            elif name.lower() == "invoke-passchild":
                ok = text in (question, TASKKILL) or re.fullmatch(PYTHON_CALLS, text)
        else:
            ok = text == question or re.fullmatch(PYTHON_CALLS, text)
        if not ok:
            problems.append(f"line {line}: a command this does not know: {text[:80]}")
    for line, text in assigned.get("pythonExe", []):
        if not re.fullmatch(PYTHON_EXE, text):
            problems.append(f"line {line}: $pythonExe is not python: {text[:80]}")

    gated = any(branch != "ANY" for branch, *_ in backends + flags)
    if gated:                               # the pass rests on $selfHosted, so $selfHosted must be the one rule
        for name, want in LAUNCHER_SETS.items():
            got = assigned.get(name, [])
            if [text for _, text in got] != want:
                problems.append(f"${name} is not set once, to the text this knows: {got}"[:200])
        stops = [int(line) for line, good in of("STOP", 2) if good == "True"]
        first = min(int(x[-2]) for x in backends + flags)
        order = [assigned.get(n, [(0, "")])[0][0] for n in ("repo", "cutOut", "cutRc")] + stops[:1] + [
            assigned.get("selfHosted", [(0, "")])[0][0], first]
        if len(stops) != 1 or any(a >= b for a, b in zip(order, order[1:])):
            problems.append("an answer that is not 0 or 1 does not stop the pass before the answer is used")
    return not problems, "; ".join(problems) or (
        "self-hosted once the flag is set (by core.cutover)" if gated else "self-hosted")


# THE LAUNCHER THAT A REVIEWER READ: SHA-256 of each file with CRLF read as LF, because git keeps LF and a Windows
# checkout has CRLF. The two .ps1 files after the first are the ones it dot-sources.
# TO RENEW after a change of one of these files, all in the SAME commit as the change:
#   1. a reviewer who did not write the change reads the whole diff of the file, with the list in launcher()'s
#      docstring beside it: after the flag, does the updater still start, with the planned sources, and end?
#   2. the 'launcher' check passes (python tools/selfhost/t0_ready.py prints it, and so does pytest);
#   3. put the new value here - this check prints it - and the date and the place of the review in the comment.
# Never copy the new value without step 1: then this check says nothing. tests/test_selfhost_t0_ready.py fails in CI
# while a value differs, so a launcher change cannot merge without this step.
# Reviewed: 2026-12-23, round 3 of the T0 switch review (all three files, every line), the text of main ee2856c6d.
# Rounds 1 and 2 were not a full reading.
# Reviewed: 2026-12-24, rv_queue: the 22 new lines of PR 409, all after the lock is released.
# Reviewed: 2026-12-24, round 27 of the T0 switch review: all four files with the passes after T0 (B39, B43) and the publish round.
# Reviewed: 2026-12-24, round 38 of the T0 switch review: one comment of run_local_heavy.ps1 (PR 456, the lock of the publish round).
LAUNCHER_REVIEWED = {
    "run_local_heavy.ps1": "00de177e534d3feeeb7b79abece3a54ac429f198c07fe134164b590b63eecedd",
    "cadence_decision.ps1": "41a815b8aea1b1c3bfbd65660c74c1d6eaf1813126a2ab1082858f3fb06da3ac",
    "pass_priority.ps1": "a162790ce7689d73f17f2d0cfb7e9a3372f29ccfc0bcbd7f28df190fc8d5664e",
    "desktop_pass_plan.ps1": "8963de56e19852a6e236a7e2607bb071f4e6e2b008e59f0cd0425a982332c696",
}


def launcher_reviewed(folder: str = os.path.dirname(LAUNCHER)) -> tuple[bool, str]:
    """Is the launcher, with the files it loads, the text that a reviewer read? It refuses every change, also the
    ones that launcher() cannot see. It says nothing about the tools that the launcher calls."""
    problems = []
    for name, want in LAUNCHER_REVIEWED.items():
        try:
            with open(os.path.join(folder, name), "rb") as fh:
                got = hashlib.sha256(fh.read().replace(b"\r\n", b"\n")).hexdigest()
        except OSError as e:
            problems.append(f"{name}: cannot read it ({type(e).__name__})")
            continue
        if got != want:
            problems.append(f"{name} is not the reviewed text (now {got}); see LAUNCHER_REVIEWED for the review step")
    return not problems, "; ".join(problems) or f"{len(LAUNCHER_REVIEWED)} files are the reviewed text"


def preflight() -> tuple[bool, str]:
    """updater/run.py's _selfhost_preflight, run as if the flag existed, in this process's environment plus
    AQUEDUCT_BACKEND=selfhost (the launcher's own setting is the 'launcher' check)."""
    from core import cutover
    from updater import run
    args = types.SimpleNamespace(pull_state=False, push_state=False)
    err = io.StringIO()
    saved, backend = cutover.is_cut_over, os.environ.get("AQUEDUCT_BACKEND")
    cutover.is_cut_over = lambda *a, **k: True
    os.environ["AQUEDUCT_BACKEND"] = "selfhost"
    try:
        with contextlib.redirect_stderr(err):
            run._selfhost_preflight(args)
        return True, f"passes from {ROOT}"
    except SystemExit:
        return False, err.getvalue().strip().splitlines()[-1] if err.getvalue().strip() else "refused"
    finally:
        cutover.is_cut_over = saved
        if backend is None:
            os.environ.pop("AQUEDUCT_BACKEND", None)
        else:
            os.environ["AQUEDUCT_BACKEND"] = backend


def ci_writers(run=subprocess.run) -> tuple[bool, str]:
    r = run(["gh", "workflow", "list", "--all", "--json", "name,path,state"], cwd=ROOT, capture_output=True,
            text=True)
    if r.returncode != 0:
        return False, f"gh workflow list failed: {r.stderr.strip()[:200]} - cannot tell"
    by_file = {os.path.splitext(os.path.basename(w["path"]))[0]: w["state"] for w in json.loads(r.stdout)}
    bad = [f"{n}={by_file.get(n, 'MISSING')}" for n in CI_WRITERS if by_file.get(n) != "disabled_manually"]
    return not bad, ("still enabled: " + ", ".join(bad)) if bad else "all disabled"


def ci_drained(run=subprocess.run) -> tuple[bool, str]:
    """No run of the CI writers is still to happen (R1207: a DISABLED workflow is not a DRAINED one - a run
    queued before the disable, or waiting on the shared concurrency group, still runs old code after T0)."""
    waiting = []
    for name in CI_WRITERS:
        r = run(["gh", "run", "list", "--workflow", f"{name}.yml", "--limit", "200", "--json",
                 "databaseId,status,headSha"], cwd=ROOT, capture_output=True, text=True)
        if r.returncode != 0:
            return False, f"gh run list --workflow {name}.yml failed: {r.stderr.strip()[:200]} - cannot tell"
        waiting += [f"{name}#{x['databaseId']}={x['status']}" for x in json.loads(r.stdout)
                    if x.get("status") != "completed"]
    return not waiting, ("not completed: " + ", ".join(waiting[:10])) if waiting else "no run left to happen"


def retired_tools(root: str = ROOT) -> tuple[bool, str]:
    """Every RETIRE_AT_T0 file is gone. lexists, so a dangling link still counts as present (it is not deleted)."""
    left = [p for p in sorted(RETIRE_AT_T0) if os.path.lexists(os.path.join(root, *p.split("/")))]
    if not left:
        return True, f"{len(RETIRE_AT_T0)} retired, none left"
    return False, ("still present: " + "; ".join(f"{p} ({RETIRE_AT_T0[p]})" for p in left)
                   + " - delete it in a PR (with its test and legacy-list entries) once ci-writers and ci-drained"
                     " pass, then pull that PR into this checkout")


def thirteen_f(root: str = ROOT, state_path: str | None = None) -> tuple[bool, str]:
    """The 13F rename is in THIS checkout and has run on the live state (R1207: the gate was plan prose).
    By CONTENT, not by commit id (history rewrites make an ancestor check fail for ever): the registry names
    sec_edgar_13f and no entry sec_edgar - else after T0 the 13F product writes source_state('sec_edgar'), the
    SERVED XBRL product's freshness (the R1193 collision); the move module exists; and on the live state.db,
    read-only, nothing is left for it to move."""
    import sqlite3
    import yaml
    reg = yaml.safe_load(open(os.path.join(root, "updater", "registry.yaml"), encoding="utf-8"))
    ids = {s.get("source_id") for s in reg.get("sources", [])}
    if "sec_edgar" in ids or "sec_edgar_13f" not in ids:
        return False, ("the 13F rename is not in this checkout: registry has "
                       f"sec_edgar={'sec_edgar' in ids} sec_edgar_13f={'sec_edgar_13f' in ids}")
    if not os.path.isfile(os.path.join(root, "updater", "state_migrations.py")):
        return False, "updater/state_migrations.py is missing - the 13F state move is not in this checkout"
    sys.path.insert(0, root)
    from updater import state_migrations
    from core import catalog_path
    p = state_path or os.path.join(catalog_path.LIVE_STATE_DIR, "state.db")
    con = sqlite3.connect(f"file:{p}?mode=ro", uri=True)  # plain-open: the updater's state.db, read-only
    try:
        left = state_migrations.pending(con)
    finally:
        con.close()
    return left == 0, (f"{p}: {left} 13F row(s) still under sec_edgar - open the state store once "
                       "(any updater run) so the migration moves them" if left else f"{p}: moved")


def edge_state() -> tuple[bool, str]:
    sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
    import watch_edge
    status, body = watch_edge.get_json(watch_edge.EDGE + "/v1/edge-status")
    if status != 200 or not isinstance(body, dict):
        return False, f"/v1/edge-status answered {status} - the step-5 edge is not deployed"
    return body.get("edge_state") == "users", f"edge_state={body.get('edge_state')!r} forward={body.get('forward')!r}"


def state_db(path: str | None = None) -> tuple[bool, str]:
    import sqlite3
    from core import catalog_path
    p = path or os.path.join(catalog_path.LIVE_STATE_DIR, "state.db")
    if not os.path.isfile(p):
        return False, f"no state.db at {p}"
    con = sqlite3.connect(f"file:{p}?mode=ro", uri=True)  # plain-open: the updater's state.db, read-only
    try:
        n = {t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("unit_state", "source_state")}
    except sqlite3.Error as e:
        return False, f"{p}: {e}"
    finally:
        con.close()
    return all(n.values()), f"{p}: {n}"


def d1_only_sources() -> tuple[bool, str]:
    """Every D1-only source names a local writer that IMPORTS and has data_through(conn). The copy's own
    check (origin_copies.check: every dated source has a data_through row) is the proof on the result;
    this refuses early on a name that cannot work (R1195: a placeholder name passed)."""
    import importlib
    from core import sync_state_d1
    missing = sorted(set(sync_state_d1.DATA_THROUGH_FROM_D1) - set(sync_state_d1.LOCAL_FRESHNESS_WRITERS))
    if missing:
        return False, "no local freshness writer yet for: " + ", ".join(missing)
    broken = []
    for sid, mod in sorted(sync_state_d1.LOCAL_FRESHNESS_WRITERS.items()):
        try:
            if not callable(getattr(importlib.import_module(mod), "data_through", None)):
                broken.append(f"{sid}={mod} (no data_through)")
        except Exception as e:                                  # noqa: BLE001
            broken.append(f"{sid}={mod} ({type(e).__name__})")
    return not broken, ("writers that cannot run: " + ", ".join(broken)) if broken else \
        "every D1-stamped source has a local writer that imports"


# What the `sec-edgar-local` check still cannot verify because it is NOT BUILT. While this tuple has an entry
# the check FAILS, whatever the receipt says: registering core.sec_edgar_local in LOCAL_FRESHNESS_WRITERS
# makes d1-only-sources pass on a name, and a name is not readiness (R1195). Each entry is replaced by a real
# check in the change that builds the thing; removing one without building it is what a review must catch.
SEC_EDGAR_OWED = (
    "the local sec_edgar store is WHOLE first: footer_diff + mirror_sync for clean_grouped/sec_edgar show 0 "
    "behind and 0 R2-only (R1193: one store, whole first; the local check cannot see a store that is behind "
    "R2 when the span did not move). Taken AFTER sec-edgar-daily is disabled and drained and BEFORE the "
    "CUTOVER flag (mirror_sync refuses after it): until then that job advances R2 every day, and no scheduled "
    "job advances the local store - only a manual mirror_sync does (last: about 328 files, 2026-10-01). "
    "2026-10-03: 17,480 same, 25 behind, 1 R2-only, 0 ahead",
    "the D1-to-local proof on ALL columns and its receipt, taken after sec-edgar-daily is disabled and drained "
    "(plan: THE PROOF, AND WHEN; tools/sync_source_rows_d1_to_local.py compares start/end/title only)",
    "the local value equals D1's source_data_through at the switch (one primary-key read)",
)


def sec_edgar_local(receipt_path: str | None = None, catalogue: str | None = None, store: str | None = None,
                    owed: tuple = SEC_EDGAR_OWED, today: str | None = None) -> tuple[bool, str]:
    """The local catalogue's sec_edgar rows are the local store's own spans, proven by a receipt that is
    RECOMPUTED here (review AR-194: a proof of truth is a gate with a receipt that recomputes what it certifies,
    never a marker a writer once left). The receipt is tools/selfhost/sec_edgar_local_check.py's; this check
    reads the catalogue rows (one primary-key range, mode=ro) and lists the store, and requires both
    fingerprints to equal the receipt's, so a receipt cannot outlive the state it was taken on.

    It then RE-RUNS the comparison itself - the check tool's own compare(), reading every store file - and
    requires its five counts to be zero (2026-10-03, AR-195 N6). Before, only the two fingerprints were
    recomputed, so a receipt whose counts were edited to zero passed. The gate still writes nothing. It reads
    every file of the store, so it takes minutes; it is run at the switch, not on a schedule."""
    import sec_edgar_local_check as C                              # noqa: PLC0415 - tools/selfhost sibling
    from core import catalog_path, sec_edgar_local as L             # noqa: PLC0415
    receipt_path = receipt_path or C.RECEIPT
    try:
        with open(receipt_path, encoding="utf-8") as f:
            r = json.load(f)
    except FileNotFoundError:
        return False, f"no receipt at {receipt_path}: run python tools/selfhost/sec_edgar_local_check.py"
    except (OSError, ValueError) as e:
        return False, f"unreadable receipt {receipt_path}: {type(e).__name__}"
    counts = r.get("counts")
    if not isinstance(counts, dict) or set(counts) != set(C.COUNTS):
        return False, "the receipt does not carry the five counts"
    bad = {k: v for k, v in counts.items() if v != 0}
    if bad or r.get("clean") is not True or r.get("store_stable_during_read") is not True:
        return False, f"the receipt is not clean: {bad or 'store moved during the read'}"
    if not r.get("catalogue_rows"):
        return False, "the receipt compared zero catalogue rows"
    cat_file = catalogue or catalog_path.catalog_path()
    store = store or C.STORE
    if r.get("catalogue_path") != os.path.normcase(os.path.realpath(cat_file)):
        return False, f"the receipt was taken on another catalogue ({r.get('catalogue_path')}), not {cat_file}"
    if r.get("store_path") != os.path.normcase(os.path.realpath(store)):
        return False, f"the receipt was taken on another store ({r.get('store_path')}), not {store}"
    con = catalog_path.connect_path(cat_file, write=False)
    try:
        rows = C.catalogue_rows(con)
    finally:
        con.close()
    if not rows:                                                    # rows_sha256([]) is a constant anyone can write
        return False, "the catalogue has no sec_edgar rows: nothing was compared"
    if C.rows_sha256(rows) != r.get("catalogue_sha256"):
        return False, "the catalogue's sec_edgar rows changed after the receipt: run the check again"
    if C.listing_sha256(C.store_listing(store)) != r.get("store_fingerprint"):
        return False, "the sec_edgar store changed after the receipt: run the check again"
    # THE RE-RUN: the receipt's counts are not trusted, they are recomputed on the same rows and files
    try:
        res = C.compare(rows, store, C._refresher().coverage_span, today or L.today_utc())
    except Exception as e:                                          # noqa: BLE001 - cannot tell = not ready
        return False, f"the comparison could not be re-run: {type(e).__name__}: {e}"
    if C.listing_sha256(res["listing"]) != r.get("store_fingerprint"):
        # compare() listed the store again: a change between the check above and that listing (AR-208)
        return False, "the sec_edgar store changed after the receipt: run the check again"
    if C.listing_sha256(C.store_listing(store)) != C.listing_sha256(res["listing"]):
        return False, "the sec_edgar store moved while the gate re-read it: run the gate again"
    rerun = {k: len(res[k]) for k in C.COUNTS}
    if any(rerun.values()):
        return False, ("the receipt says clean, but the gate's own re-run of the comparison finds "
                       + ", ".join(f"{k} {v}" for k, v in rerun.items() if v) + ": run the check again")
    if owed:
        return False, f"receipt clean ({len(rows):,} rows), but NOT BUILT YET: " + "; ".join(owed)
    return True, (f"receipt clean and current, and the gate's own re-run agrees: {len(rows):,} rows, "
                  f"receipt taken {r.get('finished_utc')}")


# THE ONE SHAPE ACCEPTED (an allowlist, R1235): listing bad shapes let nine more through - no schedule,
# continue-on-error, `|| true`, an `if` without always(), an `if` true only when the URL is unset, `${{false}}`
# without spaces, a job `if` on an event that never fires, `needs` on a disabled job, the command only in a
# comment of a multi-line run. Any change to the step or its job fails closed until this is updated with it.
HEARTBEAT_STEP_IF = "${{ always() && (vars.GUARD_HEARTBEAT_URL != '' || vars.SELFHOST_NO_WRITES_SINCE != '') }}"
HEARTBEAT_STEP_RUN = ('python -B tools/guard_heartbeat.py --check --from-url "${{ vars.GUARD_HEARTBEAT_URL }}" '
                      '--after-t0 "${{ vars.SELFHOST_NO_WRITES_SINCE }}"')


# THE REVIEWED selfhost-watch.yml, PINNED BY ITS BYTES (R1238). Comparing main's file with this checkout's copy
# proved nothing in production: t0_ready runs from the live checkout, which IS main after the merge, so the file
# was compared with itself. And a PARSED comparison let through what PyYAML reads alike and GitHub does not (an
# `on:` spelled `yes:`, a duplicate `run:`, a `<<` merge key). So: the sha256 of the reviewed file's text (line
# ends as LF). Changing the workflow now needs a visible edit HERE, in the gate, which the review of that change
# sees; tests/test_selfhost_t0_ready.py fails when the committed file and this constant disagree.
# 2026-10-03: the watch step gained CLOUDFLARE_EMAIL_TOKEN (status mail through Cloudflare first,
# core/status_mail.py); env only, the step's `if`, `run` and job are unchanged. Reviewed with that change.
# 2026-12-23 (T0 item B39, C11 and L3): a second cron at 22:17Z; the heartbeat step gives the T0 moment to the check, so
# that from T0 on a beat without the desktop pass or the daily mail fails, and it runs from T0 on without a URL too.
REVIEWED_WORKFLOW_SHA256 = "bfb040e4c81be75d633d87e0b0dc687421ab5540133fb21d8cd75361d65b923b"


def _is_reviewed_workflow(text: str) -> bool:
    import hashlib                                                   # noqa: PLC0415
    return hashlib.sha256(text.replace("\r\n", "\n").encode("utf-8")).hexdigest() == REVIEWED_WORKFLOW_SHA256


def _runs_the_heartbeat_check(workflow_text: str) -> bool:
    """The workflow RUNS the check on its schedule: parsed as YAML, it has a cron schedule and no `defaults`;
    one job without `if`, `needs` or `continue-on-error` has a step whose `if` is exactly HEARTBEAT_STEP_IF, whose
    `run` is exactly HEARTBEAT_STEP_RUN (one line), and which sets no `continue-on-error` or `shell`
    (R1230 found a text search passing a commented-out step; R1235 nine shapes a deny-list passed)."""
    import yaml
    try:
        doc = yaml.safe_load(workflow_text) or {}
    except yaml.YAMLError:
        return False
    if not isinstance(doc, dict) or "defaults" in doc or "env" in doc:
        return False
    on = doc.get("on", doc.get(True))                   # YAML 1.1 reads a bare `on:` key as True
    schedule = on.get("schedule") if isinstance(on, dict) else None
    if not (isinstance(schedule, list) and schedule and all(
            isinstance(s, dict) and len(str(s.get("cron") or "").split()) == 5 for s in schedule)):
        return False                                    # a cron of five fields each (R1236: '' and 'never' passed)
    squash = lambda v: " ".join(str(v).split())         # noqa: E731 - spacing inside the expression is free
    for job in (doc.get("jobs") or {}).values():
        # the job carries only what the reviewed one does: no if / needs / continue-on-error / defaults / env /
        # container / strategy, and GitHub's own runner (R1236: job-level defaults and a dead label passed)
        if not isinstance(job, dict) or set(job) - {"runs-on", "timeout-minutes", "steps"} \
                or job.get("runs-on") != "ubuntu-latest":
            continue
        for step in job.get("steps") or []:
            if not isinstance(step, dict) or any(k in step for k in ("continue-on-error", "shell")):
                continue
            run = step.get("run")
            if isinstance(run, str) and run.strip() == HEARTBEAT_STEP_RUN and "\n" not in run.strip() \
                    and squash(step.get("if", "")) == squash(HEARTBEAT_STEP_IF):
                return True
    return False


def heartbeat_reader(run=subprocess.run, check=None) -> tuple[bool, str]:
    """The watchdog's beat has a reader OFF the machine before T0 switches off the old one (R1210, R1226): the
    repository variable GUARD_HEARTBEAT_URL is set, selfhost-watch (which runs the check) is active, and the
    route answers with a fresh beat now."""
    r = run(["gh", "variable", "get", "GUARD_HEARTBEAT_URL"], cwd=ROOT, capture_output=True, text=True)
    if r.returncode != 0:
        return False, (f"gh variable get GUARD_HEARTBEAT_URL failed ({(r.stderr or '').strip()[:160]}) - it is "
                       f"not set, or gh cannot tell (R1228: a gh failure is not the same as 'not set')")
    url = (r.stdout or "").strip()
    if not url:
        return False, "repository variable GUARD_HEARTBEAT_URL is empty - the beat would have no reader after T0"
    w = run(["gh", "workflow", "list", "--all", "--json", "name,path,state"], cwd=ROOT, capture_output=True,
            text=True)
    if w.returncode != 0:
        return False, f"gh workflow list failed: {w.stderr.strip()[:200]} - cannot tell"
    state = {os.path.splitext(os.path.basename(x["path"]))[0]: x["state"] for x in json.loads(w.stdout)}
    if state.get("selfhost-watch") != "active":
        return False, f"selfhost-watch is {state.get('selfhost-watch', 'MISSING')} - nothing runs the check"
    # the DEFAULT BRANCH's workflow is what the schedule runs: it must hold the step (R1228: other branches have
    # a selfhost-watch.yml without it, and "active" alone would pass while nothing reads the beat)
    f = run(["git", "-C", ROOT, "fetch", "-q", "origin", "main"], capture_output=True, text=True)
    if f.returncode != 0:                             # R1230: a stale local origin/main must not decide
        return False, f"git fetch origin main failed ({(f.stderr or '').strip()[:160]}) - cannot tell"
    # UTF-8, never the locale codec (R1241: cp1252 on this machine - a non-ASCII byte could never match its own pin,
    # or crashed the reader and named the wrong cause); a byte that does not decode changes the digest: refused
    wf = run(["git", "-C", ROOT, "show", "origin/main:.github/workflows/selfhost-watch.yml"],
             capture_output=True, text=True, encoding="utf-8", errors="replace")
    if wf.returncode != 0 or not _runs_the_heartbeat_check(wf.stdout or ""):
        return False, "origin/main's selfhost-watch.yml does not run guard_heartbeat.py --check --from-url"
    # AND IT IS THE REVIEWED WORKFLOW, BYTE FOR BYTE (R1236, R1238): the step check cannot see the job around it
    # (a job-level `defaults: run: shell`, an earlier step that rewrites the script or $GITHUB_ENV, a job `env`, a
    # dead runner label, a cron that never fires all passed it), so main's file must be the pinned reviewed text.
    if not _is_reviewed_workflow(wf.stdout or ""):
        return False, ("origin/main's selfhost-watch.yml does not run guard_heartbeat.py as reviewed: it is not "
                       "the pinned reviewed file (t0_ready.REVIEWED_WORKFLOW_SHA256) - review the change and "
                       "update the pin with it")
    if check is None:
        sys.path.insert(0, os.path.join(ROOT, "tools"))
        import functools
        import guard_heartbeat
        # strict: a route that cannot report the sec_edgar local run is not a reader of it (AR-210 round 2), nor one
        # that cannot report the statcan lane (T0 item B3; R1279 rule (c)) - so T0 waits for B3's edge deploy and pull
        check = functools.partial(guard_heartbeat.check_url, require_sec_edgar=True, require_statcan=True,
                                  require_desktop_pass=True, require_daily_gate=True,
                                  require_catalogue_swap=True)
    return (check(url, 45.0) == 0), f"{url} checked (see the line above)"


def served_stats(store=None) -> tuple[bool, str]:
    """/v1/stats after T0 reads _aqueduct/stats.json from the self-hosted store (plan step 2 imports it): it must
    be there and readable, or the census's first post-T0 publish has nothing to compare its rule with (R1228)
    and the route answers 503."""
    if store is None:
        sys.path.insert(0, ROOT)
        from updater.blob import SelfhostBlob
        store = SelfhostBlob()
    raw = store.get("_aqueduct/stats.json")
    if raw is None:
        return False, "_aqueduct/stats.json is not in the self-hosted store - import it (plan step 2)"
    try:
        body = json.loads(raw)
    except ValueError as e:
        return False, f"_aqueduct/stats.json in the self-hosted store is unreadable ({e})"
    return True, f"present (as_of {body.get('as_of')})"


WITHHELD_KEY = "_aqueduct/withheld.json"


def served_withheld(store=None, r2=None) -> tuple[bool, str]:
    """After T0 the worker, the origin and the fetcher's un-hide read the WITHHELD list (api/worker/src/withheld.ts)
    from the self-hosted store (AR-341 finding 3). It must be there, valid by the worker's own rule, and the SAME
    bytes as R2's copy: a copy imported before a later `withhold` on R2 would show that table after T0. Absent on
    both sides is a failure too: the worker would run on its floor for good. R2 is read once (GET, read-only)."""
    sys.path.insert(0, ROOT)
    sys.path.insert(0, os.path.join(ROOT, "tools"))
    import hashlib
    import gen_withheld_floor
    if store is None:
        from updater.blob import SelfhostBlob
        store = SelfhostBlob()
    if r2 is None:
        from updater.blob import R2Blob
        r2 = R2Blob(write=False)
    raw = store.get(WITHHELD_KEY)
    if raw is None:
        return False, (f"{WITHHELD_KEY} is not in the self-hosted store - import it with the stats object "
                       f"(import_from_r2.py --key {WITHHELD_KEY})")
    try:
        n = len(gen_withheld_floor.validate(json.loads(raw)))
    except (ValueError, SystemExit) as e:
        return False, f"{WITHHELD_KEY} in the self-hosted store does not validate ({e})"
    theirs = r2.get(WITHHELD_KEY)
    if theirs is None:
        return False, f"{WITHHELD_KEY} is absent from R2 - cannot tell whether the imported copy is current"
    if hashlib.md5(theirs).hexdigest() != hashlib.md5(raw).hexdigest():  # noqa: S324
        return False, (f"{WITHHELD_KEY} differs from R2's copy (changed on R2 after the import) - import it again")
    return True, f"present, {n} ids, identical to R2's copy"


def key_records(data=None, s3=None) -> tuple[bool, str]:
    """T0 plan B19: the key records beside the imf_*_direct stores came to this machine whole. R2 is only listed."""
    sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
    import levelkit
    import sidecar_copy
    return sidecar_copy.ready_check(data or os.path.join(ROOT, "data"),
                                    s3 or levelkit.open_client(("ListObjectsV2",)))


PRE_T0_LANE = "jobs/statcan_lane.py"
# The PREPARED post-T0 guard (T0 item B3, coordinator ruling G2): the versioned workstation copy keeps describing the
# machine as it is until S13 (a restore before T0 still has the pre-T0 lane, and no drift test goes red); this copy is
# what the S13 swap (tools/machine/swap_guard_statcan_s13.ps1) installs as the live RELAUNCH_GUARD.ps1.
GUARD_POST_T0_COPY = os.path.join(ROOT, "tools", "machine", "RELAUNCH_GUARD.ps1.post-t0-copy")


def _statcan_entry(registry_sources):
    if registry_sources is None:
        sys.path.insert(0, ROOT)
        from updater import registry
        registry_sources = registry.load().get("sources", [])
    return next((e for e in registry_sources if e.get("source_id") == "statcan"), None)


def _guard_code(src: str) -> str:
    """A PowerShell guard's CODE: block comments (<# ... #>) and whole-line comments removed, so a launch that is only
    written in a comment never counts (R1230, and sec_edgar_runner's rule)."""
    src = re.sub(r"<#.*?#>", "", src, flags=re.S)
    return "\n".join(l for l in src.splitlines() if not l.lstrip().startswith("#"))


def _guard_launches(code: str, script: str) -> bool:
    """A `$jobs` entry in code whose args name `script` (a quoted 'jobs/<x>.py')."""
    return re.search(r"args\s*=\s*@\([^)]*'" + re.escape(script) + r"'", code) is not None


def _statcan_guard(guard_path: str, module: str) -> tuple[bool, str]:
    try:
        src = open(guard_path, encoding="utf-8-sig").read()
    except OSError as e:
        return False, f"cannot read the guard {guard_path} ({type(e).__name__})"
    code = _guard_code(src)
    problems = []
    if not _guard_launches(code, module):
        problems.append(f"{guard_path} does not launch {module} in its code")
    if _guard_launches(code, PRE_T0_LANE):
        problems.append(f"{guard_path} still launches {PRE_T0_LANE}, which refuses after T0")
    return not problems, "; ".join(problems)


def statcan_lane(registry_sources=None, root: str = ROOT, guard_copy: str | None = None) -> tuple[bool, str]:
    """statcan's ONLY update path is its lane when the registry says served_by: lane. Before T0 that is
    jobs/statcan_lane.py, which refuses after T0; after T0 it is the entry's lane_post_t0 (T0 item B3). That module
    must exist and declare ONE literal POST_T0_READY = True - read by PARSING it, never importing it (a check must
    not run job code) - and the prepared post-T0 guard must launch it and not the pre-T0 lane. The LIVE guard is
    swapped to that copy only at S13, after READY: `statcan_runner` (the --s13 receipt), never part of CHECKS."""
    e = _statcan_entry(registry_sources)
    if e is None or e.get("served_by") != "lane":
        return True, "statcan is not served by a lane"
    module = e.get("lane_post_t0")
    if not isinstance(module, str) or not module:
        return False, (f"the registry's statcan entry names no lane_post_t0: after T0 {PRE_T0_LANE} refuses and "
                       "statcan has no update path")
    path = os.path.join(root, *module.split("/"))
    try:
        with open(path, encoding="utf-8") as fh:
            tree = ast.parse(fh.read())
    except (OSError, SyntaxError, ValueError) as err:
        return False, f"{module} (the registry's lane_post_t0) cannot be read ({type(err).__name__}: {err})"
    vals = [n.value for n in tree.body if isinstance(n, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == "POST_T0_READY" for t in n.targets)]
    if len(vals) != 1 or not isinstance(vals[0], ast.Constant) or not isinstance(vals[0].value, bool):
        return False, f"{module} has no single literal POST_T0_READY = True/False - cannot tell"
    if not vals[0].value:
        return False, f"{module} is not post-T0 ready (POST_T0_READY = False): after T0 statcan has no update path"
    ok, why = _statcan_guard(guard_copy or os.path.join(root, "tools", "machine", "RELAUNCH_GUARD.ps1.post-t0-copy"),
                             module)
    if not ok:
        return False, why
    return True, (f"{module} declares itself post-T0 ready and the prepared post-T0 guard launches it (the live "
                  f"guard is swapped at S13: t0_ready.py --s13)")


GUARD = os.path.join(ROOT, "RELAUNCH_GUARD.ps1")              # the LIVE guard (untracked; tools/machine holds its copy)


def statcan_runner(guard_path: str = GUARD, registry_sources=None) -> tuple[bool, str]:
    """THE S13 RECEIPT (not in CHECKS - it can only pass after the swap, which is after the flag): the LIVE guard
    launches the registry's lane_post_t0 and no longer launches jobs/statcan_lane.py."""
    e = _statcan_entry(registry_sources)
    if e is None or e.get("served_by") != "lane":
        return True, "statcan is not served by a lane"
    module = e.get("lane_post_t0")
    if not isinstance(module, str) or not module:
        return False, "the registry's statcan entry names no lane_post_t0"
    ok, why = _statcan_guard(guard_path, module)
    return ok, (why if not ok else f"the live guard launches {module} and not {PRE_T0_LANE}")


def sec_edgar_runner(guard_path: str = GUARD, root: str = ROOT) -> tuple[bool, str]:
    """After T0 sec_edgar is refreshed only by tools/selfhost/run_sec_edgar_local.ps1, started by the guard loop
    with -IfDue (Scheduled Tasks are blocked by policy here: tools/machine/README.md). The live guard must carry
    that call in its CODE, not in a comment, and the runner must exist (review AR-210)."""
    problems = []
    if not os.path.exists(os.path.join(root, "tools", "selfhost", "run_sec_edgar_local.ps1")):
        problems.append("tools/selfhost/run_sec_edgar_local.ps1 is missing")
    try:
        src = open(guard_path, encoding="utf-8-sig").read()
    except OSError as e:
        return False, f"cannot read the live guard {guard_path} ({type(e).__name__})"
    code = "\n".join(l for l in src.splitlines() if not l.lstrip().startswith("#"))
    if "run_sec_edgar_local.ps1" not in code or "'-IfDue'" not in code.split("run_sec_edgar_local.ps1", 1)[-1]:
        problems.append(f"{guard_path} does not start run_sec_edgar_local.ps1 -IfDue - copy "
                        f"tools/machine/RELAUNCH_GUARD.ps1.workstation-copy into place")
    return not problems, "; ".join(problems) or "the guard loop starts the daily sec_edgar run"


# EVERY SOURCE KEEPS AN UPDATER AFTER T0 (T0 item B39; review round 4, N1). T0 disables updater-daily and updater-heavy,
# and the launcher asks tools/_list_local_sources.py for its sources: until B39 that is run_location: local only, so all
# the others would stop without a word. This check asks the SAME lister the launcher asks, with the same arguments.
# "second" (turn 2) takes some sources of the small pass again on the same day, so it is not a second scheduler.
LAUNCHER_LISTS = (("--pass", "small"), ("--pass", "big"))    # the lister's arguments, one tuple per pass after T0
# A source that needs no scheduler: id -> the reason and who decided it. A decision, never a way to make this pass. With the
# real registry the written exceptions of configs/desktop_passes.json are added (each with a reason, who, a date and a latest day).
POST_T0_NO_SCHEDULE: dict = {}
# B39's runner of the daily mail (updater/send_digest.py) and the health gate (updater.health), on the guard loop -IfDue
DAILY_GATE_RUNNER = "tools/selfhost/run_daily_gate.ps1"
# what that runner must start, as its code writes it: the value check, the gate, the two checks, and the mail
DAILY_GATE_STARTS = ("'updater.value_check'", "'updater.health'", "'tools\\probe_csv_freshness.py'",
                     "'tools\\selfhost\\check_served_counts.py'", "'tools\\selfhost\\daily_mail.py'")


def _guard_starts(code: str, runner: str) -> bool:
    """The guard's CODE starts `runner` with -IfDue: one variable is assigned from a Join-Path that names it, and a
    Start-Process passes exactly '-File',$thatVariable,'-IfDue'. The -IfDue of another runner does not count."""
    return any(re.search(r"Start-Process\b[^#]{0,200}?'-File'\s*,\s*\$" + v + r"\s*,\s*'-IfDue'\s*\)", code)
               for v in re.findall(r"^\s*\$(\w+)\s*=[^\n]*Join-Path[^\n]*'" + re.escape(runner) + r"'", code, flags=re.M))


def _daily_gate(root: str, guard_code: str) -> list:
    """Why the daily mail and the health gate have no scheduler after T0; [] when the runner exists, starts the gate,
    the checks and the mail, and the guard starts the runner."""
    name = DAILY_GATE_RUNNER.rsplit("/", 1)[-1]
    try:
        with open(os.path.join(root, *DAILY_GATE_RUNNER.split("/")), encoding="utf-8-sig") as fh:
            runner = _guard_code(fh.read())
    except OSError:
        return [f"{DAILY_GATE_RUNNER} (the daily mail and the health gate) does not exist"]
    out = [f"{name} does not start {s}" for s in DAILY_GATE_STARTS if s not in runner]
    if not _guard_starts(guard_code, name):
        out.append(f"the guard does not start {name} -IfDue: no daily mail and no health gate")
    return out


def daily_gate_runner(guard_path: str = GUARD, root: str = ROOT) -> tuple[bool, str]:
    """THE S13 RECEIPT for the mail and the gate: the LIVE guard starts the runner."""
    try:
        code = _guard_code(open(guard_path, encoding="utf-8-sig").read())
    except OSError as e:
        return False, f"cannot read the live guard {guard_path} ({type(e).__name__})"
    problems = _daily_gate(root, code)
    return not problems, "; ".join(problems) or "the guard loop starts the daily mail and the health gate"


def _launcher_sources(root: str, run=subprocess.run) -> list:
    """The ids the launcher's passes take, one list per pass. Raises when the lister fails (never "no source")."""
    out = []
    for extra in LAUNCHER_LISTS:
        r = run([sys.executable, "-B", os.path.join(root, "tools", "_list_local_sources.py"), *extra],
                capture_output=True, text=True, timeout=120)
        if r.returncode != 0:
            raise RuntimeError(f"_list_local_sources.py {' '.join(extra)} exited {r.returncode}: {(r.stderr or '')[:200]}")
        out.append([s for s in (r.stdout or "").strip().split(",") if s])
    return out


def _heavy_matrix(root: str) -> list:
    """The sources updater-heavy updates, live or not: its ALL='[...]' list. Exactly one, or raises."""
    text = open(os.path.join(root, ".github", "workflows", "updater-heavy.yml"), encoding="utf-8").read()
    found = re.findall(r"^\s*ALL='(\[.*\])'\s*$", text, flags=re.M)
    if len(found) != 1:
        raise RuntimeError(f"updater-heavy.yml has {len(found)} ALL='[...]' lists, not 1")
    return json.loads(found[0])


def _names(ids) -> str:
    ids = sorted(ids)
    return ", ".join(ids[:6]) + (f" and {len(ids) - 6} more" if len(ids) > 6 else "")


def post_t0_schedule(registry_sources=None, root: str = ROOT, passes=None, heavy=None,
                     guard_copy: str | None = None) -> tuple[bool, str]:
    written = {}
    if registry_sources is None:
        sys.path.insert(0, ROOT)
        from updater import pass_plan, registry
        registry_sources = registry.load().get("sources", [])
        written = pass_plan.exceptions(pass_plan.load_settings())
    entries = {e["source_id"]: e for e in registry_sources}
    passes = _launcher_sources(root) if passes is None else passes
    heavy = _heavy_matrix(root) if heavy is None else heavy
    guard_copy = guard_copy or os.path.join(root, "tools", "machine", "RELAUNCH_GUARD.ps1.post-t0-copy")
    code = _guard_code(open(guard_copy, encoding="utf-8-sig").read())
    none = {**POST_T0_NO_SCHEDULE, **written}
    ways: dict = {}
    for i, ids in enumerate(passes):
        for s in ids:
            e = entries.get(s) or {}
            # a scheduled pass does not attempt these: the orchestrator prints GIANT SKIP, or leaves the unit to its lane
            if e.get("desktop_lane") != "skip" and e.get("served_by") != "lane":
                ways.setdefault(s, []).append(f"pass {i + 1}")
    for s, e in entries.items():
        if e.get("served_by") == "lane" and e.get("lane_post_t0") and _guard_launches(code, e["lane_post_t0"]):
            ways.setdefault(s, []).append(e["lane_post_t0"])
    # run_location: local = the launcher updates it today, also when it is not live (a large source is not live for the cloud)
    # paused = off every scheduler on purpose; its run_location only says where its store is
    need = {s for s, e in entries.items() if "paused" not in e and (e.get("live") is True or e.get("run_location") == "local")} | set(heavy)
    problems = []
    lost = need - set(ways) - set(none)
    if lost:
        problems.append(f"{len(lost)} of {len(need)} source(s) have no scheduler after T0: {_names(lost)}")
    twice = {s for s, w in ways.items() if len(w) > 1}
    if twice:
        problems.append(f"{len(twice)} source(s) have more than one scheduler after T0: {_names(twice)}")
    bad = {s for s, why in none.items() if s in ways or s not in need or not str(why).strip()}
    if bad:
        problems.append(f"written exceptions that are not true, or have no reason: {_names(bad)}")
    problems += _daily_gate(root, code)
    return not problems, "; ".join(problems) or (f"{len(need)} source(s), each with one scheduler or a written "
                                                 f"exception ({len(none)}); the daily mail and gate too")


# The names the post-T0 runs read. Until T0 GitHub holds a second copy of some of them as secrets, and a run on this
# machine that misses one fails for that publisher alone, or sends no mail. Names only: this never prints a value.
POST_T0_KEYS = ("FRED_API_KEY", "UNCTAD_CLIENT_ID", "UNCTAD_API_KEY", "COMTRADE_API_KEY", "BEA_API_KEY", "BLS_API_KEY",
                "CENSUS_API_KEY", "EIA_API_KEY", "DIGEST_TO", "CLOUDFLARE_EMAIL_TOKEN", "CLOUDFLARE_ACCOUNT_ID", "RESEND_API_KEY")


def post_t0_keys(get=None) -> tuple[bool, str]:
    if get is None:
        sys.path.insert(0, ROOT)
        from updater.strategies.fetchers._common import api_key as get
    missing = [n for n in POST_T0_KEYS if not get(n)]
    if missing:
        return False, f"not set on this machine (.env): {', '.join(missing)} - the owner places them"
    return True, f"all {len(POST_T0_KEYS)} names are set on this machine (set, not proved valid: tools/audit_credentials.py)"


SWAP_RUNNER = "run_catalogue_swap.ps1"
# who must know the swap's record: file -> the word that its code needs
SWAP_READERS = {"tools/guard_heartbeat.py": "catalogue_swap", "updater/desktop_passes.py": "catalogue_swap",
                "api/worker/src/guardHeartbeat.ts": "catalogue_swap_ok"}


def _starts_if_due(code: str, runner: str) -> bool:
    """A guard's CODE starts `runner` with -IfDue: a variable gets a Join-Path that names it, and a Start-Process passes
    '-File',$thatVariable,'-IfDue'. The -IfDue of another runner does not count."""
    return any(re.search(r"Start-Process\b[^#]{0,200}?'-File'\s*,\s*\$" + v + r"\s*,\s*'-IfDue'\s*\)", code)
               for v in re.findall(r"^\s*\$(\w+)\s*=[^\n]*Join-Path[^\n]*'" + re.escape(runner) + r"'", code, flags=re.M))


def _swaps_the_build(src: str) -> bool:
    """Some call in the program passes service=True together with catalogue=catalog_path.catalog_path()."""
    for call in (n for n in ast.walk(ast.parse(src)) if isinstance(n, ast.Call)):
        kw = {k.arg: k.value for k in call.keywords}
        if isinstance(kw.get("service"), ast.Constant) and kw["service"].value is True and "catalogue" in kw and \
                ast.unparse(kw["catalogue"]) == "catalog_path.catalog_path()":
            return True
    return False


def post_t0_swap(root: str = ROOT, guard_copy: str | None = None) -> tuple[bool, str]:
    guard_copy = guard_copy or os.path.join(root, "tools", "machine", "RELAUNCH_GUARD.ps1.post-t0-copy")

    def text(path):
        with open(path, encoding="utf-8-sig") as fh:
            return fh.read()
    problems = []
    try:
        if not _starts_if_due(_guard_code(text(guard_copy)), SWAP_RUNNER):
            problems.append(f"{guard_copy} does not start {SWAP_RUNNER} -IfDue: no swap would ever run")
        runner = _guard_code(text(os.path.join(root, "tools", "selfhost", SWAP_RUNNER)))
        if "'nightly_swap.py'" not in runner or "'--if-due'" not in runner:
            problems.append(f"{SWAP_RUNNER} does not start nightly_swap.py --if-due")
        if not _swaps_the_build(text(os.path.join(root, "tools", "selfhost", "nightly_swap.py"))):
            problems.append("nightly_swap.py does not swap core.catalog_path's catalogue with service=True")
    except (OSError, SyntaxError) as e:
        problems.append(f"cannot read a part of the nightly swap ({type(e).__name__}: {e})")
    for rel, word in SWAP_READERS.items():
        try:
            lines = [ln for ln in text(os.path.join(root, *rel.split("/"))).splitlines()
                     if not ln.lstrip().startswith(("#", "//", "*"))]
        except OSError:
            lines = []
        if not re.search(rf"\b{word}\b", "\n".join(lines)):
            problems.append(f"{rel} does not know {word}: a swap that stops would be seen by nobody")
    return not problems, "; ".join(problems) or "the guard loop will start the nightly swap, and the mail will show it"


def post_t0_swap_runner(guard_path: str = GUARD, places=None) -> tuple[bool, str]:
    """THE S13 RECEIPT: the LIVE guard starts the runner, and the places of its program exist (nothing is opened).
    `places`: {what it is: path}. Only what it is gets printed: a path can be private (a setting that is not in git, the
    folder of the secret), and this output is copied into receipts."""
    try:
        started = _starts_if_due(_guard_code(open(guard_path, encoding="utf-8-sig").read()), SWAP_RUNNER)
    except OSError as e:
        return False, f"cannot read the live guard {guard_path} ({type(e).__name__})"
    if places is None:
        sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
        import nightly_swap
        import swap
        cfg = nightly_swap.live()
        status = nightly_swap.read_json(os.path.join(cfg.work, swap.SERVICE_STATUS))
        setting = 'the setting "backup_log" in logs/catalogue_swap.settings.json'
        places = {"the work folder of the origin": cfg.work, "the state file of the router": cfg.state,
                  "node_modules of this checkout's worker": os.path.join(cfg.worker_dir, "node_modules"),
                  (f"the file that {setting} names" if cfg.backup_log else setting): cfg.backup_log,
                  "the secret file of the installed origin package": os.path.join(swap.package_worker(status), ".dev.vars")}
    problems = [f"{what} is not there" for what, path in places.items() if not os.path.exists(path)]
    if not started:
        problems.append(f"{guard_path} does not start {SWAP_RUNNER} -IfDue")
    return not problems, "; ".join(problems) or "the guard loop starts the nightly swap"


BACKUP_RUNNER = "run_nightly_backup.ps1"
BACKUP_SETTING = "ECON_BACKUP_ROOT"
# file -> what its code needs (pattern, what is missing without it)
BACKUP_PARTS = {
    "tools/selfhost/run_nightly_backup.ps1": [
        (r"'backup_restore\.py'[^\n]*'backup',\s*'--live',\s*'--kind',\s*'nightly',\s*'--end-by'",
         "it does not start backup_restore.py backup --live --kind nightly --end-by"),
        (r"'nightly_backup\.last\.json'", "it does not write logs/nightly_backup.last.json")],
    "tools/selfhost/backup_restore.py": [(r"\"--end-by\"", "the tool does not know --end-by"),
                                         (r"\"--json\"", "the tool does not know status --json")],
    "updater/backup_state.py": [(r"^RECORD = \"nightly_backup\.last\.json\"", "the mail does not read the runner's record"),
                                (r"\"status\", \"--json\"", "the mail does not ask the tool")],
    "updater/send_digest.py": [(r"\bbackup_state\.check\(", "the daily mail does not show the backup")],
}


def post_t0_backup(root: str = ROOT, guard_copy: str | None = None) -> tuple[bool, str]:
    guard_copy = guard_copy or os.path.join(root, "tools", "machine", "RELAUNCH_GUARD.ps1.post-t0-copy")

    def code(path):
        with open(path, encoding="utf-8-sig") as fh:
            return _guard_code(fh.read())
    problems = []
    try:
        if not _starts_if_due(code(guard_copy), BACKUP_RUNNER):
            problems.append(f"{guard_copy} does not start {BACKUP_RUNNER} -IfDue: no backup would ever run")
    except OSError as e:
        problems.append(f"cannot read {guard_copy} ({type(e).__name__})")
    try:                                                 # also: does a measured time of the backup fit its hours?
        sys.path.insert(0, ROOT)
        from updater import pass_plan
        pass_plan.load_settings(os.path.join(root, "configs", "desktop_passes.json"))
    except (OSError, ValueError, KeyError) as e:
        problems.append(f"the settings of the passes and the backup: {type(e).__name__}: {e}")
    for rel, needs in BACKUP_PARTS.items():
        try:
            text = code(os.path.join(root, *rel.split("/")))
        except OSError as e:
            problems.append(f"cannot read {rel} ({type(e).__name__})")
            continue
        problems += [f"{rel}: {why}" for pattern, why in needs if not re.search(pattern, text, flags=re.M)]
    return not problems, "; ".join(problems) or "the guard loop will start the nightly backup, and the mail will show it"


def _backup_setting() -> bool:
    """Is the folder of the sets set for this USER? Yes or no only: its name is private and is never returned."""
    if os.name != "nt":
        return False
    import winreg
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as key:
            return bool(winreg.QueryValueEx(key, BACKUP_SETTING)[0])
    except OSError:
        return False


def post_t0_backup_runner(guard_path: str = GUARD, folder_set=None, swap_settings: str | None = None) -> tuple[bool, str]:
    """THE S13 RECEIPT: the LIVE guard starts the runner, the folder is set, and the swap knows where the backup's log is.
    The folder is private: the answer says which part is missing and never what it holds."""
    problems = []
    try:
        with open(guard_path, encoding="utf-8-sig") as fh:
            if not _starts_if_due(_guard_code(fh.read()), BACKUP_RUNNER):
                problems.append(f"{guard_path} does not start {BACKUP_RUNNER} -IfDue")
    except OSError as e:
        problems.append(f"cannot read the live guard {guard_path} ({type(e).__name__})")
    if not (_backup_setting if folder_set is None else folder_set)():
        problems.append(f"{BACKUP_SETTING} is not set for this user")
    try:
        with open(swap_settings or os.path.join(ROOT, "logs", "catalogue_swap.settings.json"), encoding="utf-8-sig") as fh:
            known = bool(json.load(fh).get("backup_log"))
    except (OSError, ValueError, AttributeError):
        known = False
    if not known:
        problems.append("logs/catalogue_swap.settings.json does not give the backup's log: the swap would not see the backup")
    return not problems, "; ".join(problems) or "the guard loop starts the nightly backup, and its folder is set"


def flag() -> tuple[bool, str]:
    from core import cutover
    return (not cutover.is_cut_over()), ("not set yet" if not cutover.is_cut_over() else "ALREADY SET")


CHECKS = [("legacy-catalogue", legacy_catalogue), ("legacy-remote-d1", legacy_remote_d1), ("ratchets", ratchets),
          ("launcher", launcher), ("launcher-reviewed", launcher_reviewed),
          ("preflight", preflight), ("ci-writers", ci_writers),
          ("ci-drained", ci_drained), ("retired-tools", retired_tools), ("thirteen-f", thirteen_f),
          ("edge-state", edge_state), ("state-db", state_db), ("d1-only-sources", d1_only_sources),
          ("sec-edgar-local", sec_edgar_local), ("sec-edgar-runner", sec_edgar_runner),
          ("heartbeat-reader", heartbeat_reader), ("served-stats", served_stats),
          ("served-withheld", served_withheld), ("key-records", key_records),
          ("statcan-lane", statcan_lane),
          ("post-t0-schedule", post_t0_schedule), ("post-t0-keys", post_t0_keys),
          ("post-t0-swap", post_t0_swap), ("post-t0-backup", post_t0_backup),
          ("flag", flag)]


# THE S13 RECEIPT (T0 plan S13: after the live guard swap, run t0_ready's runner checks again on the swapped guard).
# Deliberately NOT in CHECKS: statcan-runner can only pass after S13, which is after READY and the flag (R1929).
S13_CHECKS = [("sec-edgar-runner", sec_edgar_runner), ("statcan-runner", statcan_runner),
              ("daily-gate-runner", daily_gate_runner),
              ("swap-runner", post_t0_swap_runner), ("backup-runner", post_t0_backup_runner)]


def main(argv: list | None = None) -> int:
    argv = [] if argv is None else list(argv)
    if argv not in ([], ["--s13"]):
        print("usage: python tools/selfhost/t0_ready.py [--s13]", file=sys.stderr)
        return 2
    s13 = argv == ["--s13"]
    ok_all = True
    for name, fn in (S13_CHECKS if s13 else CHECKS):
        try:
            ok, detail = fn()
        except Exception as e:  # noqa: BLE001 - a check that cannot run is a failure, never a pass
            ok, detail = False, f"could not check: {type(e).__name__}: {e}"
        ok_all &= ok
        print(f"{'PASS' if ok else 'FAIL'}  {name:17s} {detail}")
    if s13:
        print("S13 RECEIPT: OK" if ok_all else "S13 RECEIPT: NOT OK - roll the guard swap back")
    else:
        print("READY" if ok_all else "NOT READY - do not create the CUTOVER flag")
    return 0 if ok_all else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
