"""THE machine-wide CUTOVER flag of the econ self-hosting move (docs/ECON_SELF_HOSTING_PLAN.md, section 3,
changes 4b and 5).

After T0 the cloud copy (the econ R2 bucket and the two econ D1 catalogue databases) is frozen: nothing may
write to it. Every write chokepoint (the R2 client hook, d1_remote(), the updater's local mode) asks ONE
question - is_cut_over() - and this module is the only place that answers it.

WHY IT IS BUILT THIS WAY (review R1167 B and the plan):
  * ONE file for the whole machine, not one per checkout: there are dozens of worktrees, and a flag in
    one of them would leave every other one writing.
  * The path is a MODULE CONSTANT with no environment, argument or config override. An override lets any
    process point the check at a missing file, and a missing file means "not cut over" - so an override
    is a way to write to the frozen copy. Tests monkeypatch FLAG_PATH; tests/test_cutover.py fails on any
    environment read in this module.
  * os.stat, never os.path.exists: exists() turns a PermissionError into "absent", i.e. into "not cut
    over". Here only FileNotFoundError and NotADirectoryError mean "not cut over" (so the ubuntu CI
    runners, where the path never exists, keep writing until T0); ANY other failure means "cut over"
    (fail closed).
  * Ahmed creates C:\\ProgramData\\econ elevated, with an ACL that lets Users only read it, and creates the
    flag file at T0. No code creates or deletes it.
"""
from __future__ import annotations

import os

FLAG_PATH = r"C:\ProgramData\econ\CUTOVER"


class CutoverRefused(RuntimeError):
    """A write to the retired cloud copy was attempted after T0."""


class WriterLockHeld(CutoverRefused):
    """Another process holds the catalogue writer lock: the ONLY refusal that a wait can end. A loop that waits for the
    lock catches this one; any other CutoverRefused is final and is raised with its own reason."""


class NotLiveCheckout(CutoverRefused):
    """After T0 this code does not run from the live checkout (updater.blob.refuse_unless_live_checkout)."""


def is_cut_over() -> bool:
    """True once the flag file exists, and whenever its state cannot be read (fail closed)."""
    try:
        os.stat(FLAG_PATH)
    except (FileNotFoundError, NotADirectoryError):
        return False
    except Exception:  # noqa: BLE001 - PermissionError, OSError, anything: cannot tell = cut over
        return True
    return True


def refuse_if_cut_over(what: str) -> None:
    """Raise CutoverRefused naming `what` once the cloud copy is retired."""
    if is_cut_over():
        raise CutoverRefused(
            f"refused: {what} - econ is self-hosted since T0 ({FLAG_PATH} exists or cannot be read); "
            "the cloud copy is frozen and nothing may write to it")


# The third name: before T0 a catalogue tool's line asks for a worker deploy of its change (through
# tools/selfhost/deploy_edge.sh, the only way to deploy the edge, R2038). After T0 the swap publishes that
# change, so that deploy is skipped; deploy_edge.sh itself stays the way to deploy the edge's own code.
CLOUD_STEPS = ("refresh_r2_catalog", "sync_catalog_d1",
               "the cloud worker deploy of this change (tools/selfhost/deploy_edge.sh)")


def next_steps(pre_t0: str) -> str:
    """A catalogue tool's closing "NEXT:" line. Before T0 it is `pre_t0`, unchanged. After T0 three of the steps
    such a line names write the frozen cloud copy or are refused - refresh_r2_catalog, sync_catalog_d1 and the
    cloud worker deploy of the change (R1234: seven tools still pointed at refresh_r2_catalog). The others still
    stand (a derive, util.ts, a registry edit, a live check), so the line keeps them and names ONLY those three as
    skipped (R1238: "do NOT run" over the whole line forbade steps that are still required); what publishes is the
    blue/green swap, which serves the COMMITTED checkout - so a code or registry edit is committed first."""
    if not is_cut_over():
        return pre_t0
    return ("NEXT (after T0 - the cloud copy is frozen): " + " ".join(pre_t0.split()) + "  -- EXCEPT "
            + ", ".join(CLOUD_STEPS) + ", which are skipped after T0. Commit any code, util.ts or registry edit, "
            "then publish with the blue/green swap, tools/selfhost/swap.py (docs/ECON_SELF_HOSTING_PLAN.md, "
            "section 2), on this machine.")
