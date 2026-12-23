"""The proof that one run wrote every catalogued CSV of a source again.

A `full_rederive_owed` row owes every CSV of its source and names none of them, so three things together pay it: each
catalogued id was WRITTEN (an object that exists proves nothing), none is missing, and the row was booked before the run
read the store. The tools that write CSVs count this and leave the proof file; `tools/derive_csv_bulk.py
--clear-owed-only` asks for it, and compares its start with the row that it pulled.

"Written" = the upload call returned. It compares first and does not send bytes that the store already holds.
"""
from __future__ import annotations

import json
import os

ROOT = os.environ.get("ECONDL_ROOT") or os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROOF_DIR = os.path.join(ROOT, "logs")


def proof_path(source: str) -> str:
    return os.path.join(PROOF_DIR, f"csv_complete_{source}.json")


def missing_path(source: str) -> str:
    return os.path.join(PROOF_DIR, f"csv_not_written_{source}.txt")


def begin() -> str:
    """The start of the run (state.now_utc). Call it BEFORE the run reads the first store file: a row that is booked
    later owes changes that this run did not see."""
    from updater import state                                          # noqa: PLC0415
    return state.now_utc()


def finish(source: str, tool: str, started: str, owed, written, skipped=(), whole: bool = True) -> int:
    """Compare the ids that were owed with the ids that were written. 1: some are missing, and a file names them.

    skipped: ids that the operator told the run to leave alone (--skip-existing). They are not missing, but nothing is
    proved about them. whole: `owed` holds every catalogued id of the source. Only a whole run without a missing or
    skipped id leaves the proof file; any other whole run removes the one of an earlier run."""
    from updater import state                                          # noqa: PLC0415
    owed, written = set(owed), set(written)
    left = owed - written
    missing = sorted(left - set(skipped))
    print(f"count {source}: owed {len(owed):,}, written {len(owed) - len(left):,}, left alone as told "
          f"{len(left) - len(missing):,}, not written {len(missing):,}", flush=True)
    os.makedirs(PROOF_DIR, exist_ok=True)
    if whole and os.path.exists(proof_path(source)):
        os.remove(proof_path(source))
    if missing or not owed:
        with open(missing_path(source), "w", encoding="utf-8") as f:
            f.writelines(i + "\n" for i in missing)
        print(f"NOT COMPLETE: {source} keeps its debt. The ids are in {missing_path(source)}, e.g. {missing[:3]}",
              flush=True)
        return 1
    if whole and not left:
        tmp = f"{proof_path(source)}.{os.getpid()}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"source": source, "tool": tool, "started": started, "finished": state.now_utc(),
                       "owed": len(owed), "written": len(owed)}, f)
        os.replace(tmp, proof_path(source))
        print(f"every catalogued CSV of {source} is written: {proof_path(source)}", flush=True)
    return 0


def started_of(source: str, path: "str | None" = None) -> "str | None":
    """The start of the run that the proof file shows, or None when it does not show a complete run of this source."""
    try:
        with open(path or proof_path(source), encoding="utf-8") as f:
            p = json.load(f)
        if p["source"] == source and p["written"] == p["owed"] > 0 and p["started"]:
            return str(p["started"])
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return None
