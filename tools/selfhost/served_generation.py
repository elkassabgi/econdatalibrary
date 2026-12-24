"""Which copy of the catalogue do users see now, and how old is it? (T0 plan B42, section (i)8). Read-only.

The ROUTER says which target is active; <work>/instances.json (tools/selfhost/swap.py) says which generation that target
runs. Both are needed: a flip back by hand changes the router's answer and not the "state" words of instances.json, and
an older copy is then on show. The nightly runner's own stamp is not asked: it says what was tried, not what is shown.

THE AGE is the time when the live catalogue was READ into the copy (copied_utc). A record without it (made before B42)
gives started_utc, the start of that swap: a little earlier, so the copy never looks younger than it is.

databases() opens that copy, read-only, for a check that needs ids or counts: such a check never opens the live catalogue.

Standard library only: the guard beat and the daily checks use it. Every doubt raises; the caller says "cannot tell".
"""
from __future__ import annotations

import contextlib
import datetime as dt
import glob
import json
import os
import pathlib
import sqlite3
import urllib.request

WORK = r"F:\econ_origin\work"
ROUTER = "http://127.0.0.1:8787"
STATUS_PATH = "/__router/status"            # tools/selfhost/router.py STATUS_PATH (a test keeps them equal)
SLOT_DIR = ("persist", "v3", "d1", "miniflare-D1DatabaseObject")      # tools/selfhost/swap.py SLOT_DIR


def parse_utc(v) -> dt.datetime:
    """swap.py's stamp (20261212T223640Z) or an ISO time with Z. Anything else raises."""
    s = str(v)
    try:
        return dt.datetime.strptime(s, "%Y%m%dT%H%M%SZ").replace(tzinfo=dt.timezone.utc)
    except ValueError:
        t = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
        return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def _router_active(url: str) -> str:
    with urllib.request.urlopen(url.rstrip("/") + STATUS_PATH, timeout=10) as r:   # noqa: S310 - loopback
        return json.loads(r.read().decode("utf-8"))["active"]


def active(work: str = WORK, router: str = ROUTER, ask=None) -> dict:
    """{"target", "gen", "copied" (aware UTC), "series"} of the generation the router sends users to."""
    target = (ask or _router_active)(router)
    with open(os.path.join(work, "instances.json"), encoding="utf-8") as fh:
        rec = json.load(fh).get(target)
    if not isinstance(rec, dict):
        raise RuntimeError(f"the router's active target {target!r} has no record in instances.json")
    return {"target": target, "gen": rec["gen"], "copied": parse_utc(rec.get("copied_utc") or rec["started_utc"]),
            "series": int(rec["counts"]["primary"]["series"]) + int(rec["counts"]["climate"]["series"])}


@contextlib.contextmanager
def databases(gen: str):
    """[(file, read-only connection)] of the two databases that generation `gen` serves: the primary and the climate one.
    Closed at the end of the block: an open file here can stop the clean-up of an old copy."""
    cons = []
    try:
        for path in sorted(glob.glob(os.path.join(gen, *SLOT_DIR, "*.sqlite"))):
            con = sqlite3.connect(pathlib.Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=60)  # plain-open: the origin's served copy, read-only
            cons.append((path, con))
        has = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='source_counts'"
        found = [(p, c) for p, c in cons if c.execute(has).fetchone()]         # miniflare's own file has no such table
        if len(found) != 2:
            raise RuntimeError(f"{len(found)} served database(s) hold source_counts, not 2")
        yield found
    finally:
        for _path, con in cons:
            con.close()
