"""Print the comma-separated source_ids routed to the workstation (run_location: local), without the paused ones, or,
with --pass small | second | big, those of that pass after T0 (updater/pass_plan.py). --pass any = every
source that a manual run after T0 may name. An empty pass is an error: it would look like nothing to do.

A `paused:` entry keeps its run_location, because that also says which machine holds the store (tools/mirror_sync.py,
tools/selfhost/reconcile_catalogue.py), but no scheduled pass may run it.

A separate file rather than a here-string inside run_local_heavy.ps1: Windows PowerShell 5.1
reads a BOM-less .ps1 as ANSI, and embedding another language in a here-string is one more
way for that to go wrong silently. Used by tools/run_local_heavy.ps1 so the source list has
exactly one definition - the registry.
"""
import argparse
import io
import os
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
reg = os.path.join(ROOT, "updater", "registry.yaml")

try:
    d = yaml.safe_load(io.open(reg, encoding="utf-8")) or {}
except Exception as e:                                       # noqa: BLE001
    print(f"registry unreadable: {e!r}", file=sys.stderr)
    sys.exit(1)

ap = argparse.ArgumentParser()
ap.add_argument("--pass", dest="name", choices=("small", "second", "big", "any"))
name = ap.parse_args().name
entries = [e for e in (d.get("sources") or []) if isinstance(e, dict) and e.get("source_id")]
if name:
    sys.path.insert(0, ROOT)
    from updater import pass_plan
    ids = pass_plan.ids_of(entries, name)
    if not ids:
        print(f"the {name} pass has no source: the registry cannot be right", file=sys.stderr)
        sys.exit(1)
else:
    ids = sorted({e["source_id"] for e in entries if e.get("run_location") == "local" and "paused" not in e})
print(",".join(ids))
