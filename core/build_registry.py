"""RETIRED - core/build_registry.py refuses to run, before and after T0 (T0 plan ruling w5, build item B34).

It was the Stage 0 registry seeder: it ran `DELETE FROM license` and re-seeded the WHOLE licence table, and
upserted every source row, from configs/sources.yaml plus a hard-coded list of extra licence rows. The
catalogue is not reproducible from those inputs (ledger R20: Stage 0b and later reviewed tools wrote licence
rows straight to the database), so one run would put back licence rows that were removed on purpose and drop
every row written since. "Never run" holds for good, not only until T0.

What is left: main() refuses with a clear message and a non-zero exit, and it touches nothing first - no file,
no catalogue, no sidecar. The seeding table is gone; licence rows change only through a reviewed tool that
names the rows it writes. discover() is kept because it only READS - it lists data/clean_full/, reads
catalog/catalog.json and merges a parsed sources.yaml mapping that its caller passes in - and
tests/test_public_text_guard.py pins one of its rules; nothing calls it at run time.

Run: python core/build_registry.py   ->  refused, exit status 3.
"""
from __future__ import annotations
import json, os, sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CLEAN = os.path.join(ROOT, "data", "clean_full")
CATJSON = os.path.join(ROOT, "catalog", "catalog.json")

EXIT_REFUSED = 3
REFUSAL = (
    "REFUSED: core/build_registry.py is a RETIRED legacy seeder and never runs (T0 plan ruling w5). It deleted "
    "and re-seeded the whole licence table from configs/sources.yaml, which is not the catalogue's source of "
    "truth (ledger R20): a run would restore licence rows that were removed on purpose and drop every row "
    "written since. Nothing was read or written. Change licence rows only through a reviewed tool that names "
    "the rows it writes.")


def discover(yml: dict) -> dict[str, dict]:
    """Union of on-disk source dirs + catalog.json + sources.yaml, merged. READ-ONLY."""
    srcs: dict[str, dict] = {}
    # coverage = on-disk dirs
    if os.path.isdir(CLEAN):
        for e in os.scandir(CLEAN):
            if e.is_dir() and not e.name.startswith("_"):
                srcs[e.name] = {"id": e.name, "name": e.name.replace("_", " ").title(), "on_disk": True}
    # names/descriptions from catalog.json
    if os.path.exists(CATJSON):
        for s in json.load(open(CATJSON, encoding="utf-8")).get("sources", []):
            d = srcs.setdefault(s["id"], {"id": s["id"]})
            d["name"] = s.get("name") or d.get("name") or s["id"]
            # NOT the sidecar `description`: it is crawler documentation (repo paths, checkpoint
            # files, line numbers) for 91 of its 102 sources, never a public description
            # (2026-11-18, the same defect gen_site.py published on every dataset page).
            d["description"] = None
            d["access"] = s.get("access")
            d["catalogued"] = True
    # AUTHORITATIVE license/attribution/homepage from sources.yaml
    for sid, s in (yml.get("sources") or {}).items():
        if not isinstance(s, dict):
            continue
        d = srcs.setdefault(sid, {"id": sid})
        d["name"] = s.get("name") or d.get("name") or sid
        d["license_id"] = s.get("license")
        d["attribution"] = s.get("attribution")
        d["homepage"] = s.get("homepage")
        d["terms_url"] = s.get("terms_url") or s.get("homepage")
        d["yaml_listed"] = True
    return srcs


def main(argv: list[str] | None = None) -> int:
    """Refuse. Prints the reason to stderr and returns EXIT_REFUSED; reads and writes nothing."""
    print(REFUSAL, file=sys.stderr)
    return EXIT_REFUSED


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
