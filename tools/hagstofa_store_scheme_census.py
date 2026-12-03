#!/usr/bin/env python3
"""hagstofa STORE-SIDE scheme census over LOCAL copies of the db parquets (PLAN_v2 step 1c; VERDICT 2 K1).

WHY. The scheme guard (hagstofa._guard_changed) holds ANY changed table whose stored rows hold a second key scheme -
catalogued or not - and a hold keeps the source `partial`. Step 1 measured schemes only on the 1,068 catalogued ids
(through their derived CSVs), so an uncatalogued mixed table could hold a pass unseen. This runs the fetcher's OWN
rule on the store itself: hagstofa._per_table_profile (the exact profile update() builds, every table cut by
_table_of) and hagstofa._second_key_scheme, over every table prefix in every given parquet.

LOCAL ONLY. It reads files, never R2 (it refuses unless AQUEDUCT_BACKEND is unset or 'local'), and writes only its
report. With --pin-txt, each file's md5 must equal the ETag the pin recorded (the file IS the pinned version).

Cross-checks:
  --s1 / --s2  the step-1 instruments' JSON (per_id -> {"derived": ...}); the catalogued tables this flags must
               equal each instrument's derived-flag set (expected 50 = 50 = 50). A disagreement is printed and makes
               the exit 1.
  --path P     a db-relative table path ('launogtekjur/.../LIF01126.px'): does the store hold rows for it? (K1: the
               "STORE-ONLY" label of step 1 was never measured.) Matched as the prefix's tail ':<path with :>'.

  python tools/hagstofa_store_scheme_census.py --store-dir <pin>/r2root/hagstofa --catalog-ids ids_all.txt \\
      --pin-txt <pin>/pin.txt --s1 scheme_pr.json --s2 scheme_indep.json --path a/b/LIF01126.px --out-dir <dir>
Exit 0: every check agrees; 1: a cross-check disagrees or a pinned md5 differs; 2: refused.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

DBS = ("Atvinnuvegir", "Efnahagur", "Ibuar", "Samfelag", "Umhverfi")


def _flagged_by_instrument(path: str) -> set:
    with open(path, encoding="utf-8") as fh:
        d = json.load(fh)
    if not d.get("controls_pass", False):
        raise SystemExit(f"REFUSED: {path} records controls_pass != true")
    return {cid for cid, v in (d.get("per_id") or {}).items() if (v or {}).get("derived")}


def census(store_dir: str, catalog_ids: set, H) -> list[dict]:
    rows = []
    for db in DBS:
        p = os.path.join(store_dir, f"{db}.parquet")
        if not os.path.exists(p):
            raise SystemExit(f"REFUSED: {p} is absent")
        codes: dict = {}
        tmax, schemes = H._per_table_profile(p, codes=codes)
        for pref in sorted(set(schemes) | set(codes)):
            prof = codes.get(pref)
            why = H._second_key_scheme(prof)
            rows.append({"db": db, "prefix": pref, "catalogued": f"hagstofa:{pref}" in catalog_ids,
                         "series": sum((prof or {}).get("names", {}).values()),
                         "rows": sum((schemes.get(pref) or {}).values()),
                         "schemes": len(schemes.get(pref) or {}),
                         "max_date": tmax.get(pref).isoformat() if tmax.get(pref) else "",
                         "quarantined": pref in H.QUARANTINE, "frozen": pref in H.FROZEN,
                         "second_scheme": why or ""})
    return rows


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0], allow_abbrev=False)
    ap.add_argument("--store-dir", required=True, help="a folder holding the five <db>.parquet files")
    ap.add_argument("--catalog-ids", required=True, help="one catalogued hagstofa id per line")
    ap.add_argument("--pin-txt", default=None, help="pin.txt: '<db> <etag> <size> <lastmodified> OK' per line")
    ap.add_argument("--s1", default=None)
    ap.add_argument("--s2", default=None)
    ap.add_argument("--path", action="append", default=[], help="db-relative table path to look for (repeatable)")
    ap.add_argument("--out-dir", required=True)
    a = ap.parse_args(argv)
    backend = os.environ.get("AQUEDUCT_BACKEND", "local").strip().lower()
    if backend != "local":
        print(f"REFUSED: AQUEDUCT_BACKEND={backend!r}; this census reads local files only")
        return 2
    from updater.strategies.fetchers import hagstofa as H                # noqa: PLC0415
    bad = 0
    started = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[1c] started {started}; store {a.store_dir}; rule hagstofa._second_key_scheme from {H.__file__}")
    if a.pin_txt:
        with open(a.pin_txt, encoding="utf-8") as fh:
            pins = {ln.split()[0]: ln.split()[1] for ln in fh if ln.strip()}
        for db in DBS:
            with open(os.path.join(a.store_dir, f"{db}.parquet"), "rb") as fh:
                md5 = hashlib.md5(fh.read()).hexdigest()                 # noqa: S324 - compared with the R2 ETag
            ok = pins.get(db) == md5
            bad += not ok
            print(f"[1c] pin {db}: md5 {md5} {'==' if ok else '!='} pinned ETag {pins.get(db)}")
    with open(a.catalog_ids, encoding="utf-8") as fh:
        cat = {ln.strip() for ln in fh if ln.strip()}
    rows = census(a.store_dir, cat, H)
    os.makedirs(a.out_dir, exist_ok=True)
    tsv = os.path.join(a.out_dir, "scheme_census_1c.tsv")
    cols = ["db", "prefix", "catalogued", "series", "rows", "schemes", "max_date", "quarantined", "frozen",
            "second_scheme"]
    with open(tsv, "w", encoding="utf-8", newline="") as fh:
        fh.write("\t".join(cols) + "\n")
        for r in rows:
            fh.write("\t".join(str(r[c]) for c in cols) + "\n")
    flagged = [r for r in rows if r["second_scheme"]]
    f_cat = {f"hagstofa:{r['prefix']}" for r in flagged if r["catalogued"]}
    f_unc = [r for r in flagged if not r["catalogued"]]
    stored_cat = {f"hagstofa:{r['prefix']}" for r in rows if r["catalogued"]}
    print(f"[1c] tables in the store: {len(rows):,} ({sum(r['catalogued'] for r in rows):,} catalogued, "
          f"{sum(not r['catalogued'] for r in rows):,} not); catalogued ids with no stored row: "
          f"{len(cat - stored_cat):,}")
    print(f"[1c] SECOND KEY SCHEME (fetcher rule): {len(flagged):,} table(s): catalogued {len(f_cat):,}, "
          f"UNCATALOGUED {len(f_unc):,}")
    for r in f_unc:
        print(f"[1c]   UNCATALOGUED {r['prefix']}  series={r['series']} rows={r['rows']}  {r['second_scheme'][:160]}")
    for r in rows:
        if r["frozen"]:
            print(f"[1c] FROZEN entry {r['prefix']}: {'REFUSED at run time - ' + r['second_scheme'] if r['second_scheme'] else 'one scheme (admitted)'}")
    for name, path in (("S1", a.s1), ("S2", a.s2)):
        if not path:
            continue
        s = _flagged_by_instrument(path)
        same = s == f_cat
        bad += not same
        print(f"[1c] cross-check {name}: {len(s):,} flagged by {name}, {len(f_cat):,} by this census: "
              f"{'EQUAL' if same else 'DIFFER'}")
        for cid in sorted(s - f_cat)[:20]:
            print(f"[1c]   only {name}: {cid}")
        for cid in sorted(f_cat - s)[:20]:
            print(f"[1c]   only 1c:  {cid}")
    for p in a.path:
        tail = ":" + p.replace("/", ":")
        hits = [r for r in rows if r["prefix"].endswith(tail)]
        if not hits:
            print(f"[1c] PATH {p}: NO stored row (not in any of the five parquets)")
        for r in hits:
            print(f"[1c] PATH {p}: stored as {r['prefix']} - series={r['series']} rows={r['rows']} "
                  f"max={r['max_date']} catalogued={r['catalogued']} second_scheme={r['second_scheme'] or 'none'}")
    summary = {"started_utc": started, "store_dir": a.store_dir, "tables": len(rows),
               "catalogued_tables": sum(r["catalogued"] for r in rows), "flagged": len(flagged),
               "flagged_catalogued": sorted(f_cat), "flagged_uncatalogued": [r["prefix"] for r in f_unc],
               "paths": {p: [r["prefix"] for r in rows if r["prefix"].endswith(":" + p.replace("/", ":"))]
                         for p in a.path}, "disagreements_or_pin_mismatch": bad, "tsv": tsv}
    with open(os.path.join(a.out_dir, "scheme_census_1c.json"), "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=1, ensure_ascii=False)
    print(f"[1c] report {tsv}; summary {os.path.join(a.out_dir, 'scheme_census_1c.json')}; exit {1 if bad else 0}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
