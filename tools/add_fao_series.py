"""Catalogue rows for the FAO series in which published ones go on, where the public catalogue does not have them.

WHY (2026-12-24). fao_ic and fao_gf publish a fixed set of ids (`restrict_to_published`), so a series that FAO starts under new codes is
never added, and the old one stands still beside it. The new codes stand in updater/strategies/fetchers/_faostat_maps/<source>.json,
"successors". This tool takes every series of FAO's file of today with those new codes and makes the missing catalogue rows. It changes no
row that exists. The numbers come with the next run of the loader, which then has the new ids in its set.

  python tools/add_fao_series.py SOURCE --plan FILE                     reads FAO's file and the catalogue, writes the list
  python tools/add_fao_series.py SOURCE --plan FILE --sha256 S --apply  inserts the rows of that list and no others

Title: "<Element>, <Item> - <Area>", the form of the rows that exist. Unit: FAO's own, when all rows of the series have the same one.
Licence: that of the source's rows, which must all have the same one."""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import sys
import zipfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core import catalog_path  # noqa: E402
from core import cutover  # noqa: E402
from updater.strategies.fetchers import _faostat  # noqa: E402

FIELDS = ("series_id", "source_id", "title", "frequency", "unit", "geography", "category", "license_id", "start_date", "end_date",
          "last_updated", "metadata")


def series_of_the_file(cfg: dict) -> tuple[str, dict]:
    """(the date of FAO's file, {key: {"title","unit","first","last"}}) for the series with the new codes of a rule of this source."""
    rules = [r for r in cfg.get("successors") or [] if not r.get("source")]
    if not rules:
        raise SystemExit("REFUSED: the map of this source has no successors in the source itself")
    e = _faostat._entry(cfg["code"])
    z = zipfile.ZipFile(io.BytesIO(_faostat._get(e["FileLocation"])))
    member = next(n for n in z.namelist() if n.lower().endswith("(normalized).csv"))
    out: dict = {}
    for row in csv.DictReader(io.StringIO(z.read(member).decode("utf-8-sig"))):
        row = {k: (v or "").strip() for k, v in row.items() if k}
        if not row["Value"] or any(row[c] != w for c, w in (cfg.get("row_filters") or {}).items()):
            continue
        # the new codes, and every other code of the rule as it was
        if not any(all(row[c] == x for c, x in {**r["from"], **r["to"]}.items()) for r in rules):
            continue
        year = int((row.get("Year Code") or row["Year"])[:4])
        s = out.setdefault(f"{cfg['key_prefix']}:" + ".".join(row[c] for c in cfg["key_columns"]),
                           {"title": f"{row['Element']}, {row['Item']} - {row['Area']}", "units": set(), "first": year, "last": year})
        s["units"].add(row.get("Unit", ""))
        s["first"], s["last"] = min(s["first"], year), max(s["last"], year)
    return str(e["DateUpdate"])[:10], out


def plan(source: str) -> dict:
    cfg = _faostat.load(source)
    if cfg.get("date_convention", "start") != "start":
        raise SystemExit("REFUSED: this source does not date a year by its first day")
    file, found = series_of_the_file(cfg)
    con = catalog_path.connect()
    try:
        have = {r[0]: r[1] for r in con.execute("SELECT series_id, license_id FROM series WHERE source_id=?", (source,))}
    finally:
        con.close()
    licences = set(have.values())
    if len(licences) != 1 or None in licences:
        raise SystemExit(f"REFUSED: the rows of {source} have {len(licences)} licences, not one")
    rows = [dict(zip(FIELDS, (f"{source}:{k}", source, s["title"], None, next(iter(s["units"])) or None if len(s["units"]) == 1 else None,
                              None, None, *licences, f"{s['first']}-01-01", f"{s['last']}-01-01", None, "{}")))
            for k, s in sorted(found.items()) if f"{source}:{k}" not in have]
    return {"source": source, "file": file, "in_the_catalogue": len(have), "with_the_new_codes": len(found), "rows": rows}


def apply(doc: dict) -> int:
    """All rows or none. An id that is there by now, or a catalogue that is not the one of the plan, stops it."""
    source, rows = doc["source"], doc["rows"]
    con = catalog_path.connect(write=True)
    try:
        n, = con.execute("SELECT COUNT(*) FROM series WHERE source_id=?", (source,)).fetchone()
        if n != doc["in_the_catalogue"]:
            raise SystemExit(f"REFUSED: {source} has {n} rows now, {doc['in_the_catalogue']} when the plan was made. Make a new plan.")
        with con:                                                   # one transaction
            con.executemany(f"INSERT INTO series ({','.join(FIELDS)}) VALUES ({','.join('?' * len(FIELDS))})",
                            [tuple(r[f] for f in FIELDS) for r in rows])
            # FTS5 has no unique key, and no index on series_id: each statement reads the whole search table, so it is ONE
            con.execute("DELETE FROM series_fts WHERE series_id IN (SELECT value FROM json_each(?))", (json.dumps([r["series_id"] for r in rows]),))
            con.executemany("INSERT INTO series_fts(series_id,title,geography) VALUES (?,?,?)", [(r["series_id"], r["title"], None) for r in rows])
    finally:
        con.close()
    return len(rows)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0], allow_abbrev=False)
    ap.add_argument("source")
    ap.add_argument("--plan", required=True)
    ap.add_argument("--sha256")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    if not a.apply:
        doc = plan(a.source)
        raw = json.dumps(doc, ensure_ascii=False, indent=1).encode("utf-8")
        with open(a.plan, "xb") as fh:                              # never over an older plan
            fh.write(raw)
        for r in doc["rows"][:3]:
            print(f"  {r['series_id']}  {r['title']}  [{r['unit']}]  {r['start_date'][:4]}-{r['end_date'][:4]}")
        print(f"{a.source}: FAO's file of {doc['file']} has {doc['with_the_new_codes']:,} series with the new codes, "
              f"{len(doc['rows']):,} of them have no catalogue row. sha256 {hashlib.sha256(raw).hexdigest()}")
        return 0
    raw = open(a.plan, "rb").read()
    if hashlib.sha256(raw).hexdigest() != a.sha256:
        raise SystemExit("REFUSED: the plan is not the one with this sha256")
    doc = json.loads(raw)
    if doc["source"] != a.source:
        raise SystemExit("REFUSED: the plan is for another source")
    n = apply(doc)
    ids = a.plan + ".ids"
    with open(ids, "w", encoding="utf-8", newline="\n") as fh:
        fh.writelines(r["series_id"] + "\n" for r in doc["rows"])
    print(f"{a.source}: {n:,} rows inserted. {ids}")
    print(cutover.next_steps(f"NEXT: python core/sync_catalog_d1.py --ids-file {ids} --keep-pending ; "
                             f"python tools/refresh_r2_catalog.py <stamp> ; then a forced run of {a.source}, which brings the numbers and the CSVs"))
    return 0


if __name__ == "__main__":
    if "--apply" in sys.argv[1:]:
        with catalog_path.write_session():   # after T0: the single-writer lock
            sys.exit(main())
    sys.exit(main())                         # a plan reads only
