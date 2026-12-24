"""Catalogue cepii_baci's pair-grain series with real titles and the licence gate first.

One row per BACI:tv/tq:<EXP>:<IMP> series in the pairs projection, titled from the publisher's
OWN country names (country_codes_*.csv inside the vintage zip), with per-series start/end
computed from the projection. The product dimension is aggregated away and every title says so
— a derived total presented as native grain would misrepresent the data.

LICENCE GATE BEFORE ANYTHING (etalab-2.0): the licence requires "the date of the last update of
the data is mentioned when known". CEPII states that date on its product page, for the release that the page
shows. The credit line and the citation come from texts(): the release that the STORE proves, and that date with the day
on which we read it. R136: never drop a known date, never invent one. So only a NEW release without a stated date gets a text
with the release only; when the catalogue holds a date for the same release, nothing is written.
After T0 the pass that loads a release calls write_texts(), and later passes try again while it is owed. The TITLES name the
release too, and this tool writes them: a person runs --vintage after a new release (the daily mail says so).

    python tools/catalog_cepii_baci.py --vintage V202601 [--apply]     # every row: titles, dates, texts
    python tools/catalog_cepii_baci.py --texts-only [--apply]          # the credit line and the citation only (after T0)

--apply writes; without it, a dry run prints what would happen and changes nothing.
"""
from __future__ import annotations

import argparse
import contextlib
import csv
import io
import json
import os
import sqlite3
import sys
import zipfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import catalog_path  # noqa: E402 - the one catalogue resolver (plan step 1)
from core import cutover  # noqa: E402 - next_steps: the closing NEXT line after T0

SOURCE = "cepii_baci"
LIC = "etalab-2.0"
MEASURE = {"tv": ("Total trade value", "1000 current USD"),
           "tq": ("Total trade quantity", "metric tons")}


def country_names(zip_path: str) -> dict[str, str]:
    """ISO3 -> display name, from the vintage's own country_codes csv."""
    with zipfile.ZipFile(zip_path) as z:
        name = [n for n in z.namelist() if "country_codes" in n.lower()][0]
        with z.open(name) as f:
            rows = list(csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")))
    return {r["country_iso3"].strip(): r["country_name"].strip()
            for r in rows if r.get("country_iso3")}


def texts(facts: dict) -> dict:
    """The credit line and the metadata keys, from updater.strategies.fetchers.cepii_baci.release_facts()."""
    ver, stated = facts["release"], facts["stated"]
    lic = "Licence Ouverte / Open Licence 2.0 (Etalab)"
    date = f"last update stated by CEPII: {stated} (read on {facts['read_on']})" if stated else None
    return {
        "attribution": f"Source: CEPII, BACI database, version {ver}, {lic}" + (f"; {date}." if date else "."),
        "metadata": {
            "citation_short": "CEPII, BACI database.",
            "citation_long": ("Gaulier, G. and Zignago, S. (2010) BACI: International Trade Database at the Product-Level. The "
                              f"1994-2007 Version. CEPII Working Paper, N°2010-23. Data: CEPII, BACI, version {ver}, {lic}"
                              + (f", {date}" if date else "") +
                              "; summed over the HS6 products to country-pair totals by the Elkassabgi Data Library."),
            "dataset_version": ver,
            "last_update": stated,                          # None: the key is left out
        },
    }


class DateKept(RuntimeError):
    """The page gives no date, and the catalogue holds one (`date`) for the same release: the old text stays, and it is right."""
    def __init__(self, release: str, date: str):
        super().__init__(f"CEPII's page gives no usable date, and the catalogue holds one for {release} ({date}): nothing is written")
        self.date = date


def refuse_to_lose_a_date(facts: dict, metadata) -> None:
    """R136: a date that the catalogue holds for this release stays, when CEPII's page gives none today."""
    if facts["stated"]:
        return
    for text in metadata:
        meta = json.loads(text) if text else {}
        if meta.get("dataset_version") == facts["release"] and meta.get("last_update"):
            raise DateKept(facts["release"], meta["last_update"])


def write_texts(facts: dict, *, apply: bool = True) -> dict:
    """The credit line of the source and the texts in the metadata of every series, in ONE transaction, only where they differ.
    Returns the counts. Titles are not changed: a title also lives in the search index, so main() writes it."""
    want = texts(facts)
    with catalog_path.write_session() if apply else contextlib.nullcontext():
        con = catalog_path.connect(write=apply, timeout=120.0)
        con.isolation_level = None                          # the transaction is ours, not the module's
        try:
            if apply:
                con.execute("BEGIN IMMEDIATE")
            src = con.execute("SELECT attribution FROM source WHERE source_id=?", (SOURCE,)).fetchone()
            kinds = con.execute("SELECT metadata, COUNT(*) FROM series WHERE source_id=? GROUP BY metadata", (SOURCE,)).fetchall()
            if src is None or not kinds:
                raise RuntimeError(f"{SOURCE} has no source row or no series in the catalogue")
            refuse_to_lose_a_date(facts, [m for m, _n in kinds])
            n_src, n_series = int(src[0] != want["attribution"]), 0
            if apply and n_src:
                con.execute("UPDATE source SET attribution=? WHERE source_id=?", (want["attribution"], SOURCE))
            for old, n in kinds:
                meta = json.loads(old)                      # NULL or not JSON: an error, never a silent new object
                new = {k: v for k, v in {**meta, **want["metadata"]}.items() if k not in want["metadata"] or v is not None}
                if new == meta:
                    continue
                n_series += n
                if apply:
                    got = con.execute("UPDATE series SET metadata=? WHERE source_id=? AND metadata=?",
                                      (json.dumps(new, ensure_ascii=False), SOURCE, old)).rowcount
                    if got != n:
                        raise RuntimeError(f"{got:,} rows changed, {n:,} counted")
            titles = con.execute("SELECT COUNT(*) FROM series WHERE source_id=? AND title NOT LIKE ?",
                                 (SOURCE, f"%BACI HS96 {facts['release']}")).fetchone()[0]
            if apply:
                con.execute("COMMIT")
        except BaseException:
            if con.in_transaction:
                con.execute("ROLLBACK")
            raise
        finally:
            con.close()
    total = sum(n for _m, n in kinds)
    print(f"[{SOURCE}] texts for {facts['release']}: {n_src} source row and {n_series:,} of {total:,} series "
          f"{'written' if apply else 'would change'}", flush=True)
    if titles:
        print(f"[{SOURCE}] WARNING: {titles:,} titles do not name {facts['release']}: run tools/catalog_cepii_baci.py --vintage "
              f"{facts['release']} --apply", flush=True)
    return {"source": n_src, "series": n_series, "total": total, "titles_of_another_release": titles}


def texts_only(apply: bool) -> int:
    from updater import config
    from updater.strategies.fetchers.cepii_baci import record_texts, release_facts
    if apply and not cutover.is_cut_over():
        print("refusing --apply: before T0 users see D1, and a local change would be a held cell of the T0 reconcile")
        return 1
    facts = release_facts(config.source_dir(SOURCE), record=apply)
    if facts is None:
        print("the store does not prove its release (projection and country codes) - refusing; nothing is written")
        return 1
    if not facts["stated"]:
        print(f"CEPII's page gives no usable date for {facts['release']} - refusing; nothing is written")
        return 1
    want = texts(facts)
    print(f"attribution: {want['attribution']}\ncitation: {want['metadata']['citation_long']}")
    done = write_texts(facts, apply=apply)
    if apply:
        record_texts(config.source_dir(SOURCE), ok=True, titles=done["titles_of_another_release"])
    else:
        print("(dry run — pass --apply to write)")
    return 0


def main() -> int:
    if cutover.is_cut_over():
        # AFTER T0 it writes the LIVE build from THIS checkout's store, which is the store only in the live
        # checkout - a worktree's is scratch (R1249: a worktree run replaced live catalogue rows)
        from updater import blob                                     # noqa: PLC0415
        blob.refuse_unless_live_checkout("catalog_cepii_baci (after T0 it writes the live catalogue from this checkout's store)")
    ap = argparse.ArgumentParser(allow_abbrev=False)
    ap.add_argument("--vintage", help="publisher V-string, e.g. V202601")
    ap.add_argument("--texts-only", action="store_true", help="only the credit line and the citation")
    ap.add_argument("--zip", default=None,
                    help="default: data/raw/cepii_baci/<--vintage>/HS96.zip (release-keyed cache)")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    if a.texts_only:
        return texts_only(a.apply)
    if not a.vintage:
        ap.error("--vintage is required")

    if not cutover.is_cut_over():            # after T0 the store is this computer's, and the R2 client refuses
        os.environ.setdefault("AQUEDUCT_BACKEND", "r2")
    from updater import blob, config
    from updater.strategies.fetchers.cepii_baci import PAIRS_BASENAME

    con = catalog_path.connect(write=True, timeout=120.0)
    con.execute("PRAGMA busy_timeout = 120000")

    # --- licence gate FIRST -----------------------------------------------------------
    lic = con.execute("select reservable, name from license where license_id=?",
                      (LIC,)).fetchone()
    if not lic:
        print(f"licence {LIC!r} not in the catalogue — refusing to create rows")
        return 1
    if not lic[0]:
        print(f"licence {LIC!r} is NOT reservable ({lic[1]}) — a catalogue row is an offer "
              f"to serve; refusing")
        return 1
    print(f"licence {LIC}: reservable=1  ok")

    ver = a.vintage

    # The store records which release it holds (jobs/ingest_cepii_baci.py, 2026-11-19); a title
    # naming a release the store does not hold would misstate every row.
    # The titles describe the PAIRS projection, so the projection's own sidecar and the country
    # codes it was mapped with must both name --vintage. Absent = unknown = refuse (fail closed).
    from updater.strategies.fetchers.cepii_baci import CODES_SIDECAR, _pairs_release, record_texts, release_facts
    sdir = config.source_dir(SOURCE)
    held = _pairs_release(sdir)
    try:
        with open(os.path.join(sdir, CODES_SIDECAR), encoding="utf-8") as fh:
            codes_rel = json.load(fh).get("release")
    except (OSError, ValueError):
        codes_rel = None
    if held != ver or codes_rel != ver:
        print(f"the pairs projection is {held!r} and its country codes {codes_rel!r}, not "
              f"--vintage {ver} - refusing (run the fetcher for {ver} first)")
        return 1
    facts = release_facts(sdir, record=a.apply)
    if facts is None:
        print("the store does not prove its release - refusing")
        return 1
    refuse_to_lose_a_date(facts, [r[0] for r in con.execute("SELECT DISTINCT metadata FROM series WHERE source_id=?", (SOURCE,))])
    want = texts(facts)
    print(f"credit line: {want['attribution']}")
    zip_path = a.zip or os.path.join(ROOT, "data", "raw", "cepii_baci", ver, "HS96.zip")
    names = country_names(zip_path)
    print(f"country names: {len(names)}")

    # --- per-series coverage from the projection --------------------------------------
    store = os.path.join(config.source_dir(SOURCE), PAIRS_BASENAME)
    tbl = blob.read_table(store, columns=["series_key", "obs_date"])
    print(f"projection rows: {tbl.num_rows:,}")
    span: dict[str, list] = {}
    for k, d in zip(tbl.column("series_key").to_pylist(),
                    tbl.column("obs_date").to_pylist()):
        iso = d.isoformat()
        cur = span.get(k)
        if cur is None:
            span[k] = [iso, iso]
        else:
            if iso < cur[0]:
                cur[0] = iso
            if iso > cur[1]:
                cur[1] = iso
    print(f"series: {len(span):,}")

    meta = json.dumps({
        **{k: v for k, v in want["metadata"].items() if v is not None},
        "description_processing": ("Country-pair totals derived from BACI HS96 by summing "
                                   "value (1000 current USD) and quantity (metric tons) over "
                                   "all HS6 products per exporter-importer-year. NOT BACI's "
                                   "native product-level grain."),
    }, ensure_ascii=False)

    rows, unnamed = [], 0
    for key, (start, end) in sorted(span.items()):
        # key = BACI:tv:EXP:IMP
        _, m, exp, imp = key.split(":")
        mname, unit = MEASURE[m]
        en = names.get(exp)
        iname = names.get(imp)
        if not en or not iname:
            unnamed += 1
            en, iname = en or exp, iname or imp
        title = (f"{mname} — {en} ({exp}) → {iname} ({imp}) — annual, {unit}, "
                 f"all HS6 products aggregated — BACI HS96 {ver}")
        rows.append((f"{SOURCE}:{key}", SOURCE, title, "A", unit, f"{exp}→{imp}", None,
                     LIC, start, end, meta))
    print(f"rows to write: {len(rows):,}   pairs lacking a publisher name: {unnamed}")
    for r in rows[:2] + rows[-1:]:
        print(f"   {r[0]}\n      {r[2][:120]}   {r[8]}..{r[9]}")

    if not a.apply:
        print("\n(dry run — pass --apply to write)")
        return 0

    con.execute(
        "INSERT INTO source(source_id,name,homepage,license_id,attribution,terms_url) VALUES(?,?,?,?,?,?) "
        "ON CONFLICT(source_id) DO UPDATE SET name=excluded.name, homepage=excluded.homepage, "
        "license_id=excluded.license_id, attribution=excluded.attribution, terms_url=excluded.terms_url",
        (SOURCE, "CEPII — BACI: International Trade Database (country-pair totals)",
         "https://www.cepii.fr/CEPII/en/bdd_modele/bdd_modele_item.asp?id=37", LIC,
         want["attribution"],
         "https://www.cepii.fr/CEPII/en/bdd_modele/bdd_modele_item.asp?id=37"))
    con.executemany(
        """INSERT INTO series
           (series_id,source_id,title,frequency,unit,geography,category,license_id,
            start_date,end_date,metadata) VALUES(?,?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(series_id) DO UPDATE SET title=excluded.title, frequency=excluded.frequency, unit=excluded.unit,
            geography=excluded.geography, category=excluded.category, license_id=excluded.license_id,
            start_date=excluded.start_date, end_date=excluded.end_date, metadata=excluded.metadata""", rows)   # keeps last_updated
    other = con.execute("SELECT COUNT(*) FROM series WHERE source_id=? AND title NOT LIKE ?",
                        (SOURCE, f"%BACI HS96 {ver}")).fetchone()[0]
    con.commit()
    record_texts(sdir, ok=True, titles=other)
    n = con.execute("select count(*) from series where source_id=?", (SOURCE,)).fetchone()[0]
    print(f"\nwritten: {n:,} catalogue rows for {SOURCE}")
    try:
        con.execute("INSERT INTO series_fts(series_fts) VALUES('rebuild')")
        con.commit()
        print("series_fts rebuilt")
    except sqlite3.Error as e:
        print(f"series_fts rebuild skipped: {e}")
    print("\n" + cutover.next_steps(
        "NEXT (per the skill's serving pipeline): derive CSVs (tools/derive_csv_bulk.py "
        "--source cepii_baci --verify 300), verify_source_served, refresh_r2_catalog, "
        "sync_catalog_d1 --source cepii_baci, util.ts, worker deploy (tools/selfhost/deploy_edge.sh), "
        "live /v1/sources."))
    return 0


if __name__ == "__main__":
    with catalog_path.write_session():   # after T0: the single-writer lock
        sys.exit(main())
