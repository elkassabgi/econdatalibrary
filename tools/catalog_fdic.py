"""Catalogue fdic at SERIES grain — 298,869 bank×metric series (owner serve decision 2026-08-17).

Grain measured over the full store with duckdb: financials.parquet holds
19,918,427 rows / 298,869 distinct series_keys of form ``CERT=<n>:<METRIC>``
(23,017 banks x 13 RIS metrics). The four sibling parquets are relational
reference tables (institutions/history/failures/summary), not series — the
resolver reads financials.parquet only (see _resolve.py fdic branch).

Titles join institutions.parquet (NAME, CITY, STALP by CERT) with the official
FDIC RIS metric names below; unmapped metric codes FAIL LOUDLY rather than
shipping an opaque title. Units: FDIC reports dollar amounts in thousands of
US dollars. Exact gate: keys scanned == rows inserted == rows counted.

NAMES (2026-12-24): until then no title had one. The table held an empty INSTNAME, and the stored CERT is a decimal
("11446.0"), so the join as text found no bank. Now CERT is joined as a whole number. A bank that is not in FDIC's list
(236 of 24,070 on that day) keeps the title and the state that it has in the catalogue; one that has none there stops the
tool before it writes. The name is the present name in FDIC's list, for a closed bank its last one: it also stands on
quarters in which the bank had another name.
"""
import os
import sys

import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import catalog_path  # noqa: E402 - the one catalogue resolver (plan step 1)
FIN = os.path.join(ROOT, "data", "clean_full", "fdic", "financials.parquet").replace("\\", "/")
INST = os.path.join(ROOT, "data", "clean_full", "fdic", "institutions.parquet").replace("\\", "/")

# Official FDIC RIS variable names (BankFind Suite financials definitions).
METRIC = {
    "ASSET": "Total assets",
    "DEP": "Total deposits",
    "EQ": "Total equity capital",
    "NETINC": "Net income",
    "LNLSNET": "Net loans and leases",
    "INTINC": "Total interest income",
    "EINTEXP": "Total interest expense",
    "NONII": "Total noninterest income",
    "NONIX": "Total noninterest expense",
    "LNATRES": "Allowance for loan and lease losses",
    "NCLNLS": "Noncurrent loans and leases",
    "SC": "Total securities",
    "ORE": "Other real estate owned",
}


def bank_names(con, inst: str) -> dict:
    """{cert as text: (name, city, state code, state)} from institutions.parquet; {} when the file is of the time before NAME was stored."""
    cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM '{inst}'").fetchall()}
    if not {"NAME", "STNAME"} <= cols:
        return {}
    return {str(c): tuple(r) for c, *r in con.execute(
        f"SELECT CAST(CERT AS BIGINT), ANY_VALUE(NAME), ANY_VALUE(CITY), ANY_VALUE(STALP), ANY_VALUE(STNAME) FROM '{inst}' "
        f"WHERE NAME IS NOT NULL AND NAME <> '' GROUP BY 1").fetchall()}


def title_of(metric: str, cert: str, names: dict) -> str:
    return f"{', '.join(x for x in names[cert][:3] if x)} (FDIC CERT {cert}): {METRIC[metric]}"


def main() -> int:
    con = duckdb.connect()
    rows = con.execute(f"""
        SELECT f.series_key,
               regexp_extract(f.series_key, '^CERT=([0-9]+)', 1) AS cert,
               regexp_extract(f.series_key, ':([A-Z0-9_]+)$', 1) AS metric,
               MIN(f.obs_date) AS start_date, MAX(f.obs_date) AS end_date
        FROM '{FIN}' f GROUP BY 1, 2, 3
    """).fetchall()
    names = bank_names(con, INST)
    unmapped = sorted({m for _, _, m, _, _ in rows if m not in METRIC})
    if unmapped:
        print(f"FATAL: unmapped metric codes {unmapped} — extend METRIC, never ship opaque titles")
        return 1

    db = catalog_path.connect(write=True, timeout=7200)
    db.execute("PRAGMA busy_timeout=7200000")
    # {series_id: (title, state)} of the rows that already have a name: "... (FDIC CERT 11446): Total assets"
    named = {i: (t, g) for i, t, g in db.execute(
        "SELECT series_id, title, geography FROM series WHERE source_id='fdic' AND title LIKE '%(FDIC CERT %): %'")}
    missing = sorted({c for k, c, _, _, _ in rows if c not in names and f"fdic:{k}" not in named})
    if missing:
        print(f"FATAL: {len(missing):,} banks have a name neither in institutions.parquet nor in the catalogue, first CERT "
              f"{missing[:5]} - nothing is written; load the list again (jobs/ingest_fdic.py), never ship a title without a name")
        return 1
    ins = 0
    batch = []
    for key, cert, metric, d0, d1 in rows:
        title, state = (title_of(metric, cert, names), names[cert][3]) if cert in names else named[f"fdic:{key}"]
        batch.append((f"fdic:{key}", "fdic", title, "quarterly",
                      "thousands of US dollars", state, "us-public-domain", str(d0), str(d1)))
        if len(batch) >= 5000:
            db.executemany(
                "INSERT OR REPLACE INTO series (series_id, source_id, title, frequency, unit, "
                "geography, license_id, start_date, end_date) VALUES (?,?,?,?,?,?,?,?,?)", batch)
            ins += len(batch)
            batch = []
    if batch:
        db.executemany(
            "INSERT OR REPLACE INTO series (series_id, source_id, title, frequency, unit, "
            "geography, license_id, start_date, end_date) VALUES (?,?,?,?,?,?,?,?,?)", batch)
        ins += len(batch)
    db.commit()
    total = db.execute("SELECT COUNT(*) FROM series WHERE source_id='fdic'").fetchone()[0]
    print(f"keys={len(rows):,} inserted={ins:,} total={total:,}")
    if not (len(rows) == ins == total):
        print("GATE FAILED — counts must be identical")
        return 1
    print("gate EXACT")
    return 0


if __name__ == "__main__":
    with catalog_path.write_session():   # after T0: the single-writer lock
        sys.exit(main())
