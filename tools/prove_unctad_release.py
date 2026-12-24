"""Write the FIRST release record of an unctad store that was built by hand, after proving which release it holds.

WHY (2026-12-24). unctad_biotrademerch, unctad_tradefoodcatbyproc and unctad_tradefoodprocbycat were built by
jobs/ingest_unctad_ds.py and tools/_merge_unctad_spills.py in August 2026. No pass of the updater has finished on them, so
no release is recorded, and each pass would walk the complete release again for no new value. A pass reads
<store>.release.json (updater/strategies/fetchers/_unctad.py, _proved_release) and is "no_change" when it names the
publisher's release. This tool writes that file once. After that a finished update writes it.

WHAT IS PROVED, all of it or nothing is written:
  1. the publisher's release NOW is --token (one keyless GET);
  2. the chunks on disk from which the store was built belong to that release: their token file names it, or it names the
     bare version (the old form) and the OLDEST chunk is more than a day younger than the release's lastUpdated
     (jobs/ingest_unctad_ds._spill_token_matches);
  3. the store holds, for EVERY measure of the release, exactly the number of rows that was written down when it was
     built (--expect, from the fetcher's docstring or the log of the build), and no other measure;
  4. the parquet did not change while it was read (its print before and after).
NOT PROVED: that each value is the publisher's (3 compares numbers of rows), and that the served CSVs are those of this
store (tools/probe_csv_freshness_r2.py and the CSV audits look at that).

    python tools/prove_unctad_release.py US.TradeFoodProcByCat --token "10003|2025-03-18T13:57:58" \\
        --expect M4023=85570215 --expect M0100=100446471 --expect M5066=73820788 --expect M5058=76900873
Add --apply to write the record. Exit 0 = proved (and written with --apply), 1 = not proved, nothing written.
"""
from __future__ import annotations

import argparse
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from jobs import ingest_unctad_ds as j                                    # noqa: E402
from updater import blob, config                                          # noqa: E402
from updater.strategies.fetchers import _unctad as U                      # noqa: E402

MEMORY, THREADS = "4GB", 4


def expected(items) -> dict:
    out = {}
    for s in items:
        m, eq, n = s.partition("=")
        n = n.replace(",", "").replace("_", "")
        if not (eq and m.startswith("M") and n.isdigit() and m not in out):
            raise SystemExit(f"--expect {s!r}: give each measure once, as M<code>=<rows>")
        out[m] = int(n)
    return out


def store_counts(path: str) -> tuple:
    """({measure: rows}, last obs_date) of the store, read in a stream."""
    import duckdb                                                         # noqa: PLC0415
    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit='{MEMORY}'")
        con.execute(f"SET threads={THREADS}")
        rows = con.execute("SELECT regexp_extract(series_key, '[^.|]+(\\|[^.]*)?$') AS m, count(*), max(obs_date) "
                           "FROM read_parquet(?) GROUP BY 1", [path]).fetchall()
    finally:
        con.close()
    counts = {}
    for m, n, _last in rows:
        m = m.split("|", 1)[0]
        counts[m] = counts.get(m, 0) + n
    return counts, max((r[2] for r in rows if r[2] is not None), default=None)


def problems(ds: str, token: str, expect: dict, path: str) -> tuple:
    """(what is not proved, last obs_date, the store's print)."""
    bad = []
    meta = j.report_metadata(ds)
    now = U._token(meta)
    if now != token:
        bad.append(f"the publisher's release is {now!r}, not {token!r}")
    want = {"M" + m for m in j.dataset_layout(meta)[4]}
    if set(expect) != want:
        bad.append(f"--expect names {sorted(expect)}, the release has the measures {sorted(want)}")
    spill = j._spill_dir(ds)
    try:
        with open(os.path.join(spill, "_token.txt"), encoding="utf-8") as fh:
            old = fh.read().strip()
    except OSError:
        old = None
    if not j._spill_token_matches(old, token, meta.get("version"), spill):
        bad.append(f"the chunks in {spill} are not shown to be of this release (their token: {old!r})")
    if j._oldest_spill_mtime(spill) is None:
        bad.append(f"there is no chunk in {spill}")
    if bad:
        return bad, None, None                                            # do not read a billion rows for nothing
    before = U._store_print(path)
    if before is None:
        return [f"the store {path} cannot be read"], None, None
    have, last = store_counts(path)
    for m in sorted(set(have) | set(expect)):
        if have.get(m, 0) != expect.get(m, 0):
            bad.append(f"{m}: the store has {have.get(m, 0):,} rows, {expect.get(m, 0):,} were written down")
    if U._store_print(path) != before:
        bad.append("the store changed while it was read")
    return bad, last, before


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                 allow_abbrev=False)
    ap.add_argument("ds", help="for example US.TradeFoodProcByCat")
    ap.add_argument("--token", required=True, help="version|lastUpdated of the release the store was built from")
    ap.add_argument("--expect", action="append", required=True, metavar="M<code>=<rows>")
    ap.add_argument("--apply", action="store_true", help="write the record (default: only say what is proved)")
    a = ap.parse_args(argv)
    if blob._r2_routed() is not None:
        raise SystemExit("AQUEDUCT_BACKEND=r2: this tool reads the store on this computer, so it runs after T0 only")
    source = j.source_id_for(a.ds)
    path = os.path.join(config.source_dir(source), f"{source}.parquet")
    if U._proved_release(path) is not None:
        print(f"{source}: the store has a valid release record already; nothing to do")
        return 0
    expect = expected(a.expect)
    bad, last, seen = problems(a.ds, a.token, expect, path)
    for b in bad:
        print(f"NOT PROVED: {b}")
    if bad:
        print("nothing written")
        return 1
    print(f"PROVED: {path} holds release {a.token}: {sum(expect.values()):,} rows in {len(expect)} measure(s), "
          f"last period {last}")
    if not a.apply:
        print("dry run: nothing written (--apply writes the record)")
        return 0
    U._save_release(path, a.ds, a.token, source, last_obs=last, store_print=seen, proof="tools/prove_unctad_release.py: rows of each "
                    "measure as written down at the build, chunks of this release")
    got = U._proved_release(path)
    if got is None or got["token"] != a.token or got["store"] != seen:
        print("NOT WRITTEN as it must be: the record does not read back")
        return 1
    print(f"record written: {U._release_path(path)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
