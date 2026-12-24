"""The list for `tools/selfhost/sweep_catalogue_dates.py plan --leave-out`: every series whose CSV is owed.

WHY. The sweep reads the dates of a series from its served CSV. A CSV that is owed is old, so its dates must not go into
the catalogue. This tool reads which CSVs are owed and writes one full public id (source:series) on each line:
  - each id of csv_retry_queue and of csv_desktop_owed;
  - each id of csv_no_numbers that has no published number now: the CSV that is served is an older one, and its
    catalogue row has a mark in place of the dates;
  - ALL catalogued ids of each source with a row in full_rederive_owed (such a row names a source, not an id).
Ids that the sweep never reads are not in the list, and no output says so.

  py tools/selfhost/owed_csv_ids.py --out F:\\...\\owed.txt

READ-ONLY on state.db and on the catalogue. Run it with the writers held, on the state.db of the last pull.
It writes FILE and then FILE.receipt.json (ids for each source, total, sha256 of FILE). A FILE without its receipt is not
finished. It writes over nothing. With no owed id it writes only the receipt: run `plan` without --leave-out.

--soo-done FOLD CSVS: leave the queue rows of imf_gfssoo_direct out of the list. FOLD is the receipt of its fold, CSVS the
receipt of all its CSVs. The tool records the sha256 of both; it does NOT judge them, a person does. A row of that source
in full_rederive_owed stops this tool, with or without the option: a person looks.

Exit codes: 0 done; 1 refused (the text says why).
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import hashlib
import json
import os
import pathlib
import sqlite3
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from core import catalog_path                                # noqa: E402
from tools.selfhost import sweep_catalogue_dates as sweep    # noqa: E402
from updater import config                                   # noqa: E402

SOO = "imf_gfssoo_direct"
QUEUES = ("csv_retry_queue", "csv_desktop_owed")
MARKED = "csv_no_numbers"


def _state(path: str) -> tuple:
    """({queue: [(series_id, source_id)]}, [source_id of full_rederive_owed]), all from one moment of the file."""
    if not os.path.isfile(path):
        raise SystemExit(f"REFUSING: no state at {path}")
    con = sqlite3.connect(pathlib.Path(path).resolve().as_uri() + "?mode=ro", uri=True,
                          timeout=60)  # plain-open: the updater's state.db, read-only
    try:
        con.execute("BEGIN")
        queues = {t: con.execute(f"SELECT series_id, source_id FROM {t}").fetchall() for t in QUEUES}
        queues[MARKED] = []
        if con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (MARKED,)).fetchone():
            queues[MARKED] = con.execute(f"SELECT series_id, source_id FROM {MARKED} WHERE word<>''").fetchall()
        return queues, [r[0] for r in con.execute("SELECT source_id FROM full_rederive_owed ORDER BY source_id")]
    except sqlite3.Error as e:
        raise SystemExit(f"REFUSING: the state {path} cannot be read ({e})") from None
    finally:
        con.close()


def _catalogued(cat, source: str) -> set:
    """Each catalogued id of the source: by its column and by the first part of the id. ';' is the next sign after ':'."""
    return {r[0] for r in cat.execute(
        "SELECT series_id FROM series WHERE source_id = ? "
        "UNION SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
        (source, source + ":", source + ";"))}


def collect(state: str, cat, soo_done: bool) -> tuple:
    """(set of ids, {what: {source: ids}})."""
    queues, full = _state(state)
    if SOO in full:
        raise SystemExit(f"REFUSING: {SOO} has a row in full_rederive_owed. A person looks at it first")
    readable = sweep._open_series()
    ids, counts = set(), {}
    for table, rows in queues.items():
        n = collections.Counter()
        for sid, source in rows:
            if not readable(f"{source}:") or not readable(str(sid)):
                continue
            if not all(str(sid).partition(":")):
                raise SystemExit(f"REFUSING: {table} has a row of {source} that is not a full public id (source:series)")
            if soo_done and SOO in (source, sid.partition(":")[0]):
                continue
            ids.add(sid)
            n[sid.partition(":")[0]] += 1
        counts[table] = dict(sorted(n.items()))
    counts["full_rederive_owed"] = {}
    for source in full:
        if not readable(f"{source}:"):
            continue
        got = {s for s in _catalogued(cat, source) if readable(s)}
        counts["full_rederive_owed"][source] = len(got)
        ids |= got
    return ids, counts


def _sha(path: str) -> str:
    try:
        with open(path, "rb") as fh:
            body = fh.read()
    except OSError as e:
        raise SystemExit(f"REFUSING: the receipt {path} cannot be read ({type(e).__name__})") from None
    if not body.strip():
        raise SystemExit(f"REFUSING: the receipt {path} is empty")
    return hashlib.sha256(body).hexdigest()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                 allow_abbrev=False)
    ap.add_argument("--out", required=True, metavar="FILE")
    ap.add_argument("--state", help="default: the state.db of this checkout")
    ap.add_argument("--catalog", help="a copy of the catalogue, before T0 only (default: the one of this process)")
    ap.add_argument("--soo-done", nargs=2, metavar=("FOLD", "CSVS"), help=f"leave the queue rows of {SOO} out of the list")
    a = ap.parse_args(argv)
    state, receipt = a.state or config.STATE_DB, a.out + ".receipt.json"
    for p in (a.out, receipt):
        if os.path.exists(p):
            raise SystemExit(f"REFUSING: {p} is already there")
    proofs = {p: _sha(p) for p in a.soo_done or ()}
    if a.soo_done and len(set(proofs.values())) != 2:
        raise SystemExit("REFUSING: --soo-done needs two different receipts")
    cat = catalog_path.connect_path(a.catalog or catalog_path.catalog_path(), write=False)
    try:
        ids, counts = collect(state, cat, bool(a.soo_done))
    finally:
        cat.close()
    sha = None
    if ids:
        with open(a.out, "x", encoding="utf-8", newline="\n") as fh:
            fh.writelines(s + "\n" for s in sorted(ids))
        back, sha = sweep._ids(a.out)                        # the reader of `plan`: it must see the same ids
        if back != ids:
            raise SystemExit(f"REFUSING: {a.out} does not read back as the ids that were written. Do not use it")
    st = os.stat(state)
    with open(receipt, "x", encoding="utf-8", newline="\n") as fh:
        json.dump({"utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                   "list": os.path.abspath(a.out) if ids else None, "sha256": sha, "ids": len(ids),
                   "sources": dict(sorted(collections.Counter(s.partition(":")[0] for s in ids).items())),
                   "rows": counts, "soo_done": proofs or None,
                   "state": {"path": os.path.abspath(state), "bytes": st.st_size, "mtime_ns": st.st_mtime_ns}},
                  fh, indent=1, ensure_ascii=False)
    for source, n in counts["full_rederive_owed"].items():
        if not n:
            print(f"LOOK: {source} is in full_rederive_owed and has no catalogued series")
    if ids:
        print(f"{len(ids)} ids, sha256 {sha}: sweep_catalogue_dates.py plan --leave-out {a.out}")
    else:
        print("NO OWED ID, no list written: run sweep_catalogue_dates.py plan WITHOUT --leave-out")
    return 0


if __name__ == "__main__":
    sys.exit(main())
