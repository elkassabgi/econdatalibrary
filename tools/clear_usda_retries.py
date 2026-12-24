"""Clear usda csv_retry_queue rows whose served CSV is PROVEN current, byte for byte. Run BY HAND, never wired.

WHY (econ PR #346; csvq plan F4, 2026-12-03). 69,303 usda ids sit in csv_retry_queue. The per-id drain needs
about 200 h for them and would store them gzip (R1206). tools/derive_usda_tables.py rewrote every table on
2026-12-01, but nothing removes a queue row for that. This tool does, on proof. LastModified is not that proof:
the derive does not upload an object that already holds the right bytes, so 164 of 200 sampled objects kept a
stamp from August.

  python tools/clear_usda_retries.py --out F:\\...\\usda_clear.tsv            # report only
  python tools/clear_usda_retries.py --out F:\\...\\usda_clear.tsv --apply    # evidence, then pull, clear, push

THE EVIDENCE (taken before any state is touched; this process holds the usda_writer lock from here to exit):
  1. The live local store is what R2 holds: the five cubes verify, the part-key sets are equal and every part has
     R2's size and ETag (tools/usda_r2_stale_parts.py's own proof). Else refused.
  2. Every table is rendered in one sorted pass by the derive's own code (derive_usda_tables.iter_tables,
     _rows_csv) and only its md5 is kept.
  3. The served objects are LISTED (key -> ETag, about 72 requests). A table is
       equal     its ETag is the md5 of the rendered CSV: the object is exactly those plain bytes;
       differ    any other ETag (another CSV, or gzip or multipart at rest, which this does not judge);
       missing   no object;
     and a queued id the store has no table for is `no_table`.

--apply clears ONLY rows that are `equal` AND were enqueued BEFORE the evidence began, so a row a pass wrote
since then stands. All other rows stand too: a batch derive pays `differ` and `missing`. The order is the state
lifecycle's (R340, R529, R1102): guards; pull-state; the parts and the served ETags are read AGAIN and must not
have moved for the ids to clear; guards; delete; push-state (compare-and-swap: a raced writer refuses it, and the
local clear dies at the next pull). Refused after T0, on a live logs/local_heavy.lock, and whenever another state
writer may start inside the window (tools.derive_csv_bulk._writers_quiet).

R2 IS ONLY READ: the client refuses every operation but HeadObject and ListObjectsV2.

Exit codes: 0 report done, or cleared and pushed with nothing standing; 1 cleared and pushed, some rows stand;
2 refused (usage, cutover, evidence); 3 a writer guard refused; 4 pull-state failed; 5 the store or the served
objects moved; 6 push-state failed.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import os
import shutil
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "tools")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

SOURCE = "usda"
BUCKET = "econ-data"
MIN_TABLES = 60_000        # a render of fewer tables is not the usda store (71,244 on 2026-12-01)
EXIT_OK, EXIT_STAND, EXIT_REFUSED, EXIT_GUARD, EXIT_PULL, EXIT_MOVED, EXIT_PUSH = 0, 1, 2, 3, 4, 5, 6


class _ReadOnlyClient:
    """HeadObject and ListObjectsV2, nothing else: this tool cannot write to, delete from or GET from R2."""

    def __init__(self, s3):
        self._s3 = s3

    def head_object(self, **kw):
        return self._s3.head_object(**kw)

    def get_paginator(self, op):
        if op != "list_objects_v2":
            raise RuntimeError(f"clear_usda_retries only lists; {op} refused")
        return self._s3.get_paginator(op)

    def __getattr__(self, name):
        raise RuntimeError(f"clear_usda_retries is read-only on R2; {name} refused")


def store_not_proven() -> list:
    """Why the live local store is NOT proven to be what R2 holds; [] when it is."""
    from jobs import ingest_usda as J                                     # noqa: PLC0415
    from tools import usda_r2_stale_parts as P                            # noqa: PLC0415
    bad = [f"{g}: {why}" for g in J.SECTOR_FILES
           for ok, why, _n in [J.verify_dir(os.path.join(J.OUT, g))] if not ok]
    local, r2_parts, _other = P.key_sets()
    if not local or local != r2_parts:
        bad.append(f"part keys: {len(local - r2_parts)} not on R2, {len(r2_parts - local)} stale on R2, "
                   f"{len(local)} local")
    return bad or P.byte_mismatches(local)


def render_md5(files: list, memory_limit: str = "12GB") -> dict:
    """{series_id: md5 of the CSV the derive would store} for every table, in one pass."""
    import duckdb                                                         # noqa: PLC0415
    from core import duck_spill                                           # noqa: PLC0415
    from tools import derive_usda_tables as D                             # noqa: PLC0415
    spill = duck_spill.ensure_spill("clear_usda")
    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit='{memory_limit}'")
        con.execute(f"SET temp_directory='{spill}'")
        con.execute("SET preserve_insertion_order=false")
        return {sid: hashlib.md5(D._rows_csv(rows)).hexdigest()           # noqa: S324
                for sid, rows in D.iter_tables(con, files, {"dropped": 0, "empty": 0})}
    finally:
        con.close()
        shutil.rmtree(spill, ignore_errors=True)


def served_etags(s3) -> dict:
    """{key: ETag} of every served usda object."""
    from tools import derive_usda_tables as D                             # noqa: PLC0415
    prefix = D.csv_key("series", SOURCE + ":")[:-len(".csv")]
    out = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for o in page.get("Contents", []):
            out[o["Key"]] = (o.get("ETag") or "").strip('"').lower()
    return out


def judge(md5s: dict, etags: dict) -> dict:
    """{series_id: equal | differ | missing} for every rendered table."""
    from tools import derive_usda_tables as D                             # noqa: PLC0415
    out = {}
    for sid, m in md5s.items():
        tag = etags.get(D.csv_key("series", sid))
        out[sid] = "missing" if tag is None else "equal" if tag == m else "differ"
    return out


def _utc(s):
    try:
        t = dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def split_rows(rows: list, verdict: dict, evidence_start) -> tuple:
    """(ids to clear, {why a row stands: count}). A row with no readable enqueue time stands."""
    clear, stand = [], {}
    for r in rows:
        why = verdict.get(r["series_id"], "no_table")
        if why == "equal":
            t = _utc(r.get("enqueued_utc"))
            if t is not None and t < evidence_start:
                clear.append(r["series_id"])
                continue
            why = "equal, but enqueued after the evidence began (or no readable time)"
        stand[why] = stand.get(why, 0) + 1
    return clear, stand


def guards_ok(window_min=None) -> bool:
    from tools import derive_csv_bulk as dcb                              # noqa: PLC0415
    lock = os.path.join(ROOT, "logs", "local_heavy.lock")
    if os.path.exists(lock):
        print(f"REFUSED: {lock} is present - a heavy pass may be mid-run (R340/R529).", flush=True)
        return False
    manual = "python tools/clear_usda_retries.py ... --apply"
    return bool(dcb._writers_quiet(manual) if window_min is None else dcb._writers_quiet(manual, window_min))


def main(argv=None, s3=None, state_runner=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True, help="NEW evidence TSV, one row per table (not on D: or E:)")
    ap.add_argument("--apply", action="store_true", help="after the evidence: pull state, clear, push state")
    ap.add_argument("--memory-limit", default="12GB")
    a = ap.parse_args(argv)
    from core import cutover                                              # noqa: PLC0415
    if cutover.is_cut_over():
        print("REFUSED: after T0 the R2 copy is frozen, so it proves nothing about what is served")
        return EXIT_REFUSED
    out = os.path.abspath(a.out)
    if out[:2].upper() in ("D:", "E:") or os.path.exists(out) or not os.path.isdir(os.path.dirname(out)):
        print(f"REFUSED: --out must be a new file in an existing folder, not on D: or E: ({out})")
        return EXIT_REFUSED
    if a.apply and not guards_ok():               # cheap, and saves a render that could not be used
        return EXIT_GUARD

    from jobs import ingest_usda as J                                     # noqa: PLC0415
    from updater import usda_csv_batch, writer_lock                       # noqa: PLC0415
    writer_lock.hold("usda_writer", "tools/clear_usda_retries.py (evidence and clear)")
    if s3 is None:
        from core import r2_util                                          # noqa: PLC0415
        s3 = _ReadOnlyClient(r2_util.client(write=False))
    start = dt.datetime.now(dt.timezone.utc)
    fp = usda_csv_batch.fingerprint(J.OUT)
    bad = store_not_proven()
    if bad:
        print(f"REFUSED: the local store is not proven to be R2's ({len(bad)}): {bad[:5]}")
        return EXIT_REFUSED
    md5s = render_md5([p.replace("\\", "/") for p in J.served_parts()], a.memory_limit)
    if len(md5s) < MIN_TABLES:
        print(f"REFUSED: only {len(md5s):,} tables rendered, the floor is {MIN_TABLES:,}")
        return EXIT_REFUSED
    etags = served_etags(s3)
    verdict = judge(md5s, etags)
    with open(out, "x", encoding="utf-8", newline="\n") as fh:
        fh.write("series_id\tverdict\trendered_md5\n")
        fh.writelines(f"{s}\t{verdict[s]}\t{md5s[s]}\n" for s in sorted(verdict))
    tally = {v: sum(1 for x in verdict.values() if x == v) for v in ("equal", "differ", "missing")}
    print(f"evidence began {start.isoformat(timespec='seconds')}: {len(verdict):,} tables rendered, "
          f"{len(etags):,} objects served; {tally}; written to {out}", flush=True)
    if not a.apply:
        print("report only - state not read, nothing cleared (pass --apply)")
        return EXIT_OK
    if not tally["equal"]:
        print("no table is proven equal; state untouched")
        return EXIT_REFUSED

    if state_runner is None:
        from tools.clear_fed_board_z1_retries import run_state as state_runner   # noqa: PLC0415
    if not guards_ok():
        return EXIT_GUARD
    if state_runner("--pull-state") != 0:
        print("REFUSED: pull-state failed; a clear applied to a stale copy dies at the next pull")
        return EXIT_PULL
    from updater.state import StateStore                                  # noqa: PLC0415
    st = StateStore()
    rows = st.csv_retries(SOURCE)
    clear, stand = split_rows(rows, verdict, start)
    print(f"queue after the pull: {len(rows):,} usda row(s); {len(clear):,} to clear; stand: {stand}", flush=True)
    from tools import derive_usda_tables as D                             # noqa: PLC0415
    now = served_etags(s3)
    moved = [s for s in clear if now.get(D.csv_key("series", s)) != md5s[s]]
    if moved or usda_csv_batch.fingerprint(J.OUT) != fp:
        print(f"REFUSED: the evidence is old - {len(moved):,} served object(s) moved, or the store's parts did. "
              f"Nothing cleared, nothing pushed.")
        st.db.close()
        return EXIT_MOVED
    from tools.derive_csv_bulk import CLEAR_WINDOW_MIN                     # noqa: PLC0415
    if not guards_ok(CLEAR_WINDOW_MIN // 2):
        print("REFUSED before the clear: a writer may start inside the push window. Nothing cleared.")
        st.db.close()
        return EXIT_GUARD
    if not clear:
        print("no row to clear; nothing pushed")
        st.db.close()
        return EXIT_STAND if rows else EXIT_OK
    st.clear_csv_retries(clear)
    left = len(st.csv_retries(SOURCE))
    st.db.close()
    if left != len(rows) - len(clear):
        print(f"REFUSED: {left:,} row(s) left, expected {len(rows) - len(clear):,} - not pushing")
        return EXIT_PUSH
    if state_runner("--push-state") != 0:
        print("push-state failed (a writer likely raced us): the clear is LOCAL ONLY and dies at the next pull. "
              "Run this again when the store is quiet.")
        return EXIT_PUSH
    print(f"cleared {len(clear):,} usda csv_retry_queue row(s) and pushed; {left:,} stand")
    return EXIT_STAND if left else EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
