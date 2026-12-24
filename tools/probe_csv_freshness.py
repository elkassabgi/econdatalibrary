"""Do the bytes we SERVE still match the store? Sampled, rotating, and it reddens.

WHY THIS EXISTS. On 2026-08-07 the orchestrator was found to re-derive a series' CSV only on a
run whose status was exactly `ok` (ledger R380). Chronically partial sources never return ok,
so their served objects froze while their parquet advanced — and not merely by a missing tail:
SH.DYN.MORT:PAK served 58.5 for 2023 where the publisher had revised it to 57.8. Fourteen live
sources were affected, ecb worst at 0 of 25 byte-identical.

The gate is fixed and `tests/test_partial_runs_rederive_csvs.py` pins it. But that test asserts
the SHAPE OF THE CODE — it would not notice a different path arriving at the same outcome, and
nothing in `updater/health.py` looks at served bytes at all: it reads state.db, so a source can
be green on freshness while every object a user downloads is a year old. R377's rule is that a
class is not closed until the check is MECHANICAL and EMPIRICAL. This is that check.

HOW IT STAYS CHEAP. Byte-comparing every served object is millions of GETs, so this samples:
a few sources per run, a few series each, and it ROTATES — the bookmark is the last source
checked, and the next run starts after it. Over enough runs the whole surface is covered
without any single run being expensive. That is deliberately the same shape as the fetcher
rotation whose absence caused R190: a bounded pass over a fixed order with no bookmark
re-walks the same prefix forever, which for a MONITOR means permanently blind to the tail.

THE BOOKMARK IS BLOB-ROUTED. A local file is scratch on a CI runner (R36) — it would be lost
every run, the rotation would restart at 'abs' every time, and the sources late in the
alphabet would never be probed while the check reported clean.

    python tools/probe_csv_freshness.py                     # 5 sources x 8 series, rotating
    python tools/probe_csv_freshness.py --sources 12 --sample 15
    python tools/probe_csv_freshness.py --source wid        # one named source, no rotation

Exit 1 if any sampled object differs from what the resolver produces now.
After T0:
  * the ids come from the catalogue copy that users see (tools/selfhost/served_generation.py). The live catalogue is
    never opened: a reader there without the writer lock can block a writer (review round 7, W5);
  * a source that a pass has open, or a series whose CSV waits in the pass's queue, is "in work" and not stale: its
    parquet is new and its CSV is not made yet;
  * exit 2 if the copy cannot be read or NOTHING could be compared (every sampled object absent, unreadable, in work or
    unresolvable): the runner tools/selfhost/run_daily_gate.ps1 reads exit 0 as "looked, and clean".
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
import urllib.parse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

BUCKET = "econ-data"
BOOKMARK = "_aqueduct/csv_freshness_cursor.json"


def _cursor_local() -> str:
    return os.path.join(ROOT, "data", "_aqueduct", "csv_freshness_cursor.json")


def _load_cursor(blob) -> str:
    """The source this probe stopped after last time, from R2 with a local fallback.

    NOT through the blob helper. `updater.blob` derives an R2 key from a STORE path and rejects
    anything without a `/data/<tier>/` segment, so every attempt to persist
    `_aqueduct/csv_freshness_cursor.json` raised and the probe never advanced. Measured
    2026-08-07: it re-probed abs, adb, barro_lee, bcb, bcrp on every single run and had never
    reached anything past 'b' — a rotating monitor that does not rotate, which is precisely the
    R190 shape it was written to avoid. The warning printed each time and said so; nothing read
    it. This is operational bookkeeping, not store data, so it goes to a plain R2 key.
    After T0 the probe runs on this machine only, so the LOCAL file is the bookmark (R2 is frozen).
    """
    from core import cutover                                          # noqa: PLC0415
    if not cutover.is_cut_over():
        try:
            from core import r2_util
            raw = r2_util.client().get_object(Bucket=BUCKET, Key=BOOKMARK)["Body"].read()
            return (json.loads(raw.decode("utf-8")) or {}).get("after", "") or ""
        except Exception:                                             # noqa: BLE001
            pass
    try:
        with open(_cursor_local(), encoding="utf-8") as fh:
            return (json.load(fh) or {}).get("after", "") or ""
    except Exception:                                                 # noqa: BLE001
        return ""


def _save_cursor(blob, after: str) -> None:
    body = json.dumps({"after": after}, separators=(",", ":")).encode("utf-8")
    wrote = []
    from core import cutover                                          # noqa: PLC0415
    if not cutover.is_cut_over():                     # after T0: the local file below only (R2 is frozen)
        try:
            from core import r2_util
            # write=True: a read client takes R2_READ_* first, and that key cannot PUT (R2 answers 403)
            r2_util.client(write=True).put_object(Bucket=BUCKET, Key=BOOKMARK, Body=body,
                                                  ContentType="application/json")
            wrote.append("r2")
        except Exception as e:                                        # noqa: BLE001
            print(f"  (bookmark: R2 write failed, {type(e).__name__}) ", flush=True)
    try:
        os.makedirs(os.path.dirname(_cursor_local()), exist_ok=True)
        with open(_cursor_local(), "wb") as fh:
            fh.write(body)
        wrote.append("local")
    except Exception:                                                 # noqa: BLE001
        pass
    if wrote:
        print(f"  rotation bookmark -> after={after!r} ({'+'.join(wrote)})", flush=True)
    else:
        # Never fail the probe over its own bookkeeping — but SAY SO, because a silently
        # unwritten cursor means this rotates nowhere and re-checks the same prefix forever.
        print("WARNING: could not persist the rotation bookmark anywhere; the next run will "
              "re-probe the same sources and the tail of the alphabet stays unchecked",
              flush=True)


def _mirror_matches_store(src: str, sample: int = 4) -> bool:
    """Is the LOCAL parquet mirror at least level with R2 for this source?

    Compared by ROW COUNT and MAX OBSERVATION DATE, deliberately. LastModified is upload time,
    not content-change time, and a parquet re-written with different compression has a
    different md5 with byte-identical data — both proxies produced false verdicts on 2026-08-07
    (R383). Returns False if any sampled file has fewer rows or an earlier max period locally.

    AND, when those two tie, by a DATA-LEVEL fingerprint. Rows and dates cannot see a publisher
    REVISION, which rewrites values in place; on 2026-09-01 that gap left three eurostat flows
    serving superseded numbers, one of them headline real GDP growth, while this probe would
    have reported them level (R549). The fingerprint is computed over values rather than bytes,
    so R383's objection to md5 still holds: a re-encode by a different pyarrow version does not
    move it.
    """
    import os
    import random
    import tempfile

    from core import cutover                                          # noqa: PLC0415
    if cutover.is_cut_over():
        # after T0 there is ONE store, the local one the served CSVs are derived from: the mirror is the
        # store, so it cannot be behind it (main() refuses to run outside the live checkout)
        return True

    import duckdb
    from core import r2_util

    # RESOLVE THE STORE ROOT. This hardcoded clean_full on both sides, so every clean_grouped
    # source returned False here and never reached the comparison at all — sec_edgar's 17,276
    # served series were outside this daily probe entirely. False is the safe direction (it
    # reads as "cannot prove level"), but a monitor that silently declines to look at a source
    # is not monitoring it.
    root = None
    for _r in ("clean_full", "clean_grouped"):
        _d = os.path.join(ROOT, "data", _r, src)
        if os.path.isdir(_d) and any(f.endswith(".parquet")
                                     for _dp, _dn, _fs in os.walk(_d) for f in _fs):
            root, d = _r, _d
            break
    if root is None:
        return False
    # WALK. bea and usda nest their parquets one level down, so a flat listdir returns [] and
    # this probe skips them without saying so — in a daily CI step whose whole job is to notice
    # silence (ledger R390).
    files = [f if rel == "." else f"{rel}/{f}"
             for dp, _dn, fs in os.walk(d)
             for rel in [os.path.relpath(dp, d).replace(os.sep, "/")]
             for f in fs if f.endswith(".parquet")]
    if not files:
        return False
    s3 = r2_util.client()
    q = duckdb.connect()
    tmp = tempfile.mkdtemp()

    def stats(path):
        p = path.replace(os.sep, "/")
        cols = [r[0] for r in q.execute(
            f"describe select * from read_parquet('{p}')").fetchall()]
        dc = [c for c in cols if "date" in c.lower()]
        n = q.execute(f"select count(*) from read_parquet('{p}')").fetchone()[0]
        mx = q.execute(
            f"select max({dc[0]})::VARCHAR from read_parquet('{p}')").fetchone()[0] if dc else None
        return n, mx

    for f in random.Random(0).sample(files, min(sample, len(files))):
        rp = os.path.join(tmp, "r.parquet")
        try:
            s3.download_file("econ-data", f"{root}/{src}/{f}", rp)
        except Exception:                                             # noqa: BLE001
            continue
        try:
            ln, lmx = stats(os.path.join(d, *f.split("/")))
            rn, rmx = stats(rp)
        except Exception:                                             # noqa: BLE001
            return False
        if rn > ln or (rmx and lmx and str(rmx) > str(lmx)):
            return False
        if rn == ln and str(rmx) == str(lmx):
            # SAME SHAPE is where a publisher revision hides — it rewrites values and moves
            # neither the row count nor the max date, so everything above clears it. That is
            # how TEC00115 (real GDP growth) was served at a superseded vintage while this
            # probe reported the mirror level (R549). Content fingerprint, not md5: the
            # desktop and CI write parquet with different pyarrow versions, so bytes differ
            # for identical data (R383's objection, still respected).
            from core.derive_csv import content_fingerprint_sql
            try:
                lp = os.path.join(d, *f.split("/")).replace(os.sep, "/")
                rpq = rp.replace(os.sep, "/")
                lcols = [r[0] for r in q.execute(
                    f"describe select * from read_parquet('{lp}')").fetchall()]
                rcols = [r[0] for r in q.execute(
                    f"describe select * from read_parquet('{rpq}')").fetchall()]
                # Describe BOTH sides. Fingerprinting the R2 copy with the LOCAL column list
                # makes a column added upstream invisible — the query simply never reads it.
                if lcols != rcols:
                    return False
                if ln <= 5_000_000:
                    lfp = q.execute(content_fingerprint_sql(lcols, lp)).fetchone()[0]
                    rfp = q.execute(content_fingerprint_sql(rcols, rpq)).fetchone()[0]
                    if lfp != rfp:
                        return False
                else:
                    print(f"  {src}/{f}: {ln:,} rows — same shape but NOT content-checked "
                          f"(over the 5,000,000-row cap); a revision here is not detected",
                          flush=True)
            except Exception:                                         # noqa: BLE001
                # Cannot prove it is level. Same direction as every other failure here.
                return False
    return True


class _Served:
    """The ids and rows of the catalogue copy that users see. Each read opens the copy and closes it again."""

    def __init__(self):
        sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
        import served_generation                                      # noqa: PLC0415
        self._dbs = served_generation.databases
        self.gen = served_generation.active()["gen"]

    def sources(self) -> set:
        """The sources that hold series, and those without a cached count (check_served_counts.py judges the counts)."""
        out = set()
        with self._dbs(self.gen) as dbs:
            for _path, con in dbs:
                cached = dict(con.execute("SELECT source_id, n FROM source_counts"))
                out |= {s for s, n in cached.items() if n}
                out |= {r[0] for r in con.execute("SELECT source_id FROM source") if r[0] not in cached}
        return out

    def ids(self, src: str) -> list:
        with self._dbs(self.gen) as dbs:
            return [r[0] for _path, con in dbs for r in con.execute(
                "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?", (src + ":", src + ";"))]

    def row(self, series_id: str, *, db=None) -> "dict | None":
        """econdl._catalog.get_series, from the copy: one resolver finds its file through the row's metadata."""
        with self._dbs(self.gen) as dbs:
            for _path, con in dbs:
                cur = con.execute("SELECT * FROM series WHERE series_id = ?", (series_id,))
                got = cur.fetchone()
                if got is not None:
                    return dict(zip([c[0] for c in cur.description], got))
        return None


def _no_live_catalogue(*_a, **_k):
    raise RuntimeError("the CSV freshness probe does not open the live catalogue after T0")


IN_WORK_TRIES = 3        # a CSV that failed this many times in the queue is stale, not in work


def _in_work(src: str) -> tuple:
    """(a pass has the source open, the ids whose CSV waits in the queue), from state.db, read-only. When it cannot be
    read nothing counts as in work, so a difference stays a fault."""
    from updater.state import StateStore                              # noqa: PLC0415
    try:
        st = StateStore.read_only()
        try:
            return (any(h["key"].startswith(src + "/") for h in st.held_leases()),
                    {r["series_id"] for r in st.csv_retries(src) if (r["attempts"] or 0) < IN_WORK_TRIES})
        finally:
            st.close()
    except Exception as e:                                            # noqa: BLE001
        print(f"  (the update state cannot be read, {type(e).__name__}: no source counts as in work)", flush=True)
        return False, set()


def _rotate_after(items: list[str], after: str) -> list[str]:
    if not after or after not in items:
        return items
    i = items.index(after) + 1
    return items[i:] + items[:i]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", action="append", help="probe these only; disables rotation")
    ap.add_argument("--sources", type=int, default=5, help="how many sources this run")
    ap.add_argument("--sample", type=int, default=8, help="series per source")
    ap.add_argument("--seed", type=int, default=0, help="0 = derive from the cursor")
    a = ap.parse_args()

    from core import r2_util
    from core.derive_csv import _series_csv_bytes
    from updater import blob

    from core import cutover                                         # noqa: PLC0415
    selfhosted = cutover.is_cut_over()
    if selfhosted:
        # AFTER T0 the served CSVs are the self-hosted store's and the store they are compared with is this
        # checkout's: from anywhere but the live checkout the verdict would compare a worktree's parquet with
        # what users download, and call the difference stale
        blob.refuse_unless_live_checkout("probe_csv_freshness (it judges served bytes against this store)")

    if selfhosted:
        try:
            copy = _Served()
            by_src, ids_of = copy.sources(), copy.ids
        except Exception as e:                                       # noqa: BLE001 - said, exit 2, never a pass
            print(f"COULD NOT LOOK: the catalogue copy that users see cannot be read ({type(e).__name__}: {str(e)[:200]})")
            return 2
        from econdl import _catalog                                  # noqa: PLC0415
        _catalog.get_series, _catalog.connect = copy.row, _no_live_catalogue
    else:
        from core import catalog_path                                # noqa: PLC0415 - plan step 1
        cat = catalog_path.connect()                                 # read-only
        by_src = {r[0] for r in cat.execute("SELECT source_id, count(*) FROM series GROUP BY source_id")}

        def ids_of(src: str) -> list:
            return [r[0] for r in cat.execute("SELECT series_id FROM series WHERE source_id=?", (src,))]

    if a.source:
        targets, cursor = [s for s in a.source if s in by_src], None
    else:
        cursor = _load_cursor(blob)
        order = sorted(by_src)
        targets = _rotate_after(order, cursor)[: a.sources]
        print(f"rotating after {cursor!r}: probing {targets}")

    if selfhosted:
        store = blob.SelfhostBlob()

        def served_bytes(key: str) -> bytes:
            data = store.get(key)
            if data is None:
                raise FileNotFoundError(key)
            return data
    else:
        s3 = r2_util.client()

        def served_bytes(key: str) -> bytes:
            return s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    rnd = random.Random(a.seed or (hash(cursor or "start") & 0xFFFF))
    bad_sources: list[tuple[str, int, int, str]] = []
    skipped: list[str] = []
    total_bad = total_cmp = 0

    for src in targets:
        if selfhosted and not a.source:
            # BEFORE the source, not after the last one: run_daily_gate.ps1 kills this probe at its time limit. With the
            # bookmark written only at the end, one slow source would stop every run at the same place, and the
            # sources after it would never be looked at (the R190 shape again). The line also names the source in the log.
            _save_cursor(blob, src)
        # THE MIRROR GATE (ledger R383). `_series_csv_bytes` resolves from data/clean_full/,
        # which under AQUEDUCT_BACKEND=r2 is a SCRATCH copy of whatever this machine last ran.
        # If it is behind R2, every comparison below reports the served object as stale when
        # only the mirror is — this probe did exactly that for bcb and bcrp within an hour of
        # being written. Judge by CONTENT, never by LastModified (upload time, not change
        # time) and never by hash (a re-encoded parquet differs with identical data).
        if not _mirror_matches_store(src):
            print(f"  SKIP   {src:24s} local mirror is behind R2 — cannot judge served bytes "
                  f"from it; sync the source's parquets first")
            skipped.append(src)
            continue
        ids = ids_of(src)
        if not ids:
            continue
        pick = rnd.sample(ids, min(a.sample, len(ids)))
        n, differs = 0, []
        is_open, queued = _in_work(src) if selfhosted else (False, set())
        for sid in pick:
            key = "series/" + urllib.parse.quote(sid, safe="") + ".csv"
            try:
                served = served_bytes(key)
            except Exception:                                         # noqa: BLE001
                continue          # absent object is the MISSING class, not staleness
            # INFLATE FIRST. Objects are stored gzip-at-rest since 2026-08-18, and the serving
            # contract is the DECOMPRESSED text - the worker inflates before it does anything
            # (api/worker/src/series.ts:260 keys on ContentEncoding). Comparing compressed
            # bytes against a freshly built CSV makes EVERY gzipped object look stale, and
            # this tool runs daily and prints "users are downloading superseded data".
            # Magic-byte detection, not metadata, so it works on any client copy - the same
            # pattern tools/verify_source_served.py:202 already uses. Commit d866c43d3
            # (2026-08-18) noted this fix was owed to four tools; this is one of them.
            if served[:2] == b"\x1f\x8b":
                import gzip as _gzip                                  # noqa: PLC0415
                try:
                    served = _gzip.decompress(served)
                except Exception:                                     # noqa: BLE001
                    continue      # an unreadable object is not evidence of staleness
            try:
                fresh = _series_csv_bytes(sid)
            except Exception:                                         # noqa: BLE001
                continue          # unresolvable locally — a mirror gap, not a serving defect
            n += 1
            if served != fresh:
                differs.append(sid)
        if selfhosted and differs:
            again, more = _in_work(src)                               # a pass can start, or end, while this looks
            stale = [] if is_open or again else [s for s in differs if s not in queued | more]
            if len(stale) < len(differs):
                print(f"  IN WORK {src:23s} {len(differs) - len(stale)}/{n} differ, and the update pass is not finished "
                      f"with them: not judged")
            n -= len(differs) - len(stale)
            differs = stale
        bad, first = len(differs), differs[0] if differs else ""
        total_bad += bad
        total_cmp += n
        if bad:
            bad_sources.append((src, bad, n, first))
            print(f"  STALE  {src:24s} {bad}/{n} differ   e.g. {first}")
        else:
            print(f"  ok     {src:24s} {n} identical")

    if targets and not a.source:
        _save_cursor(blob, targets[-1])

    print(f"\ncompared {total_cmp} object(s) across {len(targets) - len(skipped)} source(s); "
          f"{total_bad} stale")
    if skipped:
        print(f"SKIPPED — local mirror behind R2, verdict WITHHELD (not 'clean'): {skipped}")
    if bad_sources:
        print("SERVED BYTES DISAGREE WITH THE STORE — users are downloading superseded data.")
        # after T0 repair_stale_csvs refuses (it judges by the frozen R2): make_servable re-derives from the store
        print("Repair: python tools/make_servable.py <sid>" if selfhosted
              else "Repair: python tools/repair_stale_csvs.py --source <sid> --apply")
        print("Then ask WHY it went stale: something merged without re-deriving (R380).")
        return 1
    if selfhosted and total_cmp == 0:
        print("NOT MEASURED: no object could be compared, so this run says nothing about the served bytes.")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
