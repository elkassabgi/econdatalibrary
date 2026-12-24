"""Row-count every parquet in a source, LOCAL vs R2, by reading footers — not sampling.

WHY FOOTERS AND NOT A SAMPLE. `core/derive_csv.py`'s preflight samples a few files per source
and asks "is the mirror behind?". An adversarial audit measured what that misses: dst has 21 of
813 files behind, so a 4-file sample catches it about 10% of the time — and it didn't, so a
re-derive proceeded and rolled 37 served series back a full year. A parquet footer is a ranged
GET of a few KB; 17,322 of them take minutes. At that price there is no reason to guess.

WHY NOT SIZE, LastModified OR md5. Bytes shrink when a file re-encodes; LastModified is upload
time, not content (7 of 9 flags from it were false, ledger R383); md5 changes on any re-write.
Row count plus max obs date is the only comparison that answers the question asked.

WHAT IT REFUSES TO DO. It classifies and prints. It never copies, because the direction is not
uniform: sec_edgar has 2,039 files where R2 is ahead AND 6 where LOCAL is ahead — XOM holds
20,629 local rows against 274 on R2, because Exxon re-registered under a new CIK and the
refresher overwrote 18 years of history with the new registrant's 274 facts. A blind sync in
either direction destroys one side. AHEAD files are a MERGE queue and are reported as such.

WHAT IT CANNOT SEE BY DEFAULT, AND --content. Row count and max date cannot see a VALUE revision
at an identical shape (R555, R1853): on 2026-11-08 this tool reported fed_board "behind 0" while
derive_csv's preflight refused SCOOS__series.parquet because its values differed from R2's. With
`--content` (one --source only), every file that classifies `same` is also content-fingerprinted
on both sides with the preflight's own data-level fingerprint (core.derive_csv.
content_fingerprint_sql, R383/R549), and a mismatch is filed in a separate `revised` list.
`revised` is never `behind`: tools/mirror_sync.py pulls it only with --include-revised, and only
for a source whose R2 copy is authoritative. Without --content the output, the JSON and the exit
code are exactly what they were.

    python tools/footer_diff.py --source sec_edgar
    python tools/footer_diff.py --source dst --json data/_probe/dst_diff.json
    python tools/footer_diff.py --source fed_board --content --json data/_probe/fed_board_content.json
"""
from __future__ import annotations

import argparse
import re
import concurrent.futures
import io
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

BUCKET = "econ-data"
ROOTS = ("clean_full", "clean_grouped")


def store_root_for(src: str) -> str | None:
    for r in ROOTS:
        d = os.path.join(ROOT, "data", r, src)
        if os.path.isdir(d) and any(f.endswith(".parquet")
                                    for _dp, _dn, fs in os.walk(d) for f in fs):
            return r
    return None


class _S3File(io.RawIOBase):
    """Just enough file object for pyarrow to read a footer over HTTP range requests.

    pq.read_metadata seeks to the end, reads the 8-byte trailer, then reads the footer. That is
    two or three small ranged GETs instead of downloading a 100 KB-2 MB parquet, which is what
    makes footer-diffing 17,000 files practical at all.
    """

    def __init__(self, client, bucket, key, size):
        self._c, self._b, self._k, self._n, self._pos = client, bucket, key, size, 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self._pos

    def seek(self, off, whence=0):
        self._pos = off if whence == 0 else (self._pos + off if whence == 1 else self._n + off)
        return self._pos

    def read(self, n=-1):
        if n is None or n < 0:
            n = self._n - self._pos
        if n <= 0 or self._pos >= self._n:
            return b""
        end = min(self._n, self._pos + n) - 1
        body = self._c.get_object(Bucket=self._b, Key=self._k,
                                  Range=f"bytes={self._pos}-{end}")["Body"].read()
        self._pos += len(body)
        return body


_ISO_DT = re.compile(r"(\d{4}-\d{2}-\d{2})[ T]\d")


def _as_day(v):
    """The rendered max as a DAY, so a DATE column and a TIMESTAMP column compare.

    `str(statistics.max)` renders a DATE as '2026-03-04' and a TIMESTAMP as
    '2026-03-04 00:00:00', and classify() orders those lexicographically - so two files holding
    ONE IDENTICAL observation classify as 'behind' one way round and 'ahead' the other. No file
    in the mirror has a TIMESTAMP-typed date column today, but a DATE/TIMESTAMP drift is exactly
    what R595 and R605 record as having happened, which is why the identity check reads the type
    on both sides. This is the same guard, one layer up (R637).

    Day granularity is what this function means by "max observation date"; a sub-day
    distinction has never been part of the verdict."""
    s = str(v)
    m = _ISO_DT.match(s)
    return m.group(1) if m else s


def file_meta(path_or_file):
    """(num_rows, max observation date as a string or None) from the footer alone.

    THE DATE WAS MISSING AND THE DOCSTRING SAID IT WAS THERE. This returned `m.num_rows` and
    nothing else while the header above claimed "row count plus max obs date is the only
    comparison that answers the question asked", so every verdict this tool has ever produced
    was a row-count verdict. That gap is not theoretical: on 2026-09-01, after a full `--all`
    run reported 0 files behind across 322 sources, a content fingerprint found **fed_board
    differing on 11 of 36 objects and fhfa on 2 of 18 — every one at an identical row count**
    (264 vs 264, 2,681 vs 2,681). A count cannot see a restatement.

    Max date does not catch a pure value revision either — nothing short of reading the data
    does — but it catches new observations that leave the row count unchanged, and it is FREE:
    parquet row-group statistics already carry per-column min/max, so this adds no I/O to a
    footer read that was happening anyway.
    """
    import pyarrow.parquet as pq
    m = pq.read_metadata(path_or_file)
    names = [m.schema.column(i).name for i in range(m.num_columns)]
    di = next((i for i, c in enumerate(names)
               if c.lower() in ("obs_date", "date", "time_period")), None)
    if di is None:
        return m.num_rows, None
    best = None
    for g in range(m.num_row_groups):
        try:
            st = m.row_group(g).column(di).statistics
        except Exception:                                            # noqa: BLE001
            continue
        if st is not None and getattr(st, "has_min_max", False):
            v = _as_day(st.max)
            if best is None or v > best:
                best = v
    return m.num_rows, best


def classify(local, remote):
    """'behind' | 'ahead' | 'same' for a (rows, max_date) pair on each side.

    A file ahead on ONE axis and behind on the other is DIVERGED, and is filed as `ahead` on
    purpose: `ahead` is the merge queue that mirror_sync never overwrites, so an ambiguous file
    is left alone rather than synced in a direction that loses rows.
    """
    lr, ld = local
    rr, rd = remote
    dated = ld is not None and rd is not None
    r2_newer = (rr > lr) or (dated and rd > ld)
    loc_newer = (lr > rr) or (dated and ld > rd)
    if r2_newer and not loc_newer:
        return "behind"
    if loc_newer:
        return "ahead"
    return "same"


def _meta(path_or_file):
    return file_meta(path_or_file)


# The fingerprint's DuckDB connection. An ungrouped sum() streams, so it needs neither much memory
# nor a spill; the cap and the private spill directory are there so a large file cannot surprise
# the box (R605, R612).
FP_MEM_GB = 4
FP_THREADS = 2


def content_fingerprint(path) -> str:
    """The data-level fingerprint of one parquet file, as a decimal string.

    EXACTLY the preflight's fingerprint (core/derive_csv.py `_mirror_behind_store`): the file's own
    columns from DESCRIBE, in its own order, through the one shared `content_fingerprint_sql`. The
    preflight is the check that refused the campaign, so "level" has to mean what it means; a second
    definition here would let the two disagree (R1853).

    Session TimeZone is UTC so a TIMESTAMPTZ renders the same on every machine: mirror_sync compares
    a value footer_diff recorded against one it computes itself, possibly on another host. A DuckDB
    whose hash() differs from the recording one makes every recorded value mismatch, which
    mirror_sync treats as a stale classification and refuses - it fails closed, never open.
    A string, not an int: the HUGEINT sum exceeds what a JSON reader in PowerShell holds exactly.
    """
    import duckdb
    from core import duck_spill
    from core.derive_csv import content_fingerprint_sql
    p = str(path).replace(os.sep, "/")
    with duck_spill.connection_spill("footer_diff_content") as spill:
        q = duckdb.connect()
        try:
            q.execute("SET TimeZone='UTC'")
            q.execute(f"SET memory_limit='{FP_MEM_GB}GB'")
            q.execute(f"SET threads={FP_THREADS}")
            q.execute(f"SET temp_directory='{spill}'")
            cols = [r[0] for r in q.execute(
                f"describe select * from read_parquet('{p}')").fetchall()]
            return str(q.execute(content_fingerprint_sql(cols, p)).fetchone()[0])
        finally:
            q.close()


def catalogued_sources():
    from core import catalog_path                                     # noqa: PLC0415 - plan step 1
    con = catalog_path.connect()
    return [r[0] for r in con.execute(
        "select distinct source_id from series order by source_id")]


def _iso(lm):
    """An object's LastModified as one UTC ISO string at WHOLE SECONDS (None when none was given),
    so the value footer_diff records and the one mirror_sync reads back from a HEAD compare as text.

    Whole seconds because the two calls disagree below that: a LIST carries milliseconds
    (2026-09-25T13:31:13.647Z on fed_board's SCOOS__series) while a HEAD's Last-Modified header is
    an HTTP date, whole seconds. Truncating makes R2's time earlier by under a second, which only
    makes the direction guard refuse more, never less."""
    if lm is None:
        return None
    import datetime as _dt
    if isinstance(lm, str):
        lm = _dt.datetime.fromisoformat(lm.replace("Z", "+00:00"))
    if lm.tzinfo is None:
        lm = lm.replace(tzinfo=_dt.timezone.utc)
    return lm.astimezone(_dt.timezone.utc).replace(microsecond=0).isoformat()


def _plain_md5_etag(etag):
    """The object's md5 when its ETag IS one (a single-part upload), else None (multipart '-N')."""
    e = str(etag or "").strip('"').lower()
    return e if len(e) == 32 and all(c in "0123456789abcdef" for c in e) else None


def _file_md5(path) -> str:
    import hashlib
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _content_check(s3, d, prefix, same_files, workers, info=None):
    """(revised, errors) for files that classified `same` - by content fingerprint on both sides.

    `same_files` is [(name, local_rows, r2_rows)]; `info` is {name: (LastModified, ETag)} from the
    listing. A local file whose md5 equals the object's PLAIN ETag is byte-identical and so level
    with no download. Every other R2 object is downloaded WHOLE into a private temp directory (a
    fingerprint reads every value; a footer does not), fingerprinted, and removed. A file whose
    check cannot run is an ERROR, never `same`: a guard that cannot read is not a pass (derive_csv's
    preflight fails closed the same way). Entries of `revised` are
    [name, local_rows, r2_rows, local_fingerprint, r2_fingerprint, r2_last_modified] - mirror_sync
    re-checks all three on the bytes in hand before it replaces anything, and refuses a local file
    written at or after R2's LastModified (content cannot say which side is newer; AR-464 C1).
    """
    import shutil
    import tempfile
    import uuid
    info = info or {}
    tmpdir = tempfile.mkdtemp(prefix="footer_diff_content_")

    def one(item):
        n, lr, rr = item
        lm, etag = info.get(n, (None, None))
        lpath = os.path.join(d, *(n + ".parquet").split("/"))
        tmp = os.path.join(tmpdir, f"{uuid.uuid4().hex}.parquet")    # unique per file, any rel path
        try:
            plain = _plain_md5_etag(etag)
            try:
                if plain is not None and _file_md5(lpath) == plain:
                    return n, "bytes", None             # byte-identical: level, nothing to download
            except OSError as e:
                return n, None, f"content local {type(e).__name__}"
            try:
                s3.download_file(BUCKET, prefix + n + ".parquet", tmp)
                rfp = content_fingerprint(tmp)
            except Exception as e:                                    # noqa: BLE001
                return n, None, f"content R2 {type(e).__name__}"
            try:
                lfp = content_fingerprint(lpath)
            except Exception as e:                                    # noqa: BLE001
                return n, None, f"content local {type(e).__name__}"
            return n, (lr, rr, lfp, rfp, _iso(lm)), None
        finally:
            try:
                os.remove(tmp)
            except OSError:
                pass

    revised, errs = [], []
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(workers, 8))) as ex:
            for n, got, err in ex.map(one, same_files):
                if err:
                    errs.append((n, err))
                elif got == "bytes":
                    continue
                elif got[2] != got[3]:
                    revised.append([n, got[0], got[1], got[2], got[3], got[4]])
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
    return revised, errs


def one_source(s3, src, workers, json_path=None, quiet=False, content=False):
    root = store_root_for(src)
    if root is None:
        # Say it, do not `continue`. A guard that goes quiet when it cannot find the store is
        # how sec_edgar's re-derive passed a preflight that had checked nothing (R383 hole 1).
        if quiet:
            return None
        print(f"{src}: NO LOCAL PARQUETS under {' or '.join(ROOTS)} — UNCHECKED, not clean")
        return 2
    d = os.path.join(ROOT, "data", root, src)

    # KEY ON THE RELATIVE PATH, NOT THE BASENAME, and walk the local tree. Two stores are
    # nested: bea keeps clean_full/bea/<Dataset>/<Table>.parquet and eia
    # clean_full/eia/<subdir>/<key>.parquet. Flattening to the basename made eia's 60 objects
    # collapse into 30 names — each local file compared against whichever of its two namesakes
    # the listing happened to yield last — and reported "30 files AHEAD of the store", a
    # finding that was entirely an artefact of my own key. It also made all 588 of bea's nested
    # objects look R2-only, because os.listdir sees only the top directory.
    prefix = f"{root}/{src}/"
    r2 = {}
    r2_info = {}        # name -> (LastModified, ETag): read only by --content
    tok = None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
        if tok:
            kw["ContinuationToken"] = tok
        r = s3.list_objects_v2(**kw)
        for o in r.get("Contents", []):
            k = o["Key"]
            if k.endswith(".parquet"):
                r2[k[len(prefix):-8]] = (k, o["Size"])
                r2_info[k[len(prefix):-8]] = (o.get("LastModified"), o.get("ETag"))
        if not r.get("IsTruncated"):
            break
        tok = r["NextContinuationToken"]
    loc = set()
    for dirpath, _dirs, files in os.walk(d):
        rel = os.path.relpath(dirpath, d).replace(os.sep, "/")
        for f in files:
            if f.endswith(".parquet"):
                loc.add(f[:-8] if rel == "." else f"{rel}/{f[:-8]}")
    if not quiet:
        print(f"{src} [{root}]  local {len(loc):,} file(s)   R2 {len(r2):,} object(s)")

    common = sorted(loc & set(r2))

    def one(n):
        key, size = r2[n]
        try:
            rr = _meta(_S3File(s3, BUCKET, key, size))
        except Exception as e:                                    # noqa: BLE001
            return n, None, f"R2 {type(e).__name__}"
        try:
            ll = _meta(os.path.join(d, *(n + ".parquet").split("/")))
        except Exception as e:                                    # noqa: BLE001
            return n, None, f"local {type(e).__name__}"
        return n, (ll, rr), None

    behind, ahead, same, errs = [], [], 0, []
    same_files = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        for i, (n, pair, err) in enumerate(ex.map(one, common), 1):
            if err:
                errs.append((n, err))
            else:
                # The tuples stay (name, local_rows, r2_rows): tools/mirror_sync.py unpacks
                # exactly three, and widening them here would break the consumer.
                verdict = classify(pair[0], pair[1])
                if verdict == "behind":
                    behind.append((n, pair[0][0], pair[1][0]))
                elif verdict == "ahead":
                    ahead.append((n, pair[0][0], pair[1][0]))
                else:
                    same += 1
                    same_files.append((n, pair[0][0], pair[1][0]))
            if not quiet and i % 2000 == 0:
                print(f"   {i:,}/{len(common):,} compared", flush=True)

    revised = []
    if content:
        # ONLY `same` files, never behind or ahead: a shape verdict already decided those, and
        # `ahead` is the merge queue that nothing may overwrite (R388). A same-shape file whose
        # values differ moves OUT of `same` - into `revised`, or into `errors` when its
        # fingerprint could not be computed - so `same` keeps meaning "proven level".
        if not quiet:
            print(f"content-checking {len(same_files):,} same-shape file(s) by data fingerprint "
                  f"(byte-identical by md5 = plain ETag skipped; every other R2 object downloaded "
                  f"whole)", flush=True)
        revised, c_errs = _content_check(s3, d, prefix, sorted(same_files), workers, r2_info)
        same -= len(revised) + len(c_errs)
        errs += c_errs

    only_r2 = sorted(set(r2) - loc)
    only_loc = sorted(loc - set(r2))
    res = {"source": src, "root": root, "same": same, "behind": behind, "ahead": ahead,
           "r2_only": only_r2, "local_only": only_loc, "errors": errs}
    if content:
        # A NEW KEY, added only under --content, so a default JSON is byte-for-byte what it was
        # (the Fed Z1 heal reads behind / r2_only / errors / ahead from it).
        res["revised"] = sorted(revised)
    if quiet:
        return res
    print(f"\nSAME            {same:,}")
    print(f"LOCAL BEHIND    {len(behind):,}   (sync these from R2)")
    print(f"LOCAL AHEAD     {len(ahead):,}   (MERGE queue — do NOT overwrite)")
    if content:
        print(f"REVISED         {len(revised):,}   (same shape, content differs — "
              f"mirror_sync --include-revised, R2-authoritative sources only)")
    print(f"R2 ONLY         {len(only_r2):,}   local ONLY {len(only_loc):,}   errors {len(errs):,}")
    for n, l, r_ in sorted(ahead, key=lambda t: -(t[1] - t[2]))[:20]:
        print(f"   AHEAD  {n:14s} local {l:>9,} rows  R2 {r_:>9,}")
    for n, l, r_ in sorted(behind, key=lambda t: -(t[2] - t[1]))[:10]:
        print(f"   behind {n:14s} local {l:>9,} rows  R2 {r_:>9,}")
    for n, l, r_, _lf, _rf, _lm in res.get("revised", [])[:20]:
        print(f"   revised {n:13s} local {l:>9,} rows  R2 {r_:>9,}")
    for n, e in errs[:5]:
        print(f"   ERROR  {n}: {e}")

    if json_path:
        os.makedirs(os.path.dirname(json_path), exist_ok=True)
        json.dump(res, open(json_path, "w", encoding="utf-8"), indent=1)
        print(f"\nwrote {json_path}")
    if content:
        # 0 under --content is the claim R1853 asks for - LEVEL: every file on both sides, every
        # one proven equal by content. An error or an R2-only file is not level either.
        return 0 if not (behind or ahead or revised or errs or only_r2) else 1
    return 0 if not behind and not ahead else 1




def main() -> int:
    # STEP 6d: this question has no meaning after T0 - refused first (tests/test_verifiers_6d.py)
    if ROOT not in sys.path:
        sys.path.insert(0, ROOT)
    from core import cutover                                          # noqa: PLC0415
    cutover.refuse_if_cut_over('footer_diff - it compares the local store with R2, and after T0 there is one store (R2 is a frozen copy)')
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", action="append", default=[])
    ap.add_argument("--all", action="store_true",
                    help="every catalogued source — the fleet answer, not one at a time")
    ap.add_argument("--workers", type=int, default=24)
    ap.add_argument("--json", help="write the classified lists here")
    ap.add_argument("--content", action="store_true",
                    help="also fingerprint every same-shape file on both sides (downloads each R2 "
                         "object whole); a mismatch is listed as `revised`. One --source only")
    a = ap.parse_args()

    if a.content and (a.all or len(a.source) != 1):
        # One source at a time: --content downloads every same-shape object whole, and a fleet
        # sweep of that is a different decision from a footer sweep.
        print("--content needs exactly one --source (not --all)")
        return 2
    from core import r2_util
    s3 = r2_util.cloud_client()     # a named final-sync reader: keeps reading the cloud after T0
    if not a.all:
        if len(a.source) != 1:
            print("pass exactly one --source, or --all")
            return 2
        return one_source(s3, a.source[0], a.workers, a.json, content=a.content)

    srcs = a.source or catalogued_sources()
    print(f"sweeping {len(srcs):,} catalogued source(s) by parquet footer\n")
    rows, unchecked = [], []
    for i, src in enumerate(srcs, 1):
        r = one_source(s3, src, a.workers, quiet=True)
        if r is None:
            unchecked.append(src)
            print(f"  [{i:>3}/{len(srcs)}] {src:22s} NO LOCAL PARQUETS — UNCHECKED", flush=True)
            continue
        rows.append(r)
        flag = "" if not (r["behind"] or r["ahead"]) else "  <-- "
        print(f"  [{i:>3}/{len(srcs)}] {src:22s} same {r['same']:>6,}  behind {len(r['behind']):>5,}"
              f"  ahead {len(r['ahead']):>4,}  r2-only {len(r['r2_only']):>5,}{flag}", flush=True)

    dirty = [r for r in rows if r["behind"] or r["ahead"]]
    print(f"\n{len(rows):,} source(s) compared, {len(unchecked):,} UNCHECKED (no local store)")
    print(f"{len(dirty):,} diverge:  {sum(len(r['behind']) for r in rows):,} local-behind file(s), "
          f"{sum(len(r['ahead']) for r in rows):,} local-ahead, "
          f"{sum(len(r['r2_only']) for r in rows):,} R2-only")
    for r in sorted(dirty, key=lambda r: -(len(r["behind"]) + len(r["ahead"]))):
        print(f"   {r['source']:22s} behind {len(r['behind']):>5,}  ahead {len(r['ahead']):>4,}")
    if unchecked:
        # NOT "clean". A source with no local mirror cannot be compared, and calling that a
        # pass is the exact hole that hid sec_edgar (R383/R386).
        print(f"\nUNCHECKED ({len(unchecked)}): {', '.join(unchecked)}")
    if a.json:
        os.makedirs(os.path.dirname(a.json), exist_ok=True)
        json.dump({"sources": rows, "unchecked": unchecked},
                  open(a.json, "w", encoding="utf-8"), indent=1)
        print(f"wrote {a.json}")
    return 0 if not dirty else 1


if __name__ == "__main__":
    sys.exit(main())
