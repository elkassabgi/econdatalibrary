"""B20 (T0 plan): the files where the LOCAL copy is newer than the cloud copy, and the signed decision for each.

Before the flag, S5 makes the local stores level with R2. A file that is AHEAD of R2 may not be overwritten (R388:
a blind sync destroyed such files). Each one needs one signed decision: keep-local, take-r2 or merge.

  scan    READ-ONLY, with List and Head only (no object is downloaded). It lists the stores on R2, reads the local
          names, sizes and write times, and sorts every parquet:
            same_bytes    equal size, and the local md5 gives the R2 ETag (--md5)
            local_newer   the bytes differ and the local file was written at or after R2's upload = a CANDIDATE
            r2_newer      the bytes differ and R2's upload is later
            local_only / r2_only
            unjudged      equal size and no md5 yet, a multipart ETag that no part size gives, a read error
          A time is the time of a WRITE, not of the content, and different bytes can hold equal data (R383). So a
          candidate is not yet an AHEAD file: only the footer runs (B27) give rows and dates. What the scan gives
          today is the size of the problem and the names to look at.
          It works in parts: --budget-s stops it, and the next run continues. rc 0 only when all is judged and
          there is no candidate; rc 1 otherwise; rc 4 when the budget ended first.
          A ROUND: --relist starts one (round.json holds its start). Only a listing made in the round counts, in this
          run and in each later run without --relist; a store with an older listing is "not listed", so a scan that
          its budget ended never mixes an old listing with a new one. Give --relist to the FIRST part only.
          stores.tsv gives the time of each listing.
          unjudged.tsv names each unjudged file with its reason. "no part size fits": the multipart ETag comes from
          no whole-MiB part size, or the bytes differ - md5 cannot tell which; a content run must.
          r2_newer_local.tsv names each r2_newer file of the stores with `run_location: local` (K4).
          An md5 answer is kept for the same path, size, mtime_ns and ETag, so a second scan (--relist --md5) reads
          only the files that are new or changed. LIMIT: a write that keeps the size AND sets the old time back is
          not seen by this; the footer runs are the second look.
  crawler (K6) writes the REPORT for the four crawler stores (gus_dbw, cbs_nl, istat, statcan): one row for each file
          that was written here after R2's upload and is not proven equal, and for each file that is only here, also
          when the row counts and the last dates are equal. --hash reads the local files of the first kind (md5).
          A row has the columns that take_r2.py wants; nobody has signed it. --sources: <out>.folders.tsv also names
          each folder of the scan that is in no source list, with its counts. rc 1 when an md5 is owed.
  changed compares two scans (--old, --new) and names each file that is changed, new or gone, on which side.
  todo    lists each file that still needs a comparison, for `footer_runs.py run --files`. A file is done when a run
          in one of the --runs folders compared EXACTLY its version, with the code of now (rule U, evidence.py). So a
          baseline and the few files that changed since are enough. In EVERY store: each file on both sides needs a
          footer answer, or md5 proves the two equal; the content set needs a content answer for the rest; a store
          outside the content set needs one for each file that is newer on R2 (K4) or that md5 cannot judge (K5); a
          crawler store needs one for every file that md5 does not prove equal (K6).
          --footer-after wants a footer answer of a run that began at or after that time for EACH file, as S5 (6).
  build   makes the decision list (TSV) from the runs of B27: one row for each `ahead` file, one for each `revised`
          file that mirror_sync may not replace, in every store, and in the crawler stores one `local_only` row for each
          file that is only here (K6; only keep-local can be signed). A file with no answer, or a store with no listing,
          gives an `unjudged` row, which nobody can sign: a new run must remove it.
          <out>.answers.tsv names each file that md5 cannot judge, with the answer of the comparison (K5).
          A SIGNATURE IS FOR ONE VERSION OF ONE FILE (plan review K1). Each row holds the local size and mtime_ns and
          the R2 ETag, from the scan's listing (--scan). --previous gives a signature only when these three AND the
          row counts are the same; the signatures that became void are named. Equal row counts alone are no reason:
          an old `take-r2` would write over a newer local file.
          The order is: scan, todo, footer_runs, build. A local file that is not the listed one now gives an
          `unjudged` row: scan again.
  check   rc 0 only when every row is signed (decision, reason, name, time), no row is unjudged, and each local file
          is still the one that was signed (size and mtime_ns, read now). Run it directly before the step that acts
          on the list. An empty list is accepted only when `build` wrote its receipt beside it: an absent list is not
          an empty list.

    python tools/selfhost/ahead_list.py scan --data E:/research/econfindatalibrary/data --out F:/.../b20 --budget-s 110
    python tools/selfhost/ahead_list.py scan --data ... --out F:/.../b20 --md5 --head
    python tools/selfhost/ahead_list.py changed --old F:/.../baseline/b20 --new F:/.../b20 --out F:/.../changed.tsv
    python tools/selfhost/ahead_list.py todo --scan F:/.../b20 --sources F:/.../sources.json --econ-repo E:/... \\
        --runs F:/.../hold --runs F:/.../baseline --out F:/.../todo.tsv
    python tools/selfhost/ahead_list.py build --scan ... --sources ... --econ-repo ... --runs ... --data ... \\
        --out F:/.../decisions.tsv [--previous F:/.../old.tsv]
    python tools/selfhost/ahead_list.py check --decisions F:/.../decisions.tsv --data E:/research/econfindatalibrary/data

It never writes the store or R2. Names that may not be shown (R888) give one YES/NO line and count as not judged.
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import evidence as E  # noqa: E402
import levelkit as K  # noqa: E402

DECISIONS = ("keep-local", "take-r2", "merge")
COLS = ("source", "root", "kind", "name", "local_rows", "r2_rows", "local_fp", "r2_fp", "local_size",
        "local_mtime_ns", "r2_etag", "detail", "decision", "reason", "signed_by", "signed_utc")
EVIDENCE = ("local_rows", "r2_rows", "local_fp", "r2_fp")
VERSION = ("root", "local_size", "local_mtime_ns", "r2_etag")            # which version of the file was signed
CRAWL = ("store", "name", "state", "class", "local_size", "local_utc", "local_mtime_ns", "local_md5", "r2_size",
         "r2_utc", "r2_etag", "equality", "reason", "signed_by", "signed_utc")
LISTING = 2                                                              # 2: times are mtime_ns, not a float
MD5_WORKERS = 4
CLASSES = ("same_bytes", "local_newer", "r2_newer", "local_only", "r2_only", "unjudged")


# ---- scan ------------------------------------------------------------------------------------------------------

def local_parquets(folder: str) -> dict:
    """{relative name without .parquet: [size, mtime]}. Keyed by the PATH (R389). A walk error raises."""
    out = {}

    def fail(e):
        raise e
    if not os.path.isdir(folder):
        return out
    for dp, _dn, fs in os.walk(folder, onerror=fail):
        rel = os.path.relpath(dp, folder).replace(os.sep, "/")
        for f in fs:
            if f.endswith(".parquet"):
                st = os.stat(os.path.join(dp, f))
                out[f[:-8] if rel == "." else f"{rel}/{f[:-8]}"] = [st.st_size, st.st_mtime_ns]
    return out


def judge(loc, r2, md5) -> str:
    """One file. loc = [size, mtime_ns] or None; r2 = [size, etag, lm_epoch] or None; md5 = the stored md5 record
    [size, mtime_ns, etag, verdict] or None. A record made for another version of either side is not used."""
    if loc is None:
        return "r2_only"
    if r2 is None:
        return "local_only"
    if loc[0] == r2[0]:
        if md5 is None or md5[:3] != [loc[0], loc[1], r2[1]] or md5[3] is None:
            return "unjudged"
        if md5[3] is True:
            return "same_bytes"
    if not isinstance(r2[2], (int, float)):
        return "unjudged"
    return "local_newer" if loc[1] / 1e9 >= r2[2] else "r2_newer"


def _part(out, kind, root, store):
    return os.path.join(out, kind, f"{root}__{store}.json")


def _load(path, default):
    return K.read_json(path) if os.path.exists(path) else default


def round_start(out: str) -> float:
    r = _load(os.path.join(out, "round.json"), None)
    return K.parse_utc(r["start_utc"]).timestamp() if r else 0.0


def in_round(rec: dict, start: float) -> bool:
    """Is this a listing of the present form that was made in the present round?"""
    return rec.get("v") == LISTING and K.parse_utc(rec["utc"]).timestamp() >= start


def list_stores(s3, data: str) -> dict:
    """{root: [store names]} from R2 and the local folder together."""
    out = {}
    for root in K.ROOTS:
        _o, subs = K.list_prefix(s3, root + "/", delimiter="/")
        names = {p[len(root) + 1:].rstrip("/") for p in subs}
        d = os.path.join(data, root)
        if not os.path.isdir(d):
            raise K.Refused(f"the local store root {root} is absent below --data")
        names |= {e.name for e in os.scandir(d) if e.is_dir()}
        out[root] = sorted(names)
        if not subs:
            raise K.Refused(f"R2 listed no store below {root}/ - an empty listing is not a result")
    return out


def scan_store(s3, data, root, store) -> dict:
    prefix = f"{root}/{store}/"
    rec = {"v": LISTING, "root": root, "store": store, "utc": K.utcnow(), "r2": {}, "local": {}, "error": None}
    try:
        objs, _s = K.list_prefix(s3, prefix)
        for o in objs:
            if o["Key"].endswith(".parquet"):
                rec["r2"][o["Key"][len(prefix):-8]] = [o["Size"], K.norm_etag(o.get("ETag")),
                                                      o["LastModified"].timestamp()]
        rec["local"] = local_parquets(os.path.join(data, root, store))
    except Exception as e:                                               # noqa: BLE001 - recorded, counted, retried
        rec["error"] = K.error_code(e)
    return rec


def why_unjudged(lo, r2, md5) -> str:
    if md5 is None or md5[:3] != [lo[0], lo[1], r2[1]]:
        return "no md5 yet"
    return "no part size fits" if md5[3] is None else "R2 gave no time"


def summarise(out: str, stores: dict, withheld: bool, s3=None, local=()) -> dict:
    """`local`: the stores with run_location local."""
    rows, tot = [], dict.fromkeys(CLASSES, 0)
    start, open_rows, newer = round_start(out), [], []
    files = {"r2": 0, "local": 0}
    missing, errors, cand = [], [], []
    for root, names in stores.items():
        for st in names:
            p = _part(out, "list", root, st)
            rec = _load(p, {})
            if not rec or not in_round(rec, start):        # no listing, or one of an older form or round
                missing.append(f"{root}/{st}")
                continue
            if rec["error"]:
                errors.append([f"{root}/{st}", rec["error"]])
                continue
            md5 = _load(_part(out, "md5", root, st), {})
            head = _load(_part(out, "head", root, st), {})
            c = dict.fromkeys(CLASSES, 0)
            files["r2"] += len(rec["r2"])
            files["local"] += len(rec["local"])
            for n in sorted(set(rec["r2"]) | set(rec["local"])):
                lo, r2 = rec["local"].get(n), rec["r2"].get(n)
                v = judge(lo, r2, md5.get(n))
                why = why_unjudged(lo, r2, md5.get(n)) if v == "unjudged" else ""
                if v == "local_newer":
                    h = head.get(n)
                    state = "not asked" if h is None or h[0] != r2[1] else h[1]
                    if state not in ("not asked", "unchanged"):
                        v, why = "unjudged", f"the object on R2: {state}"     # it moved or the HEAD failed: list again
                    else:
                        cand.append({"store": f"{root}/{st}", "name": n, "local_size": lo[0], "r2_size": r2[0],
                                     "local_written": _iso(lo[1] / 1e9), "r2_uploaded": _iso(r2[2]), "head": state})
                c[v] += 1
                if v == "unjudged":
                    open_rows.append({"store": f"{root}/{st}", "name": n, "reason": why, "local_size": lo[0],
                                      "r2_etag": r2[1]})
                elif v == "r2_newer" and st in local:
                    newer.append({"store": f"{root}/{st}", "name": n, "local_size": lo[0], "r2_size": r2[0],
                                  "local_written": _iso(lo[1] / 1e9), "r2_uploaded": _iso(r2[2])})
            for k in CLASSES:
                tot[k] += c[k]
            rows.append({"store": f"{root}/{st}", **c, "listing_utc": rec["utc"]})
    res = {"utc": K.utcnow(), "stores": sum(len(v) for v in stores.values()), "stores_judged": len(rows),
           "files": files, "classes": tot, "stores_not_listed": missing, "store_errors": errors,
           "names_withheld": withheld, "ops": dict(s3.counts) if s3 is not None else None}
    times = sorted(r["listing_utc"] for r in rows)
    res["round_start_utc"] = _iso(start) if start else None
    res["listings"] = {"oldest": times[0], "newest": times[-1]} if times else None
    res["unjudged_reasons"] = {w: sum(r["reason"] == w for r in open_rows) for w in {r["reason"] for r in open_rows}}
    res["r2_newer_in_local_stores"] = {"files": len(newer), "stores": len({r["store"] for r in newer}),
                                       "r2_bytes": sum(r["r2_size"] for r in newer),
                                       "local_bytes": sum(r["local_size"] for r in newer)}
    K.write_tsv(os.path.join(out, "unjudged.tsv"), ("store", "name", "reason", "local_size", "r2_etag"), open_rows)
    K.write_tsv(os.path.join(out, "r2_newer_local.tsv"),
                ("store", "name", "local_size", "r2_size", "local_written", "r2_uploaded"), newer)
    res["complete"] = not (missing or errors or tot["unjudged"] or withheld)
    K.write_json(os.path.join(out, "summary.json"), res)
    K.write_tsv(os.path.join(out, "stores.tsv"), ("store", *CLASSES, "listing_utc"), rows)
    K.write_tsv(os.path.join(out, "candidates.tsv"),
                ("store", "name", "local_size", "r2_size", "local_written", "r2_uploaded", "head"), cand)
    return res


def _iso(t) -> str:
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _pump(jobs, fn, workers, deadline):
    """Run fn over jobs, start none after the deadline. Yields (job, result). Returns through .left on the list."""
    it, left = iter(jobs), 0
    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        live = {}
        while True:
            while len(live) < workers and time.monotonic() < deadline:
                j = next(it, None)
                if j is None:
                    break
                live[ex.submit(fn, j)] = j
            if not live:
                break
            done, _ = cf.wait(live, return_when=cf.FIRST_COMPLETED)
            for f in done:
                yield live.pop(f), f.result()


def scan(a, client=None, gate=None) -> int:
    from core import cutover                                             # noqa: PLC0415
    cutover.refuse_if_cut_over("ahead_list scan - it compares the local store with R2, which is the old copy after T0")
    if not 1 <= a.workers <= K.MAX_WORKERS:
        raise K.Refused(f"--workers must be 1 to {K.MAX_WORKERS}")
    out = K.out_dir(a.out)
    for d in ("list", "md5", "head"):
        os.makedirs(os.path.join(out, d), exist_ok=True)
    deadline = time.monotonic() + a.budget_s
    hide = K.Withheld(gate)
    s3 = client or K.open_client(("ListObjectsV2", "HeadObject"), pool=a.workers)
    t0 = K.utcnow()
    all_stores = list_stores(s3, a.data)
    stores = {r: [n for n in names if not hide.source(n)] for r, names in all_stores.items()}
    if a.only:
        stores = {r: [n for n in names if n in a.only] for r, names in stores.items()}
        gone = [n for n in a.only if not any(n in v for v in stores.values())]
        if gone:
            raise K.Refused("--only names a store that is not in the list")
    if set(a.no_md5) - {n for names in all_stores.values() for n in names}:
        raise K.Refused("--no-md5 names a store that is not in the list")       # a wrong name would protect nothing

    if a.relist:
        K.write_json(os.path.join(out, "round.json"), {"start_utc": K.utcnow()})
        for r, names in stores.items():                  # one clock second can hold the old listing and the round
            for n in names:
                p = _part(out, "list", r, n)
                if os.path.exists(p):
                    os.remove(p)
    start = round_start(out)

    def fresh(p):
        if not os.path.exists(p):
            return False
        rec = K.read_json(p)
        if not in_round(rec, start):
            return False
        age = (dt.datetime.now(dt.timezone.utc) - K.parse_utc(rec["utc"])).total_seconds()
        return not rec["error"] and age <= a.max_age_h * 3600

    todo = [(r, n) for r, names in stores.items() for n in names if not fresh(_part(out, "list", r, n))]
    for (r, n), rec in _pump(todo, lambda j: scan_store(s3, a.data, *j), a.workers, deadline):
        K.write_json(_part(out, "list", r, n), rec)

    def records():
        for r, names in stores.items():
            for n in names:
                p = _part(out, "list", r, n)
                if os.path.exists(p):
                    rec = K.read_json(p)
                    if in_round(rec, start) and not rec["error"]:
                        yield r, n, rec

    kept = read = nbytes = 0
    if a.md5:
        jobs, have = [], {}
        for r, n, rec in records():
            if n in a.no_md5:
                continue
            md5 = have[(r, n)] = _load(_part(out, "md5", r, n), {})
            for f, lo in rec["local"].items():
                r2 = rec["r2"].get(f)
                if r2 and lo[0] == r2[0]:
                    m = md5.get(f) or []
                    again = a.read_again and (r, n) in E.EQUAL_BYTES and not E.read_since(m, start)
                    if m[:3] == [lo[0], lo[1], r2[1]] and not again:
                        kept += 1
                    else:
                        jobs.append((r, n, f, lo, r2))
        jobs.sort(key=lambda j: j[3][0])                 # small first: the most files for each part of the work

        def hash_one(j):
            r, n, f, lo, r2 = j
            p, began = os.path.join(a.data, r, n, *(f + ".parquet").split("/")), time.time()
            try:
                v = K.file_matches_etag(p, r2[1])
                st = os.stat(p)
                if [st.st_size, st.st_mtime_ns] != lo:
                    return None                           # it changed while it was read: list the store again
            except OSError:
                return None
            return [lo[0], lo[1], r2[1], v, began]
        touched, last = set(), time.monotonic()

        def flush():
            for key in touched:
                K.write_json(_part(out, "md5", *key), have[key])
            touched.clear()
        try:
            for j, got in _pump(jobs, hash_one, MD5_WORKERS, deadline):
                if got is not None:
                    read, nbytes = read + 1, nbytes + got[0]
                    have[j[:2]][j[2]] = got
                    touched.add(j[:2])
                if time.monotonic() - last > 20:
                    flush()
                    last = time.monotonic()
        finally:
            flush()

    if a.head:
        jobs, have = [], {}
        for r, n, rec in records():
            md5 = _load(_part(out, "md5", r, n), {})
            have[(r, n)] = _load(_part(out, "head", r, n), {})
            jobs += [(r, n, f, r2[1], r2[2]) for f, r2 in rec["r2"].items()
                     if judge(rec["local"].get(f), r2, md5.get(f)) == "local_newer"
                     and (have[(r, n)].get(f) or [None, None])[:2] != [r2[1], "unchanged"]]

        def head_one(j):
            r, n, f, etag, lm = j
            try:
                h = s3.head_object(Bucket=K.BUCKET, Key=f"{r}/{n}/{f}.parquet")
            except Exception as e:                                        # noqa: BLE001
                return [etag, "gone" if K.is_404(e) else "error " + K.error_code(e)]
            same = K.norm_etag(h.get("ETag")) == etag and abs(h["LastModified"].timestamp() - lm) < 1.0
            return [etag, "unchanged" if same else "moved"]
        touched = set()
        for j, got in _pump(jobs, head_one, a.workers, deadline):
            have[j[:2]][j[2]] = got
            touched.add(j[:2])
        for key in touched:
            K.write_json(_part(out, "head", *key), have[key])

    reg = K.registry_sources()
    res = summarise(out, stores, hide.hit, s3, {d for d, r in reg.items() if r["local"]})
    c = res["classes"]
    print(f"start {t0}  end {K.utcnow()}  requests: list {s3.counts['list']}, head {s3.counts['head']}, get 0")
    print(f"stores {res['stores']}, judged {res['stores_judged']}, not listed {len(res['stores_not_listed'])}, "
          f"listing errors {len(res['store_errors'])}")
    print(f"parquet files: R2 {res['files']['r2']:,}, local {res['files']['local']:,}")
    if a.md5:
        print(f"md5: {kept:,} answers kept from before, {read:,} files read now ({nbytes:,} bytes)")
    print("  ".join(f"{k} {c[k]:,}" for k in CLASSES))
    for w, n in sorted(res["unjudged_reasons"].items()):
        print(f"  unjudged, {w}: {n:,}")
    x = res["r2_newer_in_local_stores"]
    print(f"r2_newer files of stores with run_location local, which no footer list or content run judges: "
          f"{x['files']:,} in {x['stores']} store(s), {x['r2_bytes']:,} bytes on R2")
    if res["listings"]:
        print(f"listings made {res['listings']['oldest']} to {res['listings']['newest']}")
    print(f"names withheld (R888; not judged here): {'YES' if hide.hit else 'NO'}")
    print(f"wrote {os.path.join(out, 'summary.json')}, stores.tsv, candidates.tsv, unjudged.tsv, r2_newer_local.tsv")
    if not res["complete"]:
        over = time.monotonic() >= deadline
        print("NOT COMPLETE: files or stores above are not judged"
              + ("; the time budget ended - run the same command again to continue" if over else ""))
        return 4 if over else 1
    return 1 if c["local_newer"] else 0


# ---- build and check -------------------------------------------------------------------------------------------

def _row(source, kind, name, lr="", rr="", lfp="", rfp="", detail="", version=("", "", "", "")):
    return {"source": source, "kind": kind, "name": name, "local_rows": str(lr), "r2_rows": str(rr),
            "local_fp": str(lfp), "r2_fp": str(rfp), "detail": detail, "decision": "", "reason": "",
            "signed_by": "", "signed_utc": "", **{k: str(v) for k, v in zip(VERSION, version)}}


def local_version(data: str, root: str, store: str, name: str) -> list:
    st = os.stat(os.path.join(data, root, store, *(name + ".parquet").split("/")))
    return [st.st_size, st.st_mtime_ns]


def open_scan(folder: str) -> E.Scan:
    try:
        return E.Scan(folder, LISTING)
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise K.Refused(f"the scan folder is not whole ({type(e).__name__})") from None


def changed(a) -> int:
    """(o1) Each parquet that is another one, new or gone between two scans."""
    old, new = open_scan(a.old), open_scan(a.new)
    rows, bad = [], []
    for st in sorted({*old.stores, *new.stores, *(x.split("/")[1] for x in old.not_listed | new.not_listed)}):
        why = [w for s in (old, new) if (w := s.problem(st))]
        if why:
            bad.append(st)
            continue
        for root in K.ROOTS:
            o, n = (s.listing(root, st) if root in s.stores.get(st, []) else {"local": {}, "r2": {}}
                    for s in (old, new))
            for f in sorted({*o["local"], *o["r2"], *n["local"], *n["r2"]}):
                what = []
                for side in ("local", "r2"):
                    x, y = o[side].get(f), n[side].get(f)
                    if x != y:
                        what.append(f"{side} " + ("new" if x is None else "gone" if y is None else "changed"))
                if what:
                    size = n["r2"].get(f) or n["local"].get(f) or [0]
                    rows.append({"store": f"{root}/{st}", "name": f, "what": ", ".join(what), "bytes": size[0]})
    K.out_dir(os.path.dirname(a.out))
    K.write_tsv(a.out, ("store", "name", "what", "bytes"), rows)
    kinds = {}
    for r in rows:
        kinds[r["what"]] = kinds.get(r["what"], 0) + 1
    print(f"{len(rows):,} file(s) in {len({r['store'] for r in rows})} store(s), {sum(r['bytes'] for r in rows):,} "
          f"bytes: " + (", ".join(f"{k} {n:,}" for k, n in sorted(kinds.items())) or "nothing changed"))
    if bad:
        print(f"NOT COMPARED, no good listing on one side: {len(bad)} store(s): {', '.join(bad[:20])}")
    return 1 if bad else 0


def crawler(a) -> int:
    """(o8) The files of the crawler stores that S5 may not let pass without a signature."""
    scan, rows, bad, passed, owed = open_scan(a.scan), [], [], {}, 0
    K.out_dir(os.path.dirname(a.out))
    kept = _load(a.out + ".md5.json", {})
    end = time.monotonic() + a.budget_s

    def utc(t):
        return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def md5_of(root, st, n, lo):
        """The md5 of the local file in the version of the listing, or "" (not asked, no time left, or it changed)."""
        k = f"{root}/{st}/{n}"
        if k in kept and kept[k][:2] == lo:
            return kept[k][2]
        if not a.hash or time.monotonic() > end:
            return ""
        p = os.path.join(a.data, root, st, *(n + ".parquet").split("/"))
        h = K.md5_file(p) if local_version(a.data, root, st, n) == lo else ""
        if not h or local_version(a.data, root, st, n) != lo:
            return ""
        kept[k] = [*lo, h]
        return h
    for st in E.CRAWLER:
        if scan.problem(st) or not scan.stores.get(st):
            bad.append(st)
            continue
        c = passed[st] = {"equal by md5": 0, "newer on R2 (K4: todo names them)": 0, "only on R2": 0}
        for root in scan.stores[st]:
            rec, md5 = scan.listing(root, st), scan.md5(root, st)
            c["only on R2"] += len(set(rec["r2"]) - set(rec["local"]))
            for n, lo in sorted(rec["local"].items()):
                r2 = rec["r2"].get(n)
                r = {"store": f"{root}/{st}", "name": n, "local_size": lo[0], "local_utc": utc(lo[1] / 1e9),
                     "local_mtime_ns": lo[1], "state": "newer here" if r2 else "only here",
                     "class": "a part of a sweep" if st == "gus_dbw" and n.startswith("parts/") else "table"}
                if r2 is None:
                    rows.append({**r, "equality": "no public copy"})
                    continue
                kind = judge(lo, r2, md5.get(n))
                if kind == "same_bytes" or (kind != "local_newer" and lo[1] / 1e9 < r2[2]):
                    c["equal by md5" if kind == "same_bytes" else "newer on R2 (K4: todo names them)"] += 1
                    continue
                try:
                    h = md5_of(root, st, n, lo)
                except OSError:                                          # gone, or a program has it open: still owed
                    h = ""
                if h and h == r2[1]:
                    c["equal by md5"] += 1
                    continue
                eq = "other size" if lo[0] != r2[0] else "same size, other bytes" if kind == "local_newer" else (
                    "same size, md5 owed" if not h else "same size, other bytes" if "-" not in r2[1] else
                    "same size, a multipart ETag: a content run must tell")
                owed += eq == "same size, md5 owed" or (a.hash and not h)
                rows.append({**r, "local_md5": h, "r2_size": r2[0], "r2_etag": r2[1], "r2_utc": utc(r2[2]),
                             "equality": eq})
    K.write_json(a.out + ".md5.json", kept)
    K.write_tsv(a.out, CRAWL, rows)
    if a.sources:
        named, folders = {s["store"] for s in load_sources(a.sources)}, []
        for st in sorted(set(scan.stores) - named):
            if scan.problem(st):
                bad.append(st)
                continue
            for root in scan.stores[st]:
                rec = scan.listing(root, st)
                lo, r2 = rec["local"], rec["r2"]
                if lo or r2:
                    folders.append({"folder": f"{root}/{st}", "local": len(lo), "r2": len(r2),
                                    "only_here": len(set(lo) - set(r2)), "only_r2": len(set(r2) - set(lo)),
                                    "local_bytes": sum(x[0] for x in lo.values()),
                                    "newest_here": utc(max(x[1] for x in lo.values()) / 1e9) if lo else ""})
        K.write_tsv(a.out + ".folders.tsv", ("folder", "local", "r2", "only_here", "only_r2", "local_bytes",
                                             "newest_here", "reason", "signed_by", "signed_utc"), folders)
        print(f"folders with files that no source list names: {len(folders)}, files here "
              f"{sum(f['local'] for f in folders):,}, only here {sum(f['only_here'] for f in folders):,}, only on R2 "
              f"{sum(f['only_r2'] for f in folders):,}")
    for st, c in passed.items():
        mine = [r for r in rows if r["store"].endswith("/" + st)]
        for k in sorted({(r["state"], r["class"], r["equality"]) for r in mine}):
            x = [r for r in mine if (r["state"], r["class"], r["equality"]) == k]
            print(f"  {st:8s} {k[0]}, {k[1]}, {k[2]}: {len(x):,} file(s), {sum(r['local_size'] for r in x):,} bytes, "
                  f"written {min(r['local_utc'] for r in x)[:10]} to {max(r['local_utc'] for r in x)[:10]}")
        print(f"  {st:8s} no row: " + ", ".join(f"{k} {n:,}" for k, n in c.items()))
    print(f"{len(rows):,} row(s), each needs a signature; md5 owed for {owed:,}; wrote {a.out}")
    if bad:
        print(f"NOT REPORTED, no good listing: {', '.join(bad)}")
    return 1 if bad or owed else 0


def load_sources(path: str) -> list:
    stores = K.read_json(path)["stores"]
    names = [s["store"] for s in stores]
    if not stores or len(set(names)) != len(names):
        raise K.Refused("the source list is empty or holds a store two times")
    return stores


def todo(a) -> int:
    scan, stores = open_scan(a.scan), load_sources(a.sources)
    runs = E.Runs(a.runs, a.econ_repo, stores)
    after = K.parse_utc(a.footer_after).timestamp() if a.footer_after else None
    rows, bad, done = [], sorted(set(scan.stores) - {s["store"] for s in stores}), 0
    for s in stores:
        if scan.problem(s["store"]):
            bad.append(s["store"])
            continue
        for f in E.files(scan, s, runs, after):
            if f["kind"] == "open":
                v = f["version"] or [0] * 5
                rows.append({"store": f"{f['root']}/{s['store']}", "name": f["name"], "need": f["need"],
                             "why": f["why"], "local_bytes": v[0], "r2_bytes": v[2]})
            else:
                done += 1
    K.out_dir(os.path.dirname(a.out))
    K.write_tsv(a.out, ("store", "name", "need", "why", "local_bytes", "r2_bytes"), rows)
    print(f"{done:,} file(s) have an answer, {len(rows):,} need a run")
    for need in ("footer", "content"):
        for why in sorted({r["why"] for r in rows if r["need"] == need}):
            x = [r for r in rows if r["need"] == need and r["why"] == why]
            print(f"  {need}: {len(x):,} file(s), {sum(r['r2_bytes'] for r in x):,} bytes on R2: {why}")
    if bad:
        print(f"NOT JUDGED: {len(bad)} store(s) with no good listing or not in the source list: {', '.join(bad[:20])}")
    return 1 if bad else 0


def mirror_may_replace(store, root, name, r2_lm, data) -> bool:
    """Would mirror_sync --include-revised take R2's copy? Its own rule for authority, and its direction rule
    (the local write is before R2's upload). Any doubt = no, so the file needs a decision."""
    from tools import mirror_sync                                        # noqa: PLC0415
    if not mirror_sync.r2_authoritative(store)[0]:
        return False
    try:
        mt = os.path.getmtime(os.path.join(data, root, store, *(name + ".parquet").split("/")))
        return mt < K.parse_utc(r2_lm).timestamp()
    except (OSError, ValueError, TypeError):
        return False


def build_rows(scan: E.Scan, sources: list, runs: E.Runs, data: str, may_replace=mirror_may_replace) -> tuple:
    """(rows, revised files left to mirror_sync, the answers for the files that md5 cannot judge)."""
    rows, left, ans = [], 0, []
    for st in sorted(set(scan.stores) - {s["store"] for s in sources}):
        rows.append(_row(st, "unjudged", "*", detail="the store is not in the source list"))
    for s in sources:
        st, why = s["store"], scan.problem(s["store"])
        if why:
            rows.append(_row(st, "unjudged", "*", detail=why))
            continue
        for f in E.files(scan, s, runs):
            v = f["version"]
            if v and f["bytes"] is None:
                ans.append({"store": f"{f['root']}/{st}", "name": f["name"],
                            "answer": f"no answer: {f['why']}" if f["kind"] == "open" else f["kind"]})
            if f["kind"] == "open":
                rows.append(_row(st, "unjudged", f["label"], detail=f["why"]))
            mine = f["kind"] == "local_only" and st in E.CRAWLER         # K6
            if f["kind"] not in ("ahead", "revised") and not mine:
                continue
            if f["kind"] == "revised" and may_replace(st, f["root"], f["name"], f["ev"][4], data):
                left += 1
                continue
            try:
                same = local_version(data, f["root"], st, f["name"]) == list(f["here"])
            except OSError:
                same = False
            rows.append(_row(st, f["kind"], f["label"], *f["ev"][:4],
                             version=(f["root"], *f["here"], "" if mine else v[3])) if same else
                        _row(st, "unjudged", f["label"], detail="the local file changed after the listing: scan again"))
    return sorted(rows, key=lambda r: (r["source"], r["kind"], r["name"])), left, ans


def carry(rows: list, previous: list) -> tuple[int, list]:
    """Keep a signature only for the same version of the same file with the same evidence. Returns (kept, void):
    void names each signature that this list no longer holds, also when the file left the list."""
    old = {(r["source"], r["kind"], r["name"]): r for r in previous if is_signed(r)}
    n = 0
    for r in rows:
        k3 = (r["source"], r["kind"], r["name"])
        o = old.get(k3)
        if o and whole(o) and all(o[k] == r[k] for k in VERSION + EVIDENCE):
            for k in ("decision", "reason", "signed_by", "signed_utc"):
                r[k] = o[k]
            n += 1
            del old[k3]
    return n, sorted(old)


def whole(r: dict) -> bool:
    """Does the row name one version? A file that is only here has no ETag."""
    return all(r[k] for k in VERSION if k != "r2_etag") and bool(r["r2_etag"]) is (r["kind"] != "local_only")


def is_signed(r: dict) -> bool:
    try:
        when = K.parse_utc(r["signed_utc"])
    except ValueError:
        return False
    can = DECISIONS if r["kind"] in ("ahead", "revised") else ("keep-local",) if r["kind"] == "local_only" else ()
    return (r["decision"] in can and bool(r["reason"]) and bool(r["signed_by"])
            and when <= dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=5))


def load_decisions(path: str) -> list:
    """The rows; a double key is refused. The receipt that `build` wrote must be beside the list, and the list's
    evidence must still be the one it wrote: a row deleted or added by hand is seen."""
    rows = K.read_tsv(path, COLS)
    keys = [(r["source"], r["kind"], r["name"]) for r in rows]
    if len(set(keys)) != len(keys):
        raise K.Refused("the decision list holds one file two times")
    rec = path + ".receipt.json"
    if not os.path.exists(rec):
        raise K.Refused("the decision list has no build receipt beside it")
    if K.read_json(rec)["evidence"] != evidence(rows):
        raise K.Refused("the decision list's rows are not the rows `build` wrote (a row was added, removed or changed)")
    return rows


def evidence(rows: list) -> str:
    import hashlib                                                       # noqa: PLC0415
    lines = sorted("\t".join([r["source"], r["kind"], r["name"], *(r[k] for k in EVIDENCE + VERSION)]) for r in rows)
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def build(a, may_replace=mirror_may_replace) -> int:
    K.out_dir(os.path.dirname(a.out))
    sources, scan = load_sources(a.sources), open_scan(a.scan)
    rows, left, ans = build_rows(scan, sources, E.Runs(a.runs, a.econ_repo, sources), a.data, may_replace)
    kept, void = carry(rows, K.read_tsv(a.previous, COLS)) if a.previous else (0, [])
    K.write_tsv(a.out, COLS, rows)
    K.write_tsv(a.out + ".answers.tsv", ("store", "name", "answer"), ans)
    K.write_json(a.out + ".receipt.json", {"utc": K.utcnow(), "evidence": evidence(rows), "rows": len(rows),
                                           "signatures_void": void, "stores": len(sources),
                                           "revised_left_to_mirror_sync": left,
                                           "sources_sha256": K.sha256_file(a.sources)})
    kinds = {k: sum(r["kind"] == k for r in rows) for k in ("ahead", "revised", "local_only", "unjudged")}
    print(f"{len(sources)} store(s): ahead {kinds['ahead']}, revised {kinds['revised']}, only here in a crawler store "
          f"{kinds['local_only']}, unjudged "
          f"{kinds['unjudged']}; revised files left to mirror_sync {left}; signatures kept {kept}, void {len(void)}")
    said = {}
    for x in ans:
        w = x["answer"].split(":")[0]
        said[w] = said.get(w, 0) + 1
    print(f"files that md5 cannot judge: {len(ans)}" + "".join(f"; {k} {n}" for k, n in sorted(said.items())))
    for v in void[:20]:
        print("  VOID  " + "  ".join(v))
    return report_open(rows)


def moved_since(rows: list, data: str) -> list:
    """The signed rows whose local file is not the signed version now. A file that cannot be read counts."""
    out = []
    for r in rows:
        if is_signed(r):
            try:
                same = [str(x) for x in local_version(data, r["root"], r["source"],
                                                        r["name"].removeprefix(r["root"] + ":"))] == [
                    r["local_size"], r["local_mtime_ns"]] and whole(r)
            except OSError:
                same = False
            if not same:
                out.append(r)
    return out


def check(a) -> int:
    rows = load_decisions(a.decisions)
    moved = moved_since(rows, a.data)
    for r in moved[:20]:
        print(f"  CHANGED since the decision  {r['source']}  {r['kind']}  {r['name']}")
    rc = report_open(rows)
    print(f"{len(moved)} signed file(s) changed since the decision")
    return 1 if moved else rc


def report_open(rows: list) -> int:
    bad = [r for r in rows if not is_signed(r)]
    for r in bad[:20]:
        print(f"  OPEN  {r['source']}  {r['kind']}  {r['name']}  {r['detail']}")
    print(f"{len(rows) - len(bad)} signed, {len(bad)} open")
    return 1 if bad else 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="B20: files where local is newer than R2")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("scan")
    p.add_argument("--data", required=True, help="the store's data folder (it holds clean_full and clean_grouped)")
    p.add_argument("--out", required=True)
    p.add_argument("--budget-s", type=float, default=110.0)
    p.add_argument("--workers", type=int, default=K.MAX_WORKERS)
    p.add_argument("--md5", action="store_true", help="read the equal-size local files and compare with the ETag")
    p.add_argument("--read-again", action="store_true",
                   help="with --md5: read the files of evidence.EQUAL_BYTES again, once in this round (rule E1)")
    p.add_argument("--no-md5", action="append", default=[], metavar="STORE",
                   help="do not read this store's files: a program writes to it now, and on Windows a file that "
                        "somebody reads cannot be replaced. Its equal-size files stay unjudged")
    p.add_argument("--head", action="store_true", help="ask R2 once more about each candidate")
    p.add_argument("--relist", action="store_true")
    p.add_argument("--max-age-h", type=float, default=6.0, help="list a store again when its listing is older")
    p.add_argument("--only", action="append", default=[])
    p = sub.add_parser("changed")
    for x in ("--old", "--new", "--out"):
        p.add_argument(x, required=True)
    p = sub.add_parser("crawler")
    for x in ("--scan", "--data", "--out"):
        p.add_argument(x, required=True)
    p.add_argument("--sources")
    p.add_argument("--hash", action="store_true", help="read the local files that are newer here")
    p.add_argument("--budget-s", type=float, default=110.0)
    for cmd in ("todo", "build"):
        p = sub.add_parser(cmd)
        for x in ("--sources", "--scan", "--econ-repo", "--out"):
            p.add_argument(x, required=True)
        p.add_argument("--runs", action="append", default=[], metavar="FOLDER",
                       help="an --out folder of footer_runs.py; the newest first, then the baseline")
        if cmd == "todo":
            p.add_argument("--footer-after", help="ISO, with zone")
        else:
            p.add_argument("--data", required=True)
            p.add_argument("--previous")
    p = sub.add_parser("check")
    p.add_argument("--decisions", required=True)
    p.add_argument("--data", required=True)
    a = ap.parse_args(argv)
    try:
        if a.cmd == "scan":
            print(f"priority: {K.below_normal()}")
            return scan(a)
        if a.cmd == "crawler":
            K.below_normal()
        return {"changed": changed, "crawler": crawler, "todo": todo, "build": build, "check": check}[a.cmd](a)
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
