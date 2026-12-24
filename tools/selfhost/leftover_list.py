"""T0 plan, before SB1: each left-over file of the store, and which of the two files is the store. Read-only.

A name with .prestamp, .bak, .orig, .old, .stale or .pre_<word> says that somebody kept a file and put another one in
its place. The one in its place can be a trial (this was so for one source: the kept file was R2's object, and the file
that would have been served after T0 was not). So this list asks for each one: WHICH OF THE TWO DOES R2 HOLD?

It walks both store roots, looks at each part of the path (a kept FOLDER counts, with all its files), and takes the path
without the mark as the PARTNER. For the kept file and for the partner: size, write time, md5, and R2's ETag under the
same key. `verdict`:
    partner is R2's       the file in place is R2's object: the store is right
    R2 HOLDS THE KEPT ONE the file in place is NOT R2's object, and the kept one IS: probably a trial. FAIL
    partner is not R2's   neither one is R2's object: the level proof decides about the partner
    no partner            nothing stands in its place, here
    not on R2             R2 has no object under the partner's name
    UNJUDGED              a file or an ETag could not be read or compared. FAIL
A kept file that ends in .parquet is marked `read as data`: a reader that takes each *.parquet of a folder takes it too.
Below data/_aqueduct it lists names only and opens nothing.

EXPLANATIONS (--why, TSV): marked, made_by, fate, signed_by. `marked` is the path up to and with the part that has the
mark, so one row answers for a kept folder. A left-over without a signed row is a FAIL; so is a row that nothing uses.

CLOSED (--closed, TSV: key_sha256, fate, signed_by): left-overs that nobody opens and that no list names. `key_sha256` is the
sha256 of the marked path in lower case. The output has only that hash and the verdict; no size, time, md5 or partner.

    python tools/selfhost/leftover_list.py --data E:/research/econfindatalibrary/data --out F:/.../leftover \\
        [--why F:/.../why.tsv] [--closed F:/.../closed.tsv]

AFTER THE COPY: --not-in <the data folder of the new store> with --closed looks at each file and folder name there and compares
the hash of its path (and of each folder above it) with the closed list. One hit = rc 1. It needs no R2, opens nothing, and
prints hashes only. It writes closed_check.json.

    python tools/selfhost/leftover_list.py --not-in <new data folder> --closed F:/.../closed.tsv --out F:/.../leftover

THE CLOSED LIST AND THE OUTPUT STAY LOCAL: who guesses a path can check its hash.

It writes leftover.tsv and leftover.json into --out. rc 0 each one is explained and judged; 1 not; 2 refused.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import levelkit as K  # noqa: E402

MARK = re.compile(r"[._](prestamp|bak|orig|old|stale)(?=$|[._-])|\.pre_[a-z0-9]+|^_(poisoned|ckpt_reset|noperiod|replaced)",
                  re.IGNORECASE)
DATED = re.compile(r"(?<=_split_map)\.\d{8}$")           # _split_map.20260907.bak is the kept _split_map.json
COLS = ("key", "marked", "size", "utc", "md5", "r2", "partner", "partner_size", "partner_utc", "partner_md5", "partner_r2",
        "verdict", "read_as_data", "made_by", "fate", "signed_by")
WHY = ("marked", "made_by", "fate", "signed_by")
CLOSED = ("key_sha256", "fate", "signed_by")
SHUT = "not opened"
RIGHT, TRIAL, OTHER, NONE, NOT_R2, UNJUDGED = ("partner is R2's", "R2 HOLDS THE KEPT ONE", "partner is not R2's",
                                               "no partner", "not on R2", "UNJUDGED")


def split(rel: str) -> tuple | None:
    """(path up to the marked part, partner's path or '') for a name with a mark, else None."""
    parts = rel.split("/")
    for i, p in enumerate(parts):
        m = MARK.search(p)
        if m:
            base = DATED.sub(".json", p[:m.start()])
            return "/".join(parts[:i + 1]), "/".join([*parts[:i], base, *parts[i + 1:]]) if base else ""
    return None


def name_hash(marked: str) -> str:
    return hashlib.sha256(marked.lower().encode()).hexdigest()


def load_closed(path: str | None) -> dict:
    out = {}
    for r in K.read_tsv(path, CLOSED) if path else ():
        if not re.fullmatch(r"[0-9a-f]{64}", r["key_sha256"]) or not r["fate"].strip() or r["key_sha256"] in out:
            raise K.Refused("a row of --closed has no hash, no fate, or is there two times")
        out[r["key_sha256"]] = r
    return out


def walk(top: str, data: str):
    def stop(e):
        raise K.Refused(f"a folder cannot be read ({type(e).__name__})")
    if not os.path.isdir(top):
        raise K.Refused(f"{os.path.basename(top)} is not in --data")
    for dp, _d, fs in os.walk(top, onerror=stop):
        rel = os.path.relpath(dp, data).replace(os.sep, "/")
        yield from (f"{rel}/{f}" for f in fs)


def facts(data: str, key: str, etags: dict) -> dict:
    """size, utc, md5 and what R2 has under this name: equal | differs | absent | '' when this is not told."""
    p = os.path.join(data, *key.split("/"))
    out = {"size": "", "utc": "", "md5": "", "r2": "absent" if key not in etags else "", "path": p}
    if os.path.isfile(p):
        s = os.stat(p)
        out.update(size=s.st_size, utc=dt.datetime.fromtimestamp(s.st_mtime, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                   md5=K.md5_file(p))
        if key in etags:
            out["r2"] = {True: "equal", False: "differs", None: ""}[K.file_matches_etag(p, etags[key])]
    return out


def judge(data: str, key: str, etags: dict) -> dict:
    marked, partner = split(key)
    row = dict.fromkeys(COLS, "")
    row.update(key=key, marked=marked, partner=partner, read_as_data="yes" if key.lower().endswith(".parquet") else "")
    try:
        me = facts(data, key, etags)
        row.update({k: me[k] for k in ("size", "utc", "md5", "r2")})
        if not partner:
            return {**row, "verdict": NONE}
        it = facts(data, partner, etags)
        row.update({f"partner_{k}": it[k] for k in ("size", "utc", "md5", "r2")})
        if partner not in etags:
            verdict = NOT_R2 if it["md5"] else NONE
        else:
            kept = K.file_matches_etag(me["path"], etags[partner])
            if kept is None or (it["md5"] and it["r2"] == ""):
                verdict = UNJUDGED
            elif it["r2"] == "equal":
                verdict = RIGHT
            else:
                verdict = TRIAL if kept else OTHER if it["md5"] else NONE
        return {**row, "verdict": verdict}
    except OSError:
        return {**row, "verdict": UNJUDGED}


def explain(rows: list, path: str | None) -> list:
    """Put the signed explanations in. The rows of the file that no left-over uses."""
    why = {}
    for r in K.read_tsv(path, WHY) if path else ():
        if r["marked"] in why:
            raise K.Refused("--why holds one path two times")
        if not r["made_by"].strip() or not r["fate"].strip():
            raise K.Refused("a row of --why does not say who made it or what happens to it")
        why[r["marked"]] = r
    used = set()
    for r in rows:
        w = why.get(r["marked"])
        if w:
            used.add(r["marked"])
            r.update({k: w[k] for k in WHY[1:]})
    return sorted(set(why) - used)


def not_in(a) -> int:
    """None of the closed left-overs stands in the new store."""
    closed, data = load_closed(a.closed), os.path.abspath(a.not_in)
    if not closed or not all(r["signed_by"].strip() for r in closed.values()):
        raise K.Refused("--not-in needs a signed --closed list")
    hits, seen, start = set(), 0, K.utcnow()

    def stop(e):
        raise K.Refused(f"a folder cannot be read ({type(e).__name__})")
    for root in K.ROOTS:
        n = 0
        if not os.path.isdir(os.path.join(data, root)):
            raise K.Refused(f"{root} is not in --not-in: this is not a data folder")
        for dp, ds, fs in os.walk(os.path.join(data, root), onerror=stop):
            rel = os.path.relpath(dp, data).replace(os.sep, "/")
            n += len(fs)
            hits |= {h for x in [*ds, *fs] if (h := name_hash(f"{rel}/{x}")) in closed}
        if not n:
            raise K.Refused(f"{root} is empty: nothing is proven")
        seen += n
    K.write_json(os.path.join(K.out_dir(a.out), "closed_check.json"), {
        "utc": start, "data": data, "files": seen, "closed": len(closed), "hits": sorted(hits), "pass": not hits,
        "closed_sha256": K.sha256_file(a.closed)})
    for h in sorted(hits):
        print(f"  A CLOSED LEFT-OVER STANDS IN THE NEW STORE  {h}")
    print(f"{'FAIL' if hits else 'PASS'}: {seen:,} file(s) looked at")
    return 1 if hits else 0


def run(a) -> int:
    if a.not_in:
        return not_in(a)
    if not a.data:
        raise K.Refused("--data or --not-in is needed")
    out, data, start = K.out_dir(a.out), os.path.abspath(a.data), K.utcnow()
    keys = sorted(k for root in K.ROOTS for k in walk(os.path.join(data, root), data) if split(k))
    closed = load_closed(a.closed)
    shut = [name_hash(split(k)[0]) for k in keys]
    keys, shut = [k for k, h in zip(keys, shut) if h not in closed], [h for h in shut if h in closed]
    names = sorted(k for k in walk(os.path.join(data, "_aqueduct"), data) if split(k))
    s3, etags = K.open_client(("ListObjectsV2",)), {}
    both = {k for x in keys for k in (x, split(x)[1]) if k}
    for p in sorted({"/".join(k.split("/")[:2]) + ("/" if k.count("/") > 1 else "") for k in both}):
        etags.update({o["Key"]: o["ETag"] for o in K.list_prefix(s3, p)[0]})
    with ThreadPoolExecutor(4) as ex:
        rows = list(ex.map(lambda k: judge(data, k, etags), keys))
    unused = explain(rows, a.why) + sorted(set(closed) - set(shut))
    rows += [{**dict.fromkeys(COLS, ""), "key": h, "marked": h, "verdict": SHUT, "fate": closed[h]["fate"],
              "signed_by": closed[h]["signed_by"]} for h in shut]
    n = {v: sum(r["verdict"] == v for r in rows) for v in (RIGHT, TRIAL, OTHER, NONE, NOT_R2, UNJUDGED, SHUT)}
    opened = sorted({r["marked"] for r in rows if not r["signed_by"].strip()})
    K.write_tsv(os.path.join(out, "leftover.tsv"), COLS, rows)
    good = not (n[TRIAL] or n[UNJUDGED] or opened or unused)
    K.write_json(os.path.join(out, "leftover.json"), {
        "utc": start, "pass": good, "files": len(rows), "marked": len({r["marked"] for r in rows}), "verdicts": n,
        "not_explained": opened, "unused_rows": unused, "read_as_data": [r["key"] for r in rows if r["read_as_data"]],
        "aqueduct_names": names, "closed_sha256": K.sha256_file(a.closed) if a.closed else None,
        "why_sha256": K.sha256_file(a.why) if a.why else None,
        "tsv_sha256": K.sha256_file(os.path.join(out, "leftover.tsv"))})
    for r in rows:
        if r["verdict"] in (TRIAL, UNJUDGED):
            print(f"  {r['verdict']}  {r['key']}")
    for k in unused:
        print(f"  NOTHING USES THIS ROW  {k}")
    print(f"{'PASS' if good else 'FAIL'}: {len(rows)} left-over file(s) under {len({r['marked'] for r in rows})} marked "
          f"name(s), {len(opened)} not explained; {', '.join(f'{k}: {v}' for k, v in n.items() if v)}; "
          f"{len(names)} name(s) below _aqueduct; wrote {out}")
    return 0 if good else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="the left-over files of the store, and which one R2 holds")
    ap.add_argument("--data")
    ap.add_argument("--not-in", help="the data folder of the new store, after the copy")
    ap.add_argument("--out", required=True)
    ap.add_argument("--why")
    ap.add_argument("--closed")
    a = ap.parse_args(argv)
    try:
        K.below_normal()
        return run(a)
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
