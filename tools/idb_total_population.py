#!/usr/bin/env python3
"""Load ONE idb file again: "Total population" (pob_total). Nothing else of idb is read for writing or written.

WHY. The stored file, and the 26 public CSVs made from it, have the value 1 in every row. IDB has the numbers of people
in this file since 2026-09-07 (Brazil 2022: 214,153,641). The normal updater does not reach the file: it stands behind
files that the never-shrink rule refuses on each visit, and that queue is an owner's decision (commit 36b4049c8).

  python tools/idb_total_population.py                                        dry run: reads, proves, writes no object
  AQUEDUCT_BACKEND=r2 python tools/idb_total_population.py --apply --expect DIGEST        DIGEST comes from the dry run
  AQUEDUCT_BACKEND=r2 python tools/idb_total_population.py --restore RECEIPT              the way back
--out DIR: where the receipt, the saved objects and the new CSVs go (a new folder for each run; not on D:).

PROVED BEFORE THE FIRST WRITE, else REFUSED (exit 2):
  * IDB gave every row it counted, and neither the count nor `last_modified` changed while the rows were read;
  * the file has one group only: each breakdown column (area, sex, age, ...) holds one value, `indicator` is pob_total;
  * ONE ROW FOR EACH (series, date): the keys are built by jobs.ingest_idb.rows_to_long, so they are the public ids;
  * each value can be a number of people (10,000 to 400,000,000);
  * NO PUBLIC ROW IS LOST: each stored (series, date) is in the new file, and no series is new (a new one has no
    catalogue entry);
  * each stored series has its served CSV, and core.derive_csv makes exactly these served bytes from the stored file.
    So the new CSVs differ by the data alone;
  * tools/ci_writer_gate.py says CLEAR (--apply and --restore), and the digest is the one of the dry run a person read.

--apply. (1) The old parquet and the 26 CSVs are saved and read again (sha256 in the receipt). (2) The parquet goes through
updater.merge.merge_and_write (never-shrink, value guards) and ONE conditional PUT on the ETag that was measured; it is
read back. (3) Each CSV is written only while the served one is still the saved one, and is read back. The receipt is
written before the first PUT and after each step. A fault leaves exit 3 and the restore command. AFTER ANY END THAT IS NOT 0 read
the receipt: "started" or "FAULT" means --restore; "refused", or no receipt, means that nothing was written.
--restore puts the saved objects back. It first looks at all 27: each must be the old or the new one of the receipt.
An object of somebody else = nothing is written.

NOT DONE HERE: the catalogue's start and end dates of the 26 ids (the receipt has them), the local mirror of the store, the
fetcher's version list (a later visit loads the same rows again, which changes nothing). ONLY BEFORE T0: after it this tool refuses.
Exit: 0 done, 1 IDB gave no complete answer, 2 refused (nothing written), 3 a fault after the first write.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import gzip
import hashlib
import io
import json
import math
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "clients", "python")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from core import cutover  # noqa: E402
from jobs import ingest_idb as ig  # noqa: E402
from updater import blob, merge  # noqa: E402
from updater.derive import r2_key  # noqa: E402

RID = "99decb38-0d70-439f-9cd2-c5bb87b918a1"
SLUG = "social-indicators-of-latin-america-and-the-caribbean"
NAME = f"{SLUG}__{RID[:8]}.parquet"
KEY = f"clean_full/idb/{NAME}"
INDICATOR = "pob_total"
LOW, HIGH = 10_000, 400_000_000
# every other column is a breakdown, and must hold one value in the whole file
NOT_A_GROUP = {"_id", "year", "month", "isoalpha3", "source", "value", "se", "cv"}
OK, FETCH, REFUSED, FAULT = 0, 1, 2, 3


class Refused(Exception):
    """Nothing was written."""


class FetchFailed(Exception):
    """IDB gave no complete answer."""


def say(text: str) -> None:
    print(text, flush=True)


def utc() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def plain(b: bytes) -> bytes:
    """A served CSV without its gzip coat: the bytes a user gets."""
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


# ------------------------------------------------------------------------------------------------------------- IDB
def _ask(what: str, **params) -> dict:
    j = ig.get_json(f"{ig.BASE}/{what}", params=params)
    if not j or not j.get("result"):
        raise FetchFailed(f"{what}: no answer")
    return j["result"]


def fetch() -> dict:
    changed = _ask("resource_show", id=RID).get("last_modified")
    head = _ask("datastore_search", resource_id=RID, limit=0)
    rows = ig.fetch_resource_all_rows(RID, head["total"])
    after = _ask("datastore_search", resource_id=RID, limit=0)["total"], _ask("resource_show", id=RID).get("last_modified")
    if len(rows) != head["total"] or not rows:
        raise FetchFailed(f"{len(rows):,} of {head['total']:,} rows came")
    if after != (head["total"], changed):
        raise FetchFailed(f"the file changed while it was read: {head['total']}, {changed} -> {after[0]}, {after[1]}")
    return {"rows": rows, "fields": head["fields"], "last_modified": changed}


def new_table(got: dict) -> pa.Table:
    """The publisher's rows as the stored shape. Refuses a file that is not one plain table of population numbers."""
    rows, fields = got["rows"], got["fields"]
    if len({r.get("_id") for r in rows}) != len(rows):
        raise Refused("a row came twice (_id)")
    for f in (f["id"] for f in fields):
        seen = {r.get(f) for r in rows}
        if f not in NOT_A_GROUP and len(seen) != 1:
            raise Refused(f"column {f} holds {len(seen)} values: the file has more than one group")
    if {r.get("indicator") for r in rows} != {INDICATOR}:
        raise Refused(f"the indicator is not {INDICATOR}")
    keys, dates, vals = ig.rows_to_long(rows, SLUG, "", fields)
    if len(vals) != len(rows):
        raise Refused(f"{len(rows) - len(vals)} of {len(rows)} rows have no date or no number")
    if len(set(zip(keys, dates))) != len(rows):
        raise Refused(f"{len(rows) - len(set(zip(keys, dates)))} rows repeat a (series, date) pair")
    bad = [(k, str(d), v) for k, d, v in zip(keys, dates, vals) if not (math.isfinite(v) and LOW <= v <= HIGH)]
    if bad:
        raise Refused(f"{len(bad)} values cannot be a number of people, e.g. {bad[0]}")
    t = pa.table({"series_key": pa.array(keys, pa.string()), "obs_date": pa.array(dates, pa.date32()),
                  "value": pa.array(vals, pa.float64())})
    return t.sort_by([("series_key", "ascending"), ("obs_date", "ascending")])


def pairs(t: pa.Table) -> dict:
    return dict(zip(zip(t.column("series_key").to_pylist(), t.column("obs_date").to_pylist()), t.column("value").to_pylist()))


def compare(old: pa.Table, new: pa.Table) -> dict:
    a, b = pairs(old), pairs(new)
    if len(a) != old.num_rows:
        raise Refused("the stored file has a (series, date) pair twice")
    lost, extra = sorted(set(a) - set(b)), sorted({k for k, _ in b} - {k for k, _ in a})
    if lost:
        raise Refused(f"{len(lost)} stored rows are not in IDB's file, e.g. {lost[0][0]} {lost[0][1]}")
    if extra:
        raise Refused(f"{len(extra)} series are new and have no catalogue entry, e.g. {extra[0]}")
    changed = sum(1 for p in a if a[p] != b[p])
    if not changed and len(a) == len(b):
        raise Refused("nothing to do: the stored file has these rows already")
    span = {}
    for k, d in b:
        lo, hi, n = span.get(k, (d, d, 0))
        span[k] = (min(lo, d), max(hi, d), n + 1)
    return {"stored_rows": len(a), "new_rows": len(b), "changed": changed, "added": len(b) - len(a),
            "series": {k: [str(lo), str(hi), n] for k, (lo, hi, n) in sorted(span.items())}}


# ------------------------------------------------------------------------------------------------------- the store
def read(r2, key: str) -> tuple:
    """(bytes, ETag) of one version of the object."""
    tag = r2.etag(key)
    b = r2.get(key)
    if b is None or not tag or r2.etag(key) != tag:
        raise Refused(f"{key} is not there, or it changed while it was read")
    return b, tag


def derive(folder: str, parquet: bytes, series) -> dict:
    """{CSV key: bytes} by the served byte contract, from a store that holds this one file."""
    from core import derive_csv                                           # noqa: PLC0415
    os.makedirs(os.path.join(folder, "idb"))
    with open(os.path.join(folder, "idb", NAME), "wb") as f:
        f.write(parquet)
    before = os.environ.get("ECONDL_DATA")
    os.environ["ECONDL_DATA"] = folder
    try:
        return {r2_key(f"idb:{k}"): derive_csv._series_csv_bytes(f"idb:{k}") for k in series}
    finally:
        os.environ.pop("ECONDL_DATA") if before is None else os.environ.__setitem__("ECONDL_DATA", before)


def gate() -> str:
    """The last line of the writer gate; Refused unless it is CLEAR (exit 0)."""
    p = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "ci_writer_gate.py")], cwd=ROOT, capture_output=True,
                       text=True, encoding="utf-8", errors="replace", timeout=300)
    last = ([ln for ln in (p.stdout or "").splitlines() if ln.strip()] or ["no answer"])[-1]
    if p.returncode != 0:
        raise Refused(f"the writer gate is not clear (exit {p.returncode}): {last}")
    return last


class _Once:
    """The handle for merge_and_write: its one PUT goes through only while the object is the measured one."""

    def __init__(self, r2, tag):
        self.r2, self.tag, self.body = r2, tag, None

    def get(self, key):
        return self.r2.get(key)

    def put_atomic(self, key, data, **_kw):
        if self.r2.put_if(key, data, if_match=self.tag) is None:
            raise Refused(f"{key} changed after it was measured; nothing was written")
        self.body = data


def save(path: str, data: bytes) -> str:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "xb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    with open(path, "rb") as f:
        if f.read() != data:
            raise Refused(f"{path} does not read back")
    return sha(data)


def write_receipt(out: str, rec: dict) -> str:
    p = os.path.join(out, "receipt.json")
    with open(p + ".tmp", "w", encoding="utf-8") as f:
        json.dump(rec, f, indent=1, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(p + ".tmp", p)
    return p


# ------------------------------------------------------------------------------------------------------------- run
def measure(r2, out: str) -> tuple:
    got = fetch()
    new = new_table(got)
    old_bytes, tag = read(r2, KEY)
    old = pq.read_table(io.BytesIO(old_bytes))
    rec = compare(old, new)
    served = {}
    for k in rec["series"]:
        served[r2_key(f"idb:{k}")] = plain(read(r2, r2_key(f"idb:{k}"))[0])
    remade = derive(os.path.join(out, "root_old"), old_bytes, rec["series"])
    odd = [k for k in served if served[k] != remade[k]]
    if odd:
        raise Refused(f"{len(odd)} served CSVs are not what the stored file gives, e.g. {odd[0]}")
    rows = "\n".join(f"{k}\t{d}\t{v!r}" for (k, d), v in sorted(pairs(new).items()))
    rec.update(measured_utc=utc(), idb_last_modified=got["last_modified"], parquet_key=KEY, etag=tag, csv_files=len(served),
               digest=sha(f"{tag}\n{rows}".encode())[:16])
    return rec, new, old_bytes, tag, served


def report(rec: dict, new: pa.Table) -> None:
    say(f"IDB changed the file {rec['idb_last_modified']}; {rec['new_rows']} rows, one for each (series, date)")
    say(f"stored {rec['stored_rows']} rows in {len(rec['series'])} series: {rec['changed']} get another value, {rec['added']} are new, 0 are lost; "
        f"{rec['csv_files']} public CSVs, all as the stored file gives them")
    v = pairs(new)
    for k, (lo, hi, n) in rec["series"].items():
        L = [v[p] for p in sorted(v) if p[0] == k]
        jump = max((max(a, b) / min(a, b) for a, b in zip(L, L[1:])), default=1)
        say(f"  {k.rsplit(':', 1)[1]}  {lo[:4]} to {hi[:4]}  {n:>3} rows  last {L[-1]:>13,.0f}" + (f"   LOOK: a step by the factor {jump:.1f} at IDB" if jump >= 1.5 else ""))


def apply(r2, a, out: str) -> int:
    rec, new, old_bytes, tag, served = measure(r2, out)
    report(rec, new)
    if a.expect != rec["digest"]:
        raise Refused(f"--expect {a.expect} is not the digest {rec['digest']} of this state; read a new dry run")
    saved = os.path.join(out, "saved")
    rec["objects"] = {KEY: {"file": "saved/" + NAME, "old": save(os.path.join(saved, NAME), old_bytes)}}
    for i, (k, b) in enumerate(sorted(served.items())):
        rec["objects"][k] = {"file": f"saved/{i:02d}.csv", "old": save(os.path.join(saved, f"{i:02d}.csv"), b)}
    once = _Once(r2, tag)
    # The bytes the merge will publish are not known before it runs, so the receipt names them after the PUT. A cut in
    # between leaves "new": None, and --restore then asks for the old object or this run's rows.
    rec.update(gate=gate(), result="started", new_rows_sha=table_sha(new))
    say(f"receipt {write_receipt(out, rec)}")
    try:
        merge.merge_and_write(KEY, new, mode="merge", dedup_keys=("series_key", "obs_date"), blob=once,
                              min_ratio=(new.num_rows - 0.5) / rec["stored_rows"])
    except Exception as e:                                                # noqa: BLE001
        untouched = isinstance(e, Refused)                                # a refused PUT wrote nothing
        with contextlib.suppress(Exception):                              # the store may not answer: then nobody knows, a fault
            untouched = untouched or (once.body is None and r2.etag(KEY) == tag)
        if untouched:
            rec["result"] = f"refused by the merge: {type(e).__name__}: {str(e)[:200]}"
            write_receipt(out, rec)
            raise Refused(rec["result"]) from e
        return fault(out, rec, f"{type(e).__name__}: {str(e)[:200]}")
    try:
        rec["objects"][KEY]["new"] = sha(once.body)
        write_receipt(out, rec)
        back = r2.get(KEY)
        if back != once.body or pairs(pq.read_table(io.BytesIO(back))) != pairs(new):
            return fault(out, rec, "the parquet does not read back as IDB's rows")
        say(f"parquet written and read back: {new.num_rows} rows")
        made = derive(os.path.join(out, "root_new"), back, rec["series"])
        for k, b in made.items():
            rec["objects"][k]["new"] = sha(b)
        write_receipt(out, rec)
        for k, b in sorted(made.items()):
            if plain(r2.get(k) or b"") != served[k]:
                return fault(out, rec, f"{k} is no longer the saved one")
            r2.put_atomic(k, b)
            if plain(r2.get(k) or b"") != b:
                return fault(out, rec, f"{k} does not read back")
    except Exception as e:                                                # noqa: BLE001
        return fault(out, rec, f"{type(e).__name__}: {str(e)[:200]}")
    rec.update(result="written and read back", done_utc=utc())
    say(f"{len(made)} CSVs written and read back. Receipt {write_receipt(out, rec)}")
    say("NEXT: the catalogue's start and end dates of these ids (see `series` in the receipt); the local mirror of the store")
    return OK


def table_sha(t: pa.Table) -> str:
    return sha("\n".join(f"{k}\t{d}\t{v!r}" for (k, d), v in sorted(pairs(t).items())).encode())


def fault(out: str, rec: dict, why: str) -> int:
    rec["result"] = f"FAULT after the first write: {why}"
    p = os.path.join(out, "receipt.json")
    with contextlib.suppress(OSError):
        write_receipt(out, rec)
    say(f"{rec['result']}\nThe way back: AQUEDUCT_BACKEND=r2 python tools/idb_total_population.py --restore {p}")
    return FAULT


def restore(r2, receipt: str) -> int:
    with open(receipt, encoding="utf-8") as f:
        rec = json.load(f)
    if not rec.get("objects"):
        raise Refused("this receipt wrote nothing")
    home, todo = os.path.dirname(os.path.abspath(receipt)), []
    for k, o in rec["objects"].items():
        with open(os.path.join(home, *o["file"].split("/")), "rb") as f:
            old = f.read()
        if sha(old) != o["old"]:
            raise Refused(f"{o['file']} is not the saved file of the receipt")
        raw, tag = read(r2, k)
        now = raw if k == KEY else plain(raw)
        if now == old:
            continue
        ours = sha(now) == o.get("new") or (k == KEY and not o.get("new")
                                            and table_sha(pq.read_table(io.BytesIO(raw))) == rec["new_rows_sha"])
        if not ours:
            raise Refused(f"{k} is neither the old nor the new object of this receipt")
        todo.append((k, old, tag))
    say(f"the writer gate: {gate()}")
    for n, (k, old, tag) in enumerate(todo):
        try:
            if k == KEY:
                if r2.put_if(k, old, if_match=tag) is None:
                    raise Refused(f"{k} changed after it was read")
            else:
                r2.put_atomic(k, old)
            now = r2.get(k)
            if (now if k == KEY else plain(now)) != old:
                raise OSError(f"{k} does not read back")
        except Exception as e:                                            # noqa: BLE001
            say(f"STOP at {k}: {type(e).__name__}: {str(e)[:200]}; {n} of {len(todo)} are back. Run --restore again")
            return FAULT if n or not isinstance(e, Refused) else REFUSED
    say(f"{len(todo)} objects put back and read back, {len(rec['objects']) - len(todo)} were the old ones already")
    return OK


def main(argv=None, r2=None) -> int:
    ap = argparse.ArgumentParser(description="idb Total population: load the one file again (dry run by default)")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--apply", action="store_true")
    g.add_argument("--restore", metavar="RECEIPT")
    ap.add_argument("--expect", metavar="DIGEST")
    ap.add_argument("--out", required=True, help="folder for this run's own new folder")
    a = ap.parse_args(argv)
    try:
        if cutover.is_cut_over():
            raise Refused("after T0 the store is local; this tool writes to R2 only")
        writes = a.apply or a.restore
        if writes and os.environ.get("AQUEDUCT_BACKEND") != "r2":
            raise Refused("a write needs AQUEDUCT_BACKEND=r2")
        if a.apply and not a.expect:
            raise Refused("--apply needs --expect DIGEST from a dry run")
        r2 = r2 or blob.R2Blob(write=bool(writes))
        if a.restore:
            return restore(r2, a.restore)
        out = os.path.join(os.path.abspath(a.out), dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ"))
        os.makedirs(out)
        if a.apply:
            return apply(r2, a, out)
        rec, new, *_ = measure(r2, out)
        report(rec, new)
        rec["result"] = "dry run"
        say(f"DRY RUN: no object was written. Receipt {write_receipt(out, rec)}\nTo write: --apply --expect {rec['digest']}")
        return OK
    except FetchFailed as e:
        say(f"IDB: {e}. Nothing was written")
        return FETCH
    except Refused as e:
        say(f"REFUSED: {e}. Nothing was written")
        return REFUSED


if __name__ == "__main__":
    sys.exit(main())
