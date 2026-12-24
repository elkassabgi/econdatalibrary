"""Repair PxWeb tables whose stored rows carry the time in the series key and a wrong date.

    # look only: the receipt says what would go and what would come
    AQUEDUCT_BACKEND=r2 python tools/repair_time_in_key.py --source ssb --table FysplanKjTegn --load FOLDER --out-dir OUT
    # more tables of the SAME store file: --table A --table B. One write for all of them.
    # the write (a person starts it, after a review of that receipt)
    ... --apply --expect-receipt-sha256 <sha>
    # the way back of one write
    ... --source ssb --restore OUT/<stamp>_<file>.json

The fault: the publisher's time codes were not read, or another list won, so a list of four-digit codes (regions) was
read as the year. Such a row has the key `...:Tid=2016` without `Region`, and the date 1902-12-31 for region 1902.
The number is right, its name and its date are not. core/pxweb.time_in_key now stops new rows of this kind.

FOLDER is what tools/load_pxweb_whole.py wrote: the whole table as the publisher has it. Each wrong row is looked up
there: its key plus the ONE list that is lacking, with the code that reads as its date.
  proved    the publisher has the same number at that place. The row goes; the number stands under its right name and date
  changed   the publisher has another number there now. The row stays and is counted
  gone      the publisher has no number there. The row stays and is counted
  undated   the same number, but its time code has no date in our reader. The row stays and is counted
A table without one proved row is refused.
What comes in: every number of the publisher's table that has a date and that our table does not have. A right row that is
there is never changed or removed; where the publisher has another number for it, it is counted (`right_rows_other_value`).
While one wrong row stays, the warning on the table stays.

One conditional write of the store file (If-Match on the version that was measured), after a copy to
_backup/pxweb_dates/<stamp>/, with the CI writer gate asked before it and a read-back after it: the rows outside the
tables must be the same, the rows of each table exactly the planned ones, no (series_key, obs_date) twice. The store
classes and the gate are those of tools/rekey_hagstofa_tables.py. Not done here: the served CSV, the catalogue's dates
and row count, the warning.

Exit codes: 0 done, 2 refused (nothing was written), 1 a defect: read the last line."""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import hashlib
import importlib
import json
import os
import re
import sys
from collections import Counter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import pyarrow as pa  # noqa: E402
import pyarrow.compute as pc  # noqa: E402

from core import catalog_path, cutover, pxweb  # noqa: E402
from tools import load_pxweb_whole as L  # noqa: E402
from tools import rekey_hagstofa_tables as K  # noqa: E402  the store classes, the gate, the digests
from updater import merge  # noqa: E402
from updater.errors import DefinitiveError  # noqa: E402

OK, DEFECT, REFUSED = 0, 1, 2
DEDUP = ("series_key", "obs_date")
DIM = re.compile(r":(?=[^:=]+=)")


class Office:
    """What differs between the publishers: the key of a table, its file, and the fetcher's own date and answer readers."""

    def __init__(self, source: str):
        if source not in ("ssb", "scb", "stat_estonia"):
            raise K.Refused(f"no rule for the source {source}")
        m = importlib.import_module(f"updater.strategies.fetchers.{source}")
        self.source = source
        self.points = getattr(m, "time_points", None) or (lambda codes: {c: (self.date(c), "") for c in codes})
        if source == "ssb":
            self.prefix, self.file = lambda t: f"SSB:{t}", lambda t: f"grp_{m._group_of(t)}.parquet"
            self.date, self.rows = m.parse_date, m.parse_jsonstat2
        elif source == "scb":
            self.prefix, self.file = lambda t: t.replace("/", ":"), lambda t: t.split("/")[0] + ".parquet"
            self.date, self.rows = m._parse_date, lambda j, t, code, codes: m._parse_jsonstat2(j, t, code)
        else:
            ing = m._ingester()
            self.prefix, self.file = m._table_prefix, lambda t: t.split("/")[0] + ".parquet"
            self.date, self.rows = ing.parse_date, lambda j, t, code, codes: ing.parse_jsonstat2(j, m._table_prefix(t), code)

    def key(self, table: str) -> str:
        return f"clean_full/{self.source}/{self.file(table)}"


def dims_of(key: str, prefix: str) -> dict:
    """{list: code} of a series key"""
    return {p.partition("=")[0]: p.partition("=")[2] for p in DIM.split(key[len(prefix):])[1:]}


def reading(folder: str, table: str) -> tuple[dict, dict, list]:
    """(done.json, the publisher's metadata, [(list, codes)] with the codes that came later)"""
    try:
        done = L.done_of(folder)
    except ValueError as e:
        raise K.Refused(f"{folder}: {e}") from None
    metas = []
    for f in [folder] + ([os.path.join(folder, "plus")] if done.get("plus") else []):
        with open(os.path.join(f, "meta.json"), encoding="utf-8") as fh:
            metas.append(json.load(fh))
    if any(m["table"] != table for m in metas) or metas[0].get("only"):
        raise K.Refused("the folder holds another table, or only a part")
    lists = L.lists_of(metas[0]["answer"])
    if len(metas) > 1:
        lists = [(c, v + [x for x in metas[1]["only"].get(c, []) if x not in v]) for c, v in lists]
    return done, metas[0]["answer"], lists


def split(tbl, prefix: str):
    """(the rows of the table, the other rows)"""
    keys = tbl.column("series_key")
    names = [k for k in pc.unique(keys).to_pylist() if k is not None and k.startswith(prefix + ":")]
    mask = pc.fill_null(pc.is_in(keys, value_set=pa.array(names, pa.string())), False)
    return tbl.filter(mask), tbl.filter(pc.invert(mask))


def triples(tbl) -> list:
    return list(zip(*(tbl.column(c).to_pylist() for c in K.COLUMNS)))


def places(office, lists, time, of_table, wrong):
    """({codes in the order of the lists: [numbers of wrong rows]}, {number of a wrong row: "gone"})"""
    as_date = {c: {} for c, _ in lists}
    for c, vals in lists:
        for v in vals:
            if (d := office.date(v)) is not None:
                as_date[c].setdefault(d, []).append(v)
    known, place, fate = {c: set(v) for c, v in lists}, {}, {}
    for i, (k, d, _v) in enumerate(wrong):
        have = of_table[k]
        lacks = [c for c in known if c not in have]
        if len(lacks) != 1 or set(have) - set(known):
            raise K.Refused(f"{k}: the key does not lack exactly one list of the publisher ({lacks})")
        codes = as_date[lacks[0]].get(d, [])
        if len(codes) > 1:
            raise K.Refused(f"{k}: {len(codes)} codes of {lacks[0]} read as {d}")
        if not codes or any(x not in known[c] for c, x in have.items()):
            fate[i] = "gone"
        else:
            place.setdefault(tuple(have.get(c, codes[0]) for c, _ in lists), []).append(i)
    return place, fate


def measure(office: Office, table: str, folder: str, tbl) -> tuple[dict, object]:
    """(receipt of one table, the new store file). `tbl`: the store file."""
    done, meta, lists = reading(folder, table)
    prefix = office.prefix(table)
    flag = next((v["code"] for v in meta["variables"] if v.get("time") is True), None)
    t = pxweb.resolve_time_dim([c for c, _ in lists], [v for _, v in lists], meta_time_code=flag, parse_fn=office.date)
    if t is None:
        raise K.Refused("the table has no time list")
    time = lists[t][0]

    mine, other = split(tbl, prefix)
    held = triples(mine)
    of_table = {k: dims_of(k, prefix) for k in {r[0] for r in held}}
    wrong = [r for r in held if time in of_table[r[0]]]
    right = {(k, d): v for k, d, v in held if time not in of_table[k]}
    if not wrong:
        raise K.Refused("no row of this table has the time in its key")
    if len(right) + len(wrong) != len(held):
        raise K.Refused("a right (series_key, obs_date) stands twice in the store")
    place, fate = places(office, lists, time, of_table, wrong)
    points = office.points(lists[t][1])
    release, form, cells = {}, {}, 0
    for asked, body in L.answers(folder):
        j = json.loads(body.decode("utf-8-sig"))
        cells += L.read_answer(body, asked)["received"]
        if not isinstance(j["value"], list):
            raise K.Refused("an answer names only its filled cells; our reader needs the full list")
        val, pos = j["value"], [{v: n for n, v in enumerate(vals)} for _, vals in asked]
        for at in [p for p in place if all(x in q for x, q in zip(p, pos))]:
            n = 0
            for x, q in zip(at, pos):
                n = n * len(q) + q[x]
            v, (day, mark) = val[n], points[at[t]]
            for i in place.pop(at):
                same = v is not None and float(v) == wrong[i][2]
                fate[i] = "gone" if v is None else "changed" if not same else "undated" if day is None else "proved"
                if fate[i] == "proved":
                    key = prefix + "".join(f":{c}={x}" for (c, _), x in zip(lists, at) if c != time)
                    form[i] = (pxweb.marked_key(key, mark), day, float(v))
        for k, d, v in office.rows(j, table, time, lists[t][1]):
            if release.setdefault((k, d), v) != v:
                raise K.Refused(f"the reading gives two numbers for {k} {d}")
    if place or len(fate) != len(wrong):
        raise K.Refused(f"{len(place)} places were not found in the reading")
    for k, d, v in form.values():
        if release.get((k, d)) != v:
            raise K.Refused(f"the right form of a row is not what our reader makes of the publisher's answer: {k} {d}")

    n = Counter(fate.values())
    if not n["proved"]:
        raise K.Refused("not one wrong row is proved at the publisher")
    stay = [r for i, r in enumerate(wrong) if fate[i] != "proved"]
    new = {p: v for p, v in release.items() if p not in right}
    final = K.release_table([*((*p, v) for p, v in right.items()), *stay, *((*p, v) for p, v in new.items())])
    out = pa.concat_tables([other.select(K.COLUMNS), final.cast(other.select(K.COLUMNS).schema)])
    if K.dup_pairs(out):
        raise K.Refused("a (series_key, obs_date) would stand twice")
    said = Counter((fate[i], of_table[r[0]][time]) for i, r in enumerate(wrong) if fate[i] != "proved")
    days = [d for _, d in release]
    rec = {
        "source": office.source, "table": table, "store_key": office.key(table), "time": time,
        "reading": {"done": done["done"], "cells": cells, "version": done["versions"][0]},
        "stored_rows": len(held), "wrong_rows": len(wrong), **{k: n[k] for k in ("proved", "changed", "gone", "undated")},
        "stay_by_time": sorted([*k, c] for k, c in said.items()),
        "right_rows": len(right), "right_rows_other_value": sum(p in release and release[p] != v for p, v in right.items()),
        "right_rows_not_at_publisher": sum(p not in release for p in right),
        "right_form_was_there_with_other_value": sum((k, d) in right and right[(k, d)] != v for k, d, v in form.values()),
        "rows_out": n["proved"], "rows_in": len(new), "rows_after": final.num_rows,
        "publisher_rows": len(release), "publisher_series": len({k for k, _ in release}),
        "first": str(min(days)) if days else None, "last": str(max(days)) if days else None,
        "file_rows_before": tbl.num_rows, "file_rows_after": out.num_rows,
        "digests": {"before": K.rows_digest(mine), "after": K.rows_digest(final)},
        "examples": [[*map(str, wrong[i]), "->", *map(str, form[i])] for i in sorted(form)[:3]],
    }
    return rec, out


def measure_all(office: Office, tables: list[str], load: str, tbl) -> tuple[dict, object]:
    """(receipt, the new store file) for some tables of one store file, one after the other."""
    if len({office.key(t) for t in tables}) != 1 or len(set(tables)) != len(tables):
        raise K.Refused("the tables are not different tables of one store file")
    rec = {"source": office.source, "store_key": office.key(tables[0]), "file_rows_before": tbl.num_rows, "tables": []}
    for t in tables:
        try:
            one, tbl = measure(office, t, L.folder_of(load, office.source, t), tbl)
        except (K.Refused, L.Refused, ValueError, KeyError) as e:
            raise K.Refused(f"{t}: {type(e).__name__ + ': ' if isinstance(e, KeyError) else ''}{e}") from None
        rec["tables"].append(one)
    other = tbl
    for t in tables:
        other = split(other, office.prefix(t))[1]
    rec.update(file_rows_after=tbl.num_rows, other_rows=list(K.rows_digest(other)))
    rec["receipt_sha256"] = hashlib.sha256(json.dumps(rec, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    return rec, tbl


def faults(body: bytes, office: Office, rec: dict) -> list[str]:
    """What the bytes of the store file have that is not the plan of the receipt."""
    tbl = other = K.read_parquet(body)
    bad = []
    for one in rec["tables"]:
        mine, other = split(other, office.prefix(one["table"]))
        if list(K.rows_digest(mine)) != list(one["digests"]["after"]):
            bad.append(f"the rows of {one['table']} are not the planned ones")
    if list(K.rows_digest(other)) != list(rec["other_rows"]):
        bad.append("the rows of the other tables are not the old ones")
    return bad + (["a (series_key, obs_date) stands twice"] if K.dup_pairs(tbl) else [])


def save(path: str, rec: dict) -> None:
    L.durable(path, json.dumps(rec, indent=1, ensure_ascii=False, default=str).encode())


def apply(store, office: Office, rec: dict, final, etag: str, path: str, gate) -> int:
    key = rec["store_key"]
    rec["etag_before"] = etag
    rec["backup_key"] = f"_backup/pxweb_dates/{os.path.basename(path)[:-5]}/{key.split('/', 1)[1]}"
    rec["backup"] = store.backup(key, etag, rec["backup_key"])
    cond = K._CondPut(store, etag, gate, rec)
    rec["result"] = "IN FLIGHT: written before the PUT. If this line stays, read the store, then --restore with this receipt"
    save(path, rec)
    try:
        merge.merge_and_write(key, final, mode="overwrite", dedup_keys=DEDUP,
                              min_ratio=min(1.0, (rec["file_rows_after"] - 0.5) / rec["file_rows_before"]), blob=cond)
    except (K.Refused, DefinitiveError) as e:
        rec["result"] = f"refused: {e}"
        save(path, rec)
        print(f"REFUSED: {e} - nothing was written", flush=True)
        return REFUSED
    except Exception as e:                                                   # noqa: BLE001 - the reading below decides
        rec["write_error"] = f"{type(e).__name__}: {str(e)[:200]}"
    try:
        body, rec["etag_after"] = store.read(key)
        bad = ["the store file is absent"] if body is None else faults(body, office, rec)
    except Exception as e:                                                   # noqa: BLE001 - not proved is not done
        bad = [f"not read back: {type(e).__name__}: {str(e)[:200]}"]
    rec["result"] = "NOT PROVED: " + "; ".join(bad) if bad else "written and read back"
    save(path, rec)
    print(rec["result"], path, flush=True)
    return DEFECT if bad else OK


def restore(store, path: str, gate) -> int:
    with open(path, encoding="utf-8") as f:
        rec = json.load(f)
    key = rec["store_key"]
    body, etag = store.read(key)
    bad = ["the store file is absent"] if body is None else faults(body, Office(rec["source"]), rec)
    if bad:
        raise K.Refused("the store file is not this run's write: " + "; ".join(bad))
    old, old_etag = store.read(rec["backup_key"])
    if old is None or old_etag != rec["etag_before"]:
        raise K.Refused("the copy is absent or not the measured version")
    if gate is not None and (g := gate())["exit"] != 0:
        raise K.Refused(f"the CI writer gate is not CLEAR: {g['answer']}")
    try:
        store.put_if(key, old, etag)
    except Exception as e:                                                   # noqa: BLE001 - the reading below decides
        print("  the write ended with", type(e).__name__, flush=True)
    good = K._holds(store, key, old)
    rec["restored"] = {"at": K._utc(), "read_back_is_the_copy": good}
    rec["result"] = "restored" if good else rec["result"]
    save(path, rec)
    print("RESTORED" if good else "NOT RESTORED: read the store", key, flush=True)
    return OK if good else DEFECT


def one_file(a, store, gate) -> int:
    office = Office(a.source)
    key = office.key(a.table[0])
    body, etag = store.read(key)
    if body is None:
        raise K.Refused(f"{key} is not in the store")
    rec, final = measure_all(office, a.table, a.load, K.read_parquet(body))
    leaf = os.path.splitext(os.path.basename(key))[0]
    path = os.path.join(a.out_dir, f"{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%SZ}_{leaf}.json")
    os.makedirs(a.out_dir, exist_ok=True)
    other = a.apply and rec["receipt_sha256"] != a.expect_receipt_sha256
    rec.update(at=K._utc(), store=store.mode, etag=etag, cut_over=cutover.is_cut_over(),
               result="refused: other numbers than the reviewed receipt" if other else "looked only")
    save(path, rec)
    for one in rec["tables"]:
        print(json.dumps({k: one[k] for k in ("table", "wrong_rows", "proved", "changed", "gone", "undated", "right_rows",
                                              "right_rows_other_value", "rows_out", "rows_in", "rows_after")}), flush=True)
    print(key, "rows", rec["file_rows_before"], "->", rec["file_rows_after"], "RECEIPT sha256", rec["receipt_sha256"], flush=True)
    if other:
        raise K.Refused(rec["result"])
    return apply(store, office, rec, final, etag, path, gate) if a.apply else OK


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(allow_abbrev=False)
    ap.add_argument("--source", required=True)
    ap.add_argument("--table", action="append", help="again for each table of the same store file")
    ap.add_argument("--load", help="the folder of tools/load_pxweb_whole.py")
    ap.add_argument("--out-dir")
    ap.add_argument("--store-root", help="a copy of clean_full on the disk in place of the store")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--expect-receipt-sha256")
    ap.add_argument("--restore", metavar="RECEIPT")
    a = ap.parse_args(argv)
    if (a.restore and (a.apply or a.table)) or (not a.restore and not (a.table and a.load and a.out_dir)):
        ap.error("--table, --load and --out-dir; or --restore alone")
    if a.apply and not a.expect_receipt_sha256:
        ap.error("--apply needs --expect-receipt-sha256 of the reviewed receipt")
    try:
        read, write = K._stores(a, os.environ.get("AQUEDUCT_BACKEND", "local").strip().lower())
        store = write or read
        gate = K._gate_entry if write is not None and isinstance(store, K.R2Store) else None
        live = write is not None and isinstance(store, K.FileStore) and store.live
        with catalog_path.write_session() if live else contextlib.nullcontext():
            return restore(store, a.restore, gate) if a.restore else one_file(a, store, gate)
    except K.Refused as e:
        print(f"REFUSED: {e}. Nothing was written.", flush=True)
        return REFUSED


if __name__ == "__main__":
    sys.exit(main())
