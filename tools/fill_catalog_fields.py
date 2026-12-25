"""Fill EMPTY unit and frequency cells of the catalogue from a list, or from a rule. A plan by default.

core/broaden_catalog.py catalogues a series with an empty unit ("honest", never fabricated). This tool is the way to
fill it later, when the unit is known from the publisher's own words. It replaces a value that is there only when the list
names that value (column `old`): "mtCO2" by "MtCO2e", say.

  python tools/fill_catalog_fields.py --source adb --values units.tsv              # the plan; writes nothing
  python tools/fill_catalog_fields.py --rule noaa                                  # the plan of a built-in rule
  ... --plan-sha256 SHA --receipt R.tsv.gz --apply                                  # local catalogue
  python tools/fill_catalog_fields.py --undo R.tsv.gz [--apply]                    # the old cells of R again
  python tools/fill_catalog_fields.py --d1 probe|apply|verify --of R.tsv.gz --plan-sha256 SHA [--receipt D.tsv]
  python tools/fill_catalog_fields.py --d1 undo --of D.tsv

THE LIST is UTF-8, tab-separated, with a header line that has series_id, field and value (more columns are allowed and
ignored). `field` is unit or frequency; rows with another field are counted and left out (geography is in the search
index, so it needs another tool). A series that the publisher gives no unit for is left out of the list, never sent
with an empty value. An optional column `old` states the value that the cell has now and that is wrong.

REFUSED before anything is written: a field value that is empty, too long or has a line break or tab; two values for one cell;
a series that is not in the catalogue, or is in a source that was not named; a licence that is not reservable.
A cell that has another value already (and not the one in `old`) is KEPT and counted.

The plan prints a sha256 of its cells (id, field, old, new). --apply makes the plan again and writes only when it is that
same plan, so what was reviewed is what is written.

--apply first writes the receipt (the ids and the exact old cell, NULL or text), then changes the cells in transactions of
at most BATCH cells, so that other writers get their turn. Each cell must still have the old value of the plan and is read
back before the commit; if not, that transaction is rolled back and the run stops. It then says how many cells stand.
Run the plan again to finish, or --undo: it takes back the cells of the receipt that were filled and leaves the others.
The search index is not touched: it has no unit.
D1, before T0 only: --d1 sends what the local receipt says, so D1 gets the reviewed plan (the same sha256). In blocks that fit
one Windows command line (no --file import, which blocks the database): a SELECT of the block by primary key, the cells that
will change into the receipt D.tsv on disk, the UPDATEs, and the same SELECT again. It stops at a cell that has another
value, at too many rows read and at a block that does not read back. A second start (with a new D.tsv; undo then takes each) is safe. probe reads one block, verify
reads all. The receipt also names cells that a stopped local run did not write, so --d1 apply first reads the local catalogue
and sends nothing before each cell of the receipt stands there. A run that died while it wrote D.tsv leaves a last line without a line end; the UPDATEs of that block
were not sent yet, so --d1 undo leaves that line out and says so. One filled cell is one row written. After T0 the site reads the local catalogue.
"""
from __future__ import annotations

import argparse
import collections
import csv
import gzip
import hashlib
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))
from core import catalog_path  # noqa: E402
from core import d1_remote  # noqa: E402
from core.sync_state_d1 import CATALOG_SHARD_FOR, _lit  # noqa: E402

FIELDS = ("unit", "frequency")
MAX_LEN = 120
HEAD = "series_id\tfield\told\tnew"
BATCH = 10_000                           # cells in one transaction: 100,000 held the lock 93 s on a busy disk, writers wait 60 s
PAUSE = 0.5                              # seconds between two transactions: time for a waiting writer
SQL_CHARS = 22_000                       # one block; Windows takes a command line of 32,767
READ_LIMIT = 4                           # D1 rows read for each id of one SELECT or UPDATE, at most (measured: 2)
PRIMARY_DB = "econ-catalog"


class Refused(RuntimeError):
    pass


def read_values(path: str) -> tuple[dict, collections.Counter, dict]:
    """{(series_id, field): value}, the count of rows with a field this tool does not fill, {(series_id, field): wrong value}."""
    out, other, wrong = {}, collections.Counter(), {}
    with open(path, encoding="utf-8", newline="") as fh:
        r = csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)
        if not {"series_id", "field", "value"} <= set(r.fieldnames or ()):
            raise Refused(f"{path}: the header needs series_id, field and value; it has {r.fieldnames}")
        for row in r:
            if row["field"] not in FIELDS:
                other[row["field"]] += 1
                continue
            _put(out, row["series_id"], row["field"], row["value"], f"{path} line {r.line_num}")
            if row.get("old"):
                _put(wrong, row["series_id"], row["field"], row["old"], f"{path} line {r.line_num}, old")
    return out, other, wrong


def _put(out: dict, sid, field, value, where) -> None:
    v = value or ""
    if not sid or not v.strip() or v != v.strip() or len(v) > MAX_LEN or any(ord(c) < 32 or ord(c) == 127 for c in v):
        raise Refused(f"{where}: bad {field} {value!r} for {sid!r}")
    if out.setdefault((sid, field), v) != v:
        raise Refused(f"{where}: two values for {field} of {sid}: {out[(sid, field)]!r} and {v!r}")


def rule_noaa(con) -> tuple[dict, collections.Counter]:
    """noaa:<dataset>:<station>:<element> - the unit is a fact of the element code (tools/noaa_elements.py)."""
    import noaa_elements as E  # noqa: PLC0415
    out, no_rule = {}, collections.Counter()
    for (sid,) in con.execute("SELECT series_id FROM series WHERE source_id='noaa'"):
        p = sid.split(":")
        u = E.unit_for(p[3]) if len(p) == 4 and p[1] in ("gsom", "gsoy") else None
        if u is None:
            no_rule[p[-1]] += 1
        else:
            out[(sid, "unit")] = u
    return out, no_rule


RULES = {"noaa": rule_noaa}


def make_plan(con, want: dict, sources: list[str], wrong: dict) -> dict:
    """{"fill": [(series_id, field, old, new, source)], "same": n, "kept": Counter((old, new))}. Raises Refused."""
    ok = {r[0] for r in con.execute("SELECT license_id FROM license WHERE reservable=1")}
    have = {}
    for s in sources:
        for sid, unit, freq, lic in con.execute(
                "SELECT series_id, unit, frequency, license_id FROM series WHERE source_id=?", (s,)):
            have[sid] = (s, unit, freq, lic)
    missing = sorted({sid for sid, _ in want if sid not in have})
    if missing:
        raise Refused(f"{len(missing):,} series are not in the catalogue under {sources}: {missing[:5]}")
    closed = sorted({sid for sid, _ in want if have[sid][3] not in ok})
    if closed:
        raise Refused(f"{len(closed):,} series have a licence that is not reservable")
    fill, same, kept = [], 0, collections.Counter()
    for (sid, field), new in want.items():
        old = have[sid][1 + FIELDS.index(field)]
        if old == new:
            same += 1
        elif _blank(old) or old == wrong.get((sid, field)):
            fill.append((sid, field, old, new, have[sid][0]))
        else:
            kept[(field, old, new)] += 1
    fill.sort()
    return {"fill": fill, "same": same, "kept": kept}


def plan_sha256(fill: list) -> str:
    h = hashlib.sha256()
    for sid, field, old, new, _s in fill:
        h.update(repr((sid, field, old, new)).encode("utf-8"))
    return h.hexdigest()


def _line(sid, field, old, new) -> str:
    return f"{sid}\t{field}\t{'N' if old is None else 'T' + old}\t{new}\n"


def _write_receipt(path: str, fill: list) -> None:
    tmp = path + ".tmp"
    with gzip.open(tmp, "wt", encoding="utf-8", newline="\n") as fh:
        fh.write(HEAD + "\n")
        fh.writelines(_line(*row[:4]) for row in fill)
    os.replace(tmp, path)


def read_receipt(path: str, torn_end: bool = False) -> list:
    """torn_end: a last line without a line end is left out (D.tsv of a run that died before it sent that block)."""
    with (gzip.open if path.endswith(".gz") else open)(path, "rt", encoding="utf-8", newline="") as fh:
        head, *rows = fh.read().split("\n")
    if head != HEAD or (rows[-1:] != [""] and not (rows and torn_end)):
        raise Refused(f"{path} is not a whole receipt")
    if rows.pop():
        print(f"{path}: the last line has no line end and is left out; its block was not sent")
    out = []
    for r in rows:
        sid, field, old, new = r.split("\t")
        if field not in FIELDS or old[:1] not in ("N", "T"):
            raise Refused(f"{path}: bad line {r!r}")
        out.append((sid, field, None if old == "N" else old[1:], new))
    return out


def change(con, rows: list) -> None:
    """[(series_id, field, from, to)] in the caller's transaction: exactly these cells, each read back."""
    for field in FIELDS:
        part = [(to, sid, was) for sid, f, was, to in rows if f == field]
        if not part:
            continue
        n = con.executemany(f"UPDATE series SET {field}=? WHERE series_id=? AND {field} IS ?", part).rowcount
        if n != len(part):
            raise Refused(f"{field}: {n:,} cells changed, {len(part):,} expected")
        for to, sid, _was in part:
            if con.execute(f"SELECT {field} FROM series WHERE series_id=?", (sid,)).fetchone() != (to,):
                raise Refused(f"{sid}: {field} does not read back as {to!r}")


def change_in_batches(con, rows: list) -> None:
    """Commits after each batch. On any failure the open transaction is rolled back by main() and the count is said."""
    longest = 0.0
    for k in range(0, len(rows), BATCH):
        if k:
            time.sleep(PAUSE)
        t = time.monotonic()
        con.execute("BEGIN IMMEDIATE")
        try:
            change(con, rows[k:k + BATCH])
            con.execute("COMMIT")
        except BaseException:
            print(f"STOPPED: {k:,} of {len(rows):,} cells are written; the others are as before")
            raise
        longest = max(longest, time.monotonic() - t)
    print(f"written and read back: {len(rows):,}; longest transaction {longest:.1f} s")


def still_filled(con, receipt: list) -> tuple[list, int]:
    """The cells of a receipt that hold its value now, turned round, and how many hold the old one. One with a third value is
    refused: somebody changed it later."""
    out, back = [], 0
    for k in range(0, len(receipt), 500):        # 500 at a time: one lock for each SELECT, not one for each cell
        part = receipt[k:k + 500]
        got = {r[0]: r[1:] for r in con.execute(f"SELECT series_id, {', '.join(FIELDS)} FROM series WHERE series_id IN "
                                                f"({','.join('?' * len(part))})", [r[0] for r in part])}
        for sid, field, old, new in part:
            now = got[sid][FIELDS.index(field)] if sid in got else "no row"
            if now == new:
                out.append((sid, field, new, old))
            elif now == old:
                back += 1
            else:
                raise Refused(f"{sid}: {field} is {now!r}, not {new!r}: changed after the receipt")
    return out, back


def _blank(v) -> bool:
    return v is None or not str(v).strip()


def d1_blocks(rows: list) -> list:
    """[(database, field, [(series_id, from, to)])]: the SELECT and the UPDATEs of a block fit one command line."""
    out, size, key = [], 0, None
    for sid, field, was, to in sorted(rows, key=lambda r: (r[1], str(r[2]), str(r[3]), r[0])):
        k = (CATALOG_SHARD_FOR.get(sid.split(":")[0], PRIMARY_DB), field)
        n = 2 * (len(_lit(sid)) + 1) + (0 if key == (k, was, to) else 150 + len(_lit(was)) + len(_lit(to)))
        if not out or out[-1][:2] != k or size + n > SQL_CHARS:
            out.append((*k, []))
            size, n = 0, 2 * (len(_lit(sid)) + 1) + 150 + len(_lit(was)) + len(_lit(to))
        out[-1][2].append((sid, was, to))
        size, key = size + n, (k, was, to)
    return out


def d1_updates(field: str, todo: list) -> list[str]:
    groups = collections.defaultdict(list)
    for sid, was, to in todo:
        groups[(None if _blank(was) else was, to)].append(_lit(sid))
    return [f"UPDATE series SET {field}={_lit(to)} WHERE series_id IN ({','.join(ids)}) AND "
            + (f"({field} IS NULL OR trim({field})='')" if was is None else f"{field}={_lit(was)}")
            for (was, to), ids in groups.items()]


def d1_run(run, rows: list, act: str, undo_path: str | None = None) -> collections.Counter:
    """run(database, sql) -> [{results, meta}] (core.d1_remote.run_json). act: probe (one block, reads), verify (all, reads),
    apply. An empty cell is NULL or blank text: D1 may hold the other of the two."""
    blocks, total = d1_blocks(rows), collections.Counter()
    for k, (db, field, block) in enumerate(blocks[:1] if act == "probe" else blocks, 1):
        look = f"SELECT series_id, {field} AS v FROM series WHERE series_id IN ({','.join(_lit(b[0]) for b in block)})"

        def stand(answers):
            got = {x["series_id"]: x["v"] for a in answers for x in (a.get("results") or [])}
            same = lambda v, w: v == w or (_blank(v) and _blank(w))  # noqa: E731
            st = ["no row" if s not in got else "to do" if same(got[s], was) else "done" if same(got[s], to) else "another value"
                  for s, was, to in block]
            return got, st, collections.Counter(st)

        def meta(answers, name):
            return sum(int((a.get("meta") or {}).get(name) or 0) for a in answers)
        ans = run(db, look)
        got, st, n = stand(ans)
        read = meta(ans, "rows_read")
        total.update({"rows_read": read, **n})
        print(f"block {k} of {len(blocks)} ({db}): {len(block):,} ids, rows_read {read:,}, {dict(n)}", flush=True)
        if not 0 < read <= READ_LIMIT * len(block):
            raise Refused(f"rows_read {read:,} for {len(block):,} ids: the primary key is not used, or it was not measured")
        if act != "apply":
            continue
        if n["no row"] or n["another value"]:
            raise Refused(f"a cell of block {k} has another value or no row: {[b[0] for b, s in zip(block, st) if s not in ('to do', 'done')][:3]}")
        todo = [b for b, s in zip(block, st) if s == "to do"]
        if not todo:
            continue
        if undo_path:
            with open(undo_path, "a", encoding="utf-8", newline="\n") as fh:             # on disk before the write
                if fh.tell() == 0:
                    fh.write(HEAD + "\n")
                fh.writelines(_line(s, field, got[s], to) for s, _was, to in todo)
                fh.flush()
                os.fsync(fh.fileno())
        ans = run(db, "; ".join([*d1_updates(field, todo), look]))
        _got, _st, n = stand(ans[-1:])
        changes, read = meta(ans[:-1], "changes"), meta(ans, "rows_read")
        total.update({"rows_read": read, "rows_written": meta(ans, "rows_written"), "changes": changes})
        if n != {"done": len(block)} or changes != len(todo):
            raise Refused(f"block {k} is not as planned after the write: {dict(n)}, changes {changes:,} of {len(todo):,}. Run verify")
        if read > 2 * READ_LIMIT * len(block):
            raise Refused(f"block {k}: {read:,} rows read")
        time.sleep(PAUSE)
    print("total:", dict(total))
    return total


def report(plan: dict, other, label: str) -> None:
    fill = plan["fill"]
    print(f"cells to fill: {len(fill):,}; already have this value: {plan['same']:,}; "
          f"have ANOTHER value and stay as they are: {sum(plan['kept'].values()):,}")
    for (f, old, new), k in plan["kept"].most_common(10):
        print(f"   kept {k:,}: {f} {old!r}, the list says {new!r}")
    if other:
        print(f"{label}: {sum(other.values()):,} {dict(other.most_common(10))}")
    c = collections.Counter((s, f, new) for _i, f, _o, new, s in fill)
    for (s, f, new), k in c.most_common(25):
        print(f"   {k:>10,}  {s}  {f} = {new}")
    if len(c) > 25:
        print(f"   ... and {len(c) - 25:,} more values")
    by_db = collections.Counter()
    for _i, _f, _o, new, s in fill:
        by_db[CATALOG_SHARD_FOR.get(s, PRIMARY_DB)] += len(new.encode())
    print(f"text added, in bytes: {dict(by_db)}")
    print(f"plan sha256: {plan_sha256(fill)}")


def main_d1(a, ap) -> int:
    if a.d1 == "apply" and not (a.receipt and not a.receipt.endswith(".gz")):
        ap.error("--d1 apply needs --receipt <new file>.tsv")
    try:
        if d1_remote.is_cut_over():
            raise Refused("after T0 D1 is frozen: the site reads the local catalogue")
        rows = read_receipt(a.of, torn_end=a.d1 == "undo")
        if a.d1 == "undo":
            rows = [(sid, f, new, old) for sid, f, old, new in rows]
        elif a.plan_sha256 != plan_sha256([(*x, None) for x in rows]):
            raise Refused(f"{a.of} is another plan than {a.plan_sha256}")
        if a.d1 == "apply":
            con = catalog_path.connect_path(a.db or catalog_path.catalog_path(), write=False, timeout=180.0)
            try:
                left = still_filled(con, rows)[1]
            finally:
                con.close()
            if left:
                raise Refused(f"the local fill is not complete: {left:,} of {len(rows):,} cells are still as before")
            print(f"local catalogue: all {len(rows):,} cells are filled")
        print(f"{len(rows):,} cells, {len(d1_blocks(rows)):,} blocks")
        d1_run(d1_remote.run_json, rows, "apply" if a.d1 == "undo" else a.d1, a.receipt)
        return 0
    except Refused as e:
        print(f"REFUSED: {e}")
        return 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                 allow_abbrev=False)
    what = ap.add_mutually_exclusive_group(required=True)
    what.add_argument("--values", help="the list (tab-separated)")
    what.add_argument("--rule", choices=sorted(RULES))
    what.add_argument("--undo", metavar="RECEIPT")
    what.add_argument("--of", metavar="RECEIPT", help="with --d1: the receipt of the local fill (undo: the receipt of --d1 apply)")
    ap.add_argument("--source", action="append", default=[], help="the source of the list; repeat for more")
    ap.add_argument("--db", default=None, help="another catalogue file (default: the catalogue)")
    ap.add_argument("--receipt", help="where --apply writes the way back (a new file)")
    ap.add_argument("--plan-sha256", help="the hash that the reviewed plan printed; --apply needs it")
    ap.add_argument("--d1", choices=("probe", "apply", "verify", "undo"))
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    if a.values and not a.source:
        ap.error("--values needs --source")
    if a.rule and a.source:
        ap.error("--rule has its own source")
    if a.apply and not a.undo and not (a.receipt and a.plan_sha256):
        ap.error("--apply needs --receipt and --plan-sha256")
    if a.receipt and os.path.exists(a.receipt):
        ap.error(f"{a.receipt} exists")
    if bool(a.d1) != bool(a.of) or (a.d1 and (a.apply or (a.db and a.d1 != "apply"))):
        ap.error("--d1 and --of go together, without --apply; --db only with --d1 apply")
    if a.d1:
        return main_d1(a, ap)
    con = catalog_path.connect_path(a.db or catalog_path.catalog_path(), write=a.apply, timeout=180.0)
    con.isolation_level = None
    con.execute("PRAGMA cache_size=-500000")     # KB: a batch stays in memory, so readers are not stopped before the commit
    try:
        if a.undo:
            rows, back = still_filled(con, read_receipt(a.undo))
            print(f"cells to take back: {len(rows):,}; already as before: {back:,}")
        else:
            want, other, wrong = (*RULES[a.rule](con), {}) if a.rule else read_values(a.values)
            plan = make_plan(con, want, [a.rule] if a.rule else a.source, wrong)
            report(plan, other, "series without a rule, by code" if a.rule else "rows with a field this tool does not fill")
            rows = [(sid, f, old, new) for sid, f, old, new, _s in plan["fill"]]
            if a.plan_sha256 and a.plan_sha256 != plan_sha256(plan["fill"]):
                raise Refused(f"this is another plan than {a.plan_sha256}")
        if not a.apply:
            print("PLAN ONLY: nothing written (--apply writes)")
            return 0
        if not a.undo:
            _write_receipt(a.receipt, plan["fill"])
        change_in_batches(con, rows)
        return 0
    except Refused as e:
        print(f"REFUSED: {e}")
        return 1
    finally:
        if con.in_transaction:
            con.execute("ROLLBACK")
        con.close()


if __name__ == "__main__":
    if "--apply" not in sys.argv[1:]:
        sys.exit(main())                     # reads only: no lock
    else:
        with catalog_path.write_session():   # after T0: the single-writer lock
            sys.exit(main())
