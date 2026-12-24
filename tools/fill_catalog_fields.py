"""Fill EMPTY unit and frequency cells of the catalogue from a list, or from a rule. A plan by default.

core/broaden_catalog.py catalogues a series with an empty unit ("honest", never fabricated). This tool is the way to
fill it later, when the unit is known from the publisher's own words. It never replaces a value that is there.

  python tools/fill_catalog_fields.py --source adb --values units.tsv              # the plan; writes nothing
  python tools/fill_catalog_fields.py --rule noaa                                  # the plan of a built-in rule
  ... --plan-sha256 SHA --receipt R.tsv.gz --apply                                  # local catalogue, one transaction
  python tools/fill_catalog_fields.py --undo R.tsv.gz [--apply]                    # empty again what R filled
  ... --d1-sql FOLDER                                                              # SQL files for D1; runs nothing

THE LIST is UTF-8, tab-separated, with a header line that has series_id, field and value (more columns are allowed and
ignored). `field` is unit or frequency; rows with another field are counted and left out (geography is in the search
index, so it needs another tool). A series that the publisher gives no unit for is left out of the list, never sent
with an empty value.

REFUSED, with nothing written: a field value that is empty, too long or has a line break or tab; two values for one cell;
a series that is not in the catalogue, or is in a source that was not named; a licence that is not reservable.
A cell that has another value already is KEPT and counted.

The plan prints a sha256 of its cells (id, field, old, new). --apply makes the plan again and writes only when it is that
same plan, so what was reviewed is what is written.

--apply takes BEGIN IMMEDIATE before it reads, writes the receipt (the ids and the exact old cell, NULL or text) before it
commits, and reads every cell back before the commit. The search index is not touched: it has no unit.
D1 before T0: --d1-sql writes `UPDATE ... WHERE series_id IN (...)` by primary key, again only for empty cells. Each filled
row is one row written. FOLDER/<database>.measure.sql is the statement with the most ids, as a SELECT: run it
first, read meta.rows_read, divide by its ids and multiply by the rows of the plan.FOLDER/undo has the way back, which empties only cells that still have the value of this plan. After T0 the
site reads the local catalogue.
"""
from __future__ import annotations

import argparse
import collections
import csv
import gzip
import hashlib
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))
from core import catalog_path  # noqa: E402
from core.sync_state_d1 import CATALOG_SHARD_FOR, MAX_FILE_BYTES, _lit  # noqa: E402

FIELDS = ("unit", "frequency")
MAX_LEN = 120
STMT_BYTES = 90_000                      # D1 refuses a statement over 100 KB
PRIMARY_DB = "econ-catalog"


class Refused(RuntimeError):
    pass


def read_values(path: str) -> tuple[dict, collections.Counter]:
    """{(series_id, field): value} and the count of rows with a field this tool does not fill."""
    out, other = {}, collections.Counter()
    with open(path, encoding="utf-8", newline="") as fh:
        r = csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)
        if not {"series_id", "field", "value"} <= set(r.fieldnames or ()):
            raise Refused(f"{path}: the header needs series_id, field and value; it has {r.fieldnames}")
        for row in r:
            if row["field"] not in FIELDS:
                other[row["field"]] += 1
                continue
            _put(out, row["series_id"], row["field"], row["value"], f"{path} line {r.line_num}")
    return out, other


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


def make_plan(con, want: dict, sources: list[str]) -> dict:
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
        if old is None or not str(old).strip():
            fill.append((sid, field, old, new, have[sid][0]))
        elif old == new:
            same += 1
        else:
            kept[(field, old, new)] += 1
    fill.sort()
    return {"fill": fill, "same": same, "kept": kept}


def plan_sha256(fill: list) -> str:
    h = hashlib.sha256()
    for sid, field, old, new, _s in fill:
        h.update(repr((sid, field, old, new)).encode("utf-8"))
    return h.hexdigest()


def _write_receipt(path: str, fill: list) -> None:
    tmp = path + ".tmp"
    with gzip.open(tmp, "wt", encoding="utf-8", newline="\n") as fh:
        fh.write("series_id\tfield\told\tnew\n")
        for sid, field, old, new, _s in fill:
            fh.write(f"{sid}\t{field}\t{'N' if old is None else 'T' + old}\t{new}\n")
    os.replace(tmp, path)


def read_receipt(path: str) -> list:
    with gzip.open(path, "rt", encoding="utf-8", newline="") as fh:
        head, *rows = fh.read().split("\n")
    if head != "series_id\tfield\told\tnew" or rows.pop() != "":
        raise Refused(f"{path} is not a whole receipt")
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


def d1_statements(fill: list):
    """Yield (database, (SET, WHERE), (SET, WHERE) of the way back, ids). By primary key, one value for each statement;
    only empty cells are filled, and only cells that still have this value are emptied again."""
    groups = collections.defaultdict(list)
    for sid, field, _old, new, source in fill:
        groups[(CATALOG_SHARD_FOR.get(source, PRIMARY_DB), field, new)].append(_lit(sid))
    for (db, field, new), ids in sorted(groups.items()):
        v = _lit(new)
        do = (f"SET {field}={v}", f"({field} IS NULL OR trim({field})='')")
        undo = (f"SET {field}=NULL", f"{field}={v}")
        room = STMT_BYTES - max(len(" ".join(x).encode()) for x in (do, undo)) - 60     # 60: the fixed words
        buf, size = [], 0
        for x in ids:
            b = len(x.encode()) + 1
            if buf and size + b > room:
                yield db, do, undo, buf
                buf, size = [], 0
            buf.append(x)
            size += b
        yield db, do, undo, buf


def write_d1(fill: list, folder: str) -> collections.Counter:
    if os.path.exists(folder) and os.listdir(folder):
        raise Refused(f"{folder} is not empty")
    os.makedirs(os.path.join(folder, "undo"), exist_ok=True)
    n, files = collections.Counter(), collections.defaultdict(list)
    for db, do, undo, ids in d1_statements(fill):
        inn = f" AND series_id IN ({','.join(ids)});"
        sql, back = (f"UPDATE series {s} WHERE {w}{inn}" for s, w in (do, undo))
        if len(ids) > n[(db, "ids in the measure statement")]:                # the statement with the most ids
            n[(db, "ids in the measure statement")] = len(ids)
            with open(os.path.join(folder, f"{db}.measure.sql"), "w", encoding="utf-8", newline="\n") as fh:
                fh.write(f"SELECT COUNT(*) FROM series WHERE {do[1]}{inn}\n")
        if not files[db] or files[db][-1][0] + len(sql.encode()) + 1 > MAX_FILE_BYTES:
            files[db].append([0, [], []])
        cur = files[db][-1]
        cur[0] += len(sql.encode()) + 1
        cur[1].append(sql)
        cur[2].append(back)
        n[(db, "statements")] += 1
        n[(db, "rows written")] += len(ids)
    for db, parts in files.items():
        n[(db, "files")] = len(parts)
        for k, (_size, do, back) in enumerate(parts, 1):
            for path, lines in ((folder, do), (os.path.join(folder, "undo"), back)):
                with open(os.path.join(path, f"{db}.{k:04d}.sql"), "w", encoding="utf-8", newline="\n") as fh:
                    fh.write("\n".join(lines) + "\n")
    return n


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


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    what = ap.add_mutually_exclusive_group(required=True)
    what.add_argument("--values", help="the list (tab-separated)")
    what.add_argument("--rule", choices=sorted(RULES))
    what.add_argument("--undo", metavar="RECEIPT")
    ap.add_argument("--source", action="append", default=[], help="the source of the list; repeat for more")
    ap.add_argument("--db", default=None, help="another catalogue file (default: the catalogue)")
    ap.add_argument("--receipt", help="where --apply writes the way back (a new file)")
    ap.add_argument("--plan-sha256", help="the hash that the reviewed plan printed; --apply needs it")
    ap.add_argument("--d1-sql", metavar="FOLDER")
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
    if a.d1_sql and (a.undo or a.apply):
        ap.error("--d1-sql goes with a plan")
    con = catalog_path.connect_path(a.db or catalog_path.catalog_path(), write=a.apply, timeout=180.0)
    con.isolation_level = None
    try:
        if a.apply:
            con.execute("BEGIN IMMEDIATE")
        if a.undo:
            rows = [(sid, f, new, old) for sid, f, old, new in read_receipt(a.undo)]
            print(f"cells to empty again: {len(rows):,}")
        else:
            want, other = RULES[a.rule](con) if a.rule else read_values(a.values)
            plan = make_plan(con, want, [a.rule] if a.rule else a.source)
            report(plan, other, "series without a rule, by code" if a.rule else "rows with a field this tool does not fill")
            rows = [(sid, f, old, new) for sid, f, old, new, _s in plan["fill"]]
            if a.plan_sha256 and a.plan_sha256 != plan_sha256(plan["fill"]):
                raise Refused(f"this is another plan than {a.plan_sha256}")
            if a.d1_sql:
                for (db, k), v in sorted(write_d1(plan["fill"], a.d1_sql).items()):
                    print(f"D1 {db}: {k} {v:,}")
        if not a.apply:
            print("PLAN ONLY: nothing written (--apply writes)")
            return 0
        change(con, rows)
        if not a.undo:
            _write_receipt(a.receipt, plan["fill"])
        con.execute("COMMIT")
        print(f"written and read back: {len(rows):,}")
        return 0
    except Refused as e:
        print(f"REFUSED, nothing written: {e}")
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
