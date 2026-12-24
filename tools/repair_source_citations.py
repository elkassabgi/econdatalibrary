"""Correct the names, credit lines and citations of six sources in the LOCAL catalogue (T0 plan, item B41).

WHY (2026-12-23). The API and the header of each CSV download print texts from the catalogue. Five FAO sources carry the name of
another dataset, and the Maddison texts name the 2023 version while we hold the 2020 one. tools/source_citations/texts.tsv has
each old text and each new text. cepii_baci is not here: its texts name a release and a date, so the code that loads the data
must write them (a change of its own). D1 is not written: after T0 the local catalogue is the served one.

    python tools/repair_source_citations.py                                  # DRY: the counts, no write
    python tools/repair_source_citations.py --apply --texts-sha256 S --expect-rows N
    python tools/repair_source_citations.py --reverse <run>/old_rows.jsonl   # the way back: DRY, then with --apply and the same options
    python tools/repair_source_citations.py --check-classify <out>/classify.sqlite      # after the reconcile's classify

S is the sha256 of the texts file that was REVIEWED, N the number of series rows of the dry run. --apply writes everything in ONE
transaction or nothing: each cell must hold the exact old text. Each step has its own connection: count, apply, count again. After an
error the last count proves that every cell is old. The old rows are in a file, and the file is read back, before the first write.
--reverse restores the saved bytes, and refuses if one cell is no longer what this tool wrote.

--apply REFUSES before T0, while a desktop pass runs, and when the sha256 or the count is not the given one. It holds the writer lock.

AT T0: step g of S11, after the date repair and before the last `read-d1` of tools/selfhost/reconcile_catalogue.py, which pins the
hash of the catalogue. --check-classify then proves that the held cells of these sources are exactly the ones that this tool made
different, and that no cell of them takes the D1 text.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import pathlib
import sqlite3
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import catalog_path, cutover                     # noqa: E402

SQL_DIR = os.path.join(ROOT, "tools", "source_citations")
TEXTS = os.path.join(SQL_DIR, "texts.tsv")
RECEIPTS = os.path.join(ROOT, "logs", "source_citations")
HEADER = "source_id\ttbl\tfield\told_text\tnew_text"
FIELDS = {"source": ("name", "attribution", "terms_url"), "series": ("citation_short", "citation_long")}
HELD_FIELDS = {"attribution", "terms_url"}                 # the reconcile never applies these two (LICENCE_TEXT)


class Refused(SystemExit):
    pass


def statements(name: str) -> list:
    """The statements of one file of tools/source_citations: comment lines out, a statement ends with `;` at the end of a line."""
    with open(os.path.join(SQL_DIR, name + ".sql"), encoding="utf-8") as fh:
        body = "".join(ln for ln in fh if not ln.lstrip().startswith("--"))
    return [s for s in (p.strip() for p in body.split(";\n")) if s]


def read_texts(path: str) -> tuple:
    """(sha256, [(source_id, tbl, field, old, new)])"""
    with open(path, "rb") as fh:
        body = fh.read()
    lines = body.decode("utf-8").split("\n")
    if lines[0] != HEADER or lines[-1] != "":
        raise Refused(f"REFUSING: {path} has another header, or its last line is cut")
    rows = [tuple(ln.split("\t")) for ln in lines[1:-1]]
    for r in rows:
        if len(r) != 5 or not all(r) or r[2] not in FIELDS.get(r[1], ()) or r[3] == r[4]:
            raise Refused(f"REFUSING: this line of the texts is not usable: {r[:3]}")
    if len({r[:3] for r in rows}) != len(rows):
        raise Refused("REFUSING: the texts name a cell twice")
    return hashlib.sha256(body).hexdigest(), rows


def quiet(db: str) -> None:
    """The live catalogue after T0, where the writer lock that this run holds keeps every other writer out."""
    if not cutover.is_cut_over():
        raise Refused("REFUSING --apply: this is a step after the T0 flag; before it no lock keeps the other writers out")
    live = catalog_path.under(catalog_path.LIVE_STORE_ROOT)
    if os.path.normcase(os.path.realpath(db)) != os.path.normcase(os.path.realpath(live)):
        raise Refused(f"REFUSING --apply: the catalogue is {db}, not {live}")
    if os.path.exists(os.path.join(catalog_path.LIVE_STORE_ROOT, "logs", "local_heavy.lock")):
        raise Refused("REFUSING --apply: a desktop pass runs (logs/local_heavy.lock of the live folder)")


def start(con, rows: list) -> None:
    con.isolation_level = None                                           # the transaction is ours, not the module's
    for s in statements("setup"):
        con.execute(s)
    con.executemany("INSERT INTO temp.cite_text VALUES (?,?,?,?,?)", rows)


def count(db: str, rows: list) -> list:
    """[(source, table, field, cells, old, new, other)], on its own connection."""
    con = catalog_path.connect_path(db, write=False, timeout=180)
    try:
        start(con, rows)
        return [tuple(r) for r in con.execute(statements("count")[0])]
    finally:
        con.close()


def not_all(lines: list, column: int) -> list:
    """The cells of which not every one holds the old (4) or the new (5) text."""
    return [ln[:3] for ln in lines if ln[3] == 0 or ln[column] != ln[3]]


def save(con, folder: str) -> str:
    """The old rows, in a file that is read back."""
    rows = [list(r) for r in con.execute(statements("save")[0])]
    os.makedirs(folder)                                                  # one run, one folder
    path = os.path.join(folder, "old_rows.jsonl")
    with open(path, "x", encoding="utf-8", newline="\n") as fh:
        fh.writelines(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)
        fh.flush()
        os.fsync(fh.fileno())
    if read_saved(path) != rows:
        raise Refused(f"STOPPED: {path} does not hold the rows that were read; nothing is written")
    return path


def read_saved(path: str) -> list:
    with open(path, encoding="utf-8", newline="\n") as fh:
        return [json.loads(ln) for ln in fh]


def in_transaction(con, work) -> None:
    con.execute("BEGIN IMMEDIATE")
    try:
        work()
        con.execute("COMMIT")
    except BaseException:
        if con.in_transaction:
            con.execute("ROLLBACK")
        raise


def write_new(con, folder: str) -> None:
    def work():
        for s in statements("check_before"):
            con.execute(s)
        print(f"old rows: {save(con, folder)}")
        for s in statements("write") + statements("check_after"):
            con.execute(s)
    in_transaction(con, work)


def write_back(con, texts: list, saved: list) -> None:
    """Each saved row, only while the row holds exactly what write_new made of it."""
    new = {(s, t, f): n for s, t, f, _o, n in texts}

    def work():
        for tbl, key, source, *old, meta in saved:
            cells = {f: new[(source, tbl, f)] for f in FIELDS[tbl] if (source, tbl, f) in new}
            if tbl == "source":
                was = dict(zip(FIELDS["source"], old))
                now = {**was, **cells}
                n = con.execute("UPDATE main.source SET name=?, attribution=?, terms_url=? WHERE source_id=? AND name IS ? "
                                "AND attribution IS ? AND terms_url IS ?", (*was.values(), key, *now.values())).rowcount
            else:
                expr = "json_set(?" + "".join(f", '$.{f}', ?" for f in cells) + ")"
                n = con.execute(f"UPDATE main.series SET metadata=? WHERE series_id=? AND metadata IS {expr}",
                                (meta, key, meta, *cells.values())).rowcount
            if n != 1:
                raise Refused(f"STOPPED: {tbl} {key} is no longer what this tool wrote; everything is rolled back")
        left = not_all([tuple(r) for r in con.execute(statements("count")[0])], 4)
        if left:                                                         # the saved file is cut
            raise Refused(f"STOPPED: the saved file does not hold every row, these cells would stay new: {left}")
    in_transaction(con, work)


def check_classify(path: str, rows: list) -> int:
    """The reconcile's result: which cells of our sources are held, and that none takes the D1 text."""
    con = sqlite3.connect(pathlib.Path(path).resolve().as_uri() + "?mode=ro", uri=True)  # plain-open: the reconcile's result file
    try:
        ours = sorted({r[0] for r in rows})
        marks = ",".join("?" * len(ours))
        cells = con.execute("SELECT tbl, key, col, cls, decision FROM cells WHERE tbl IN ('source','series') AND "
                            f"(source IN ({marks}) OR (tbl='source' AND key IN ({marks})))", (*ours, *ours)).fetchall()
    finally:
        con.close()
    held = {(t, k, c) for t, k, c, cls, _d in cells if cls == "LIC-HELD"}
    want = {("source", s, f) for s, t, f, *_ in rows if t == "source" and f in HELD_FIELDS}
    fields = {"name", "attribution", "terms_url", "metadata"}
    takes = sorted((t, k, c) for t, k, c, _cls, d in cells if d == "d1" and c in fields)
    print(f"held cells of the {len(ours)} sources: {len(held)}, wanted {len(want)}")
    if held != want:
        print(f"  not wanted: {sorted(held - want)[:20]}\n  missing: {sorted(want - held)}")
    if takes:
        print(f"  {len(takes)} cells take the D1 text: {takes[:20]}")
    ok = held == want and not takes
    print("OK: the local text stays; owner item 36 must answer `keep local` for the held cells" if ok else "FAILED")
    return 0 if ok else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter, allow_abbrev=False)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--reverse", metavar="OLD_ROWS")
    ap.add_argument("--check-classify", metavar="CLASSIFY_SQLITE")
    ap.add_argument("--texts-sha256")
    ap.add_argument("--expect-rows", type=int, help="the series rows of the dry run")
    a = ap.parse_args(argv)
    sha, rows = read_texts(TEXTS)
    print(f"texts {TEXTS} sha256 {sha}")
    if a.check_classify:
        if a.apply or a.reverse:
            ap.error("--check-classify stands alone")
        return check_classify(a.check_classify, rows)
    db = catalog_path.catalog_path()
    if a.apply:
        if a.texts_sha256 != sha:
            raise Refused(f"REFUSING --apply: --texts-sha256 is {a.texts_sha256}, not that of the texts")
        quiet(db)
    have, then = (5, 4) if a.reverse else (4, 5)                         # the column that must be full before, and after
    word = {4: "old", 5: "new"}
    before = count(db, rows)
    print(f"{db}\n  source, table, field: cells, old, new, other")
    for s, t, f, *n in before:
        print(f"  {s} {t}.{f}: " + ", ".join(f"{x:,}" for x in n))
    series = sum(ln[3] for ln in before if ln[1:3] == ("series", "citation_long"))
    saved = read_saved(a.reverse) if a.reverse else None
    bad = not_all(before, have)
    if saved is not None and sum(r[0] == "series" for r in saved) != series:
        bad.append(("the saved file has another number of series rows",))
    if bad:
        print(f"NOT READY: a cell without the exact {word[have]} text, or no cell: {bad}")
        if a.apply:
            raise Refused("REFUSING --apply: see NOT READY")
        return 1
    if not a.apply:
        print(f"DRY: nothing written (--apply --expect-rows {series} --texts-sha256 {sha} to write)")
        return 0
    if a.expect_rows != series:
        raise Refused(f"REFUSING --apply: {series:,} series rows, --expect-rows says {a.expect_rows}")
    con = catalog_path.connect_path(db, write=True, timeout=180)
    try:
        start(con, rows)
        if saved is not None:
            write_back(con, rows, saved)
        else:
            write_new(con, os.path.join(RECEIPTS, dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ") + f"_{os.getpid()}"))
    except BaseException as e:
        con.close()
        left = not_all(count(db, rows), have)
        print(f"STOPPED ({type(e).__name__}). " + (f"NOT AS BEFORE: {left}" if left else
              f"Counted again: each of the {sum(ln[3] for ln in before):,} cells still holds the {word[have]} text"))
        raise
    con.close()
    after = count(db, rows)
    wrong = not_all(after, then) + [ln[:3] for ln, was in zip(after, before) if ln[3] != was[3]]
    print(f"{'FAILED' if wrong else 'OK'}: {series:,} series rows and their sources hold the {word[then]} texts" +
          (f"; read back wrong: {wrong}" if wrong else ""))
    return 1 if wrong else 0


if __name__ == "__main__":
    if "--apply" in sys.argv[1:]:
        with catalog_path.write_session():
            sys.exit(main())
    sys.exit(main())
