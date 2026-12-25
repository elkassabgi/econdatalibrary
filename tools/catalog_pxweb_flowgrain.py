"""tools/catalog_pxweb_flowgrain.py — flow-grain (per-table) catalog for the 9 PxWeb giants.

broaden_catalog DEFERS these sources (each >50k series). Their natural, honest grain is
PER-TABLE: one catalog row per PxWeb table, titled with the source's OWN table title (never
fabricated), one downloadable CSV per table. This tool builds those rows.

Per source: scan the parquet store for distinct table prefixes (series_key minus the =dim
parts), compute each table's real min/max obs_date + row count, join the real title from the
source's cached _catalog.json (id/path match; falls back to the table id — honest, not made
up), and insert one `series` row:
    series_id = "<source>:<full_prefix>"   (derive strips "<source>:" -> the parquet prefix)
    title     = source table title | table id
    start/end = real min/max obs_date ;  frequency = NULL (PxWeb parquets carry no freq col)
    license_id/source_id = the existing source row
Idempotent per source (DELETE+reinsert). Does NOT touch the license table / reservable flags.
The DELETE+reinsert writes ALL rows of the source again: a date, a title or a field that another tool repaired is lost, and so is
the row of a table that the store has no longer. --dry-run says how many old rows would change or go away. --add-only writes no old row.
A run without --add-only gives no row to a new table. It is a DRY RUN ONLY, for every source, unless a person names one --source and the exact numbers of a dry run made
just before: --take-away N (old rows that go away), --change N (old rows that change) and --old-list SHA256 (of the list of both, printed by the
dry run and equal to <source>_old.tsv of --report; the same numbers with other rows are refused too). Anything else writes nothing.

  python tools/catalog_pxweb_flowgrain.py --dry-run [--catalogue COPY]   # scan + report, write nothing; COPY: read this copy of the catalogue
  python tools/catalog_pxweb_flowgrain.py --source ssb --take-away N --change N --old-list SHA256   # writes ALL rows of the source again
  python tools/catalog_pxweb_flowgrain.py --add-only --source cso --leave-out ids.txt --expect N [--dry-run --report DIR]
      only tables without a row get one, in ONE transaction with their search rows. ids.txt: one series_id on each line that gets no
      row. N = the number of new rows of the reviewed dry run; another number writes nothing. --report DIR writes the two lists,
      and <source>_added.tsv: the rows that this run would add, after --leave-out and --titles.
      A run that writes needs --report too: <source>_written_<UTC>.tsv is the list of the rows that it made, a new file each time, for --take-out.
      A row whose CSV is not made yet is a table that a user finds and cannot download: make the CSVs first.
  python tools/catalog_pxweb_flowgrain.py --source cso --take-out ids.txt --added cso_written_<UTC>.tsv --expect N [--dry-run]
      takes rows of --add-only out again, with their search rows: only ids of that list whose row is still as that list says.
      A new row needs the publisher's title: from _catalog.json, or from --titles FILE (series_id, tab, the publisher's title).
"""
from __future__ import annotations
import argparse, datetime as dt, glob, hashlib, json, os, pathlib, sqlite3, time
import pyarrow.compute as pc
import pyarrow.parquet as pq

# DERIVED, NEVER HARDCODED. These were absolute D: paths from the workstation cutover; the
# store now lives on E:, so a re-run would have globbed a directory that does not exist and
# reported "0 tables" for every source — a silent zero, not an error. Deriving from __file__
# is the convention the ingest jobs already state for exactly this reason.
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data", "clean_full")
import sys  # noqa: E402
sys.path.insert(0, ROOT)
from core import catalog_path  # noqa: E402 - the one catalogue resolver (no ECONDL_CATALOG override: plan 4a)
from core.titles import clean_title  # noqa: E402 - one rule for title line breaks (2026-10-01)
def _require_store():
    """Fail loudly rather than catalogue nothing. Called from main(), NOT at import: an
    import-time SystemExit makes the module untestable wherever the store is absent (CI ignores
    data/), and the guard is about what a RUN does, not about what an import does."""
    if not os.path.isdir(DATA):
        raise SystemExit(f"parquet store not found at {DATA} — refusing to report empty scans")
SOURCES = ["ssb", "stat_slovenia", "stat_latvia", "dst", "scb", "statfin", "hagstofa", "stat_estonia", "bfs"]
PREFIX_RE = r"^(?P<p>.*?):[^:=]*="   # capture full prefix up to the first ":dimname="


def _norm(tid: str) -> str:
    """Normalize a table id for title matching: drop a trailing .px/.PX, keep the rest."""
    t = tid.strip()
    if t.lower().endswith(".px"):
        t = t[:-3]
    return t


def _last_seg(prefix: str) -> str:
    return _norm(prefix.split(":")[-1])


# (title field, id fields) per catalogue shape. PxWeb ships {"text","id"/"path"}; CSO PxStat
# ships {"MtrTitle","MtrCode"}. Both are the PUBLISHER'S OWN table title — the point of
# reading these at all is that a table's name is never invented here (the fallback is the
# real table id, which is honest if terse).
_TITLE_SHAPES = [("text", ("id", "path")), ("MtrTitle", ("MtrCode",))]


def _address(path: str) -> str:
    """'Db/b/T05301.px' or 'Db:b:T05301.px' -> 'db:b:t05301'."""
    return _norm(":".join(p for p in str(path).replace("/", ":").split(":") if p)).lower()


# Store keys of the form <label>:<table>. The label is ours, so such a key does not say in which folder the table is.
NO_FOLDER = {"ssb", "si", "dst", "bfs", "cso"}


def title_for(tmap: dict, prefix: str) -> str | None:
    """The publisher's title of the table at `prefix`: by its FULL address, with or without the store's own first
    part ('ICE:', 'LV:'). The last part alone decides only where two folders cannot be compared: the store key has no
    folder, or the entry of the list has no address. Else a table that is gone from its address would get the title
    of its namesake in another folder."""
    full = _address(prefix)
    first, _, rest = full.partition(":")
    tid = _last_seg(prefix).lower()
    title = tmap.get(full) or tmap.get(rest) or tmap.get("no address/" + tid)
    if not title and (not rest or (first in NO_FOLDER and ":" not in rest)):
        title = tmap.get("any/" + tid)
    return title


def build_title_map(src: str) -> dict:
    """{address, "any/<last part>" or "no address/<last part>" -> title} from the source's _catalog.json (empty if
    absent). Read it with title_for(). "no address/" holds only the entries that name no folder.

    ONE LAST PART CAN BE TWO TABLES: a publisher can use the same one in two folders. A last part that stands for two
    different titles is therefore no key: such a table gets its title by its address, or none."""
    catp = os.path.join(DATA, src, "_catalog.json")
    if not os.path.exists(catp):
        return {}
    cat = json.load(open(catp, encoding="utf-8"))
    if not isinstance(cat, list):
        return {}
    m, two = {}, set()
    for e in cat:
        if not isinstance(e, dict):
            continue
        for tfield, keyfields in _TITLE_SHAPES:
            text = (e.get(tfield) or "").strip()
            if not text:
                continue
            names = [str(e[f]) for f in keyfields if e.get(f)]
            has_address = any("/" in v for v in names)
            for v in names:
                last = _norm(v.split("/")[-1]).lower()
                if "/" in v:
                    m.setdefault(_address(f"{e.get('db') or ''}/{v}"), text)
                if m.setdefault("any/" + last, text) != text:
                    two.add(last)
                if not has_address:
                    m.setdefault("no address/" + last, text)
    for last in two:
        m.pop("any/" + last)
        m.pop("no address/" + last, None)
    return m


def scan_prefixes(src: str) -> dict:
    """{prefix -> [min_iso, max_iso, count]} over all of the source's parquet files."""
    agg: dict[str, list] = {}
    files = sorted(f for f in glob.glob(os.path.join(DATA, src, "*.parquet")))
    for f in files:
        pf = pq.ParquetFile(f)
        for batch in pf.iter_batches(columns=["series_key", "obs_date"], batch_size=500_000):
            keys = batch.column("series_key")
            p = pc.extract_regex(keys, pattern=PREFIX_RE).field("p")
            # extract_regex yields an EMPTY (not null) capture for a key with no "=" dim
            # part (a time-only table, key == the table prefix); treat null-OR-empty as
            # "no usable prefix" and fall back to the whole key, else those tables all
            # collapse into one junk "<source>:" entry.
            usable = pc.and_(pc.invert(pc.is_null(p)), pc.not_equal(p, ""))
            pref = pc.if_else(usable, p, keys)
            import pyarrow as pa
            tbl = pa.table({"p": pref, "d": batch.column("obs_date")})
            grp = tbl.group_by("p").aggregate([("d", "min"), ("d", "max"), ("d", "count")])
            ps = grp.column("p").to_pylist()
            mn = grp.column("d_min").to_pylist()
            mx = grp.column("d_max").to_pylist()
            ct = grp.column("d_count").to_pylist()
            for p, a, b, c in zip(ps, mn, mx, ct):
                ai = a.isoformat() if a is not None else None
                bi = b.isoformat() if b is not None else None
                cur = agg.get(p)
                if cur is None:
                    agg[p] = [ai, bi, c]
                else:
                    if ai and (cur[0] is None or ai < cur[0]): cur[0] = ai
                    if bi and (cur[1] is None or bi > cur[1]): cur[1] = bi
                    cur[2] += c
    return agg


IMPLAUSIBLE_BEFORE = 1500        # no PxWeb series starts before this; such a date is a parse defect
KNOWN_DEFECTS = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             "flowgrain_known_store_defects.txt")


def known_store_defects(src: str) -> set:
    """series_ids for THIS source whose STORE range is itself a defect (ledger R722/R724).

    tools/refresh_flowgrain_dates.py has excluded these from every write since 2026-09-05. This
    tool did not read the file at all, so a re-catalogue wrote the defective store range straight
    over the hand-applied correction - and the date tool could not put it back afterwards, because
    it only builds a plan entry when catalogue and store DISAGREE. Once the store value is in the
    catalogue they agree, and the exclusion never fires again. So the gate has to live here too.
    """
    out = set()
    if not os.path.exists(KNOWN_DEFECTS):
        raise SystemExit(f"refusing to catalogue: {KNOWN_DEFECTS} is missing, so the R722 "
                         f"exclusions cannot be applied")
    with open(KNOWN_DEFECTS, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            sid = line.split("\t")[0].strip()
            if sid.split(":")[0] == src:
                out.add(sid)
    return out


def _year(d) -> int | None:
    try:
        return int(str(d)[:4])
    except (TypeError, ValueError):
        return None


COLS = ("series_id", "source_id", "title", "frequency", "unit", "geography", "category", "license_id", "start_date", "end_date",
        "last_updated", "metadata")


def old_text(changed: list, gone: list) -> str:
    return ("series_id\twhat\tin_the_catalogue\ta_full_run_would_write\n" + "".join(f"{k}\t{c}\t{x}\t{y}\n" for k, c, x, y in changed)
            + "".join(f"{k}\tthe row goes away\t\t\n" for k in gone))


def old_sha(changed: list, gone: list) -> str:
    return hashlib.sha256(old_text(changed, gone).encode("utf-8")).hexdigest()


def refuse_loss(src: str, changed: list, gone: list, a) -> None:
    """A row that goes away is a table that a user can open today; a row that changes can lose a repaired date or name."""
    n, g = len({c[0] for c in changed}), len(gone)
    if (g, n) == (a.take_away, a.change) and old_sha(changed, gone) != a.old_list:
        raise SystemExit(f"refused, and nothing is written: {src}: the numbers are right, but these are not the rows of --old-list. Make and read the dry run again")
    if (g, n) != (a.take_away, a.change):
        raise SystemExit(f"refused, and nothing is written: {src}: {g:,} old row(s) would go away, for example {gone[0] if gone else '-'}, and {n:,} would "
                         f"change, for example {changed[0][0] if changed else '-'}; --take-away is {a.take_away} and --change is {a.change}. Read the "
                         f"lists of --dry-run --report. --add-only writes no old row")


def compare(conn, src: str, rows: list) -> tuple:
    """(new rows, [(series_id, column, old, new)] of the old rows that a full run would change, the old ids it would take away)."""
    old = {r["series_id"]: tuple(r) for r in conn.execute(f"SELECT {','.join(COLS)} FROM series WHERE source_id=?", (src,))}
    now = {r[0]: r for r in rows}
    changed = [(k, c, a, b) for k in sorted(old.keys() & now.keys()) for c, a, b in zip(COLS, old[k], now[k]) if a != b]
    return [r for r in rows if r[0] not in old], changed, sorted(old.keys() - now.keys())


def write_rows(folder: str, name: str, new: list, mode: str = "w", to_disk: bool = False) -> None:
    os.makedirs(folder, exist_ok=True)
    with open(os.path.join(folder, name), mode, encoding="utf-8", newline="\n") as f:
        f.write("series_id\tstart_date\tend_date\ttitle\n")
        f.writelines(f"{r[0]}\t{r[8] or ''}\t{r[9] or ''}\t{r[2]}\n" for r in new)
        if to_disk:
            f.flush()
            os.fsync(f.fileno())


def write_report(folder: str, src: str, new: list, changed: list, gone: list) -> None:
    write_rows(folder, f"{src}_new.tsv", new)
    with open(os.path.join(folder, f"{src}_old.tsv"), "w", encoding="utf-8", newline="\n") as f:
        f.write(old_text(changed, gone))


def add_rows(conn, src: str, new: list, folder: str) -> None:
    """The new rows, their search rows and the list of them, all or nothing. The transaction began before the rows were compared."""
    name = f"{src}_written_{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S%fZ}.tsv"
    of_src = f"SELECT {','.join(COLS)} FROM series WHERE source_id=?"
    try:
        was = [tuple(r) for r in conn.execute(of_src + " ORDER BY series_id", (src,))]
        before = len(was)
        conn.executemany(f"INSERT INTO series ({','.join(COLS)}) VALUES ({','.join('?' * len(COLS))})", new)
        conn.execute("CREATE TEMP TABLE added(series_id TEXT PRIMARY KEY)")
        conn.executemany("INSERT INTO added VALUES (?)", [(r[0],) for r in new])
        # one statement for all ids: series_fts has no index on series_id, so each statement reads the whole index
        conn.execute("DELETE FROM series_fts WHERE series_id IN (SELECT series_id FROM added)")
        conn.executemany("INSERT INTO series_fts(series_id,title,geography) VALUES (?,?,?)", [(r[0], r[2], r[5]) for r in new])
        after = conn.execute("SELECT COUNT(*) FROM series WHERE source_id=?", (src,)).fetchone()[0]
        found = conn.execute("SELECT COUNT(*) FROM series_fts WHERE series_id IN (SELECT series_id FROM added)").fetchone()[0]
        if after != before + len(new) or found != len(new):
            raise SystemExit(f"NOTHING WRITTEN: {before:,} rows before, {after:,} after, {len(new):,} new, {found:,} in the search")
        if was != [tuple(r) for r in conn.execute(of_src + " AND series_id NOT IN (SELECT series_id FROM added) ORDER BY series_id", (src,))]:
            raise SystemExit("NOTHING WRITTEN: an old row is not as it was")
        write_rows(folder, name, new, "x", to_disk=True)                                 # before the commit: rows without their list have no way back
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    print(f"[add-only] {src}: {before:,} rows before, {after:,} after; the {len(new):,} new rows are in the search; the old rows are as before; "
          f"list for the way back: {name}")


def add_only(conn, src: str, rows: list, a) -> None:
    left = set()
    if a.leave_out:
        with open(a.leave_out, encoding="utf-8") as f:
            left = {x.strip() for x in f if x.strip()}
    new = compare(conn, src, rows)[0]
    no_row = left - {r[0] for r in new}
    if no_row:
        raise SystemExit(f"refused: {len(no_row)} id(s) of --leave-out are not new tables of {src}, for example {sorted(no_row)[0]}")
    new = [r for r in new if r[0] not in left]
    if a.only:
        with open(a.only, encoding="utf-8") as f:
            only = {x.strip() for x in f if x.strip()}
        no_row = only - {r[0] for r in new}
        if no_row or not only:
            raise SystemExit(f"refused: {len(no_row)} of the {len(only)} id(s) of --only are not new tables of {src}, for example {min(no_row, default='-')}")
        left, new = {r[0] for r in new} - only, [r for r in new if r[0] in only]
    if a.titles:
        with open(a.titles, encoding="utf-8") as f:
            more = {k: clean_title(clean_title(v)[:500]) for k, _tab, v in (x.rstrip("\n").partition("\t") for x in f) if v.strip()}
        # the file wins: a person made it for these ids, and it can be newer than _catalog.json
        new = [(*r[:2], more.get(r[0], r[2]), *r[3:]) for r in new]
    bare = [r[0] for r in new if r[2] == _last_seg(r[0])]
    if bare:
        print(f"[add-only] {src}: {len(bare):,} new row(s) have no title of the publisher, for example {bare[0]}")
    print(f"[add-only] {src}: {len(new):,} new row(s), {len(left):,} left out")
    if not all(r[7] for r in new):
        raise SystemExit(f"refused: {src} has no licence in the source table")
    if a.dry_run:
        if a.report:
            write_rows(a.report, f"{src}_added.tsv", new)
        return
    if bare:
        raise SystemExit(f"refused: {len(bare)} new row(s) without a title. Give --titles, or name them in --leave-out")
    if a.expect != len(new):
        raise SystemExit(f"refused: --expect is {a.expect}, but {len(new)} new row(s) were found. Make and review the dry run again")
    if new:
        add_rows(conn, src, new, a.report)


def take_out(conn, src: str, a) -> None:
    """Rows that --add-only made go out again, with their search rows, in one transaction. No other row can be named."""
    with open(a.take_out, encoding="utf-8") as f:
        ids = {x.strip() for x in f if x.strip()}
    with open(a.added, encoding="utf-8") as f:
        added = {r[0]: tuple(r[1:]) for r in (x.rstrip("\n").split("\t", 3) for x in f) if len(r) == 4}
    if not a.dry_run:
        conn.execute("BEGIN IMMEDIATE")                                   # what is compared is what goes out: no other writer comes between
    now = {r["series_id"]: (r["start_date"] or "", r["end_date"] or "", r["title"]) for r in conn.execute(
        "SELECT series_id, start_date, end_date, title FROM series WHERE source_id=?", (src,))}
    bad = sorted(i for i in ids if i not in added or now.get(i) != added[i])
    if bad:
        raise SystemExit(f"refused: {len(bad)} id(s) are not in the list of the new rows, or their row is not as that list says: {', '.join(bad)}")
    print(f"[take-out] {src}: {len(ids):,} row(s) of the {len(added) - ('series_id' in added):,} new ones")
    if a.dry_run:
        return
    if a.expect != len(ids):
        raise SystemExit(f"refused: --expect is {a.expect}, but {len(ids)} row(s) are named")
    try:
        conn.execute("CREATE TEMP TABLE outgoing(series_id TEXT PRIMARY KEY)")
        conn.executemany("INSERT INTO outgoing VALUES (?)", [(i,) for i in ids])
        n = [conn.execute(f"DELETE FROM {t} WHERE series_id IN (SELECT series_id FROM outgoing)").rowcount for t in ("series", "series_fts")]
        if n != [len(ids)] * 2:
            raise SystemExit(f"NOTHING WRITTEN: {n[0]:,} row(s) and {n[1]:,} search row(s) for {len(ids):,} id(s)")
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    print(f"[take-out] {src}: {len(ids):,} row(s) and their search rows are out")


def open_copy(path: str):
    """A finished copy of the catalogue, read only. The live file is refused: a reader can hold up the pass that writes to it."""
    live = catalog_path.catalog_path()
    if not os.path.isfile(path) or catalog_path._is_build(path) or os.path.exists(live) and os.path.samefile(path, live):
        raise SystemExit(f"refused: --catalogue {path} is not a file, or it is the live catalogue and not a copy")
    beside = [x for x in ("-wal", "-journal", "-shm") if os.path.exists(path + x)]
    if beside:                                                            # immutable=1 would not read them: rows could be missing
        raise SystemExit(f"refused: --catalogue {path} is not a finished copy, {', '.join(beside)} stands beside it")
    return sqlite3.connect(pathlib.Path(os.path.abspath(path)).as_uri() + "?mode=ro&immutable=1", uri=True)   # plain-open: a copy, never the live file


def main(argv=None):
    ap = argparse.ArgumentParser(allow_abbrev=False)  # the lock choice in __main__ reads the exact flag
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--source", action="append")
    ap.add_argument("--add-only", action="store_true", help="write no old row; exactly one --source")
    ap.add_argument("--leave-out", metavar="FILE", help="with --add-only: series ids that get no row")
    ap.add_argument("--only", metavar="FILE", help="with --add-only: only these new series ids get a row; instead of --leave-out")
    ap.add_argument("--titles", metavar="FILE", help="with --add-only: series_id, tab, the publisher's title; it wins over _catalog.json")
    ap.add_argument("--expect", type=int, help="with --add-only: the number of new rows of the reviewed dry run")
    ap.add_argument("--report", metavar="DIR", help="write the new rows, and the old rows that a full run would change or take away")
    ap.add_argument("--take-away", type=int, metavar="N", help="a run without --add-only: exactly N old rows may go away")
    ap.add_argument("--change", type=int, metavar="N", help="a run without --add-only: exactly N old rows may change")
    ap.add_argument("--take-out", metavar="FILE", help="ids of rows of --add-only that go out again (their CSV failed)")
    ap.add_argument("--added", metavar="FILE", help="with --take-out: <source>_written_<UTC>.tsv of the --add-only run")
    ap.add_argument("--old-list", metavar="SHA256", help="a run without --add-only: the sha256 of <source>_old.tsv of the dry run")
    ap.add_argument("--catalogue", metavar="FILE", help="with --dry-run: a finished copy of the catalogue to read, and not the live file")
    a = ap.parse_args(argv)
    if a.catalogue and not a.dry_run:
        ap.error("--catalogue is a copy to read: it belongs to --dry-run")
    if a.add_only and len(a.source or []) != 1:
        ap.error("--add-only needs exactly one --source")
    if a.only and (a.leave_out or not a.add_only):
        ap.error("--only belongs to --add-only, without --leave-out")
    if (a.leave_out or a.titles) and not a.add_only or a.expect is not None and not (a.add_only or a.take_out):
        ap.error("--leave-out, --titles and --expect belong to --add-only (--expect also to --take-out)")
    if (a.take_away is not None or a.change is not None or a.old_list) and (a.add_only or a.take_out or len(a.source or []) != 1):
        ap.error("--take-away, --change and --old-list belong to a normal run of exactly one --source")
    if not (a.dry_run or a.add_only or a.take_out) and (a.take_away is None or a.change is None or not a.old_list):
        ap.error("without --add-only this tool is a dry run only (--dry-run). It would write all rows of a source again: name one --source "
                 "and what a dry run made just before says, --take-away N, --change N and --old-list SHA256")
    if a.add_only and not a.dry_run and not a.report:
        ap.error("--add-only needs --report when it writes: the list of the new rows is the way back")
    if bool(a.take_out) != bool(a.added) or a.take_out and (a.add_only or a.report or len(a.source or []) != 1):
        ap.error("--take-out needs --added and exactly one --source, and nothing of another run")
    srcs = a.source or SOURCES
    _require_store()

    conn = open_copy(a.catalogue) if a.catalogue else catalog_path.connect(write=not a.dry_run, timeout=180)   # a dry run only reads
    # The crawlers write to this file. Without a busy timeout a concurrent writer turns into an
    # immediate "database is locked", which the FTS branch below used to swallow.
    conn.execute("PRAGMA busy_timeout=180000")
    conn.row_factory = sqlite3.Row
    if a.take_out:
        try:
            take_out(conn, srcs[0], a)
        finally:
            conn.close()
        return
    src_license = {r["source_id"]: r["license_id"]
                   for r in conn.execute("SELECT source_id, license_id FROM source")}

    grand = 0
    for src in srcs:
        t0 = time.time()
        tmap = build_title_map(src)
        agg = scan_prefixes(src)
        lic = src_license.get(src)
        defects = known_store_defects(src)
        keep, shown = {}, {}
        for r in conn.execute("SELECT series_id, start_date, end_date, title FROM series WHERE source_id=?", (src,)):
            keep[r["series_id"]] = (r["start_date"], r["end_date"])
            shown[r["series_id"]] = r["title"]
        rows, matched, old_title = [], 0, []
        preserved, refused = [], []
        for pref, (mn, mx, _ct) in agg.items():
            sid = f"{src}:{pref}"
            title = title_for(tmap, pref)
            if title:
                matched += 1
            else:                        # not in the list now: the title that the row has, else the real table id
                title = shown.get(sid) or _last_seg(pref)
                if title != _last_seg(pref):
                    old_title.append(sid)
            if sid in defects and sid in keep:
                # Known store defect with a catalogue row already corrected by hand: keep the
                # corrected range rather than writing the defect back over it.
                mn, mx = keep[sid]
                preserved.append(sid)
            else:
                y = _year(mn)
                if y is not None and y < IMPLAUSIBLE_BEFORE:
                    # An impossible start date is a parse defect, not data. Cataloguing it would
                    # re-list the "timeless table" class that was delisted on 2026-09-05.
                    refused.append((sid, mn, mx))
                    continue
            rows.append((sid, src, clean_title(clean_title(title)[:500]), None, None, None, None, lic, mn, mx, None, "{}"))
        if old_title:
            print(f"  [title] {len(old_title)} table(s) are not in the list at their address and keep the title of "
                  f"their row: {old_title[:5]}", flush=True)
        if preserved:
            print(f"  [R722] kept the corrected catalogue range for {len(preserved)} known store "
                  f"defect(s): {preserved}", flush=True)
        if refused:
            print(f"  [implausible] NOT catalogued, start_date before {IMPLAUSIBLE_BEFORE}: "
                  f"{len(refused)} -> {refused[:5]}", flush=True)
        rate = f"{matched/len(rows)*100:.0f}%" if rows else "n/a"
        print(f"{src:16} tables={len(rows):>7,}  title-match={rate:>4}  "
              f"license={lic}  {round(time.time()-t0,1)}s", flush=True)
        if not a.dry_run:
            conn.execute("BEGIN IMMEDIATE")                               # what is compared is what is written: no other writer comes between
        new, changed, gone = compare(conn, src, rows)
        if a.dry_run:
            print(f"  against the catalogue: {len(new):,} new; a full run would change {len({c[0] for c in changed}):,} old row(s) "
                  f"and take {len(gone):,} away; --old-list {old_sha(changed, gone)}", flush=True)
            if a.report:
                write_report(a.report, src, new, changed, gone)
        if a.add_only:
            try:
                add_only(conn, src, rows, a)
            finally:
                conn.close()
            return
        if not a.dry_run:
            try:
                if not rows:
                    raise SystemExit(f"refused, and nothing is written: the scan of {src} found no table")
                refuse_loss(src, changed, gone, a)
            except SystemExit:
                conn.close()
                raise
            if new:                                                       # a new row needs a title, a licence, a CSV and a reviewed number: --add-only
                print(f"  {len(new):,} new table(s) get no row in this run, for example {new[0][0]}: --add-only is for them", flush=True)
                rows = [r for r in rows if r[0] not in {n[0] for n in new}]
            conn.execute("DELETE FROM series WHERE source_id=?", (src,))
            conn.executemany(
                "INSERT OR REPLACE INTO series (series_id,source_id,title,frequency,unit,geography,"
                "category,license_id,start_date,end_date,last_updated,metadata) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows)
            conn.commit()
        grand += len(rows)

    if not a.dry_run:
        # A SKIPPED FTS REBUILD IS A FAILURE, NOT A NOTE. This used to print "[fts] skipped" and
        # exit 0, which leaves every row just catalogued present in `series` and absent from
        # search - invisible to users while the run reports success. Fail loudly instead, and
        # report the two counts so the caller can see they agree.
        try:
            conn.execute("DELETE FROM series_fts;")
            conn.execute("INSERT INTO series_fts(series_id,title,geography) "
                         "SELECT series_id,title,geography FROM series;")
            conn.commit()
            n_s = conn.execute("SELECT COUNT(*) FROM series").fetchone()[0]
            n_f = conn.execute("SELECT COUNT(*) FROM series_fts").fetchone()[0]
            print(f"[fts] rebuilt: series {n_s:,} | series_fts {n_f:,}")
            if n_s != n_f:
                conn.close()
                raise SystemExit(f"FTS rebuild left {n_s:,} series against {n_f:,} indexed rows")
        except sqlite3.OperationalError as e:
            conn.close()
            raise SystemExit(
                f"FTS REBUILD FAILED: {e}\nThe catalogue rows were written but search was not "
                f"rebuilt, so they are catalogued and unsearchable. Re-run this tool when the "
                f"database is free; it is idempotent.")
    conn.close()
    print(f"\n{'DRY-RUN ' if a.dry_run else ''}TOTAL flow-grain tables: {grand:,}")


if __name__ == "__main__":
    if "--dry-run" in sys.argv[1:]:
        main()                               # reads only: no lock
    else:
        with catalog_path.write_session():   # after T0: the single-writer lock
            main()
