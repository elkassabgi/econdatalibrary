"""Publish the stored bls surveys: make their CSVs, give them catalogue rows, keep doing so.

WHY. The store holds whole surveys (about 154 million series); the catalogue lists 9. docs/runbook/bls.md and
clients/python/econdl/_bls_ids.py (the id forms and the period rule) belong to this tool.

STEPS (each one a subcommand). Nothing is written to a store or a catalogue without --apply.
  (first)    tools/bls_count.py, read-only: the size of every survey and a proposed grain. A person decides in
             tools/bls_grain.json.
  meta       download <survey>.series and its code files from BLS (titles, seasonal adjustment, areas, units).
  derive     one sorted pass per survey: every public unit's CSV, and units_<survey>.tsv (id, rows, dates, frequency).
  catalogue  the rows for those units. It refuses a survey whose store file changed after `derive`, and a unit whose
             CSV is not in the store: no row without a download. A survey that is not public yet, or that brings many
             new ids, needs two runs: the DRY RUN writes dryrun_<survey>.json and prints 20 titles and a code; a person
             compares the titles with BLS and gives the code back: --apply --checked <survey>:<code>.
  sync       after T0 tools/run_local_heavy.ps1 starts it at the end of the scheduled small pass (tools/bls_sync_step.ps1; in
             one by hand only with -BlsSync). It reads each survey one time and makes the CSVs of the CHANGED public series,
             which the updater names on the owed mark (updater/bls_waiting.py), headline series first (tools/bls_headline.json).
             For the surveys that `catalogue --apply` made public and whose store file changed it also makes the CSVs of
             units that have no row yet, then their rows, and moves the dates of the rows that exist; the row of a CSV that
             is still owed keeps its old dates. "decided": true alone publishes nothing. Many new ids at once stop the
             survey (NEW_MAX, NEW_SHARE): a damaged file must not make permanent public ids. Before T0 the updater makes the
             changed CSVs itself, and sync leaves the owed mark alone.
  owed, free one word each for the launcher: is the oldest owed CSV too old, and is the writer lock free.
  remove     the way back: take out the rows and the CSVs that one receipt (added_*.tsv) lists, nothing else.

--staging and --catalogue belong together: a dry run that writes, writes to a folder AND to a copy of the catalogue.

EXIT CODES. 0 done; 1 a survey failed, or a unit that users have got two values on one date (its row and its old CSV
stay); 3 a person must act: a survey that tools/bls_grain.json does not name, one that is decided and not public, one
that sync stopped because of its new ids, new series that BLS does not describe yet (untitled_*.tsv). A survey that the file names with
"decided": false is only listed. 5 (sync): the time ended first; the rest stays owed and a later pass goes on.

WHEN USERS SEE THE ROWS. The self-hosted origin serves a COPY of the catalogue. tools/selfhost/swap.py makes it, and
origin_copies.py counts source_counts and builds the search index again from the rows in that copy. So this tool writes
no source_counts, and the rows, their number and the search change together, at the next swap.

ORDER: licence -> CSVs -> CSVs verified -> catalogue (R341). D1 is never touched (the sync is frozen, R542)."""
from __future__ import annotations

import argparse
import collections
import contextlib
import csv
import datetime as dt
import glob
import hashlib
import json
import os
import re
import sys
import time
import urllib.parse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "clients", "python")):
    if _p not in sys.path:
        sys.path.insert(0, _p)
from core import catalog_path  # noqa: E402 - the one catalogue resolver
from core.titles import clean_title  # noqa: E402
from econdl import _bls_ids as ids  # noqa: E402
from tools.bls_count import duck, q  # noqa: E402

LICENSE_ID = "us-public-domain"
GRAIN = os.path.join(ROOT, "tools", "bls_grain.json")
BASE = "https://download.bls.gov/pub/time.series"
# How many NEW ids one sync may add to a survey without a person: the larger of the two. PROVISIONAL: choose them again
# when tools/bls_count.py has given the size of every survey.
NEW_MAX, NEW_SHARE = 100, 0.02
SHEET_ROWS = 1_048_000               # an Excel sheet with room for the citation lines: no NEW unit may be larger
PUBLIC_ID = re.compile("[A-Za-z0-9_.:-]+")        # a link loses what follows a "#"; the same characters as withheld.ts
HEADLINE = os.path.join(ROOT, "tools", "bls_headline.json")
PART = 5_000                         # sync: the owed mark is written after so many CSVs, so a kill repeats no more than these
SAMPLE = 20                          # titles that a person reads before a survey becomes public

GEO_COLS = ("area_code", "state_code", "region_code", "country_code", "msa_code", "fips_code", "division_code",
            "srd_code")
SKIP_COLS = {"series_id", "seasonal", "seasonal_code", "series_title", "footnote_codes", "begin_year", "begin_period",
             "end_year", "end_period", "base_period", "base_date", "base_year", "benchmark_year", "periodicity_code"}


# ---- small helpers ------------------------------------------------------------------------------------------------
def utc() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def fingerprint(path: str) -> list:
    st = os.stat(path)
    return [st.st_size, st.st_mtime_ns]


def store_files(store_dir: str) -> dict:
    return {os.path.basename(p)[:-8]: p for p in sorted(glob.glob(os.path.join(store_dir, "*.parquet")))
            if not os.path.basename(p).startswith("_")}


def load_grain(path: str = GRAIN) -> dict:
    """{survey: {"grain": "series"|"table", "prefix": int, "name": str}}: only the DECIDED surveys. A table survey can
    also have "single": the series whose id starts with one of these heads are single series too. "name_from" is the code
    column (area_code) whose BLS text names each table; a table without that text stops the survey. "name_also" is a
    second column, for the tables of a place that has more than one. "other_prefix" splits the averages of a series survey by the first n characters of the id, where one file would be too large."""
    with open(path, encoding="utf-8") as fh:
        g = json.load(fh)["surveys"]
    out = {}
    for sv, e in g.items():
        if e.get("grain") not in ("series", "table") and (e.get("decided") or e.get("grain") is not None):
            raise ValueError(f"{path}: {sv}: grain must be series or table")      # null: the count has not proposed one
        if not e.get("decided"):
            continue
        if not e.get("name") or (e["grain"] == "table" and not isinstance(e.get("prefix"), int)):
            raise ValueError(f"{path}: {sv} is decided without a name or without a prefix length")
        single = e.get("single", [])
        if single and (e["grain"] != "table" or not e.get("note")
                       or not all(isinstance(h, str) and h.isalnum() and h.lower().startswith(sv) for h in single)):
            raise ValueError(f"{path}: {sv}: \"single\" needs grain table, heads of that survey, and a note for the "
                             "reader")
        if e.get("other_prefix") and e["grain"] != "series":
            raise ValueError(f"{path}: {sv}: \"other_prefix\" splits the averages of a survey with grain series")
        if e.get("name_also") and not e.get("name_from"):
            raise ValueError(f"{path}: {sv}: \"name_also\" needs \"name_from\"")
        if e.get("name_from") and (e["grain"] != "table" or not e["prefix"]):
            raise ValueError(f"{path}: {sv}: \"name_from\" needs grain table and a prefix")
        out[sv] = e
    return out


# ---- meta: the publisher's own names ------------------------------------------------------------------------------
def _tsv(path: str) -> tuple:
    """(header, rows) of a BLS tab file: padded cells, a trailing tab now and then, latin-1 bytes in old files."""
    with open(path, encoding="utf-8", errors="replace", newline="") as fh:
        lines = [ln.rstrip("\r\n").split("\t") for ln in fh if ln.strip()]
    if not lines:
        return [], []
    head = [h.strip().lower() for h in lines[0]]
    return head, [[c.strip() for c in ln] for ln in lines[1:]]


def load_codes(folder: str, survey: str, header: list) -> dict:
    """{column: {code: text}} from the code files `<survey>.<name>` that BLS puts beside <survey>.series."""
    out = {}
    for col in header:
        base = col[:-5] if col.endswith("_code") else col
        for name in (base, base + "s"):
            p = os.path.join(folder, f"{survey}.{name}")
            if col in SKIP_COLS or not os.path.isfile(p):
                continue
            h, rows = _tsv(p)
            if col not in h:
                continue
            ci = h.index(col)
            ti = next((i for i, x in enumerate(h) if i != ci and x.endswith(("_text", "_name", "_title", "_desc",
                                                                             "_description"))), None)
            if ti is None:
                continue
            out[col] = {r[ci]: r[ti] for r in rows if len(r) > max(ci, ti) and r[ti]}
            break
    return out


def unit_of(survey: str, rec: dict, texts: dict) -> "str | None":
    """The unit, only where BLS states it. None when it does not: a unit is never guessed."""
    base = rec.get("base_period") or rec.get("base_date") or rec.get("base_year")
    if base and any(c.isdigit() for c in base) and survey in ("cu", "cw", "su", "wp", "pc", "ei", "nd", "wd", "pd"):
        return f"Index {base}=100" if "=" not in base else f"Index {base}"
    for col in ("unit_code", "units_code", "tdat_code"):
        if texts.get(col):
            return texts[col]
    if survey == "jt" and rec.get("ratelevel_code"):
        return {"L": "Thousands", "R": "Percent"}.get(rec["ratelevel_code"])
    if survey == "la" and rec.get("measure_code"):
        return {"03": "Percent", "04": "Persons", "05": "Persons", "06": "Persons", "07": "Percent", "08": "Percent",
                "09": "Persons"}.get(rec["measure_code"])
    return None


SEASONAL = {"S": "seasonally adjusted", "U": "not seasonally adjusted"}


def describe(survey: str, name: str, sid: str, rec: "dict | None", codes: dict) -> dict:
    """title, unit, geography, seasonal adjustment of one series. titled=False when BLS gives no words for it."""
    if rec is None:
        return {"title": f"{name}, series {sid}", "unit": None, "geography": None, "seasonal": None, "titled": False}
    texts = {c: codes.get(c, {}).get(v) for c, v in rec.items() if c in codes}
    title = rec.get("series_title") or ", ".join(t for c, t in texts.items() if t and c not in SKIP_COLS)
    titled = bool(title)
    title = title or f"{name}, series {sid}"
    sa = SEASONAL.get((rec.get("seasonal") or rec.get("seasonal_code") or "").upper())
    if titled and sa and "season" not in title.lower():
        title = f"{title}, {sa}"
    geo = next((texts[c] for c in GEO_COLS if texts.get(c)), None)
    if geo is None and not any(c in rec for c in GEO_COLS):
        geo = "US"                                     # a national survey: BLS gives it no place column
    return {"title": clean_title(title), "unit": unit_of(survey, rec, texts), "geography": geo, "seasonal": sa,
            "titled": titled}


def load_series(folder: str, survey: str) -> tuple:
    """({series_id: {column: cell}}, codes) of a survey, ({}, {}) when BLS's file is not here."""
    p = os.path.join(folder, f"{survey}.series")
    if not os.path.isfile(p):
        return {}, {}
    h, rows = _tsv(p)
    if "series_id" not in h:
        raise ValueError(f"{p}: no series_id column - not a BLS series file")
    i = h.index("series_id")
    return {r[i]: dict(zip(h, r)) for r in rows if len(r) > i and r[i]}, load_codes(folder, survey, h)


def table_names(folder: str, survey: str, prefix: int, col: str, also: "str | None" = None) -> dict:
    """{head: (BLS's text of `col`, words of `also` or None)} for the tables of a survey, where every series of the table has
    the same code in `col`. A place with more than one table needs the second column: its tables get the names of all their
    codes in `also`, three at most and the number of the others; a table with an unnamed code gets no name at all. Reads
    <survey>.series line by line: that file has millions of lines."""
    code: dict = {}
    second: dict = collections.defaultdict(set)
    with open(os.path.join(folder, f"{survey}.series"), encoding="utf-8", errors="replace", newline="") as fh:
        header = [h.strip().lower() for h in fh.readline().split("\t")]
        i, c = header.index("series_id"), header.index(col)
        c2 = header.index(also) if also else c
        for ln in fh:
            cells = ln.split("\t")
            if len(cells) > max(i, c, c2) and cells[i].strip():
                head, v = cells[i].strip()[:prefix], cells[c].strip()
                if code.setdefault(head, v) != v:
                    code[head] = None                                # two places in one table: no single name
                second[head].add(cells[c2].strip())
    codes = load_codes(folder, survey, header)
    texts, more = codes.get(col, {}), codes.get(also, {})
    tables = collections.Counter(code.values())
    out = {}
    for h, v in code.items():
        if v is None or not texts.get(v):
            continue
        words = None
        if also and tables[v] > 1:
            if not all(more.get(x) for x in second[h]):
                continue
            named = list(dict.fromkeys(more[x] for x in sorted(second[h])))
            words = "; ".join(named[:3]) + (f"; and {len(named) - 3} more" if len(named) > 3 else "")
        out[h] = (texts[v], words)
    return out


def download_meta(survey: str, folder: str, pause: float = 1.0) -> None:
    """<survey>.series and the code files that its header names. One request at a time, one second apart: BLS blocks
    a client that sends several requests a second. A refusal raises; an old copy stays."""
    from updater.strategies.fetchers import bls as fetcher                # noqa: PLC0415 - BLS wants its User-Agent
    sess = fetcher._session()
    os.makedirs(folder, exist_ok=True)

    def get(name, must=True):
        time.sleep(pause)
        r = sess.get(f"{BASE}/{survey}/{name}", timeout=300)
        if r.status_code == 404 and not must:
            return False
        r.raise_for_status()
        if b"<html" in r.content[:500].lower():
            raise RuntimeError(f"{name}: BLS answered with a web page, not with the file")
        tmp = os.path.join(folder, name + ".part")
        with open(tmp, "wb") as fh:
            fh.write(r.content)
        os.replace(tmp, os.path.join(folder, name))
        return True

    get(f"{survey}.series")
    with open(os.path.join(folder, f"{survey}.series"), encoding="utf-8", errors="replace") as fh:
        header = [h.strip().lower() for h in fh.readline().split("\t")]
    for col in header:
        if col and col not in SKIP_COLS:
            get(f"{survey}.{col[:-5] if col.endswith('_code') else col}", must=False)


def has_singles(e: dict) -> bool:
    return e["grain"] == "series" or bool(e.get("single"))


def cmd_meta(a) -> int:
    for sv, e in load_grain(a.grain).items():
        if (has_singles(e) or e.get("name_from")) and (not a.only or sv in a.only):
            download_meta(sv, a.meta)
            n = f"{len(load_series(a.meta, sv)[0]):,} series" if has_singles(e) else \
                f"{len(table_names(a.meta, sv, e['prefix'], e['name_from'], e.get('name_also'))):,} tables"
            print(f"{sv}: {n} described by BLS", flush=True)
    return 0


# ---- derive -------------------------------------------------------------------------------------------------------
def unit_sql(survey: str, e: dict) -> str:
    """The public id (native part) of a row, from sid, rk (its period rank) and mn (the main rank of its series)."""
    if e["grain"] == "series":
        n = int(e.get("other_prefix") or 0)
        return f"CASE WHEN rk = mn THEN sid ELSE '{ids.table_id(survey, other=True)}'" + (f" || ':' || left(sid, {n})" if n else "") + " END"
    if not e["prefix"]:
        return f"'{ids.table_id(survey)}'"
    return f"'{ids.table_id(survey)}:' || left(sid, {int(e['prefix'])})"


def load_rows(con, survey: str, path: str, e: dict) -> None:
    """Temp table r(unit, id, d, v): the rows to serve, exactly the period rule of _bls_ids. An unknown period code
    stops the survey."""
    bad = con.execute(f"SELECT DISTINCT period FROM read_parquet({q(path)}) WHERE ({ids.RANK_SQL}) IS NULL "
                      "AND value IS NOT NULL").fetchall()
    if bad:
        raise ValueError(f"bls {survey}: unknown period code(s) {[b[0] for b in bad][:5]}")
    tag = "CASE rk " + " ".join(f"WHEN {r} THEN '{lab}'" for r, (lab, _f) in ids.RANKS.items()) + " END"
    con.execute(f"""CREATE OR REPLACE TEMP TABLE r AS
        WITH x AS (SELECT series_id AS sid, CAST(obs_date AS DATE) AS d, CAST(value AS DOUBLE) AS v,
                          {ids.RANK_SQL} AS rk
                   FROM read_parquet({q(path)})
                   WHERE value IS NOT NULL AND NOT isnan(value) AND obs_date IS NOT NULL AND series_id IS NOT NULL),
             m AS (SELECT sid AS k, min(rk) AS mn FROM x GROUP BY sid)
        SELECT DISTINCT {unit_sql(survey, e)} AS unit,
               CASE WHEN rk = mn THEN sid ELSE sid || '|period=' || {tag} END AS id, d, v, rk
        FROM x JOIN m ON x.sid = m.k""")
    if e.get("single"):          # the same rows again as single series; the tables stay complete, averages included
        heads = " OR ".join(f"starts_with(id, '{h}')" for h in e["single"])
        con.execute(f"INSERT INTO r SELECT id, id, d, v, rk FROM r WHERE position('|period=' IN id) = 0 AND ({heads})")


def unit_facts(con) -> tuple:
    """({unit: (rows, start, end, frequency or None)}, the units with two values on one (id, date)): those are not served."""
    twice = {u for (u,) in con.execute(
        "SELECT DISTINCT unit FROM (SELECT unit, id, d FROM r GROUP BY unit, id, d HAVING count(*) > 1)").fetchall()}
    freq = {k: f for k, (_l, f) in ids.RANKS.items()}
    out = {}
    for u, n, a, b, rks in con.execute("SELECT unit, count(*), min(d), max(d), list(DISTINCT rk) FROM r "
                                       "GROUP BY unit").fetchall():
        fs = {freq[r] for r in rks}
        out[u] = (n, a.isoformat(), b.isoformat(), fs.pop() if len(fs) == 1 else None)
    if twice:
        print(f"  NOT PUBLISHED, two values on one date: {len(twice):,} unit(s), e.g. {sorted(twice)[:3]}", flush=True)
    return {u: f for u, f in out.items() if u not in twice}, twice


def broken(twice, have) -> list:
    """The units that users have and that got two values on one date: their CSV cannot be made again, so it grows old."""
    bad = sorted(u for u in twice if f"bls:{u}" in have)
    if bad:
        print(f"  PUBLIC AND NOT SERVABLE, two values on one date: {len(bad):,} unit(s), e.g. {bad[:3]} - the row and the "
              f"old CSV stay", flush=True)
    return bad


def csv_key(native: str) -> str:
    return "series/" + urllib.parse.quote(f"{ids.SOURCE}:{native}", safe="") + ".csv"


def unit_of_key(key: str) -> str:
    return urllib.parse.unquote(key[len("series/"):-len(".csv")])[len(ids.SOURCE) + 1:]


def write_csvs(con, units: set, put, end: float = float("inf")) -> int:
    """One sorted scan; put(key, bytes) once per wanted unit. Same bytes as core.derive_csv._series_csv_bytes. Stops with
    a TimeoutError at `end` (time.monotonic): CSVs without a row are harmless, a later run writes them again."""
    import io                                                            # noqa: PLC0415
    con.execute("CREATE OR REPLACE TEMP TABLE want(unit VARCHAR)")
    ordered = sorted(units)
    for i in range(0, len(ordered), 100_000):
        con.execute("INSERT INTO want SELECT unnest(?)", [ordered[i:i + 100_000]])
    cur = con.execute("SELECT r.unit, r.id, r.d, r.v FROM r SEMI JOIN want USING (unit) ORDER BY r.unit, r.id, r.d")
    now, buf, w, n = None, None, None, 0
    while True:
        batch = cur.fetchmany(100_000)
        if not batch:
            break
        if time.monotonic() > end:
            raise TimeoutError("the time limit of this run is over")
        for u, i, d, v in batch:
            if u != now:
                if now is not None:
                    put(csv_key(now), buf.getvalue().encode("utf-8"))
                    n += 1
                now, buf = u, io.StringIO()
                w = csv.writer(buf, lineterminator="\n")
                w.writerow(["series_id", "obs_date", "value"])
            w.writerow([i, d, v])
    if now is not None:
        put(csv_key(now), buf.getvalue().encode("utf-8"))
        n += 1
    return n


def place(a) -> str:
    """The CSV store of this run, by name."""
    return os.path.normcase(os.path.realpath(a.staging)) if a.staging else "live"


def write_units(out: str, sv: str, print_, facts: dict, twice, csvs: "str | None") -> None:
    """`csvs`: the store that got the CSV of EVERY unit from this same file, None when there is no such store."""
    with open(os.path.join(out, f"units_{sv}.tsv"), "w", encoding="utf-8", newline="") as fh:
        fh.write("# " + json.dumps({"survey": sv, "fingerprint": print_, "utc": utc(), "twice": sorted(twice),
                                    "csvs": csvs}) + "\n")
        for u in sorted(facts):
            fh.write("\t".join([u, *("" if x is None else str(x) for x in facts[u])]) + "\n")


def read_units(out: str, sv: str) -> tuple:
    with open(os.path.join(out, f"units_{sv}.tsv"), encoding="utf-8", newline="") as fh:
        head = json.loads(fh.readline()[2:])
        rows = [ln.rstrip("\n").split("\t") for ln in fh]
    return head, {r[0]: (int(r[1]), r[2], r[3], r[4] or None) for r in rows}


def open_store(a):
    """The CSV store: --staging DIR (a folder, the dry run), else the self-hosted store after T0. Never R2: before T0
    every CSV would be paid for and no row could show it (the D1 catalogue is frozen)."""
    from updater import blob                                              # noqa: PLC0415
    from core import csv_proof, cutover                                   # noqa: PLC0415
    if a.staging:
        return blob.LocalBlob(a.staging)
    if not cutover.is_cut_over():
        raise SystemExit("before T0 this tool writes only to --staging DIR")
    csv_proof.refuse_missing(["bls"], "econ-data", os.path.dirname(os.path.abspath(a.store)))   # after T0: these files are the store
    return blob.csv_store()


def read_survey(con, sv, path, e) -> tuple:
    """(fingerprint, facts, twice) of one survey; its rows stay in the temp table r for make_csvs."""
    before = fingerprint(path)
    load_rows(con, sv, path, e)
    facts, twice = unit_facts(con)
    odd = sorted(u for u in facts if not PUBLIC_ID.fullmatch(u))
    if odd:
        raise RuntimeError(f"{sv}: {len(odd):,} id(s) cannot be public ids, for example {odd[0]!r}: publish this survey as "
                           "tables")
    return before, facts, twice


def make_csvs(con, sv, path, read: tuple, a, store=None, only: "set | None" = None, end: float = float("inf"),
              made=None) -> None:
    """CSVs of the survey that read_survey left in r (all units, or `only`), then its units file. Refuses if the survey
    file was replaced since it was read. made(unit) after each CSV that is in the store."""
    from core import derive_csv                                          # noqa: PLC0415
    before, facts, twice = read
    want = set(facts) if only is None else set(facts) & only

    def put(k, b):
        derive_csv._put_with_backoff(store, k, b)
        if made:
            made(unit_of_key(k))
    n = write_csvs(con, want, put, end) if store is not None else 0
    if fingerprint(path) != before:
        raise RuntimeError(f"{sv}: the store file changed while its CSVs were made - run this survey again")
    if store is not None and n != len(want):
        raise RuntimeError(f"{sv}: {n:,} CSVs written, {len(want):,} units expected")
    write_units(a.out, sv, before, facts, twice, place(a) if store is not None and only is None else None)


def decided(a) -> tuple:
    """(grain of the decided surveys in the store, the other surveys in the store)."""
    grain, files = load_grain(a.grain), store_files(a.store)
    todo = {sv: grain[sv] for sv in files if sv in grain and (not a.only or sv in a.only)}
    return todo, sorted(sv for sv in files if sv not in grain and (not a.only or sv in a.only))


def tell_undecided(a, undecided: list) -> int:
    """3 only for a survey that the grain file does not name. One that it names with "decided": false waits for a person
    who knows about it: an alarm on every pass is an alarm that nobody reads."""
    with open(a.grain, encoding="utf-8") as fh:
        named = set(json.load(fh)["surveys"])
    waiting, unknown = [sv for sv in undecided if sv in named], [sv for sv in undecided if sv not in named]
    if waiting:
        print(f"not public, waiting for a decision in tools/bls_grain.json: {', '.join(waiting)}", flush=True)
    if unknown:
        print(f"NOT NAMED in tools/bls_grain.json, so nobody has decided: {', '.join(unknown)}", flush=True)
    return 3 if unknown else 0


def cmd_derive(a) -> int:
    store = open_store(a) if a.apply else None
    con = duck(os.path.join(a.out, "duck"))
    todo, undecided = decided(a)
    files = store_files(a.store)
    for sv, e in todo.items():
        t = time.time()
        read = read_survey(con, sv, files[sv], e)
        make_csvs(con, sv, files[sv], read, a, store)
        facts = read[1]
        print(f"{sv}: {len(facts):,} units, {sum(f[0] for f in facts.values()):,} rows, {time.time() - t:.0f} s"
              + ("" if a.apply else " (dry run, no CSV written)"), flush=True)
    return tell_undecided(a, undecided)


# ---- catalogue ----------------------------------------------------------------------------------------------------
def fetcher_knows_tables() -> bool:
    """updater/strategies/fetchers/bls.py stops the whole source when the catalogue holds a "table:" id, because it
    cannot say when a table changed. Until it can, and says so with TABLE_IDS = True, those rows wait here."""
    from updater.strategies.fetchers import bls as fetcher                # noqa: PLC0415
    return bool(getattr(fetcher, "TABLE_IDS", False))


def without_held(sv: str, facts: dict) -> dict:
    if fetcher_knows_tables():
        return facts
    out = {u: f for u, f in facts.items() if not u.startswith(ids.TABLE)}
    if len(out) < len(facts):
        print(f"{sv}: HELD BACK {len(facts) - len(out):,} table id(s): the bls fetcher cannot update them yet",
              flush=True)
    return out


def rule_of(e: dict) -> list:
    return [e["grain"], e.get("prefix") if e["grain"] == "table" else e.get("other_prefix"), e.get("single"), fetcher_knows_tables()]


def rows_for(sv: str, e: dict, facts: dict, meta_dir: str) -> tuple:
    """[series row tuples], the units without words from BLS."""
    recs, codes = load_series(meta_dir, sv) if has_singles(e) else ({}, {})
    names = table_names(meta_dir, sv, e["prefix"], e["name_from"], e.get("name_also")) if e.get("name_from") else {}
    out, untitled = [], []
    for u, (n, start, end, freq) in sorted(facts.items()):
        if u.startswith(ids.TABLE):
            _sv, head, other = ids.parse_table(u)
            place, words = names.get(head) or (None, None)
            if e.get("name_from") and head and not place:
                raise RuntimeError(f"{sv}: BLS gives no {e['name_from']} or {e.get('name_also')} text for the table {u} - no row without a "
                                   "name")
            title = f"{e['name']}: {clean_title(place + (', ' + words if words else ''))}, all series that start with {head}" if place else \
                e["name"] + (": annual averages and other secondary periods" if other else ": all series") + \
                (f"{',' if other else ''} {'series ' if other else ''}that start with {head}" if head else "")
            title += f" ({e['note']})" if e.get("note") else ""
            d = {"title": title, "unit": None, "seasonal": None, "titled": True,
                 "geography": place if e.get("name_from") in GEO_COLS else None}
        else:
            d = describe(sv, e["name"], u, recs.get(u), codes)
        if not d["titled"]:
            untitled.append(u)
        meta = {"survey": sv, "survey_name": e["name"], "observations": n, "published_by": "bls_publish",
                "citation_short": "U.S. Bureau of Labor Statistics."}
        if d["seasonal"]:
            meta["seasonal_adjustment"] = d["seasonal"]
        out.append((f"{ids.SOURCE}:{u}", ids.SOURCE, d["title"], freq, d["unit"], d["geography"], "macro",
                    LICENSE_ID, start, end, json.dumps(meta, ensure_ascii=False)))
    return out, untitled


def existing(con) -> dict:
    """{series_id: (start, end)} of the source, by a primary-key range."""
    return {r[0]: (r[1], r[2]) for r in con.execute(
        "SELECT series_id, start_date, end_date FROM series WHERE series_id >= ? AND series_id < ?", ("bls:", "bls;"))}


def owed_ids(store_dir: str) -> "set | None":
    """The public ids whose CSV the updater still owes (its mark beside the store); None = every one, also when it cannot
    be told. A hand-over counts as done only when the orchestrator has recorded the pass after its CSV step: the rule of
    OwedMark.debt(), read without writing."""
    from updater import bls_waiting                                       # noqa: PLC0415
    return bls_waiting.owed_now(store_dir)[0]


def held_dates(a, head: dict, rows: list) -> set:
    """The ids whose dates must not move now: the catalogue would show a new date over an old download. None are held
    when `derive` made the CSV of every unit from this same store file."""
    if head["csvs"] == place(a):
        return set()
    owed = owed_ids(a.store)
    return {r[0] for r in rows if owed is None or r[0][len("bls:"):] in owed}


def apply_rows(con, rows: list, out: str, hold: set) -> tuple:
    """Insert the new rows (series and series_fts) and move the dates of the old ones, in ONE transaction. A row that
    exists keeps its title and every other cell. Returns (added, dates moved, dates held, receipt path)."""
    have = existing(con)
    new = [r for r in rows if r[0] not in have]
    late = [r for r in rows if r[0] in have and have[r[0]] != (r[8], r[9])]
    moved = [(r[8], r[9], r[0]) for r in late if r[0] not in hold]
    receipt = "none (nothing new)"
    if new:                                        # written before the rows: it is the way back. "x": never over another
        receipt = os.path.join(out, f"added_{utc()}_{time.time_ns()}.tsv")
        with open(receipt, "x", encoding="utf-8", newline="") as fh:
            fh.writelines(r[0] + "\n" for r in new)
    with con:
        con.executemany("INSERT INTO series(series_id,source_id,title,frequency,unit,geography,category,license_id,"
                        "start_date,end_date,metadata) VALUES(?,?,?,?,?,?,?,?,?,?,?)", new)
        # plain INSERT, no DELETE first: series_fts has no index on series_id (R492), and an id that had no series
        # row a line ago has no search row either
        con.executemany("INSERT INTO series_fts(series_id,title,geography) VALUES(?,?,?)",
                        [(r[0], r[2], r[5]) for r in new])
        con.executemany("UPDATE series SET start_date=?, end_date=? WHERE series_id=?", moved)
    return len(new), len(moved), len(late) - len(moved), receipt


APPLIED = "added %d, dates moved %d, dates held until the CSV is made %d, receipt %s"


def catalogue_survey(a, con, store, sv, e, path) -> tuple:
    """(rows, the units without words from BLS, head of the units file)."""
    head, facts = read_units(a.out, sv)
    if head["fingerprint"] != fingerprint(path):
        raise RuntimeError(f"{sv}: the store file changed after `derive` - derive it again before its rows")
    facts, have = without_held(sv, facts), existing(con)
    big = sorted(((f[0], u) for u, f in facts.items() if f[0] > SHEET_ROWS), reverse=True)
    if big:
        print(f"{sv}: {len(big):,} unit(s) do not fit in one Excel sheet, the largest {big[0][1]} with {big[0][0]:,} rows",
              flush=True)
    if any(f"bls:{u}" not in have for _n, u in big):
        raise RuntimeError(f"{sv}: a new unit has more than {SHEET_ROWS:,} rows - split it (prefix, other_prefix) first")
    absent = [u for u in facts if f"bls:{u}" not in have and not store.exists(csv_key(u))]
    if absent:
        raise RuntimeError(f"{sv}: {len(absent):,} unit(s) have no CSV in the store, e.g. {absent[:3]} - no row "
                           "without a download")
    return (*rows_for(sv, e, facts, a.meta), head)


def open_catalogue(a, write: bool):
    con = catalog_path.connect_path(a.catalogue or catalog_path.under(ROOT), write=write, timeout=600)
    lic = con.execute("SELECT reservable FROM license WHERE license_id=?", (LICENSE_ID,)).fetchone()
    if not lic or not lic[0]:
        raise SystemExit(f"licence {LICENSE_ID!r} is missing or not redistributable - no row")
    return con


# ---- a person reads the titles before a survey becomes public --------------------------------------------------------
def new_limit(have, sv: str) -> int:
    return max(NEW_MAX, int(NEW_SHARE * sum(ids.survey_of(k[len("bls:"):]) == sv for k in have)))


def is_public(state: dict, sv: str, e: dict) -> bool:
    """True when `catalogue --apply` has published the survey by this same rule. The rule that sync_state.json holds is
    the one of the ids that users have, so a changed grain or prefix is refused: those ids would disappear."""
    if sv not in state:
        return False
    was, now = state[sv][1], rule_of(e)
    if was[:2] != now[:2]:
        raise RuntimeError(f"{sv}: published with grain and prefix {was[:2]}, tools/bls_grain.json now says {now[:2]} - "
                           "public ids would disappear")
    return was[2] == now[2] and state[sv][0] != REMOVED


def code_of(rows: list) -> str:
    return hashlib.sha256("\n".join(json.dumps(r) for r in rows).encode("utf-8")).hexdigest()[:16]


def dry_receipt(a, sv: str, rows: list, new: int, bare: int) -> None:
    code, step = code_of(rows), max(1, len(rows) // SAMPLE)
    times = collections.Counter(r[2] for r in rows)
    shared = sum(times[r[2]] > 1 for r in rows)              # a user cannot tell these apart by their title
    worst = times.most_common(1)[0] if rows else ("", 0)
    sample = [[r[0], r[2], r[3], r[4], r[8], r[9]] for r in rows[::step][:SAMPLE]]
    with open(os.path.join(a.out, f"dryrun_{sv}.json"), "w", encoding="utf-8") as fh:
        json.dump({"survey": sv, "code": code, "utc": utc(), "rows": len(rows), "new": new, "without_words": bare,
                   "same_title": shared, "most_used_title": worst,
                   "sample": sample}, fh, indent=1)
    for x in sample:
        print("  " + " | ".join(str(c) for c in x).encode("ascii", "backslashreplace").decode())   # any console
    print(f"{sv}: {shared:,} of {len(rows):,} rows have a title that another row has too; the most used one is there "
          f"{worst[1]:,} times", flush=True)
    print(f"{sv}: compare these {len(sample)} titles, units and dates with BLS. If they are right: catalogue --apply "
          f"--checked {sv}:{code}", flush=True)


def title_check(a, sv: str, rows: list) -> None:
    p, code = os.path.join(a.out, f"dryrun_{sv}.json"), code_of(rows)
    seen = None
    if os.path.isfile(p):
        with open(p, encoding="utf-8") as fh:
            seen = json.load(fh)["code"]
    if seen != code or a.checked.get(sv) != code:
        raise SystemExit(f"{sv}: not public yet, or many new ids: it needs a dry run of exactly these rows and a person "
                         f"who read its titles (--checked {sv}:<code of the dry run>) - nothing written")


def cmd_catalogue(a) -> int:
    todo, undecided = decided(a)
    files, store, state = store_files(a.store), open_store(a), load_state(a)
    rows, hold, bad = [], set(), {}
    with contextlib.closing(open_catalogue(a, a.apply)) as con:
        have = existing(con)
        for sv, e in todo.items():
            r, bare, head = catalogue_survey(a, con, store, sv, e, files[sv])
            new = sum(x[0] not in have for x in r)
            print(f"{sv}: {len(r):,} rows, {new:,} new, {len(bare):,} without words from BLS", flush=True)
            if not is_public(state, sv, e) or new > new_limit(have, sv):
                title_check(a, sv, r) if a.apply else dry_receipt(a, sv, r, new, len(bare))
            rows, hold = rows + r, hold | held_dates(a, head, r)
            bad[sv] = broken(head["twice"], have)
        from updater.strategies.fetchers import _owed_mark as om          # noqa: PLC0415
        total = len(set(have) | {x[0] for x in rows})
        print(f"{total:,} public bls ids with these" + (f": MORE than the {om.MAX_NAMED:,} that the owed mark can name, so one late "
              "sync makes every CSV again" if total > om.MAX_NAMED else ""), flush=True)
        if a.apply:
            print(APPLIED % apply_rows(con, rows, a.out, hold))
            for sv, e in todo.items():
                save_state(a, sv, e, again=bool(bad[sv]) or any(ids.survey_of(k[len("bls:"):]) == sv for k in hold))
    return 1 if any(bad.values()) else tell_undecided(a, undecided)


# ---- sync: after every bls pass -----------------------------------------------------------------------------------
REMOVED = "ids removed"               # in place of the fingerprint: a person must publish the survey again


def state_path(a) -> str:
    """A rehearsal in a staging folder must not make a survey public for the next real sync: it has its own file."""
    return os.path.join(a.out, "sync_state.staging.json" if a.staging else "sync_state.json")


def load_state(a) -> dict:
    if not os.path.isfile(state_path(a)):
        return {}
    with open(state_path(a), encoding="utf-8") as fh:
        return json.load(fh)


def save_state(a, sv: str, e: dict, again: bool = False) -> None:
    """The survey is public, as its units file says: a sync skips it until its store file changes. again: something waits
    (held dates, a unit with two values), so the next sync reads it although the file is the same."""
    state = load_state(a)
    state[sv] = [None if again else read_units(a.out, sv)[0]["fingerprint"], rule_of(e)]
    write_json(state_path(a), state)


def write_json(path: str, what) -> None:
    with open(path + ".tmp", "w", encoding="utf-8") as fh:
        json.dump(what, fh)
    os.replace(path + ".tmp", path)


def unpublish(a, gone: set, have) -> None:
    """Before `remove` takes ids out: their surveys are not public any more, or the next sync would find the same ids
    "new" and add them again without a person. While other ids of the survey stay, its grain stays fixed too."""
    state = load_state(a)
    left = {ids.survey_of(k[len("bls:"):]) for k in have if k not in gone}
    for sv in {ids.survey_of(g[len("bls:"):]) for g in gone} & set(state):
        if sv in left:
            state[sv][0] = REMOVED
        else:
            del state[sv]
        print(f"{sv}: sync leaves it alone until catalogue publishes it again with a title check", flush=True)
    write_json(state_path(a), state)


def worst(codes) -> int:
    """1 failed, 3 a person must act, 5 not finished and a later pass goes on, 0 all made: the first of these that is there."""
    return next((c for c in (1, 3, 5) if c in codes), 0)


class Debt:
    """The public ids whose CSV sync owes, from the owed mark beside the store: {id: since when}. After T0 only
    (updater/bls_waiting.py); before T0 the updater pays them, and this is empty. A rehearsal in a staging folder never changes
    the mark of the real store."""

    def __init__(self, a):
        from updater import bls_waiting                                   # noqa: PLC0415
        from updater.strategies.fetchers import _owed_mark as om          # noqa: PLC0415
        self.a, self.bw, self.om = a, bls_waiting, om
        self.on = bls_waiting.on() and not (a.staging and same_folder(a.store, os.path.join(ROOT, "data", "clean_full", "bls")))
        self.waits: dict = {}
        self.unread: dict = {}
        self.load()

    def load(self) -> None:
        """The mark as it is now. Under the writer lock nobody else changes it."""
        self.waits, self.unread = {}, {}
        if not self.on:
            return
        names, m = self.bw.owed_now(self.a.store)
        if names is not None and not names:
            return
        with contextlib.closing(open_catalogue(self.a, False)) as con:
            public = {k[len("bls:"):] for k in existing(con)}
        gone = set() if names is None else names - public
        if gone:
            print(f"{len(gone):,} owed id(s) are no longer in the catalogue, so they are not owed any more: "
                  f"{', '.join(sorted(gone)[:20])}", flush=True)
        self.waits = self.bw.times(public if names is None else names & public, m, utc())
        self.unread = m.get("unread") or {}

    def of(self, sv: str) -> set:
        return {k for k in self.waits if ids.survey_of(k) == sv}

    def save(self) -> None:
        mark = self.om.OwedMark(self.a.store, ids.SOURCE)
        mark.since = self.waits
        mark.unread = {k: v for k, v in self.unread.items() if k in self.waits or len(k) == 2}      # an id or a survey
        if not mark.save(self.om.OWED if self.waits else None, set(self.waits)):
            raise RuntimeError("the owed mark could not be stored: these CSVs are made again at a later sync")

    def take_queue(self) -> None:
        """What a pass before T0 left in the queues of state.db goes to the mark; the queue is emptied only when the mark is on the
        disk. A kill between the two leaves an id in both places: its CSV is made two times, with the same bytes."""
        from updater import config                                        # noqa: PLC0415
        from updater.state import StateStore                              # noqa: PLC0415
        if not self.on or self.a.staging or not os.path.isfile(config.STATE_DB):
            return
        state = StateStore()
        try:
            wait = self.bw.queued(state.db)
            if not wait:
                return
            self.load()
            with contextlib.closing(open_catalogue(self.a, False)) as con:
                public = {k[len("bls:"):] for k in existing(con)}
            for k, t in wait.items():
                if k in public:
                    self.waits[k] = min(t or utc(), self.waits.get(k) or utc())
            self.save()
            left = [f"{ids.SOURCE}:{k}" for k in wait]
            state.clear_csv_retries(left)
            state.clear_csv_desktop_owed(left)
            print(f"{len(wait):,} bls id(s) moved from the queues of the updater to the owed mark", flush=True)
        finally:
            state.close()


class Paid:
    """Takes ids off the mark when their CSVs are in the store, in parts of PART. The CSVs come from the file as it was read: a
    file that changed since then pays nothing."""

    def __init__(self, debt: Debt, path: str, before):
        self.debt, self.path, self.before, self.ids = debt, path, before, []

    def __call__(self, unit: str) -> None:
        self.ids.append(unit)
        if len(self.ids) >= PART:
            self.flush()

    def flush(self) -> None:
        got = [u for u in self.ids if u in self.debt.waits]
        self.ids = []
        if not got:
            return
        if fingerprint(self.path) != self.before:
            raise RuntimeError("the store file changed while its CSVs were made - they stay owed")
        for u in got:
            del self.debt.waits[u]
            self.debt.unread.pop(u, None)
        self.debt.save()


def same_folder(x: str, y: str) -> bool:
    return os.path.normcase(os.path.realpath(x)) == os.path.normcase(os.path.realpath(y))


def headline(path: str = HEADLINE):
    """True for a unit of tools/bls_headline.json: made first."""
    with open(path, encoding="utf-8") as fh:
        rule = re.compile("|".join(f"(?:{x})" for x in json.load(fh)["first"]))
    return lambda unit: bool(rule.fullmatch(unit))


def move_dates(a, facts: dict, units: set) -> None:
    """The dates of ids that the updater served before this tool published their survey."""
    with contextlib.closing(open_catalogue(a, True)) as con:
        have = existing(con)
        moved = [(facts[u][1], facts[u][2], f"bls:{u}") for u in sorted(units)
                 if f"bls:{u}" in have and have[f"bls:{u}"] != (facts[u][1], facts[u][2])]
        with con:
            con.executemany("UPDATE series SET start_date=?, end_date=? WHERE series_id=?", moved)


def sync_survey(a, duckcon, sv: str, e: dict, path: str, end: float, debt: "Debt | None" = None, public: bool = True,
                first=lambda unit: False) -> int:
    """One survey, a code of worst(). The store is read and BLS is asked WITHOUT the catalogue lock; the CSVs of the owed and
    the new units, the mark and the rows are written under it. Three parts of one read: the owed headline series, the new
    units with their rows, the other owed units. public=False: only the owed CSVs of a survey that this tool has not published."""
    debt = debt or Debt(a)
    read = read_survey(duckcon, sv, path, e)
    facts, codes = read[1], []

    def tables(units) -> set:
        """A survey that is not public by its rule is read as single series: that says nothing about its tables, so they are
        neither made nor called "without a row"."""
        return set() if public else {u for u in units if u.startswith(ids.TABLE)}
    with contextlib.closing(open_catalogue(a, False)) as con:
        have = existing(con)
    bad = broken(read[2], have) if public else sorted(debt.of(sv) & read[2])
    if bad and not public:
        print(f"{sv}: owed and not servable, two values on one date: {bad[:3]}", flush=True)
    new = {u for u in without_held(sv, facts) if f"bls:{u}" not in have} if public else set()
    rows_too = public
    if len(new) > new_limit(have, sv):
        print(f"{sv}: STOPPED, {len(new):,} new ids, more than {new_limit(have, sv):,}: no row written. If they are "
              f"right: derive, then catalogue with a title check", flush=True)
        codes, new, rows_too = [3], set(), False
    if not a.apply:
        print(f"{sv}: {len(new):,} new unit(s), {len(debt.of(sv)):,} owed CSV(s) (dry run)", flush=True)
        return worst([*codes, 1 if bad else 0])
    if {u for u in new if not u.startswith(ids.TABLE)} - set(load_series(a.meta, sv)[0]):
        download_meta(sv, a.meta)
    late, done, nameless = False, None, []
    with catalog_path.write_session():
        store = open_store(a)
        debt.load()                                       # nobody writes the mark or the store file from here on
        if fingerprint(path) != read[0]:
            raise RuntimeError(f"{sv}: the store file changed after it was read")
        owed = (debt.of(sv) & set(facts)) - tables(debt.of(sv))
        head = {u for u in owed if first(u)}
        paid = Paid(debt, path, read[0])

        def part(units) -> bool:
            """False when the time ended first."""
            try:
                if units:
                    make_csvs(duckcon, sv, path, read, a, store, only=units, end=end, made=paid)
                return True
            except TimeoutError:
                return False
            finally:
                paid.flush()
        if not part(head) or not part(new - head):
            late, rows_too = True, False
        elif not part(owed - head - new):
            late = True
        for u in debt.of(sv) - set(facts) - set(read[2]) - tables(debt.of(sv)):
            debt.unread.setdefault(u, {"since": debt.waits[u], "why": "its survey holds no row of it"})
        if debt.of(sv):
            debt.save()
        if rows_too:
            write_units(a.out, sv, read[0], facts, read[2], None)
            with contextlib.closing(open_catalogue(a, True)) as con:
                rows, bare, top = catalogue_survey(a, con, store, sv, e, path)
                done = apply_rows(con, rows, a.out, held_dates(a, top, rows))
                nameless = [u for u in bare if u in new]
        elif owed:
            move_dates(a, facts, owed - debt.of(sv))
    waits = debt.of(sv) - debt.unread.keys()
    if owed:
        print(f"{sv}: {len(owed - waits):,} owed CSV(s) made, {len(waits):,} still owed" +
              (f", the oldest at least since {min(debt.waits[u] for u in waits)}" if waits else ""), flush=True)
    if done:
        print(f"{sv}: {APPLIED % done}", flush=True)
        save_state(a, sv, e, again=bool(bad) or done[2] > 0 or bool(waits))
    if nameless:                          # a row keeps its title for ever, so a person must see it in this pass
        p = os.path.join(a.out, f"untitled_{sv}_{utc()}.tsv")
        with open(p, "w", encoding="utf-8", newline="") as fh:
            fh.writelines(f"bls:{u}\n" for u in nameless)
        print(f"{sv}: {len(nameless):,} new series have only their id as a title, because BLS does not describe them yet, "
              f"and keep it until a person gives them one: {p}", flush=True)
    return worst([*codes, 1 if bad else 0, 3 if nameless else 0, 5 if late else 0])


def cmd_sync(a) -> int:
    """After each desktop pass: the CSVs that the updater left on the owed mark (after T0), and the new ids of the public
    surveys. Only surveys that owe a CSV, and public surveys whose file changed since the last sync, are read, each ONE time.
    After --minutes no new survey starts and no more CSV is written: the rest stays owed and is counted. Surveys that owe a headline
    series go first, but last, one time, after a try that did not finish; then the one whose last try is the oldest, then the smallest
    file: one that never gets ready in time, or hangs until the runner kills it, must not keep the others back at each pass."""
    end, state = time.monotonic() + 60 * a.minutes, load_state(a)
    todo, undecided = decided(a)
    files, codes, late, unpublished = store_files(a.store), [], [], []
    duckcon, tries, tries_path = None, {}, state_path(a) + ".tries"
    if os.path.isfile(tries_path):
        with open(tries_path, encoding="utf-8") as fh:
            tries = json.load(fh)
    debt, first = Debt(a), headline()
    if a.apply and debt.on:
        with catalog_path.write_session():
            debt.take_queue()
    owes = {sv: debt.of(sv) - debt.unread.keys() for sv in files if not a.only or sv in a.only}
    hot = {sv for sv, us in owes.items() if any(first(u) for u in us)}
    back = {sv for sv in hot if not tries.get(sv, [0, True])[1]}          # their last try did not finish: last, one time
    if back and a.apply:
        tries.update({sv: [tries[sv][0], True] for sv in back})
        write_json(tries_path, tries)
    for sv in sorted(owes, key=lambda x: (x in back, x not in hot, tries.get(x, [0])[0], os.path.getsize(files[x]))):
        e = todo.get(sv)
        try:
            public = e is not None and is_public(state, sv, e)
            if e is not None and not public:
                unpublished.append(sv)
            tables = set() if public else {u for u in owes[sv] if u.startswith(ids.TABLE)}
            if tables:
                print(f"{sv}: {len(tables):,} owed table(s) wait until a person publishes the survey again", flush=True)
                codes.append(3)
            if not owes[sv] - tables and (not public or state[sv] == [fingerprint(files[sv]), rule_of(e)]):
                continue
            if time.monotonic() > end:
                late.append(sv)
                continue
            print(f"sync: {sv}, {len(owes[sv]):,} owed CSV(s)" if owes[sv] else f"sync: {sv} changed", flush=True)
            if a.apply:
                tries[sv] = [time.time_ns(), False]          # [when, finished], written before the read: a kill must not lose it
                write_json(tries_path, tries)
            duckcon = duckcon or duck(os.path.join(a.out, "duck"))
            codes.append(sync_survey(a, duckcon, sv, e if public else {"grain": "series"}, files[sv], end, debt, public, first))
            if a.apply and codes[-1] != 5:
                tries[sv][1] = True
                write_json(tries_path, tries)
        except Exception as ex:                                          # noqa: BLE001 - one survey, not the pass
            codes.append(1)
            print(f"{sv}: FAILED, tried again at a later sync: {type(ex).__name__}: {ex}", flush=True)
    if unpublished:
        print(f"DECIDED, NOT PUBLISHED (derive, then catalogue with a title check): {', '.join(unpublished)}", flush=True)
        codes.append(3)
    if late:
        print(f"NOT READ, the {a.minutes:g} minutes are over: {', '.join(late)} - read at a later sync", flush=True)
        codes.append(5)
    codes.append(tell_undecided(a, undecided))
    return worst(codes)


def cmd_owed(a) -> int:
    """One word for the launcher (tools/bls_sync_step.ps1): OLD when a public CSV waits too long. It reads only."""
    import sqlite3                                                       # noqa: PLC0415
    from updater import bls_waiting, config                              # noqa: PLC0415
    with contextlib.closing(sqlite3.connect(f"file:{config.STATE_DB}?mode=ro", uri=True)) as con:  # plain-open: state.db, read-only
        print("OLD" if bls_waiting.overdue(a.store, con) else "NOT OLD")
    return 0


def cmd_free(a) -> int:
    """One word for the launcher (tools/bls_sync_step.ps1), after a pass that was killed: FREE when nobody holds the writer
    lock. It takes the lock and gives it back, which also rolls back what a killed writer left open."""
    try:
        with catalog_path.write_session():
            pass
    except catalog_path.CutoverRefused as e:
        print(f"{e}\nHELD")
    else:
        print("FREE")
    return 0


# ---- remove: the way back -----------------------------------------------------------------------------------------
def cmd_remove(a) -> int:
    with open(a.receipt, encoding="utf-8") as fh:
        gone = [ln.strip() for ln in fh if ln.strip()]
    if any(not g.startswith("bls:") for g in gone):
        raise SystemExit("the receipt names an id of another source - refused")
    store = open_store(a) if a.apply else None
    con = open_catalogue(a, a.apply)
    con.execute("CREATE TEMP TABLE gone(id TEXT PRIMARY KEY)") if a.apply else None
    have = existing(con)
    print(f"{len(gone):,} ids in the receipt, {len(set(gone) & set(have)):,} have a row")
    if not a.apply:
        return 0
    unpublish(a, set(gone), have)
    with con:
        con.executemany("INSERT OR IGNORE INTO gone VALUES(?)", [(g,) for g in gone])
        con.execute("DELETE FROM series WHERE series_id IN (SELECT id FROM gone)")
        con.execute("DELETE FROM series_fts WHERE series_id IN (SELECT id FROM gone)")      # one scan for all ids
    con.close()
    for g in gone:                                     # rows first: a listed series never lacks its file
        k = csv_key(g[len("bls:"):])
        if store.exists(k):
            store.delete(k) if hasattr(store, "delete") else os.remove(store._path(k))       # a staging folder
    print(f"removed {len(gone):,} rows and their CSVs")
    return 0


COMMANDS = {"meta": cmd_meta, "derive": cmd_derive, "catalogue": cmd_catalogue, "sync": cmd_sync, "owed": cmd_owed, "free": cmd_free,
            "remove": cmd_remove}


def is_live(path: str) -> bool:
    for p in (catalog_path.under(ROOT), catalog_path.CHECKOUT_PATH, catalog_path.BUILD_PATH):
        try:
            if os.path.samefile(path, p):
                return True
        except OSError:                              # one of them is not there: compare the names
            if os.path.normcase(os.path.realpath(path)) == os.path.normcase(os.path.realpath(p)):
                return True
    return False


def in_served_store(folder: str) -> bool:
    """True when the folder is the served CSV store, is inside it, or holds it."""
    from updater import blob                                              # noqa: PLC0415
    f, s = (os.path.normcase(os.path.realpath(p)).rstrip("\\/") + os.sep for p in (folder, blob.SELFHOST_BLOB_ROOT))
    return f.startswith(s) or s.startswith(f)


def checked(text: str) -> dict:
    out = dict(x.split(":", 1) for x in text.split(","))
    if not all(out.values()):
        raise ValueError(text)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                 allow_abbrev=False)      # the lock below looks for the exact word --apply
    ap.add_argument("command", choices=sorted(COMMANDS))
    ap.add_argument("--store", default=os.path.join(ROOT, "data", "clean_full", "bls"))
    ap.add_argument("--meta", default=os.path.join(ROOT, "data", "raw", "bls", "_series"))
    ap.add_argument("--out", default=os.path.join(ROOT, "logs", "bls_publish"))
    ap.add_argument("--grain", default=GRAIN)
    ap.add_argument("--catalogue", help="a COPY of the catalogue, for a dry run")
    ap.add_argument("--staging", help="write the CSVs to this folder, not to the served store")
    ap.add_argument("--receipt", help="remove: the added_*.tsv to take back")
    ap.add_argument("--only", type=lambda s: set(s.split(",")), help="surveys, comma separated")
    ap.add_argument("--checked", type=checked, default={}, help="catalogue: <survey>:<code of its dry run>, comma "
                    "separated: a person has compared the titles of the dry run with BLS")
    ap.add_argument("--minutes", type=float, default=30, help="sync: the time limit")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    if a.command == "remove" and not a.receipt:
        ap.error("remove needs --receipt")
    if a.apply and a.staging and in_served_store(a.staging):
        ap.error("--staging is the served CSV store: a dry run needs a folder of its own")
    if a.apply and a.command in ("derive", "catalogue", "sync", "remove"):
        if bool(a.staging) != bool(a.catalogue) and (a.catalogue or a.command != "derive"):     # derive opens no catalogue
            ap.error("--staging and --catalogue belong together: rows and their CSVs go to the same place")
        if a.catalogue and is_live(a.catalogue):
            ap.error("--catalogue names the live catalogue, and --staging a dry run: make a copy")
    os.makedirs(a.out, exist_ok=True)
    return COMMANDS[a.command](a)


if __name__ == "__main__":
    # sync takes the lock itself, for each survey, after the read and the download; meta writes no store
    if "--apply" in sys.argv and not {"sync", "meta"} & set(sys.argv[1:]):
        with catalog_path.write_session():       # after T0: the single-writer lock, for the CSVs and the rows
            sys.exit(main())
    sys.exit(main())
