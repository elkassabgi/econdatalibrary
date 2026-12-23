"""Publish the stored bls surveys: make their CSVs, give them catalogue rows, keep doing so.

WHY. The store holds whole surveys (about 154 million series); the catalogue lists 9. docs/runbook/bls.md and
clients/python/econdl/_bls_ids.py (the id forms and the period rule) belong to this tool.

STEPS (each one a subcommand). Nothing is written to a store or a catalogue without --apply.
  (first)    tools/bls_count.py, read-only: the size of every survey and a proposed grain. A person decides in
             tools/bls_grain.json.
  meta       download <survey>.series and its code files from BLS (titles, seasonal adjustment, areas, units).
  derive     one sorted pass per survey: every public unit's CSV, and units_<survey>.tsv (id, rows, dates, frequency).
  catalogue  the rows for those units. It refuses a survey whose store file changed after `derive`, and a unit whose
             CSV is not in the store: no row without a download.
  sync       after a bls pass, after T0: the surveys whose store file changed since the last sync - CSVs of units that
             have no row yet, then their rows, and new start/end dates on the rows that exist. The CSVs of CHANGED
             public series are the updater's part (fetchers/bls.py names them), not this tool's.
  remove     the way back: take out the rows and the CSVs that one receipt (added_*.tsv) lists, nothing else.

A survey in the store that tools/bls_grain.json does not decide is an ERROR (exit 3), named on every run: that is how
a new BLS survey gets noticed instead of staying invisible.

ORDER: licence -> CSVs -> CSVs verified -> catalogue (R341). D1 is never touched (the sync is frozen, R542)."""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import glob
import json
import os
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
    also have "single": the series whose id starts with one of these heads are single series too."""
    with open(path, encoding="utf-8") as fh:
        g = json.load(fh)["surveys"]
    out = {}
    for sv, e in g.items():
        if e.get("grain") not in ("series", "table"):
            raise ValueError(f"{path}: {sv}: grain must be series or table")
        if not e.get("decided"):
            continue
        if not e.get("name") or (e["grain"] == "table" and not isinstance(e.get("prefix"), int)):
            raise ValueError(f"{path}: {sv} is decided without a name or without a prefix length")
        single = e.get("single", [])
        if single and (e["grain"] != "table" or not e.get("note")
                       or not all(isinstance(h, str) and h.isalnum() and h.lower().startswith(sv) for h in single)):
            raise ValueError(f"{path}: {sv}: \"single\" needs grain table, heads of that survey, and a note for the "
                             "reader")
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
        if has_singles(e) and (not a.only or sv in a.only):
            download_meta(sv, a.meta)
            print(f"{sv}: {len(load_series(a.meta, sv)[0]):,} series described by BLS", flush=True)
    return 0


# ---- derive -------------------------------------------------------------------------------------------------------
def unit_sql(survey: str, e: dict) -> str:
    """The public id (native part) of a row, from sid, rk (its period rank) and mn (the main rank of its series)."""
    if e["grain"] == "series":
        return f"CASE WHEN rk = mn THEN sid ELSE '{ids.table_id(survey, other=True)}' END"
    if not e["prefix"]:
        return f"'{ids.table_id(survey)}'"
    return f"'{ids.table_id(survey)}#' || left(sid, {int(e['prefix'])})"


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


def unit_facts(con) -> dict:
    """{unit: (rows, start, end, frequency or None)}; a unit with two values on one (id, date) is left out and named."""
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
    return {u: f for u, f in out.items() if u not in twice}


def csv_key(native: str) -> str:
    return "series/" + urllib.parse.quote(f"{ids.SOURCE}:{native}", safe="") + ".csv"


def write_csvs(con, units: set, put) -> int:
    """One sorted scan; put(key, bytes) once per wanted unit. Same bytes as core.derive_csv._series_csv_bytes."""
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


def write_units(out: str, sv: str, print_, facts: dict) -> None:
    with open(os.path.join(out, f"units_{sv}.tsv"), "w", encoding="utf-8", newline="") as fh:
        fh.write("# " + json.dumps({"survey": sv, "fingerprint": print_, "utc": utc()}) + "\n")
        for u in sorted(facts):
            fh.write("\t".join([u, *("" if x is None else str(x) for x in facts[u])]) + "\n")


def read_units(out: str, sv: str) -> tuple:
    with open(os.path.join(out, f"units_{sv}.tsv"), encoding="utf-8", newline="") as fh:
        head = json.loads(fh.readline()[2:])
        rows = [ln.rstrip("\n").split("\t") for ln in fh]
    return head["fingerprint"], {r[0]: (int(r[1]), r[2], r[3], r[4] or None) for r in rows}


def open_store(a):
    """The CSV store: --staging DIR (a folder, the dry run), else the self-hosted store after T0. Never R2: before T0
    every CSV would be paid for and no row could show it (the D1 catalogue is frozen)."""
    from updater import blob                                              # noqa: PLC0415
    from core import cutover                                              # noqa: PLC0415
    if a.staging:
        return blob.LocalBlob(a.staging)
    if not cutover.is_cut_over():
        raise SystemExit("before T0 this tool writes only to --staging DIR")
    return blob.csv_store()


def derive_survey(con, sv, path, e, out, store=None, only: "set | None" = None) -> dict:
    """CSVs of one survey (all units, or `only`), then its units file. Returns the facts. Refuses if the survey file
    was replaced while it was read."""
    from core import derive_csv                                          # noqa: PLC0415
    before = fingerprint(path)
    load_rows(con, sv, path, e)
    facts = unit_facts(con)
    want = set(facts) if only is None else set(facts) & only
    n = write_csvs(con, want, lambda k, b: derive_csv._put_with_backoff(store, k, b)) if store is not None else 0
    if fingerprint(path) != before:
        raise RuntimeError(f"{sv}: the store file changed while its CSVs were made - run this survey again")
    if store is not None and n != len(want):
        raise RuntimeError(f"{sv}: {n:,} CSVs written, {len(want):,} units expected")
    write_units(out, sv, before, facts)
    return facts


def decided(a) -> tuple:
    """(grain of the decided surveys in the store, the undecided ones)."""
    grain, files = load_grain(a.grain), store_files(a.store)
    todo = {sv: grain[sv] for sv in files if sv in grain and (not a.only or sv in a.only)}
    return todo, sorted(sv for sv in files if sv not in grain and (not a.only or sv in a.only))


def tell_undecided(undecided: list) -> int:
    if undecided:
        print(f"NOT DECIDED in tools/bls_grain.json, so not public: {', '.join(undecided)}", flush=True)
        return 3
    return 0


def cmd_derive(a) -> int:
    store = open_store(a) if a.apply else None
    con = duck(os.path.join(a.out, "duck"))
    todo, undecided = decided(a)
    files = store_files(a.store)
    for sv, e in todo.items():
        t = time.time()
        facts = derive_survey(con, sv, files[sv], e, a.out, store)
        print(f"{sv}: {len(facts):,} units, {sum(f[0] for f in facts.values()):,} rows, {time.time() - t:.0f} s"
              + ("" if a.apply else " (dry run, no CSV written)"), flush=True)
    return tell_undecided(undecided)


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
    return [e["grain"], e.get("prefix"), e.get("single"), fetcher_knows_tables()]


def rows_for(sv: str, e: dict, facts: dict, meta_dir: str) -> tuple:
    """[series row tuples], number of units without words from BLS."""
    recs, codes = load_series(meta_dir, sv) if has_singles(e) else ({}, {})
    out, untitled = [], 0
    for u, (n, start, end, freq) in sorted(facts.items()):
        if u.startswith(ids.TABLE):
            _sv, head, other = ids.parse_table(u)
            title = e["name"] + (": annual averages and other secondary periods" if other else
                                 f": all series that start with {head}" if head else ": all series")
            title += f" ({e['note']})" if e.get("note") else ""
            d = {"title": title, "unit": None, "geography": None, "seasonal": None, "titled": True}
        else:
            d = describe(sv, e["name"], u, recs.get(u), codes)
        untitled += not d["titled"]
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


def apply_rows(con, rows: list, out: str) -> tuple:
    """Insert the new rows (series and series_fts) and move the dates of the old ones, in ONE transaction. A row that
    exists keeps its title and every other cell. Returns (added, dates moved, receipt path)."""
    have = existing(con)
    new = [r for r in rows if r[0] not in have]
    moved = [(r[8], r[9], r[0]) for r in rows if r[0] in have and have[r[0]] != (r[8], r[9])]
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
    return len(new), len(moved), receipt


def catalogue_survey(a, con, store, sv, e, path) -> tuple:
    mark, facts = read_units(a.out, sv)
    if mark != fingerprint(path):
        raise RuntimeError(f"{sv}: the store file changed after `derive` - derive it again before its rows")
    facts, have = without_held(sv, facts), existing(con)
    absent = [u for u in facts if f"bls:{u}" not in have and not store.exists(csv_key(u))]
    if absent:
        raise RuntimeError(f"{sv}: {len(absent):,} unit(s) have no CSV in the store, e.g. {absent[:3]} - no row "
                           "without a download")
    return rows_for(sv, e, facts, a.meta)


def open_catalogue(a, write: bool):
    con = catalog_path.connect_path(a.catalogue or catalog_path.under(ROOT), write=write, timeout=600)
    lic = con.execute("SELECT reservable FROM license WHERE license_id=?", (LICENSE_ID,)).fetchone()
    if not lic or not lic[0]:
        raise SystemExit(f"licence {LICENSE_ID!r} is missing or not redistributable - no row")
    return con


def cmd_catalogue(a) -> int:
    todo, undecided = decided(a)
    files, store = store_files(a.store), open_store(a)
    con = open_catalogue(a, a.apply)
    rows, bare = [], 0
    for sv, e in todo.items():
        r, u = catalogue_survey(a, con, store, sv, e, files[sv])
        print(f"{sv}: {len(r):,} rows, {u:,} without words from BLS", flush=True)
        rows, bare = rows + r, bare + u
    have = existing(con)
    print(f"{len(rows):,} rows, {sum(r[0] not in have for r in rows):,} new, {bare:,} without words from BLS")
    if a.apply:
        print("added %d, dates moved %d, receipt %s" % apply_rows(con, rows, a.out))
        for sv, e in todo.items():
            save_state(a.out, sv, e)
    con.close()
    return tell_undecided(undecided)


# ---- sync: after every bls pass -----------------------------------------------------------------------------------
def load_state(out: str) -> dict:
    p = os.path.join(out, "sync_state.json")
    if not os.path.isfile(p):
        return {}
    with open(p, encoding="utf-8") as fh:
        return json.load(fh)


def save_state(out: str, sv: str, e: dict) -> None:
    """The survey is published as its units file says: a sync skips it until its store file changes."""
    state = load_state(out)
    state[sv] = [read_units(out, sv)[0], rule_of(e)]                  # held-back tables: read again once they can go
    p = os.path.join(out, "sync_state.json")
    with open(p + ".tmp", "w", encoding="utf-8") as fh:
        json.dump(state, fh)
    os.replace(p + ".tmp", p)


def cmd_sync(a) -> int:
    """Only surveys whose file changed since the last sync are read, so a pass without news costs one stat per file."""
    state = load_state(a.out)
    todo, undecided = decided(a)
    files = store_files(a.store)
    todo = {sv: e for sv, e in todo.items()
            if state.get(sv) != [fingerprint(files[sv]), rule_of(e)]}
    print(f"sync: {len(todo)} survey(s) changed: {', '.join(todo)}", flush=True)
    if not todo:
        return tell_undecided(undecided)
    con, duckcon = open_catalogue(a, a.apply), duck(os.path.join(a.out, "duck"))
    store, failed = open_store(a) if a.apply else None, []
    for sv, e in todo.items():
        try:
            load_rows(duckcon, sv, files[sv], e)
            have = existing(con)
            new = {u for u in without_held(sv, unit_facts(duckcon)) if f"bls:{u}" not in have}
            if not a.apply:
                print(f"{sv}: {len(new):,} new unit(s) (dry run)", flush=True)
                continue
            if {u for u in new if not u.startswith(ids.TABLE)} - set(load_series(a.meta, sv)[0]):
                download_meta(sv, a.meta)
            derive_survey(duckcon, sv, files[sv], e, a.out, store, only=new)
            rows, bare = catalogue_survey(a, con, store, sv, e, files[sv])
            print(f"{sv}: added %d, dates moved %d, receipt %s" % apply_rows(con, rows, a.out)
                  + (f"; {bare:,} without words from BLS" if bare else ""), flush=True)
            save_state(a.out, sv, e)
        except Exception as ex:                                          # noqa: BLE001 - one survey, not the pass
            failed.append(sv)
            print(f"{sv}: FAILED, tried again at a later sync: {type(ex).__name__}: {ex}", flush=True)
    con.close()
    return 1 if failed else tell_undecided(undecided)


# ---- remove: the way back -----------------------------------------------------------------------------------------
def cmd_remove(a) -> int:
    with open(a.receipt, encoding="utf-8") as fh:
        gone = [ln.strip() for ln in fh if ln.strip()]
    if any(not g.startswith("bls:") for g in gone):
        raise SystemExit("the receipt names an id of another source - refused")
    con = open_catalogue(a, a.apply)
    con.execute("CREATE TEMP TABLE gone(id TEXT PRIMARY KEY)") if a.apply else None
    print(f"{len(gone):,} ids in the receipt, {len(set(gone) & set(existing(con))):,} have a row")
    if not a.apply:
        return 0
    store = open_store(a)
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


COMMANDS = {"meta": cmd_meta, "derive": cmd_derive, "catalogue": cmd_catalogue, "sync": cmd_sync,
            "remove": cmd_remove}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=sorted(COMMANDS))
    ap.add_argument("--store", default=os.path.join(ROOT, "data", "clean_full", "bls"))
    ap.add_argument("--meta", default=os.path.join(ROOT, "data", "raw", "bls", "_series"))
    ap.add_argument("--out", default=os.path.join(ROOT, "logs", "bls_publish"))
    ap.add_argument("--grain", default=GRAIN)
    ap.add_argument("--catalogue", help="a COPY of the catalogue, for a dry run")
    ap.add_argument("--staging", help="write the CSVs to this folder, not to the served store")
    ap.add_argument("--receipt", help="remove: the added_*.tsv to take back")
    ap.add_argument("--only", type=lambda s: set(s.split(",")), help="surveys, comma separated")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    if a.command == "remove" and not a.receipt:
        ap.error("remove needs --receipt")
    os.makedirs(a.out, exist_ok=True)
    return COMMANDS[a.command](a)


if __name__ == "__main__":
    if "--apply" in sys.argv:
        with catalog_path.write_session():       # after T0: the single-writer lock, for the CSVs and the rows
            sys.exit(main())
    sys.exit(main())
