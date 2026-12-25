"""The refresh of the five BEA data sets whose stored keys left the table out (ledger R1104), for updater/strategies/fetchers/bea.py.

WHEN A FILE JOINS. tools/publish_bea_regional.py writes the files again with the new keys (core/bea_regional.py, core/bea_four.py).
A file is refreshed from then on: its keys say so, no switch does. A file with old keys is left alone, and each pass names it:
two series share one old key there, so a merge would mix them.
NOTHING JOINS BEFORE THE SWITCH TO OUR OWN SERVER. Without the mark of the switch on this computer (core/cutover.py) every file of
the five sets waits, whatever its keys say: no question to BEA, no write. Their new names in BEA's calendar start with the mark
too (release_calendar.after_switch in the registry). The other seven sets do not depend on it.

WHERE THE DATA COME FROM.
  * Regional, 98 tables in 24 zip files of BEA, without the key. A HEAD request asks for the state of a zip (change date, ETag,
    size). Only a zip whose state is not the one of the last load is loaded. So a quiet pass costs 24 small requests, and a new
    edition comes in the pass after its release. OLDER: two zips are older editions than what we hold; they count as loaded
    until BEA changes them.
  * Regional, the seven SAAC tables, have no zip. The service is asked for them once in SERVICE_DAYS.
  * InputOutput, ITA, GDPbyIndustry: whole tables from the service. MNE: one question for each file and year; the years come from
    BEA's own list on each pass, so a new year is seen. The four sets are asked in full in each cycle: about 640 questions.

ONE ROW IN, ONE ROW OUT. This module only gives the answer as a table. The merge, the limits on numbers that become empty, the
record of the changed series and the state are those of bea.py. Two checks are added here, because each answer is a whole edition:
  * an edition that is older than the one of the last load is refused;
  * absent(): stored numbers that the answer does not have. A few are kept as last published, like the series that BEA sends no
    value for. More than the limit of bea.py for emptied numbers: the file is refused and a person must look, because two
    editions would stand in one table. The old numbers stay, the daily mail names the file each day (Result.refused_editions), and
    tools/accept_edition.py accepts exactly this loss. Then the new edition goes in, and the numbers that it does not have stay as
    last published. An edition that is refused is not loaded again until BEA changes it or a person accepts it."""
from __future__ import annotations

import os
import re
import tempfile
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

from core import bea_four as B
from core import bea_regional as R
from core import cutover

from ... import blob
from ...error_text import no_request_query
from ...errors import raise_if_unit_timeout
from ._vintage import UA

SETS = ("Regional", "InputOutput", "ITA", "MNE", "GDPbyIndustry")
ZIP_URL = "https://apps.bea.gov/regional/zip/{}.zip"
SERVICE_DAYS = 30
READER = 1                       # raise it when core/bea_regional.py reads a zip in another way: then each zip is read again
# BEA did not make these zips again: what we hold is newer (2026-12-24: their last years are missing in them). The change date of
# the zip that is older. When BEA changes the zip, it is loaded like the others.
OLDER = {"PRGDP": "Thu, 13 Mar 2025 13:34:41 GMT", "TASUMMARY": "Thu, 21 Nov 2024 23:00:05 GMT"}
_ZIP = (("SAO.+", "SAOR"), ("MA.+", "MARPP"), ("PA.+", "PARPP"), ("SA(?:IRPD|RPI|RPP)", "SARPP"), ("SASUMMARY", "SASUMMARY"),
        ("(PRGDP|TASUMMARY|SAGDP|SAINC|SAPCE|SQGDP|SQINC).+", None), ("(CA.+)", None))
_OF_FILE = {(x.folder, x.stem): x.prefix for x in B.FILES.values()}


class NoAnswer(RuntimeError):
    """BEA gave no file, or not the whole one."""


def zip_of(table: str) -> "str | None":
    """The zip of a Regional table; None = it has none (the SAAC tables)."""
    if table.startswith("SAAC"):
        return None
    for form, name in _ZIP:
        m = re.fullmatch(form, table)
        if m:
            return name or m[1]
    raise R.BadTable(f"{table} is not a Regional table that this code knows")


def _split(rel: str) -> tuple:
    folder, name = rel.split("/")
    return folder, name[:-len(".parquet")]


def _has_prefix(path: str, prefix: str) -> bool:
    """Do all keys of a stored file begin with it? From the statistics of the file, else from the keys."""
    md = blob.read_metadata(path)
    col = md.schema.names.index("series_key")
    ends = []
    for i in range(md.num_row_groups):
        st = md.row_group(i).column(col).statistics
        if st is None or not st.has_min_max:
            ends = blob.read_table(path, columns=["series_key"]).column("series_key").to_pylist()
            break
        ends += [st.min, st.max]
    return bool(ends) and all(str(k).startswith(prefix) for k in ends)


def units(out_dir: str) -> tuple:
    """(the files to refresh, the files that wait: for new keys, or all of them for the switch). The empty files of the MNE
    copies are neither."""
    have = [rel.replace("\\", "/") for rel in blob.list_parquets(out_dir, recursive=True)]
    have = [rel for rel in have if rel.count("/") == 1 and rel.split("/")[0] in SETS]
    if not cutover.mark_is_here():
        return [], sorted(have)
    ready, waiting = [], []
    for rel in sorted(have):
        folder, stem = _split(rel)
        path = os.path.join(out_dir, rel)
        if folder == "GDPbyIndustry" and stem in ("all_freqA", "all_freqQ"):
            ok = f"{folder}/components_freqA.parquet" in have          # its other tables always had good keys
        else:
            prefix = stem if folder == "Regional" else _OF_FILE.get((folder, stem))
            if prefix is None and blob.row_count(path) == 0:
                continue
            ok = prefix is not None and _has_prefix(path, prefix + ":")
        (ready if ok else waiting).append(rel)
    return ready, waiting


def known_absent_path(path: str) -> str:
    """The file with the numbers of a stored file that a person accepted as gone from BEA's table (a parquet table; the name does
    not end so, because no reader of the store may take it for data)."""
    return os.path.join(os.path.dirname(os.path.dirname(path)), f"_accepted_{os.path.basename(os.path.dirname(path))}_"
                        f"{os.path.basename(path)[:-len('.parquet')]}.cells")


def absent(path: str, tbl: pa.Table, since_year: int) -> tuple:
    """The stored numbers from since_year on that the answer has no row for, without those that a person accepted before:
    {n, of, sample, id}. id names exactly these numbers. And the table of all of them, the accepted ones too."""
    import duckdb                                                    # noqa: PLC0415
    raw = blob.read_bytes(known_absent_path(path))
    known = pq.read_table(pa.BufferReader(raw)) if raw else tbl.select(["series_key", "obs_date"]).slice(0, 0)
    copy = blob.local_copy(path)
    if copy is None:
        raise FileNotFoundError(path)
    try:
        con = duckdb.connect()
        try:
            con.register("answer", tbl.select(["series_key", "obs_date"]))
            con.register("known", known)
            stored = "FROM read_parquet(?) s WHERE s.value IS NOT NULL AND year(s.obs_date) >= ?"
            what = [copy[0], int(since_year)]
            of, = con.execute(f"SELECT count(*) {stored}", what).fetchone()
            con.execute(f"CREATE TEMP TABLE gone AS SELECT s.series_key, s.obs_date {stored} AND NOT EXISTS "
                        "(SELECT 1 FROM answer a WHERE a.series_key = s.series_key AND a.obs_date = s.obs_date)", what)
            n, first, name = con.execute(
                "SELECT count(*), min(k), md5(string_agg(k, chr(10) ORDER BY k)) FROM (SELECT g.series_key || ' ' || "
                "CAST(g.obs_date AS VARCHAR) k FROM gone g WHERE NOT EXISTS (SELECT 1 FROM known a WHERE "
                "a.series_key = g.series_key AND a.obs_date = g.obs_date))").fetchone()
            cells = con.execute("SELECT series_key, obs_date FROM gone").to_arrow_table()
        finally:
            con.interrupt()
            con.close()
    finally:
        if copy[1]:
            try:
                os.remove(copy[0])
            except OSError:
                pass
    return {"n": int(n), "of": int(of), "sample": first, "id": name}, cells


def know(path: str, cells: pa.Table) -> None:
    """A person accepted that these numbers are gone, and the edition without them is in the store: they are not asked about again."""
    out = pa.BufferOutputStream()
    pq.write_table(cells, out, compression="zstd")
    blob.write_bytes_atomic(known_absent_path(path), out.getvalue().to_pybytes())


class Pass:
    """What one pass asks BEA for these files. Each zip is asked for its state once and loaded at most once."""

    def __init__(self, ig, M, today):
        import requests                                              # noqa: PLC0415
        self.ig, self.M, self.today = ig, M, today
        self.web = requests.Session()
        self._state, self._lists, self._zip, self._new = {}, {}, (None, None), {}

    def close(self) -> None:
        self._drop()
        self.web.close()

    def _drop(self) -> None:
        if self._zip[1]:
            self._zip[1].cleanup()
        self._zip = (None, None)

    # -- the zips
    def _check(self, name: str, r) -> str:
        """The state of a zip from the headers of an answer. BEA answers 200 with a web page for a file that it does not have."""
        h = r.headers
        if r.status_code != 200 or "zip" not in h.get("Content-Type", "") or not h.get("Last-Modified") or not h.get("Content-Length"):
            raise NoAnswer(f"{name}.zip: HTTP {r.status_code}, {h.get('Content-Type')!r}, no zip file")
        return f"{h['Last-Modified']}|{h.get('ETag', '')}|{h['Content-Length']}"

    def state(self, name: str) -> str:
        if name not in self._state:
            with self.web.head(ZIP_URL.format(name), headers=UA, timeout=60, allow_redirects=False) as r:
                self._state[name] = self._check(name, r)
        return self._state[name]

    def _folder(self, name: str) -> str:
        """A folder with this one zip. The one before is deleted."""
        if self._zip[0] == name:
            return self._zip[1].name
        want = self.state(name)
        self._drop()
        self._zip = (None, tempfile.TemporaryDirectory(prefix="bea_zip_", ignore_cleanup_errors=True))   # goes also when the pass is cut
        path = os.path.join(self._zip[1].name, name + ".zip")
        with self.web.get(ZIP_URL.format(name), headers=UA, timeout=300, stream=True, allow_redirects=False) as r:
            if self._check(name, r) != want:
                raise NoAnswer(f"{name}.zip changed while it was read")
            with open(path, "wb") as f:
                for block in r.iter_content(1 << 20):
                    raise_if_unit_timeout()
                    f.write(block)
        if os.path.getsize(path) != int(want.rsplit("|", 1)[1]):
            raise NoAnswer(f"{name}.zip: {os.path.getsize(path):,} bytes came, not {want.rsplit('|', 1)[1]}")
        with zipfile.ZipFile(path) as z:
            bad = z.testzip()
        if bad:
            raise NoAnswer(f"{name}.zip: {bad} is damaged")
        self._zip = (name, self._zip[1])
        return self._zip[1].name

    # -- what bea.py asks
    def nothing_new(self, rel: str, g: dict) -> bool:
        """True = the publisher was asked and has the edition that we loaded (or it is not yet time to ask the service again)."""
        import datetime as dt                                        # noqa: PLC0415
        folder, stem = _split(rel)
        if folder != "Regional":
            return False
        name = zip_of(stem)
        if name is None:
            last = g.get("last_full")
            return bool(last) and (self.today - dt.date.fromisoformat(last)).days < SERVICE_DAYS
        state = self.state(name)
        return f"{READER} {state}" == g.get("zip") or (name in OLDER and state.split("|")[0] == OLDER[name])

    def edition(self, rel: str) -> "str | None":
        """The edition that BEA has now, when it can be named without a load: the state of the zip."""
        folder, stem = _split(rel)
        name = zip_of(stem) if folder == "Regional" else None
        return self.state(name) if name else None

    def whole(self, rel: str) -> bool:
        """Is each answer the whole file? Only MNE is asked for a window of years."""
        return not rel.startswith("MNE/")

    def fetch(self, rel: str, year: str, g: dict) -> pa.Table:
        """The answer for one file, in the form of the store. Raises when it is not a whole answer. The text of an error of the
        network library can hold the address of the question, and that has the key: it is cleaned."""
        folder, stem = _split(rel)
        try:
            if folder == "Regional":
                return self._regional(rel, stem, g)
            if folder == "GDPbyIndustry" and stem != "components_freqA":
                return self._gdp_others(stem[-1])
            return self._four(folder, stem, year)
        except (R.BadTable, NoAnswer):
            raise
        except Exception as e:                                       # noqa: BLE001
            raise_if_unit_timeout(e)
            raise NoAnswer(no_request_query(f"{type(e).__name__}: {e}", self.ig.KEY)) from None

    def loaded(self, rel: str, g: dict) -> None:
        """After the merge: the edition that the store holds now."""
        g.update(self._new.pop(rel, {}))

    def _regional(self, rel: str, table: str, g: dict) -> pa.Table:
        from tools.build_bea_regional import released                # noqa: PLC0415
        name = zip_of(table)
        if name is None:
            from pipeline import title_bea as T                      # noqa: PLC0415
            from tools.fetch_bea_regional_api import fetch           # noqa: PLC0415
            return fetch(table, self.ig, T, table)[0]
        found = R.tables(self._folder(name))
        if table not in found:
            raise R.BadTable(f"{name}.zip has no table {table} any more")
        got = R.read_table(*found[table])
        new, old = released(got["release"]), released(g.get("release") or "")
        if old and (new is None or new < old):
            raise R.BadTable(f"{name}.zip is of {got['release'][:40]!r}, older than the stored edition of {g['release'][:40]!r}")
        self._new[rel] = {"zip": f"{READER} {self.state(name)}", "release": got["release"]}
        return got["rows"]

    def _listed(self, dataset: str, parameter: str) -> list:
        """BEA's own list of the values of a parameter, as it is today."""
        if (dataset, parameter) not in self._lists:
            ig = self.ig
            ig._rate_limit_acquire()
            r = ig._session().get(ig.API, params={"UserID": ig.KEY, "method": "GetParameterValues", "ResultFormat": "JSON",
                                                  "datasetname": dataset, "ParameterName": parameter}, timeout=240)
            res = r.json().get("BEAAPI", {}).get("Results", {}) if r.status_code == 200 else {}
            res = res[0] if isinstance(res, list) and res else res
            values = res.get("ParamValue") if isinstance(res, dict) else None
            if not isinstance(values, list) or not ig._keys(values):
                raise NoAnswer(f"BEA gave no list of {dataset} {parameter} (HTTP {r.status_code})")
            self._lists[dataset, parameter] = values
        return self._lists[dataset, parameter]

    def _codes(self, dataset: str, parameter: str) -> list:
        return [str(k) for k in self.ig._keys(self._listed(dataset, parameter))]

    def _four(self, folder: str, stem: str, year: str) -> pa.Table:
        from pipeline import title_bea as T                          # noqa: PLC0415
        from tools.read_bea_four import words                        # noqa: PLC0415
        ig, name = self.ig, f"{folder}.{stem[len('all_freq'):] if folder == 'ITA' else stem}"
        if folder == "InputOutput":
            ask = [{"TableID": stem[1:], "Year": "ALL"}]
        elif folder == "ITA":
            ask = [{"Indicator": "ALL", "AreaOrCountry": a, "Frequency": name[4:], "Year": "ALL"} for a in self._codes("ITA", "AreaOrCountry")]
        elif folder == "MNE":
            way, kind = stem.split("_", 1)
            years = [y for y in self._codes("MNE", "Year") if y.isdigit() and (year == "ALL" or y in year.split(","))]
            ask = [{"DirectionOfInvestment": way, "Classification": kind, "Country": "all", "Industry": "all", "SeriesID": "all", "Year": y}
                   for y in years]
        else:
            ask = [{"TableID": t, "Industry": "ALL", "Frequency": "A", "Year": "ALL"} for t in B.GDP_TABLES]
        rows = []
        for q in ask:
            raise_if_unit_timeout()
            rows += ig.call(strict=True, datasetname=folder, **q)
        names = {k: _Names(v) for k, v in words(self.M["param_values"], T).items()}
        if folder == "GDPbyIndustry":
            # the key of the total row is "total" when the row has the name of its industry: without that name the id would be another
            names["Industry"].update(T._lookup(self._listed("GDPbyIndustry", "Industry")))
            unknown = sorted({str(r.get("Industry")) for r in rows} - set(names["Industry"]))
            if unknown:
                raise R.BadTable(f"BEA's list has no name for the industries {unknown[:5]}")
        return B.build(name, rows, ig.cell, ig.pdate, names)["rows"]

    def _gdp_others(self, freq: str) -> pa.Table:
        """The tables of GDPbyIndustry with one row for an industry, as jobs/ingest_bea_full.py made them. The six others are a file
        of their own."""
        ig, out = self.ig, []
        for r in ig.call(strict=True, datasetname="GDPbyIndustry", TableID="ALL", Industry="ALL", Frequency=freq, Year="ALL"):
            t, ind, day = r.get("TableID"), r.get("Industry"), ig._gdp_date(r.get("Year"), r.get("Quarter"), freq)
            value, note = ig.cell(r)
            if t is None or ind is None or day is None or (value is None and note is None) or (freq == "A" and str(t) in B.GDP_TABLES):
                continue
            out.append((f"T{t}:{ind}:{freq}", day, value, note))
        two = {}
        for k, d, v, n in out:
            if two.setdefault((k, d), (v, n)) != (v, n):
                raise R.BadTable(f"{k} {d}: two values, so the table has more than one row for an industry now")
        return pa.table({"series_key": pa.array([k for k, _ in two], pa.string()), "obs_date": pa.array([d for _, d in two], pa.date32()),
                         "value": pa.array([v for v, _ in two.values()], pa.float64()), "value_note": pa.array([n for _, n in two.values()], pa.string())})


class _Names(dict):
    """BEA's names for its codes. A code that is newer than our list has its code as its name: the title of a series is made when the
    series goes into the catalogue, not here."""

    def __missing__(self, code):
        return code
