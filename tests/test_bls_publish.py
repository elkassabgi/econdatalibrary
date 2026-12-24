"""tools/bls_publish.py and clients/python/econdl/_bls_ids.py: the public ids of bls, the period rule, the CSVs, the
catalogue rows and the way back. No network, no R2, no D1: a small store with BLS's own ids and periods, a folder or a
dict as the CSV store, a new catalogue file."""
import ast
import contextlib
import csv
import datetime as dt
import io
import json
import os
import re
import sqlite3
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for p in (ROOT, os.path.join(ROOT, "tools"), os.path.join(ROOT, "clients", "python")):
    if p not in sys.path:
        sys.path.insert(0, p)
import bls_publish as bp  # noqa: E402
from tools import bls_count as bc  # noqa: E402
from core import catalog, derive_csv  # noqa: E402
from econdl import _bls_ids as ids  # noqa: E402

# (series_id, date, value, period). S02 and Q03 share 1 July; M13, S03, Q05 and A01 share 31 December.
CU = [("CUUR0000SA0", "2023-01-01", 299.170, "M01"), ("CUUR0000SA0", "2023-12-01", 306.746, "M12"),
      ("CUUR0000SA0", "2023-12-31", 304.702, "M13"), ("CUUR0000SA0", "2023-01-01", 302.408, "S01"),
      ("CUUR0000SA0", "2023-07-01", 306.996, "S02"),
      ("CUUR0000SA0", "2024-01-01", None, "M01"), ("CUUR0000SA0", "2024-02-01", float("nan"), "M02"),
      ("CUSR0000SA0", "2023-12-01", 308.735, "M12"),
      ("CUUS0000SA0", "2023-01-01", 302.408, "S01"), ("CUUS0000SA0", "2023-12-31", 304.702, "S03"),
      ("CUUA0000XX1", "2022-12-31", 5.0, "A01")]
CH = [("CHU00X_A1", "2010-12-31", 10.0, "A01"), ("CHU00X_A2", "2010-12-31", 1e-05, "A01"),
      ("CHU01XXA1", "2010-12-31", 1234567.0, "A01"), ("CHU01XXA1", "2011-12-31", 2.0, "A01")]
SERIES_FILE = ("series_id\tarea_code\titem_code\tseasonal\tperiodicity_code\tbase_code\tbase_period\tseries_title\t"
               "footnote_codes\tbegin_year\tbegin_period\tend_year\tend_period\r\n"
               "CUUR0000SA0      \t0000\tSA0\tU\tR\tS\t1982-84=100\t"
               "All items in U.S. city average, all urban consumers\t\t1913\tM01\t2024\tM02\r\n"
               "CUSR0000SA0      \t0000\tSA0\tS\tR\tS\t1982-84=100\t"
               "All items in U.S. city average, all urban consumers, seasonally adjusted\t\t1947\tM01\t2023\tM12\r\n")
AREAS = "area_code\tarea_name\tdisplay_level\tselectable\tsort_sequence\r\n0000\tU.S. city average\t0\tT\t1\r\n"


def write_store(folder, survey, rows, as_text=True):
    d = [r[1] if as_text else dt.date.fromisoformat(r[1]) for r in rows]
    t = pa.table({"series_id": [r[0] for r in rows], "obs_date": pa.array(d, pa.string() if as_text else pa.date32()),
                  "value": pa.array([r[2] for r in rows], pa.float64()), "period": [r[3] for r in rows]})
    pq.write_table(t, os.path.join(folder, survey + ".parquet"))


class World:
    def __init__(self, tmp, monkeypatch):
        self.tmp = tmp
        self.root = tmp / "clean_full"
        self.store = self.root / "bls"
        self.store.mkdir(parents=True)
        self.meta = tmp / "meta"
        self.meta.mkdir()
        monkeypatch.setenv("ECONDL_DATA", str(self.root))
        monkeypatch.setattr(bp, "fetcher_knows_tables", lambda: True)
        self.downloads = []
        monkeypatch.setattr(bp, "download_meta", lambda sv, folder, **k: self.downloads.append(sv))    # no network
        write_store(self.store, "cu", CU)
        write_store(self.store, "ch", CH, as_text=False)
        (self.meta / "cu.series").write_text(SERIES_FILE, encoding="utf-8", newline="")
        (self.meta / "cu.area").write_text(AREAS, encoding="utf-8", newline="")
        self.owe({})
        self.grain = tmp / "grain.json"
        self.decide({"cu": {"decided": True, "grain": "series", "name": "Consumer Price Index"},
                     "ch": {"decided": True, "grain": "table", "prefix": 5, "name": "Injuries"}})
        self.db = tmp / "catalog.db"
        self.db.write_bytes(b"")
        con = catalog.connect(str(self.db))
        assert catalog.init(con), "FTS5 is needed"
        con.execute("INSERT INTO license(license_id,reservable) VALUES('us-public-domain',1)")
        con.execute("INSERT INTO series(series_id,source_id,title,geography,start_date,end_date) "
                    "VALUES('bls:CUUR0000SA0','bls','CPI by hand','US','1947-01-01','2020-01-01')")
        con.execute("INSERT INTO series(series_id,source_id,title) VALUES('zz:A','zz','a neighbour')")
        catalog.rebuild_fts(con, True)
        con.close()

    def decide(self, surveys):
        self.grain.write_text(json.dumps({"surveys": surveys}), encoding="utf-8")

    def owe(self, mark):
        """The updater's mark beside the store; {} = every CSV is made."""
        (self.store / "_owed_keys.json").write_text(json.dumps(mark), encoding="utf-8")

    def run(self, command, *more, apply=True, check=True):
        """catalogue --apply comes after its dry run, with the codes that a person gives back; check=False: without."""
        if command == "catalogue" and apply and check:
            self.run(command, *more, apply=False)
            codes = [f"{sv}:{c}" for sv, c in self.codes().items()]
            more = (*more, *(["--checked", ",".join(codes)] if codes else []))
        return bp.main([command, "--store", str(self.store), "--meta", str(self.meta), "--out", str(self.tmp / "out"),
                        "--grain", str(self.grain), "--catalogue", str(self.db), "--staging", str(self.tmp / "csv"),
                        *more, *(["--apply"] if apply else [])])

    def codes(self):
        got = [json.loads(p.read_text(encoding="utf-8")) for p in (self.tmp / "out").glob("dryrun_*.json")]
        return {g["survey"]: g["code"] for g in got}

    def publish(self):
        assert self.run("derive") == 0 and self.run("catalogue") == 0

    def rows(self, sql="SELECT * FROM series ORDER BY series_id"):
        con = sqlite3.connect(self.db)
        con.row_factory = sqlite3.Row
        try:
            return [dict(r) for r in con.execute(sql)]
        finally:
            con.close()

    def csv(self, native):
        return (self.tmp / "csv" / bp.csv_key(native)).read_bytes()

    def receipt(self):
        return str(sorted((self.tmp / "out").glob("added_*.tsv"))[-1])


@pytest.fixture
def w(tmp_path, monkeypatch):
    return World(tmp_path, monkeypatch)


UNITS = ["CUSR0000SA0", "CUUA0000XX1", "CUUR0000SA0", "CUUS0000SA0", "table:ch:CHU00", "table:ch:CHU01",
         "table:cu:other"]


def lines(body: bytes) -> list:
    return list(csv.reader(io.StringIO(body.decode("utf-8"))))


# ---- the ids and the period rule ----------------------------------------------------------------------------------
def test_the_id_grammar():
    assert ids.parse_table("table:ca:CAU-0") == ("ca", "CAU-0", False)
    assert ids.parse_table("table:la:other:LAUST01") == ("la", "LAUST01", True)
    assert ids.parse_table("table:cu:other") == ("cu", None, True)
    assert ids.survey_of("table:ca:XYZ") == "ca" and ids.survey_of("CUUR0000SA0") == "cu"
    for bad in ("table:", "table:cu#A", "table:cu:", "table:cu:a", "table:cu:A:B", "table:cu:other:", "table:cu\n", "table:cux", "table:CU", "CUUR0000SA0", "table:cu:others"):
        with pytest.raises(ValueError):
            ids.parse_table(bad)


def test_every_public_id_that_serves_a_changed_series_is_named():
    k = ids.PublicKeys(["CUUR0000SA0", "table:cu:other", "table:nw", "table:ch:CHU0", "table:ch:CHU00"])
    assert k.of("CUUR0000SA0") == ["CUUR0000SA0", "table:cu:other"]
    assert k.of("CUUR0000SA1") == ["table:cu:other"]
    assert k.of("NWU1") == ["table:nw"] and k.of("CHU00X_A1") == ["table:ch:CHU0", "table:ch:CHU00"]
    assert ids.public_keys_for("NWU1", {"table:nw"}) == ["table:nw"]
    assert k.of("CHU") == [] and k.of("LNS14000000") == [] and k.surveys() == {"cu", "nw", "ch"}
    with pytest.raises(ValueError):
        ids.PublicKeys(["table:strange:form"])


def test_the_sql_rank_is_the_python_rank(tmp_path):
    con = bp.duck(str(tmp_path))
    codes = [f"{a}{n:02d}" for a in "MQSARW" for n in range(0, 15)]
    got = con.execute(f"SELECT period, {ids.RANK_SQL} FROM (SELECT unnest(?) AS period)", [codes]).fetchall()
    assert len(got) == len(codes) and dict(got) == {c: ids._RANK_OF.get(c) for c in codes}
    from updater.strategies.fetchers import bls as fetcher       # its parser dates every "A" code; BLS has only A01
    dated = {c for c in codes if fetcher.ig.parse_obs_date("2020", c)}
    assert {c for c in dated if c[0] != "A" or c == "A01"} == set(ids._RANK_OF), "the codes that the store can hold"


def test_a_row_that_the_store_holds_two_times_counts_one_time(w):
    """The old double rows are exact copies. The reader takes them as one row, and so must derive: a copy is not a second value."""
    write_store(w.store, "cu", [*CU, CU[7], CU[10]])                     # CUSR0000SA0 and CUUA0000XX1
    write_store(w.store, "ch", [*CH, CH[0]], as_text=False)
    w.publish()
    for unit in ("CUSR0000SA0", "CUUA0000XX1", "table:ch:CHU00"):
        assert w.csv(unit) == derive_csv._series_csv_bytes("bls:" + unit), unit
    assert len(lines(w.csv("CUSR0000SA0"))) == 2 and len(lines(w.csv("table:ch:CHU00"))) == 3, "the head line and each row once"


def test_one_series_holds_its_main_period_only(w):
    assert lines(derive_csv._series_csv_bytes("bls:CUUR0000SA0")) == [
        ["series_id", "obs_date", "value"], ["CUUR0000SA0", "2023-01-01", "299.17"],
        ["CUUR0000SA0", "2023-12-01", "306.746"]]


def test_the_averages_are_served_under_their_own_id(w):
    got = lines(derive_csv._series_csv_bytes("bls:table:cu:other"))[1:]
    assert got == [["CUUR0000SA0|period=M13", "2023-12-31", "304.702"], ["CUUR0000SA0|period=S", "2023-01-01", "302.408"],
                   ["CUUR0000SA0|period=S", "2023-07-01", "306.996"],
                   ["CUUS0000SA0|period=S03", "2023-12-31", "304.702"]]


def test_no_stored_value_is_lost_and_none_is_served_twice(w):
    assert w.run("derive") == 0
    served = [tuple(r) for u in UNITS for r in lines(w.csv(u))[1:]]
    stored = [r for r in CU + CH if r[2] is not None and r[2] == r[2]]
    assert len(served) == len(set(served)) == len(stored)
    assert sorted(float(r[2]) for r in served) == sorted(r[2] for r in stored)
    assert len({r[:2] for r in served}) == len(served), "one value for each id and date"


def test_two_values_on_one_date_are_not_served(w, capsys):
    write_store(w.store, "cu", CU + [("CUSR0000SA0", "2023-12-01", 1.0, "M12"), CU[0]])   # CU[0] is an exact copy
    with pytest.raises(Exception, match="more than one value"):
        derive_csv._series_csv_bytes("bls:CUSR0000SA0")
    assert len(lines(derive_csv._series_csv_bytes("bls:CUUR0000SA0"))) == 3, "an exact copy is one row"
    w.run("derive")
    assert "NOT PUBLISHED" in capsys.readouterr().out
    assert "CUSR0000SA0" not in bp.read_units(str(w.tmp / "out"), "cu")[1]


def test_an_unknown_period_code_stops_the_survey(w):
    write_store(w.store, "cu", CU + [("CUSR0000SA0", "2023-12-09", 1.0, "W49")])
    with pytest.raises(ValueError, match="W49"):
        w.run("derive")


# ---- the bulk CSVs are the resolver's CSVs ------------------------------------------------------------------------
def test_the_bulk_csv_equals_the_resolver_csv_for_every_unit(w):
    assert w.run("derive") == 0
    units = sorted(u for sv in ("cu", "ch") for u in bp.read_units(str(w.tmp / "out"), sv)[1])
    assert units == UNITS
    for u in units:
        assert w.csv(u) == derive_csv._series_csv_bytes("bls:" + u), u


def test_the_streaming_paths_refuse_bls(w, tmp_path):
    for f in (derive_csv._series_csv_to_file, derive_csv._series_csv_to_file_sorted):
        with pytest.raises(ValueError):
            f("bls:CUUR0000SA0", str(tmp_path / "x"))


# ---- catalogue rows -----------------------------------------------------------------------------------------------
def test_rows_titles_units_dates(w):
    w.run("derive")
    assert w.run("catalogue") == 0
    r = {x["series_id"]: x for x in w.rows()}
    assert set(r) == {"zz:A"} | {"bls:" + u for u in UNITS}
    hand = r["bls:CUUR0000SA0"]
    assert (hand["title"], hand["geography"]) == ("CPI by hand", "US"), "an existing title is never replaced"
    assert (hand["start_date"], hand["end_date"]) == ("2023-01-01", "2023-12-01"), "its dates follow its CSV"
    s = r["bls:CUSR0000SA0"]
    assert s["title"] == "All items in U.S. city average, all urban consumers, seasonally adjusted"
    assert (s["frequency"], s["unit"], s["geography"], s["license_id"]) == (
        "M", "Index 1982-84=100", "U.S. city average", "us-public-domain")
    assert json.loads(s["metadata"])["seasonal_adjustment"] == "seasonally adjusted"
    bare = r["bls:CUUS0000SA0"]                                     # BLS's file does not describe it
    assert bare["title"] == "Consumer Price Index, series CUUS0000SA0" and bare["unit"] is None
    assert bare["frequency"] == "S" and r["bls:table:ch:CHU00"]["frequency"] == "A"
    assert r["bls:table:cu:other"]["frequency"] is None, "two frequencies in one file"
    found = w.rows("SELECT series_id, count(*) AS n FROM series_fts GROUP BY 1 ORDER BY 1")
    assert [(x["series_id"], x["n"]) for x in found] == [(k, 1) for k in sorted(r)]
    assert w.run("catalogue") == 0 and len(w.rows()) == len(r)      # a second run adds nothing
    assert len(w.rows("SELECT * FROM series_fts")) == len(r)


def test_table_ids_wait_until_the_fetcher_can_update_them(w, monkeypatch, capsys):
    """fetchers/bls.py raises for the whole source when it finds a table id it does not know."""
    monkeypatch.setattr(bp, "fetcher_knows_tables", lambda: False)
    w.publish()
    assert "HELD BACK 1 table id" in capsys.readouterr().out
    got = {x["series_id"] for x in w.rows()}
    assert got == {"zz:A"} | {"bls:" + u for u in UNITS if not u.startswith("table:")}
    monkeypatch.setattr(bp, "fetcher_knows_tables", lambda: True)
    assert w.run("sync") == 0, "the store did not change, but the tables can go now"
    assert {x["series_id"] for x in w.rows()} == {"zz:A"} | {"bls:" + u for u in UNITS}


def test_the_hold_reads_the_real_fetcher():
    from updater.strategies.fetchers import bls as fetcher
    assert bp.fetcher_knows_tables() is bool(getattr(fetcher, "TABLE_IDS", False))


def test_a_dry_run_writes_nothing(w):
    before = w.db.read_bytes()
    assert w.run("derive", apply=False) == 0
    assert not (w.tmp / "csv").exists()
    with pytest.raises(RuntimeError, match="no row without a download"):
        w.run("catalogue", apply=False)
    w.run("derive")
    assert w.run("catalogue", apply=False) == 0 and w.run("sync", apply=False) == 3, "sync: nothing is public yet"
    assert w.db.read_bytes() == before and not (w.tmp / "out" / "sync_state.staging.json").exists()


def test_no_row_without_its_csv(w):
    w.run("derive")
    os.remove(w.tmp / "csv" / bp.csv_key("table:ch:CHU01"))
    n = len(w.rows())
    with pytest.raises(RuntimeError, match="CHU01"):
        w.run("catalogue")
    assert len(w.rows()) == n


def test_a_store_file_that_changed_after_the_derive_is_refused(w):
    w.run("derive")
    write_store(w.store, "cu", CU + [("CUSR0000SA0", "2024-01-01", 309.685, "M01")])
    with pytest.raises(RuntimeError, match="changed after"):
        w.run("catalogue")


def test_no_licence_no_row(w):
    w.run("derive")
    con = sqlite3.connect(w.db)
    con.execute("UPDATE license SET reservable=0")
    con.commit()
    con.close()
    with pytest.raises(SystemExit, match="licence"):
        w.run("catalogue")


def test_before_t0_only_a_staging_folder_is_written(w):
    a = type("A", (), {"staging": None})()
    with pytest.raises(SystemExit, match="before T0"):
        bp.open_store(a)


def test_units_are_never_guessed():
    assert bp.unit_of("cu", {"base_period": "1982-84=100"}, {}) == "Index 1982-84=100"
    assert bp.unit_of("ce", {"base_year": "2017"}, {}) is None, "a year in a survey that is not an index"
    assert bp.unit_of("jt", {"ratelevel_code": "R"}, {}) == "Percent"
    assert bp.unit_of("la", {"measure_code": "04"}, {}) == "Persons"
    assert bp.unit_of("la", {"measure_code": "99"}, {}) is None


# ---- sync ---------------------------------------------------------------------------------------------------------
def test_a_new_series_appears_by_itself_and_old_csvs_are_left_alone(w, capsys):
    w.run("derive")
    w.run("catalogue")
    capsys.readouterr()
    assert w.run("sync") == 0 and "changed" not in capsys.readouterr().out
    (w.tmp / "csv" / bp.csv_key("CUSR0000SA0")).write_bytes(b"the updater's")
    (w.meta / "cu.series").write_text(SERIES_FILE + "CUUR0000SA1\t0000\tSA1\tU\tR\tS\t1982-84=100\tNew one\t\t2024\tM01"
                                      "\t2024\tM01\r\n", encoding="utf-8", newline="")
    write_store(w.store, "cu", CU + [("CUUR0000SA1", "2024-01-01", 7.0, "M01"),
                                     ("CUSR0000SA0", "2024-01-01", 309.685, "M01")])
    assert w.run("sync") == 0
    r = {x["series_id"]: x for x in w.rows()}
    assert r["bls:CUUR0000SA1"]["title"] == "New one, not seasonally adjusted"
    assert r["bls:CUSR0000SA0"]["end_date"] == "2024-01-01"
    assert w.csv("CUUR0000SA1") == derive_csv._series_csv_bytes("bls:CUUR0000SA1")
    assert w.csv("CUSR0000SA0") == b"the updater's", "a changed public series is the updater's part"
    assert w.downloads == [], "BLS is asked for its series file only when it does not describe a new series"
    assert w.run("sync") == 0


def test_publishing_has_no_cap(w, monkeypatch):
    """60,001 new series: above the 50,000 of CURSOR_CAP."""
    n = 60_001
    write_store(w.store, "ln", [(f"LNU{i:08d}", "2024-01-01", float(i), "M01") for i in range(n)])
    w.decide({"ln": {"decided": True, "grain": "series", "name": "Labor Force"}})
    kept = {}

    class Store:
        def put_atomic(self, k, b, plain=False):
            kept[k] = b

        def exists(self, k):
            return k in kept
    monkeypatch.setattr(bp, "open_store", lambda a: Store())
    w.run("derive")
    w.run("catalogue")
    assert len(kept) == n and len(w.rows("SELECT 1 FROM series WHERE series_id LIKE 'bls:LNU%'")) == n


def test_an_alarm_only_for_a_survey_that_the_grain_file_does_not_name(w, capsys):
    write_store(w.store, "zz", [("ZZ1", "2024-01-01", 1.0, "M01")])
    for command in ("derive", "catalogue", "sync", "sync"):
        capsys.readouterr()
        assert w.run(command) == 3 and "NOT NAMED" in capsys.readouterr().out
    named = json.loads(w.grain.read_text(encoding="utf-8"))["surveys"]
    w.decide({**named, "zz": {"decided": False, "grain": "series", "name": None}})
    for command in ("derive", "catalogue", "sync"):
        capsys.readouterr()
        assert w.run(command) == 0 and "waiting for a decision" in capsys.readouterr().out
    assert not w.rows("SELECT 1 FROM series WHERE series_id LIKE 'bls:ZZ%'")


def test_one_bad_survey_does_not_stop_the_others(w):
    w.publish()
    write_store(w.store, "ch", CH + [("CHU01XXA1", "2012-12-31", 2.0, "W01")])
    write_store(w.store, "cu", CU + [("CUUR0000SA1", "2024-01-01", 7.0, "M01")])
    assert w.run("sync") == 1 and w.downloads == ["cu"], "BLS's file does not describe the new series yet"
    assert w.rows("SELECT 1 FROM series WHERE series_id='bls:CUUR0000SA1'")
    write_store(w.store, "ch", CH + [("CHU02XXA1", "2012-12-31", 2.0, "A01")])
    assert w.run("sync") == 0 and w.rows("SELECT 1 FROM series WHERE series_id='bls:table:ch:CHU02'")


# ---- what must not become public by itself ------------------------------------------------------------------------
@pytest.mark.parametrize("command", ["catalogue", "sync", "remove"])
def test_a_dry_run_folder_and_a_catalogue_copy_belong_together(w, monkeypatch, command):
    w.publish()
    before, receipt = w.db.read_bytes(), w.receipt()
    monkeypatch.setattr(bp.catalog_path, "CHECKOUT_PATH", str(w.db))          # the live one, were it opened
    monkeypatch.setattr(bp, "open_catalogue", lambda *a: pytest.fail("a catalogue was opened"))
    base = [command, "--apply", "--store", str(w.store), "--meta", str(w.meta), "--out", str(w.tmp / "out"), "--grain",
            str(w.grain), "--receipt", receipt]
    copy = w.tmp / "copy.db"
    copy.write_bytes(before)
    for more in (["--staging", str(w.tmp / "csv")], ["--catalogue", str(copy)],
                 ["--staging", str(w.tmp / "csv"), "--catalogue", str(w.db)]):
        with pytest.raises(SystemExit) as e:
            bp.main(base + more)
        assert e.value.code == 2, more
    assert w.db.read_bytes() == before


def test_derive_does_not_write_to_the_served_store_in_a_rehearsal(w, monkeypatch):
    from updater import blob
    monkeypatch.setattr(bp, "open_store", lambda a: pytest.fail("a CSV store was opened"))
    base = ["derive", "--apply", "--store", str(w.store), "--out", str(w.tmp / "out"), "--grain", str(w.grain)]
    served = w.tmp / "blobs"
    monkeypatch.setattr(blob, "SELFHOST_BLOB_ROOT", str(served))
    for more in (["--catalogue", str(w.db)], ["--staging", str(served)], ["--staging", str(served / "series")],
                 ["--staging", str(w.tmp)]):
        with pytest.raises(SystemExit) as e:
            bp.main(base + more)
        assert e.value.code == 2, more
    assert not bp.in_served_store(str(w.tmp / "blobs2"))


def test_sync_does_not_bring_back_what_a_person_removed(w, capsys):
    w.publish()
    new = CU + [("CUUR0000SA1", "2024-01-01", 7.0, "M01")]
    write_store(w.store, "cu", new)
    assert w.run("sync") == 3 and w.receipt().endswith(".tsv")
    assert open(w.receipt(), encoding="utf-8").read().split() == ["bls:CUUR0000SA1"], "the pass that let it in"
    assert w.run("remove", "--receipt", w.receipt()) == 0
    write_store(w.store, "cu", new + [("CUUR0000SA1", "2024-02-01", 8.0, "M02")])
    for _ in range(2):
        assert w.run("sync") == 3 and "DECIDED, NOT PUBLISHED" in capsys.readouterr().out
    assert not w.rows("SELECT 1 FROM series WHERE series_id='bls:CUUR0000SA1'")
    w.decide({"cu": {"decided": True, "grain": "table", "prefix": 4, "name": "Consumer Price Index"},
              "ch": {"decided": True, "grain": "table", "prefix": 5, "name": "Injuries"}})
    assert w.run("sync") == 1 and "would disappear" in capsys.readouterr().out, "its other ids are still public"


def test_the_removal_is_noted_before_a_row_goes(w, monkeypatch):
    w.publish()
    monkeypatch.setattr(bp, "write_json", lambda *a: (_ for _ in ()).throw(OSError("planted")))
    n = len(w.rows())
    with pytest.raises(OSError):
        w.run("remove", "--receipt", w.receipt())
    assert len(w.rows()) == n


def test_a_survey_that_never_gets_ready_does_not_keep_the_others_back(w, monkeypatch):
    w.publish()
    write_store(w.store, "ch", CH + [("CHU02XXA1", "2012-12-31", 2.0, "A01")])
    write_store(w.store, "cu", CU + [("CUSR0000SA0", "2024-01-01", 309.685, "M01")])
    first = min(("ch", "cu"), key=lambda sv: os.path.getsize(w.store / f"{sv}.parquet"))
    order, real = [], bp.sync_survey

    def killed(a, con, sv, *more):
        order.append(sv)
        if sv == first:
            raise KeyboardInterrupt                                     # as a kill: nothing after it runs
        return real(a, con, sv, *more)
    monkeypatch.setattr(bp, "sync_survey", killed)
    with pytest.raises(KeyboardInterrupt):
        w.run("sync")
    with pytest.raises(KeyboardInterrupt):
        w.run("sync")
    other = {"ch": "cu", "cu": "ch"}[first]
    assert order == [first, other, first], "the other one is read at the second pass"


def test_new_series_without_words_are_listed(w, capsys):
    w.publish()
    write_store(w.store, "cu", CU + [("CUUR0000SA1", "2024-01-01", 7.0, "M01")])
    assert w.run("sync") == 3 and "BLS does not describe them yet" in capsys.readouterr().out
    listed, = (w.tmp / "out").glob("untitled_cu_*.tsv")
    assert listed.read_text(encoding="utf-8").split() == ["bls:CUUR0000SA1"], "not the older one, CUUS0000SA0"
    assert w.run("sync") == 0, "said once"


def test_decided_alone_publishes_nothing(w, capsys):
    n = len(w.rows())
    assert w.run("sync") == 3 and "DECIDED, NOT PUBLISHED" in capsys.readouterr().out
    assert len(w.rows()) == n and not (w.tmp / "csv").exists()
    w.run("derive")
    for more in ([], ["--checked", "cu:" + "0" * 16 + ",ch:" + "0" * 16]):
        with pytest.raises(SystemExit, match="dry run"):
            w.run("catalogue", *more, check=False)
    assert w.run("catalogue", apply=False) == 0
    out = capsys.readouterr().out
    assert "All items in U.S. city average, all urban consumers, seasonally adjusted | M | Index 1982-84=100" in out
    with pytest.raises(SystemExit, match="dry run"):
        w.run("catalogue", check=False)                                 # a dry run, and nobody gave the code back
    codes = ",".join(f"{sv}:{c}" for sv, c in w.codes().items())
    (w.meta / "cu.series").write_text(SERIES_FILE.replace("All items in", "Everything in"), encoding="utf-8", newline="")
    with pytest.raises(SystemExit, match="cu: not public yet"):
        w.run("catalogue", "--checked", codes, check=False)             # other titles than the ones that were read
    assert len(w.rows()) == n
    assert w.run("catalogue") == 0 and w.run("sync") == 0


def test_a_rehearsal_does_not_make_a_survey_public(w):
    w.publish()
    a = type("A", (), {"out": str(w.tmp / "out"), "staging": str(w.tmp / "csv")})()
    assert set(bp.load_state(a)) == {"cu", "ch"}
    a.staging = None
    assert bp.load_state(a) == {}


@pytest.mark.parametrize("sv, change", [("ch", {"prefix": 4}), ("cu", {"other_prefix": 4})])
def test_a_public_grain_cannot_change(w, capsys, sv, change):
    w.publish()
    named = json.loads(w.grain.read_text(encoding="utf-8"))["surveys"]
    w.decide({**named, sv: {**named[sv], **change}})
    assert w.run("sync") == 1 and "would disappear" in capsys.readouterr().out
    w.run("derive")
    with pytest.raises(RuntimeError, match="would disappear"):
        w.run("catalogue")


def test_many_new_ids_stop_the_survey_until_a_person_looks(w, monkeypatch, capsys):
    w.publish()
    monkeypatch.setattr(bp, "NEW_MAX", 1)
    write_store(w.store, "cu", CU + [(f"CUUR0000SX{i}", "2024-01-01", 1.0, "M01") for i in range(2)])
    n, files = len(w.rows()), sorted(os.listdir(w.tmp / "csv" / "series"))
    for _ in range(2):
        assert w.run("sync") == 3 and "STOPPED, 2 new ids" in capsys.readouterr().out
    assert len(w.rows()) == n and sorted(os.listdir(w.tmp / "csv" / "series")) == files and w.downloads == []
    w.run("derive")
    with pytest.raises(SystemExit, match="many new ids"):
        w.run("catalogue", check=False)
    assert w.run("catalogue") == 0 and len(w.rows()) == n + 2 and w.run("sync") == 0
    assert bp.new_limit({f"bls:CUUR{i:05d}" for i in range(1_000)}, "cu") == 20


def test_bls_is_asked_without_the_lock_and_everything_is_written_under_it(w, monkeypatch):
    w.publish()
    held, seen = [False], []

    @contextlib.contextmanager
    def session():
        held[0] = True
        try:
            yield
        finally:
            held[0] = False
    monkeypatch.setattr(bp.catalog_path, "write_session", session)

    def spy(name):
        real = getattr(bp, name)
        monkeypatch.setattr(bp, name, lambda *a, **k: (seen.append((name, held[0])), real(*a, **k))[1])
    for name in ("read_survey", "download_meta", "open_store", "make_csvs", "apply_rows"):
        spy(name)
    write_store(w.store, "cu", CU + [("CUUR0000SA1", "2024-01-01", 7.0, "M01")])
    assert w.run("sync") == 3, "BLS does not describe the new series yet"
    assert seen == [("read_survey", False), ("download_meta", False), ("open_store", True), ("make_csvs", True),
                    ("apply_rows", True)]
    tree = ast.parse(open(bp.__file__, encoding="utf-8").read())
    block = next(n for n in tree.body if isinstance(n, ast.If) and "__main__" in ast.unparse(n.test))
    code = compile(ast.Module(body=block.body, type_ignores=[]), "x", "exec")
    for argv, want in ((["sync", "--apply"], False), (["meta", "--apply"], False), (["derive", "--apply"], True),
                       (["remove", "--apply"], True), (["catalogue"], False)):
        got = []
        monkeypatch.setattr(sys, "argv", ["x", *argv])
        with pytest.raises(SystemExit):
            exec(code, {**vars(bp), "main": lambda: got.append(held[0]) or 0})     # noqa: S102 - the tool's own block
        assert got == [want], argv


def test_the_time_limit(w, capsys):
    w.publish()
    write_store(w.store, "cu", CU + [("CUUR0000SA1", "2024-01-01", 7.0, "M01")])
    assert w.run("sync", "--minutes", "-1") == 5 and "NOT READ" in capsys.readouterr().out
    con = bp.duck(str(w.tmp / "duck"))
    bp.read_survey(con, "cu", str(w.store / "cu.parquet"), {"grain": "series"})
    with pytest.raises(TimeoutError):
        bp.write_csvs(con, {"CUUR0000SA1"}, lambda k, b: pytest.fail("a CSV after the limit"), end=0)
    assert w.run("sync") == 3 and w.rows("SELECT 1 FROM series WHERE series_id='bls:CUUR0000SA1'")


def end_of(w, native):
    return w.rows(f"SELECT end_date FROM series WHERE series_id='bls:{native}'")[0]["end_date"]


def test_no_new_date_over_an_old_download(w, capsys):
    w.publish()
    write_store(w.store, "cu", CU + [("CUSR0000SA0", "2024-01-01", 309.685, "M01"),
                                     ("CUUA0000XX1", "2023-12-31", 6.0, "A01")])
    w.owe({"source": "bls", "form": "owed", "keys": ["CUSR0000SA0"], "utc": "x"})
    assert w.run("sync") == 0 and "dates held until the CSV is made 1" in capsys.readouterr().out
    assert (end_of(w, "CUSR0000SA0"), end_of(w, "CUUA0000XX1")) == ("2023-12-01", "2023-12-31")
    w.owe({})
    assert w.run("sync") == 0 and end_of(w, "CUSR0000SA0") == "2024-01-01", "the same store file, read again"
    write_store(w.store, "cu", CU + [("CUSR0000SA0", "2024-02-01", 310.326, "M02")])
    w.owe({"source": "bls", "form": "owed", "keys": ["CUSR0000SA0"], "utc": "x"})
    w.publish()
    assert end_of(w, "CUSR0000SA0") == "2024-02-01", "derive has just made every CSV from this file"


def test_which_csvs_are_owed(w, monkeypatch):
    from updater.strategies.fetchers import _owed_mark as om
    row = [("ok", 1, "hand-over T: ")]
    monkeypatch.setattr(om.OwedMark, "_unit_row", lambda self: row[0])
    base = {"source": "bls", "utc": "x"}

    def owed(**m):
        w.owe({**base, **m} if m else {})
        return bp.owed_ids(str(w.store))
    assert owed() == set()
    assert owed(form="owed", keys=["A"], rest=["B"]) == {"A", "B"}
    assert owed(form="owed", keys=None) is None and owed(form="merging", keys=None) is None
    handed = {"form": "handed", "token": "hand-over T", "keys": ["A"], "rest": ["B"]}
    assert owed(**handed) == {"B"}, "the orchestrator has recorded the pass"
    for other in (("ok", 1, "another token"), ("ok", 1, f"hand-over T: {om.LOST_NOTES[0]}"), None, "no state.db"):
        row[0] = other
        assert owed(**handed) == {"A", "B"}, other
    os.remove(w.store / "_owed_keys.json")
    assert bp.owed_ids(str(w.store)) is None, "no mark: it cannot be told"


def test_a_public_unit_with_two_values_is_a_failure_until_it_is_repaired(w, capsys):
    w.publish()
    csv_before = w.csv("CUSR0000SA0")
    write_store(w.store, "cu", CU + [("CUSR0000SA0", "2023-12-01", 1.0, "M12")])
    for _ in range(2):
        assert w.run("sync") == 1 and "PUBLIC AND NOT SERVABLE" in capsys.readouterr().out
    w.run("derive")
    assert w.run("catalogue") == 1 and w.run("sync") == 1
    assert w.csv("CUSR0000SA0") == csv_before and end_of(w, "CUSR0000SA0") == "2023-12-01"
    write_store(w.store, "cu", CU)
    assert w.run("sync") == 0


# ---- the way back, the counts -------------------------------------------------------------------------------------
def test_remove_takes_back_exactly_what_was_added(w):
    before = w.rows("SELECT series_id, title FROM series ORDER BY 1")
    w.run("derive")
    w.run("catalogue")
    assert w.run("catalogue") == 0 and len(list((w.tmp / "out").glob("added_*.tsv"))) == 1, "one receipt, not emptied"
    assert w.run("remove", "--receipt", w.receipt(), apply=False) == 0 and len(w.rows()) > len(before)
    assert w.run("remove", "--receipt", w.receipt()) == 0
    assert w.rows("SELECT series_id, title FROM series ORDER BY 1") == before
    assert w.rows("SELECT series_id, title FROM series_fts ORDER BY 1") == before
    assert not (w.tmp / "csv" / bp.csv_key("CUSR0000SA0")).exists()
    assert (w.tmp / "csv" / bp.csv_key("CUUR0000SA0")).exists(), "the row that was there keeps its file"
    foreign = w.tmp / "foreign.tsv"
    foreign.write_text("zz:A\n", encoding="utf-8")
    with pytest.raises(SystemExit, match="another source"):
        w.run("remove", "--receipt", str(foreign))


# ---- single series for a part of a table survey (la) ----------------------------------------------------------------
LA = [("LAUST010000000000003", "2023-12-01", 2.5, "M12"), ("LAUST010000000000003", "2023-12-31", 2.6, "M13"),
      ("LAUCN010010000000003", "2023-12-01", 2.1, "M12"), ("LAUCN010010000000003", "2023-12-31", 2.2, "M13")]
MIXED = {"decided": True, "grain": "table", "prefix": 7, "single": ["LAUST", "LAUMT"], "name": "Local unemployment",
         "note": "states and metropolitan areas also have their own series"}


def test_states_are_single_series_and_every_table_stays_complete(w):
    write_store(w.store, "la", LA)
    w.decide({"la": MIXED})
    (w.meta / "la.series").write_text("series_id\tseasonal\tseries_title\r\n"
                                      "LAUST010000000000003\tU\tUnemployment Rate: Alabama (U)\r\n", encoding="utf-8",
                                      newline="")
    assert w.run("derive") == 3 and w.run("catalogue") == 3, "cu and ch are not decided here"
    units = ["LAUST010000000000003", "table:la:LAUCN01", "table:la:LAUST01"]
    assert sorted(bp.read_units(str(w.tmp / "out"), "la")[1]) == units
    for u in units:
        assert w.csv(u) == derive_csv._series_csv_bytes("bls:" + u), u
    assert lines(w.csv(units[0]))[1:] == [["LAUST010000000000003", "2023-12-01", "2.5"]]
    assert len(lines(w.csv(units[1]))) == len(lines(w.csv(units[2]))) == 3, "the averages are in the tables"
    rows = {r["series_id"]: r for r in w.rows()}
    assert rows["bls:LAUST010000000000003"]["title"].startswith("Unemployment Rate: Alabama")
    assert "states and metropolitan areas also have their own series" in rows["bls:table:la:LAUCN01"]["title"]


# ---- tables that carry the name of their place (oe) -------------------------------------------------------------------
OE = [("OEUS010000000000000000001", "2025-12-31", 2.0, "A01"), ("OEUS010000000000011101104", "2025-12-31", 3.0, "A01"),
      ("OEUN000000000000000000001", "2025-12-31", 9.0, "A01")]
OE_GRAIN = {"decided": True, "grain": "table", "prefix": 12, "name": "Occupation Employment Statistics",
            "name_from": "area_code"}


def oe_meta(w, *more):
    rows = ["series_id\tseasonal\tstate_code\tarea_code\tseries_title", "OEUS010000000000000000001  \tU\t01\t0100000\ta",
            "OEUS010000000000011101104  \tU\t01\t0100000\tb", "OEUN000000000000000000001  \tU\t00\t0000000\tc", *more]
    (w.meta / "oe.series").write_text("\r\n".join(rows) + "\r\n", encoding="utf-8", newline="")
    (w.meta / "oe.area").write_text("state_code\tarea_code\tareatype_code\tarea_name\r\n01\t0100000\tS\tAlabama\r\n"
                                    "00\t0000000\tN\tNational\r\n", encoding="utf-8", newline="")


def test_a_table_is_named_after_its_state(w):
    write_store(w.store, "oe", OE)
    w.decide({"oe": OE_GRAIN})
    oe_meta(w)
    assert w.run("derive") == 3 and w.run("catalogue") == 3, "cu and ch are not decided here"
    rows = {r["series_id"]: r for r in w.rows() if ":oe" in r["series_id"]}
    assert {k: (r["title"], r["geography"]) for k, r in rows.items()} == {
        "bls:table:oe:OEUS01000000": ("Occupation Employment Statistics: Alabama, all series that start with OEUS01000000",
                                      "Alabama"),
        "bls:table:oe:OEUN00000000": ("Occupation Employment Statistics: National, all series that start with OEUN00000000",
                                      "National")}


def test_the_tables_of_one_place_are_named_after_their_industries(w):
    e = {**OE_GRAIN, "prefix": 15, "name_also": "industry_code"}
    head = "series_id\tseasonal\tstate_code\tarea_code\tindustry_code\tseries_title"
    made = [("OEUS0100000", "0100000", "000000"), ("OEUN0000000", "0000000", "000000"), ("OEUN0000000", "0000000", "000001"),
            *(("OEUN0000000", "0000000", f"62111{n}") for n in range(5)), ("OEUN0000000", "0000000", "221100")]
    ids_ = [f"{a}{i}00000001" for a, _p, i in made]
    write_store(w.store, "oe", [(s, "2025-12-31", 2.0, "A01") for s in ids_])
    w.decide({"oe": e})
    oe_meta(w)
    (w.meta / "oe.series").write_text("\r\n".join([head, *(f"{s}\tU\t00\t{p}\t{i}\tx" for s, (_a, p, i) in zip(ids_, made))])
                                      + "\r\n", encoding="utf-8", newline="")
    named = ["000000\tAll", "000001\tPrivate", *(f"62111{n}\tOffice {n}" for n in range(5))]

    def industries(*rows):
        (w.meta / "oe.industry").write_text("\r\n".join(["industry_code\tindustry_name", *rows]) + "\r\n", encoding="utf-8",
                                            newline="")
    industries(*named)
    assert w.run("derive") == 3
    with pytest.raises(RuntimeError, match="industry_code text for the table table:oe:OEUN00000002211"):
        w.run("catalogue", apply=False)
    industries(*named, "221100\tPower")
    assert w.run("catalogue") == 3
    got = {r["series_id"][13:]: (r["title"].split(": ")[1].split(", all series")[0], r["geography"]) for r in w.rows()
           if ":oe" in r["series_id"]}
    assert got == {"OEUS01000000000": ("Alabama", "Alabama"), "OEUN00000000000": ("National, All; Private", "National"),
                   "OEUN00000002211": ("National, Power", "National"),
                   "OEUN00000006211": ("National, Office 0; Office 1; Office 2; and 2 more", "National")}


def test_a_table_without_the_name_of_its_place_gets_no_row(w):
    write_store(w.store, "oe", OE)
    w.decide({"oe": OE_GRAIN})
    oe_meta(w, "OEUS010000000000099999904  \tU\t02\t0200000\ta second place in one table")
    assert w.run("derive") == 3
    with pytest.raises(RuntimeError, match="OEUS01000000 - no row without a name"):
        w.run("catalogue", apply=False)
    assert not [r for r in w.rows() if ":oe" in r["series_id"]]


@pytest.mark.parametrize("change", [{"grain": "series"}, {"prefix": 0}, {"name_from": None, "name_also": "industry_code"}])
def test_a_wrong_name_from_entry_is_refused(w, change):
    w.decide({"oe": {**OE_GRAIN, **change}})
    with pytest.raises(ValueError, match="name_from"):
        bp.load_grain(str(w.grain))


def test_the_averages_can_be_split_by_place(w):
    write_store(w.store, "la", LA)
    w.decide({"la": {"decided": True, "grain": "series", "other_prefix": 7, "name": "Local unemployment"}})
    assert w.run("derive") == 3 and w.run("catalogue") == 3, "cu and ch are not decided here"
    units = ["LAUCN010010000000003", "LAUST010000000000003", "table:la:other:LAUCN01", "table:la:other:LAUST01"]
    assert sorted(bp.read_units(str(w.tmp / "out"), "la")[1]) == units
    for u in units:
        assert w.csv(u) == derive_csv._series_csv_bytes("bls:" + u), u
    rows = {r["series_id"]: r["title"] for r in w.rows()}
    assert rows["bls:table:la:other:LAUST01"] == \
        "Local unemployment: annual averages and other secondary periods, series that start with LAUST01"
    k = ids.PublicKeys(units)
    assert k.of("LAUST010000000000003") == ["LAUST010000000000003", "table:la:other:LAUST01"]
    w.decide({"la": {**MIXED, "other_prefix": 7}})
    with pytest.raises(ValueError, match="other_prefix"):
        bp.load_grain(str(w.grain))


def test_the_dry_run_counts_the_titles_that_are_not_unique(w, capsys):
    (w.meta / "cu.series").write_text(SERIES_FILE.replace(", seasonally adjusted", "").replace("\tS\tR", "\tU\tR"),
                                      encoding="utf-8", newline="")
    assert w.run("derive") == 0 and w.run("catalogue", apply=False) == 0
    got = json.loads((w.tmp / "out" / "dryrun_cu.json").read_text(encoding="utf-8"))
    assert got["same_title"] == 2 and got["most_used_title"][1] == 2 and got["without_words"] == 2
    assert "cu: 2 of 5 rows have a title that another row has too" in capsys.readouterr().out


def test_a_new_table_larger_than_an_excel_sheet_is_refused_and_an_old_one_is_named(w, monkeypatch, capsys):
    monkeypatch.setattr(bp, "SHEET_ROWS", 2)
    assert w.run("derive") == 0
    with pytest.raises(RuntimeError, match="split it"):
        w.run("catalogue", apply=False)
    monkeypatch.setattr(bp, "SHEET_ROWS", 1_048_000)
    w.publish()
    monkeypatch.setattr(bp, "SHEET_ROWS", 2)
    capsys.readouterr()
    assert w.run("catalogue", apply=False) == 0
    assert "do not fit in one Excel sheet" in capsys.readouterr().out


def test_a_series_with_a_hash_in_its_id_is_public_only_inside_a_table(w):
    write_store(w.store, "pd", [("PDU1011#", "2003-01-01", 1.0, "M01"), ("PDU1011#1", "2003-01-01", 2.0, "M01"),
                                ("PDU2011#", "2003-01-01", 3.0, "M01")])
    named = json.loads(w.grain.read_text(encoding="utf-8"))["surveys"]
    w.decide({**named, "pd": {"decided": True, "grain": "series", "name": "Producer prices"}})
    with pytest.raises(RuntimeError, match="3 id.s. cannot be public ids, for example 'PDU1011#'"):
        w.run("derive")
    assert not [f for f in os.listdir(w.tmp / "csv" / "series") if "PDU" in f]
    w.decide({**named, "pd": {"decided": True, "grain": "table", "prefix": 5, "name": "Producer prices"}})
    w.publish()
    assert [r["series_id"] for r in w.rows() if ":pd" in r["series_id"]] == ["bls:table:pd:PDU10", "bls:table:pd:PDU20"]
    assert w.csv("table:pd:PDU10") == derive_csv._series_csv_bytes("bls:table:pd:PDU10") and b"PDU1011#1," in w.csv("table:pd:PDU10")


def test_no_public_id_of_a_table_is_refused_by_the_withheld_list():
    with open(os.path.join(bp.ROOT, "api", "worker", "src", "withheld.ts"), encoding="utf-8") as fh:
        rule = re.search(r"WITHHELD_ID_RE = /(.+)/;", fh.read()).group(1)
    for n in ("table:oe:OEUS01000000", "table:la:other:LAUST01", "table:nw"):
        assert re.match(rule, "bls:" + n) and ids.parse_table(n)
    assert not re.match(rule, "bls:table:oe#OEUS01000000")


@pytest.mark.parametrize("change", [{"grain": "series"}, {"note": None}, {"single": ["CNUST"]}, {"single": ["LA'x"]}])
def test_a_wrong_single_entry_is_refused(w, change):
    w.decide({"la": {**MIXED, **change}})
    with pytest.raises(ValueError, match="single"):
        bp.load_grain(str(w.grain))


# ---- the count tool -------------------------------------------------------------------------------------------------
def count(w, *more):
    return bc.main(["--data", str(w.root), "--out", str(w.tmp / "count"), *more])


def test_the_plan_names_the_paths_and_opens_none(w, monkeypatch, capsys):
    monkeypatch.setattr(bc, "duck", lambda *a: pytest.fail("the plan must open nothing"))
    (w.store / "_x.parquet").write_bytes(b"no")
    (w.store / "backup_cu.parquet").write_bytes(b"no")
    assert count(w) == 0
    out = capsys.readouterr().out.splitlines()
    assert [x.split("\t")[1] for x in out] == [str(w.store / "ch.parquet"), str(w.store / "cu.parquet")]
    assert not (w.tmp / "count").exists()


def test_the_count_leaves_the_store_as_it_was_and_stops_when_the_window_closes(w):
    before = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in w.store.iterdir()}
    stop = w.tmp / "closed"
    assert count(w, "--run", "--stop-if", str(stop)) == 0
    stop.write_text("")
    assert count(w, "--run", "--stop-if", str(stop)) == 9
    got = json.loads((w.tmp / "count" / "count.json").read_text(encoding="utf-8"))
    assert got["complete"] is False and got["surveys"] == {}
    assert before == {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in w.store.iterdir()}
    with pytest.raises(SystemExit, match="inside --data"):
        bc.main(["--data", str(w.root), "--out", str(w.store / "x"), "--run"])


def test_count_and_proposal(w):
    assert count(w, "--run") == 0
    got = json.loads((w.tmp / "count" / "count.json").read_text(encoding="utf-8"))
    assert got["complete"] is True
    cu = got["surveys"]["cu"]
    assert (cu["series"], cu["rows"], cu["stored_rows"], got["total"]["series"]) == (4, 9, 11, 7)
    assert (cu["no_value"], cu["no_date"], cu["unreadable_date"], cu["no_value_or_date"]) == (2, 0, 0, 2)
    assert cu["foreign_series"] == got["total"]["foreign_series"] == 0 and "public" not in got["surveys"]["ch"]
    assert cu["public"]["CUUR0000SA0L1E"] == {"rows": 0, "end": None, "periods": {}}, "a public series without a row"
    cpi = cu["public"]["CUUR0000SA0"]
    assert (cpi["rows"], cpi["end"], sorted(cpi["periods"])) == (5, "2023-12-31", ["M01", "M12", "M13", "S01", "S02"])
    assert cpi["periods"]["M12"] == {"rows": 1, "end": "2023-12-01"}, "the last month, not the average"
    c = {"series": 52_000_000, "rows": 66_000_000, "periods": {"A01": 1}, "parts": {2: [1, 66_000_000], 9: [900, 400_000]}}
    assert bc.propose("cb", c) == {"grain": "table", "prefix": 9, "units": 900}
    c = {"series": 8_000, "rows": 2_000_000, "periods": {"M01": 1, "M13": 1}, "parts": {}}
    assert bc.propose("cu", c) == {"grain": "series", "units": 8_001}
    assert bc.propose("xx", {**c, "rows": 9_000})["grain"] == "table", "one or two rows for each series: a cross-section"
    la = {"series": 150_000, "rows": 60_000_000, "periods": {"M01": 1}, "parts": {7: [400, 450_000]},
          "heads5": {"LAUST": 300, "LASST": 200, "LAUMT": 1_500, "LASMT": 1_000, "LAUCN": 146_000}}
    assert bc.propose("la", la) == {"grain": "series", "units": 150_000}
    assert bc.propose("la", {**la, "series": 150_001}) == {
        "grain": "table", "prefix": 7, "units": 3_400, "single": ["LAUST", "LASST", "LAUMT", "LASMT"]}
    assert "warning" in bc.propose("la", {**la, "series": 150_001, "heads5": {"LAUST": 1}}), "a head without a series"


def test_the_count_names_empty_rows_and_series_of_another_survey(w):
    write_store(w.store, "cu", CU + [("CUUR0000SA0", None, 1.0, "M03"), ("CUUR0000SA0", "", None, "M04"),
                                     ("CUUR0000SA0", "2023-99-01", 1.0, "M05"), ("CWUR0000SA0", "2023-01-01", 1.0, "M01"),
                                     ("CWUR0000SA0", "2023-02-01", 1.0, "M02")])
    assert count(w, "--run", "--only", "cu") == 0
    got = json.loads((w.tmp / "count" / "count.json").read_text(encoding="utf-8"))
    cu = got["surveys"]["cu"]
    assert (cu["no_value"], cu["no_date"], cu["unreadable_date"], cu["no_value_or_date"]) == (3, 2, 1, 5)
    assert cu["stored_rows"] - cu["rows"] == 5, "counted a second way"
    assert (cu["foreign_series"], cu["foreign_example"], cu["no_series_id"]) == (1, "CWUR0000SA0", 0)


def test_the_count_is_saved_after_each_survey(w, monkeypatch):
    real = bc.count_survey
    monkeypatch.setattr(bc, "count_survey", lambda con, sv, p: real(con, sv, p) if sv == "ch" else 1 / 0)
    with pytest.raises(ZeroDivisionError):
        count(w, "--run")
    got = json.loads((w.tmp / "count" / "count.json").read_text(encoding="utf-8"))
    assert got["complete"] is False and list(got["surveys"]) == ["ch"]


def test_the_public_nine_are_those_of_the_connector():
    from connectors.bls.connector import SERIES
    assert sorted(bc.PUBLIC_9) == sorted(SERIES)


def test_the_committed_grain_file_is_valid_and_decides_nothing_yet():
    assert bp.load_grain() == {}, "the owner of the grain sets decided=true after the count; then change this test"
    with open(bp.GRAIN, encoding="utf-8") as fh:
        assert set(bc.FORCE_SERIES) <= {k for k, v in json.load(fh)["surveys"].items() if v["grain"] == "series"}


def test_ca_and_cb_are_open_and_cannot_be_published(w, capsys):
    """Their prefix can never change after publication, and it waits for the code files of BLS."""
    with open(bp.GRAIN, encoding="utf-8") as fh:
        named = json.load(fh)["surveys"]
    assert all(named[sv]["decided"] is False and named[sv]["prefix"] is None for sv in ("ca", "cb"))
    for sv in ("ca", "cb"):
        write_store(w.store, sv, [(f"{sv.upper()}US21AHXXA1", "2024-01-01", 1.0, "A01")])
    w.decide(named)
    n = len(w.rows())
    for command in ("derive", "catalogue", "sync"):
        capsys.readouterr()
        assert w.run(command) == 0
        assert "not public, waiting for a decision in tools/bls_grain.json: ca, cb, " in capsys.readouterr().out
    assert len(w.rows()) == n and not (w.tmp / "csv" / "series").exists()
    for sv in ("ca", "cb"):
        w.decide({**named, sv: {**named[sv], "decided": True}})
        with pytest.raises(ValueError, match=f"{sv} is decided without a name or without a prefix length"):
            bp.load_grain(str(w.grain))


def test_the_grain_that_was_decided_on_2026_12_24():
    with open(bp.GRAIN, encoding="utf-8") as fh:
        g = json.load(fh)["surveys"]
    assert (g["is"]["grain"], g["is"]["prefix"], g["cx"]["grain"], g["oe"]["prefix"], g["oe"]["name_from"]) == \
        ("table", 9, "series", 15, "area_code")
    assert g["oe"]["name_also"] == "industry_code"
    assert (g["wm"]["prefix"], g["wm"]["name_from"], g["la"]["other_prefix"]) == (10, "area_code", 7)
    assert (g["pd"]["grain"], g["pd"]["prefix"]) == ("table", 5), "BLS writes a # in its ids: none may be a public id"
    assert sorted(k for k, e in g.items() if e["grain"] is None) == ["cs", "kx", "nc", "oa", "xx"], "not in the store"
    assert max(e.get("prefix") or 0 for e in g.values()) <= 15, "BLS_HEAD_MAX of api/worker/src/blsTables.ts"
