"""InputOutput, ITA, MNE and six tables of GDPbyIndustry on a small copy: BEA's answers, the plan, and the steps to the old rows out."""
import datetime as dt
import json
import os
import re
import sqlite3
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from core import bea_four as B
from core.bea_regional import BadTable
from tools import prepare_bea_four as PF
from tools import publish_bea_regional as P
from tools import read_bea_four as RD
from tools.build_bea_regional import sha256
from tools.derive_csv_bulk import csv_key

os.environ.setdefault("BEA_API_KEY", "test-key-not-real")
from jobs.ingest_bea_full import cell as _cell, pdate as _day  # noqa: E402 - the real ones; the rest of the module is Bea below

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SECRET = "0F1E2D3C-SECRET"
PV = {"InputOutput": {"TableID": [{"Key": t, "Desc": "Total Requirements, Industry-by-Industry" if t == "56" else f"Use of Commodities {t}"} for t in B.IO_TABLES]},
      "ITA": {"Indicator": [{"Key": "BalGds", "Desc": "Balance on goods"}], "Frequency": [{"Key": f, "Desc": f} for f in B.ITA_FREQ],
              "AreaOrCountry": [{"Key": "China", "Desc": "China"}]},
      "MNE": {"Year": [{"Key": "2022", "Desc": ""}, {"Key": "2023", "Desc": ""}, {"Key": "All", "Desc": ""}]},
      "GDPbyIndustry": {"TableID": [{"Key": t, "Desc": f"Components {t}"} for t in B.GDP_TABLES], "Industry": [{"Key": "11", "Desc": "Agriculture"}]}}


def _io(t, row, col, year, v):
    return {"TableID": t, "RowCode": row, "RowDescr": f"Row {row}", "ColCode": col, "ColDescr": f"Col {col}", "Year": str(year), "DataValue": v}


def _mne(series, code, row, col, year, v, group="0", gname="None", column="Position"):
    return {"SeriesID": series, "SeriesName": "Position of Investment", "RowCode": code, "Row": row, "ColumnCode": col, "Column": column,
            "ColumnParent": "None", "ColumnGParentCode": group, "ColumnGParent": gname, "TableScale": "Millions of  Dollars", "Year": str(year),
            "DataValueUnformatted": v}


def _gdp(t, name, year, v):
    return {"TableID": t, "Frequency": "A", "Year": str(year), "Quarter": str(year), "Industry": "11", "IndustrYDescription": name, "DataValue": v}


def _ita(f, period, v):
    return {"Indicator": "BalGds", "AreaOrCountry": "China", "Frequency": f, "TimePeriod": period, "CL_UNIT": "USD", "UNIT_MULT": "6", "DataValue": v}


def answer_of(q: str) -> list:
    """BEA's rows for one question of read_bea_four.questions()."""
    s = q.split(".")
    if s[0] == "InputOutput":
        return [_io(s[1][1:], "21", "21", y, str(int(s[1][1:]) + y - 2022)) for y in (2022, 2023)]
    if s[0] == "ITA":
        return [_ita("A", "2023", "-5"), _ita("A", "2022", "(D)")] if s[1] == "A" else [_ita(s[1], "2023Q1", "-1" if s[1] == "QSA" else "-2")]
    if s[0] == "GDPbyIndustry":
        return [_gdp(s[2], n, y, v) for y in (2022, 2023) for n, v in (("Agriculture", "269.2"), ("Compensation of employees", "76.1"), ("Gross operating surplus", "188.8"))]
    kind, y = s[1].split("_", 1)[1], int(s[2])
    if kind.endswith("byType"):
        return [_mne("62", "000", "All", "000", y, v, g, n, "Total ") for g, n, v in (("111", "First-year expenditures", "7"), ("112", "Planned total expenditures", "9"))]
    if kind == "Industry":
        return [_mne("22", c, n, "000", y, v) for c, n, v in (("5221", "Banks", "3"), ("5221", "Depository institutions (banking)", "4"),
                                                               (" ", "Other-Chemicals", "5"), (" ", "Land", "n.a."))]
    if kind == "TypeofExpenditure":
        return [_mne("62", " ", "Land", "000", y, "6")]
    return [_mne("22", "100", "Europe *", "0000", y, "(D)" if y == 2022 else "10" if kind in ("Country", "CountryByIndustry") else "11")]


class Bea:
    KEY, cell, pdate = SECRET, staticmethod(_cell), staticmethod(_day)
    _keys = staticmethod(lambda v: [x["Key"] for x in v])
    _classify_error = staticmethod(lambda e, strict=False: "nodata" if "no data" in str(e).lower() else "retry")
    load_manifest = staticmethod(lambda: {"param_values": PV})

    def __init__(self):
        self.answer, self.seen = (lambda n, p, rows: (200, {"BEAAPI": {"Results": {"Data": rows}}})), []
        self._session = lambda: self

    def get(self, url, params, timeout, allow_redirects):
        assert allow_redirects is False, "the key must not go to another address"
        self.seen.append(params)
        p = {k: v for k, v in params.items() if k != "UserID"}
        q = next(k for k, v in RD.questions(PV, self._keys).items() if v == p)
        status, body = self.answer(len(self.seen), p, answer_of(q))
        return type("R", (), {"status_code": status, "content": b"", "json": lambda s: body})()

    def call(self, strict=False, **p):
        assert strict is True
        res = self._session().get("https://bea", params={"UserID": self.KEY, **p}, timeout=1).json()["BEAAPI"]["Results"]
        return [] if "Error" in res else res["Data"]


@pytest.fixture
def bea(monkeypatch):
    b = Bea()
    title = type("T", (), {"_lookup": staticmethod(lambda v: {x["Key"]: x["Desc"] for x in v})})
    import jobs
    import pipeline
    monkeypatch.setitem(sys.modules, "jobs.ingest_bea_full", b)
    monkeypatch.setattr(jobs, "ingest_bea_full", b, raising=False)
    monkeypatch.setitem(sys.modules, "pipeline.title_bea", title)
    monkeypatch.setattr(pipeline, "title_bea", title, raising=False)
    monkeypatch.setattr(RD.logging, "disable", lambda level: None)             # not for the other tests of this process
    return b


def _write(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()), "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                             "value": pa.array([float(r[2]) for r in rows], pa.float64())}), path)


STAY = ["bea:T1:11:A", "bea:T1:11:Q", "bea:SAINC4:50:01000", "bea:A191RC:Q", "ecb:21|21"]
Y2, Y3, Q1 = dt.date(2022, 12, 31), dt.date(2023, 12, 31), dt.date(2023, 1, 1)


@pytest.fixture
def place(tmp_path, bea):
    """r/ = a complete reading; copy/ = the store and the catalogue in their old form."""
    old = tmp_path / "copy" / "clean_full" / "bea"
    for t in B.IO_TABLES:
        _write(str(old / "InputOutput" / f"T{t}.parquet"), [("21|21", Y2, int(t)), ("21|21", Y3, int(t) + 5)])      # 2023 was revised
    _write(str(old / "ITA" / "all_freqA.parquet"), [("BalGds:China", Y3, -5), ("BalGds:China", Y2, 0)])              # (D) stored as 0
    for f, v in (("QSA", -1), ("QNSA", -2)):
        _write(str(old / "ITA" / f"all_freq{f}.parquet"), [("BalGds:China", Q1, v)])
    for d, c in B.MNE_FILES:
        rows = [(f"{r['SeriesID']}:{r['RowCode']}:{r['ColumnCode']}", _day(y), _cell(r, "DataValueUnformatted")[0] or 0)
                for y in ("2022", "2023") for r in answer_of(f"MNE.{d}_{c}.{y}") if r["DataValueUnformatted"] != "n.a."]
        _write(str(old / "MNE" / f"{d}_{c}.parquet"), rows)
        if (d, c) == ("outward", "Country"):
            _write(str(old / "MNE" / "parent_Country.parquet"), rows)
    six = [(f"T{t}:11:A", y, v) for t in B.GDP_TABLES for y in (Y2, Y3) for v in (269.2, 76.1, 188.8)]
    _write(str(old / "GDPbyIndustry" / "all_freqA.parquet"), [("T1:11:A", Y3, 1), *six])
    _write(str(old / "GDPbyIndustry" / "all_freqQ.parquet"), [("T1:11:Q", Q1, 1)])
    ids = {"bea:" + k for d in ("InputOutput", "ITA", "MNE", "GDPbyIndustry") for f in (old / d).iterdir() for k in pq.read_table(f)["series_key"].to_pylist()}
    db = sqlite3.connect(tmp_path / "copy" / "catalog.db")
    db.execute(f"CREATE TABLE series ({', '.join(x + ' TEXT' for x in P.COLS)}, PRIMARY KEY (series_id))")
    db.executescript("""CREATE TABLE license (license_id TEXT PRIMARY KEY, name TEXT, reservable INTEGER, commercial_ok INTEGER,
        attribution_required INTEGER, no_modify INTEGER, url TEXT);
      CREATE TABLE source (source_id TEXT PRIMARY KEY, name TEXT, homepage TEXT, license_id TEXT, attribution TEXT, terms_url TEXT);
      CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title, geography);
      INSERT INTO source VALUES ('bea','BEA',NULL,'us-public-domain','BEA',NULL);
      INSERT INTO license VALUES ('us-public-domain','pd',1,1,0,0,'');""")
    for i in sorted(ids | set(STAY)):
        db.execute("INSERT INTO series (series_id, source_id, title, license_id) VALUES (?,?,?,'us-public-domain')", (i, i.split(":")[0], "old " + i))
    db.execute("INSERT INTO series_fts SELECT series_id, title, geography FROM series")
    db.commit()
    db.close()
    assert RD.main(["--out", str(tmp_path / "r")]) == 0
    return tmp_path


def _prepare(place, *more, out="p"):
    return PF.main(["--read", str(place / "r"), "--old", str(place / "copy" / "clean_full" / "bea"), "--out", str(place / out), *more])


def _step(place, name, *more):
    p = str(place / "p")
    return P.main([name, p, "--plan-sha", sha256(os.path.join(p, "plan.json")), "--copy", str(place / "copy"), *more])


def _csv(place, key):
    f = place / "copy" / csv_key("series", "bea", key)
    return f.read_text(encoding="utf-8").splitlines()[1:] if f.exists() else None


def _fake(monkeypatch, change):
    """The rows of every answer go through change(name of the file, rows)."""
    real = RD.load
    monkeypatch.setattr(RD, "load", lambda folder: (lambda a, w, d: ({n: change(n, r) for n, r in a.items()}, w, d))(*real(folder)))


def test_the_whole_way(place, capsys):
    before = sqlite3.connect(place / "copy" / "catalog.db")
    d1 = sqlite3.connect(":memory:")
    before.backup(d1)
    n_old = before.execute("SELECT count(*) FROM series").fetchone()[0] - len(STAY)
    before.close()
    store = place / "copy" / "clean_full" / "bea"
    was = {f: sha256(str(f)) for f in store.rglob("*.parquet")}
    assert _prepare(place) == 0
    assert SECRET not in capsys.readouterr().out
    plan = json.loads((place / "p" / "plan.json").read_text(encoding="utf-8"))
    assert plan["old_ids"] == n_old and set(plan["tables"]) == set(B.FILES) | {"MNE.parent_Country", "GDPbyIndustry.all_freqA"}
    a = plan["tables"]["ITA.A"]["compared"]
    assert (a["stored"], a["same"], a["zero_is_a_mark_now"], a["number_lost"]) == (2, 1, 1, 0), "the (D) that was stored as 0"
    assert plan["tables"]["InputOutput.T56"]["compared"]["other_number"] == 1
    assert plan["tables"]["GDPbyIndustry.components_freqA"]["compared"]["same"] == 36
    for s in ("store", "csvs", "rows", "d1"):
        assert _step(place, s) == 0
    assert _step(place, "old-out", "--expect", str(n_old)) == 0
    assert _csv(place, "InputOutput:T56:21|21") == ["InputOutput:T56:21|21,2022-12-31,56.0", "InputOutput:T56:21|21,2023-12-31,57.0"]
    assert _csv(place, "ITA:A:BalGds:China") == ["ITA:A:BalGds:China,2022-12-31,", "ITA:A:BalGds:China,2023-12-31,-5.0"], "years and quarters are apart"
    assert _csv(place, "ITA:QSA:BalGds:China") == ["ITA:QSA:BalGds:China,2023-01-01,-1.0"]
    db = sqlite3.connect(place / "copy" / "catalog.db")
    got = {r[0]: dict(zip(P.COLS, r)) for r in db.execute(f"SELECT {','.join(P.COLS)} FROM series")}
    assert {i for i in got if i.startswith("bea:MNE:")} == {
        *(f"bea:MNE:{w}:{c}:22:100:0000" for w, c in B.MNE_FILES if c.startswith("Country") and not c.endswith("byType")),
        *(f"bea:MNE:inward:{c}:62:000:{g}:000" for c in ("CountrybyType", "IndustrybyType", "StatebyType") for g in ("111", "112")),
        *(f"bea:MNE:{w}:Industry:22:{r}:000" for w in ("inward", "outward") for r in ("5221-banks", "5221-depository-institutions-banking", "other-chemicals")),
        "bea:MNE:inward:TypeofExpenditure:62:land:000"}
    assert {i for i in got if i.startswith("bea:GDPbyIndustry:T6:")} == {f"bea:GDPbyIndustry:T6:11:{r}:A" for r in ("total", "compensation-of-employees", "gross-operating-surplus")}
    assert set(STAY) <= set(got) and len(got) == len(STAY) + sum(x["series"] for x in plan["tables"].values() if not x.get("store_only"))
    assert {k: got["bea:ITA:A:BalGds:China"][k] for k in ("title", "frequency", "unit", "geography", "start_date", "end_date")} == {
        "title": "Balance on goods, China (yearly)", "frequency": "A", "unit": "Millions of dollars", "geography": "China", "start_date": "2023-12-31", "end_date": "2023-12-31"}
    assert (got["bea:InputOutput:T56:21|21"]["unit"], got["bea:InputOutput:T258:21|21"]["unit"]) == ("Ratio", "Millions of dollars")
    assert got["bea:MNE:inward:CountrybyType:62:000:112:000"]["title"] == \
        "Position of Investment: All; Total, Planned total expenditures (foreign direct investment in the United States, new investment, by country and type)"
    europe = got["bea:MNE:inward:Country:22:100:0000"]
    assert europe["unit"] == "Millions of dollars" and "Europe;" in europe["title"], "no footnote sign"
    same = "SELECT series_id, title, geography FROM {} ORDER BY 1"
    assert db.execute(same.format("series_fts")).fetchall() == db.execute(same.format("series")).fetchall()
    # the files without series: the copy is empty, the ids that stay keep their rows
    assert pq.read_table(store / "MNE" / "parent_Country.parquet").num_rows == 0
    assert set(pq.read_table(store / "GDPbyIndustry" / "all_freqA.parquet")["series_key"].to_pylist()) == {"T1:11:A"}
    kept = {sha256(str(x)) for x in (place / "p" / "back").glob("*.parquet")}                    # the way back
    assert {f.name for f, sha in was.items() if sha not in kept} == {"all_freqQ.parquet"}
    # each table goes in by its own range of ids; the old rows go out by lists, without a look at all ids that stay
    sql = {t: "".join(f.read_text(encoding="utf-8") for f in (place / "p" / "d1" / t).glob("*.sql")) for t in ("InputOutput.T56", "_old")}
    assert "'bea:InputOutput:T56:" in sql["InputOutput.T56"] and "'bea:InputOutput.T56" not in sql["InputOutput.T56"]
    assert "DELETE FROM series_fts WHERE series_id IN ('bea:" in sql["_old"] and "NOT IN" not in sql["_old"]
    # D1 comes to the same state; the files of the old rows can run twice
    for t in (*sorted(x for x in plan["tables"] if not plan["tables"][x].get("store_only")), "_old"):
        for f in sorted((place / "p" / "d1" / t).glob("*.sql")):
            for _ in range(2 if t == "_old" else 1):
                d1.executescript(f.read_text(encoding="utf-8"))
    for q in ("SELECT * FROM series ORDER BY 1", same.format("series_fts")):
        assert d1.execute(q).fetchall() == db.execute(q).fetchall()
    # the resolver finds each new id in its one file, and the old rule still finds the others
    sys.path.insert(0, os.path.join(ROOT, "clients", "python"))
    from econdl import _resolve
    for i in sorted(set(got) - {"bea:A191RC:Q", "bea:SAINC4:50:01000", "ecb:21|21"}):
        res, want = _resolve._resolve_bea(i, str(place / "copy" / "clean_full")), B.file_of(i[4:])
        assert os.path.normpath(res.parquet_path) == os.path.normpath(str(store / f"{want}.parquet") if want else str(store)), i
        assert len(_resolve.read_native(res)) > 0, i
    with pytest.raises(_resolve.ResolveError, match="T999"):
        _resolve._resolve_bea("bea:InputOutput:T999:21|21", str(place / "copy" / "clean_full"))


def test_the_place_of_a_file(place):
    assert _prepare(place) == 0
    plan = json.loads((place / "p" / "plan.json").read_text(encoding="utf-8"))["tables"]
    assert {t: P.place_of(t, plan[t]) for t in ("ITA.A", "MNE.inward_Country", "GDPbyIndustry.all_freqA")} == {
        "ITA.A": "ITA/all_freqA.parquet", "MNE.inward_Country": "MNE/inward_Country.parquet", "GDPbyIndustry.all_freqA": "GDPbyIndustry/all_freqA.parquet"}
    assert P.place_of("CAINC1", {}) == "Regional/CAINC1.parquet"


def test_without_the_reader_of_marks_there_is_no_plan(place, bea, monkeypatch):
    monkeypatch.delattr(Bea, "cell")
    with pytest.raises((P.Refused, AttributeError)) as e:
        _prepare(place)
    assert "has no cell()" in str(e.value) and not (place / "p").exists(), "it stops with a sentence, before it makes a folder"


def _old(path, rows):
    _write(str(path), rows)
    return str(path)


COMPONENTS = ("Agriculture", "269.2"), ("Compensation of employees", "76.1"), ("Gross operating surplus", "188.8")


@pytest.mark.parametrize("now, want", [
    (COMPONENTS, (3, 0, 0)),
    (COMPONENTS[:2], (2, 0, 1)),                                                                    # one of three has no row now
    ((*COMPONENTS[:2], ("Gross operating surplus", "(D)")), (2, 0, 1)),                             # or a mark
    ((*COMPONENTS[:2], ("Gross operating surplus", "190")), (2, 1, 0)),
    ((("Agriculture", "270"), ("Compensation of employees", "76.1")), (1, 1, 1)),
    ((*COMPONENTS, ("Taxes", "5")), (3, 0, 0))])
def test_each_stored_number_of_a_split_key_needs_its_own_new_one(tmp_path, bea, now, want):
    old = _old(tmp_path / "o.parquet", [("T6:11:A", Y3, v) for _, v in COMPONENTS])
    got = PF.compare(old, _build("GDPbyIndustry.components_freqA", [_gdp("6", n, 2023, v) for n, v in now]))
    assert (got["same"], got["other_number"], got["number_lost"]) == want and got["stored"] == 3
    assert got["lost_example"] == ("T6:11:A 2023-12-31" if want[2] else None)


def test_the_zeros_of_a_split_key(tmp_path, bea):
    old = _old(tmp_path / "o.parquet", [("T6:11:A", Y3, 0), ("T6:11:A", Y3, 5), ("T6:11:A", Y2, 0)])
    got = PF.compare(old, _build("GDPbyIndustry.components_freqA", [_gdp("6", "Agriculture", 2023, "(D)"), _gdp("6", "Compensation of employees", 2023, "5")]))
    assert (got["same"], got["zero_is_a_mark_now"], got["zero_not_there_now"], got["number_lost"]) == (1, 1, 1, 0)
    got = PF.compare(old, _build("GDPbyIndustry.components_freqA", [_gdp("6", "Agriculture", 2023, "5"), _gdp("6", "Agriculture", 2022, "(D)")]))
    assert (got["same"], got["zero_is_a_mark_now"], got["zero_not_there_now"]) == (1, 2, 0), "2022 has a mark and no number at all"
    two = _old(tmp_path / "p.parquet", [("T6:11:A", Y3, 5), ("T6:11:A", Y3, 5)])
    got = PF.compare(two, _build("GDPbyIndustry.components_freqA", [_gdp("6", "Agriculture", 2023, "5"), _gdp("6", "Compensation of employees", 2023, "(D)")]))
    assert got["number_lost"] == 1, "two components had the same number, one is left"


def test_a_component_that_is_gone_stops_the_plan(place, monkeypatch):
    def less(name, rows):
        return [r for r in rows if not (name.startswith("GDP") and r["Year"] == "2023" and r["IndustrYDescription"].startswith("Gross"))]
    _fake(monkeypatch, less)
    with pytest.raises(P.Refused, match="GDPbyIndustry.components_freqA: 6 stored numbers have no number now, --lost says 0; the first: T[0-9]+:11:A 2023-12-31"):
        _prepare(place)
    assert _prepare(place, "--lost", "GDPbyIndustry.components_freqA=6", out="q") == 0, "a person has looked"


def test_another_wording_of_a_row_is_named(place, monkeypatch):
    def words(name, rows):
        return [{**r, "IndustrYDescription": "Pay of employees"} if name.startswith("GDP") and r["Year"] == "2023" and r["IndustrYDescription"].startswith("Comp") else r
                for r in rows]
    _fake(monkeypatch, words)
    assert _prepare(place) == 0
    look = json.loads((place / "p" / "look_at.json").read_text(encoding="utf-8"))
    assert set(look) == {"GDPbyIndustry.components_freqA"} and len(look["GDPbyIndustry.components_freqA"]["go_on"]) == len(B.GDP_TABLES)
    assert ["T6:11:A", "GDPbyIndustry:T6:11:compensation-of-employees:A", "2022-12-31", "GDPbyIndustry:T6:11:pay-of-employees:A", "2023-12-31"] in \
        look["GDPbyIndustry.components_freqA"]["go_on"]


def test_all_keys_with_another_name_are_written_down(place, monkeypatch):
    _fake(monkeypatch, lambda name, rows: [{**r, "Row": "Europe, new"} if r.get("Row") == "Europe *" and r["Year"] == "2023" else r for r in rows])
    assert _prepare(place) == 0
    look = json.loads((place / "p" / "look_at.json").read_text(encoding="utf-8"))
    assert look.get("MNE.inward_Country", {}).get("renamed") == ["MNE:inward:Country:22:100:0000"]


def test_another_count_of_old_rows_stops_the_last_step(place):
    assert _prepare(place) == 0
    for s in ("store", "csvs", "rows", "d1"):
        assert _step(place, s) == 0
    with pytest.raises(P.Refused, match="old rows, not 1"):
        _step(place, "old-out", "--expect", "1")
    db = sqlite3.connect(place / "copy" / "catalog.db")
    assert db.execute("SELECT count(*) FROM series WHERE series_id = 'bea:21|21'").fetchone() == (1,), "nothing went out"


def test_the_lists_of_old_ids_fit_a_statement(tmp_path):
    ids = [f"bea:Total commodity's output {i:05d}|{'x' * 60}" for i in range(3000)]
    d1 = sqlite3.connect(":memory:")
    d1.executescript("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT); CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title);"
                     "CREATE TABLE source_counts (source_id TEXT PRIMARY KEY, n INTEGER);")
    alive = "bea:Total commodity's output 00001x"                                        # between the old ones
    for i in [*ids, alive]:
        d1.execute("INSERT INTO series VALUES (?, 'bea')", (i,))
        d1.execute("INSERT INTO series_fts VALUES (?, 't')", (i,))
    d1.commit()
    for f in P.old_sql(ids, str(tmp_path / "sql"), by_list=True):
        text = open(f, encoding="utf-8").read()
        assert max(len(x.encode()) for x in text.splitlines()) < 100_000, "D1 takes 100,000 bytes for a statement"
        assert text.count("commodity") == text.count("commodity''s"), "an apostrophe in an id is written twice"
        d1.executescript(text)
    for t in ("series", "series_fts"):
        assert d1.execute(f"SELECT series_id FROM {t}").fetchall() == [(alive,)]


def test_a_number_that_is_gone_needs_a_yes(place, monkeypatch):
    _fake(monkeypatch, lambda n, rows: [{**r, "DataValue": "(D)"} if n == "InputOutput.T57" and r["Year"] == "2023" else r for r in rows])
    with pytest.raises(P.Refused, match=r"InputOutput.T57: 1 stored numbers have no number now, --lost says 0; the first: 21\|21 2023-12-31"):
        _prepare(place)
    with pytest.raises(P.Refused, match="--lost says 2"):
        _prepare(place, "--lost", "InputOutput.T57=2", out="p2")
    assert not (place / "p2" / "plan.json").exists()
    assert _prepare(place, "--lost", "InputOutput.T57=1", out="p3") == 0
    with pytest.raises(P.Refused, match="no such file"):
        _prepare(place, "--lost", "InputOutput.T1=1", out="p4")


def test_a_stored_zero_that_is_a_mark_now_is_no_loss(place):
    try:
        _prepare(place)
        said = ""
    except P.Refused as e:
        said = str(e)
    assert "stored numbers have no number now" not in said and said == ""


def test_a_copy_with_a_row_of_its_own_is_refused(place):
    _write(str(place / "copy" / "clean_full" / "bea" / "MNE" / "parent_Industry.parquet"), [("22:100:0000", Y3, 10), ("22:100:0000", Y3, 77)])
    with pytest.raises(P.Refused, match="parent_Industry.parquet: 1 rows are in none of the twelve files"):
        _prepare(place)


def test_an_unknown_stored_file_is_refused(place):
    _write(str(place / "copy" / "clean_full" / "bea" / "ITA" / "all_freqM.parquet"), [("BalGds:China", Y3, 1)])
    with pytest.raises(P.Refused, match="does not know.*ITA/all_freqM.parquet"):
        _prepare(place)


def _build(name, rows):
    return B.build(name, rows, _cell, _day, RD.words(PV, sys.modules["pipeline.title_bea"]))


@pytest.mark.parametrize("name, change, text", [
    ("InputOutput.T56", {"TableID": "57"}, "a row of table '57'"), ("InputOutput.T56", {"RowCode": "", "RowDescr": ""}, "the Row is ''"),
    ("InputOutput.T56", {"Year": "x"}, "the period is"), ("ITA.A", {"Frequency": "QSA"}, "a row with the frequency"), ("ITA.A", {"AreaOrCountry": "a:b"}, "the area is 'a:b'"),
    ("MNE.inward_Country", {"ColumnGParentCode": "111"}, "a column with a group"), ("MNE.inward_Country", {"RowCode": " ", "Row": "--"}, "the row is ''"),
    ("MNE.inward_CountrybyType", {"ColumnGParentCode": ""}, "the group of the column is ''"), ("MNE.inward_Country", {"DirectionOfInvestment": "Outward"}, "a row of 'Outward'"),
    ("GDPbyIndustry.components_freqA", {"TableID": "1"}, "a row of table '1'"), ("GDPbyIndustry.components_freqA", {"IndustrYDescription": ""}, "the row of 11 is ''")])
def test_a_row_that_does_not_fit_is_refused(bea, name, change, text):
    rows = answer_of(next(q for q in RD.questions(PV, bea._keys) if RD.file_name(q) == name and not q.endswith(".2022")))
    assert _build(name, rows)["names"]
    with pytest.raises(BadTable, match=re.escape(text)):
        _build(name, [{**rows[0], **change}, *rows[1:]])


@pytest.mark.parametrize("name, keys", [
    ("InputOutput.T56", {"InputOutput:T56:21|21": "21|21"}), ("ITA.A", {"ITA:A:BalGds:China": "BalGds:China"}), ("ITA.QSA", {"ITA:QSA:BalGds:China": "BalGds:China"}),
    ("MNE.outward_Country", {"MNE:outward:Country:22:100:0000": "22:100:0000"}),
    ("MNE.inward_StatebyType", {"MNE:inward:StatebyType:62:000:111:000": "62:000:000", "MNE:inward:StatebyType:62:000:112:000": "62:000:000"}),
    ("MNE.inward_Industry", {"MNE:inward:Industry:22:5221-banks:000": "22:5221:000", "MNE:inward:Industry:22:5221-depository-institutions-banking:000": "22:5221:000",
                             "MNE:inward:Industry:22:other-chemicals:000": "22: :000"}),
    ("GDPbyIndustry.components_freqA", {f"GDPbyIndustry:T{t}:11:{r}:A": f"T{t}:11:A" for t in B.GDP_TABLES
                                        for r in ("total", "compensation-of-employees", "gross-operating-surplus")})])
def test_the_new_id_and_the_old_one(bea, name, keys):
    rows = [r for q in RD.questions(PV, bea._keys) if RD.file_name(q) == name for r in answer_of(q)]
    try:
        got = _build(name, rows)
    except BadTable as e:
        got = {"old": f"refused: {e}"}
    assert got["old"] == keys
    assert all(B.file_of(k) == "/".join(B.FILES[name][:2]) for k in keys)


def test_a_key_with_marks_only_is_no_series(bea):
    rows = [*answer_of("ITA.A"), {**_ita("A", "2023", "(D)"), "AreaOrCountry": "Cuba"}]
    got = _build("ITA.A", rows)
    assert (list(got["old"]), got["only_marks"], [n[0] for n in got["names"]]) == (["ITA:A:BalGds:China"], ["ITA:A:BalGds:Cuba"], ["ITA:A:BalGds:China"])
    assert set(got["rows"]["series_key"].to_pylist()) == {"ITA:A:BalGds:China"}


def test_two_values_and_a_new_double_code_are_refused(bea):
    rows = answer_of("InputOutput.T56")
    assert _build("InputOutput.T56", rows + rows)["rows"].num_rows == 2, "the same row twice is one row"
    for v in ("9", "(D)"):
        with pytest.raises(BadTable, match="two values"):
            _build("InputOutput.T56", [*rows, {**rows[0], "DataValue": v}])
    with pytest.raises(BadTable, match=r"NAMED does not say so: \['3110'\]"):
        _build("MNE.inward_Industry", [_mne("22", "3110", n, "000", 2023, "1") for n in ("Food", "Food and drink")])
    with pytest.raises(BadTable, match="no number"):
        _build("InputOutput.T56", [_io("56", "1", "1", 2023, "(D)")])


def test_the_newest_name_counts_and_the_change_is_named(bea):
    rows = [_mne("22", "100", n, "0000", y, "1") for y, n in ((2023, "Turkiye"), (2022, "Turkey"))]
    for order in (rows, rows[::-1]):
        got = _build("MNE.inward_Country", order)
        assert "Turkiye" in got["names"][0][1] and got["renamed"] == ["MNE:inward:Country:22:100:0000"]


def test_the_reading_goes_on_where_it_stopped(tmp_path, bea, capsys):
    n_all, good, out = len(RD.questions(PV, bea._keys)), bea.answer, str(tmp_path / "r")

    def run(args):                                                             # a new run is a new process with a new session
        bea._session = lambda: bea
        return RD.main(args)

    assert n_all == 10 + 3 + 6 + 24
    bea.answer = lambda n, p, rows: (429, None) if n == 5 else good(n, p, rows)
    assert run(["--out", out]) == 2 and len(bea.seen) == 5
    with pytest.raises(SystemExit, match="not complete, 39 answers are missing"):
        RD.load(out)
    assert run(["--out", out, "--max-questions", "3"]) == 2 and len(bea.seen) == 8
    (tmp_path / "stop").write_text("")
    assert run(["--out", out, "--stop-file", str(tmp_path / "stop")]) == 3
    assert run(["--out", out, "--until", "2020-01-01T00:00Z"]) == 3 and len(bea.seen) == 8
    assert run(["--out", out]) == 0 and len(bea.seen) == n_all + 1, "only the answer that failed was asked twice"
    rows, _words, day = RD.load(out)
    assert set(rows) == set(B.FILES) and all(rows.values()) and re.fullmatch(r"\d{4}-\d\d-\d\d", day)
    assert SECRET not in capsys.readouterr().out
    assert not any(SECRET.encode() in f.read_bytes() for f in (tmp_path / "r").iterdir())
    (tmp_path / "r" / "InputOutput.T56.json.gz").write_bytes((tmp_path / "r" / "InputOutput.T57.json.gz").read_bytes())
    with pytest.raises(SystemExit, match="InputOutput.T56: the file is not the answer"):
        RD.load(out)


def test_the_key_in_an_answer_is_not_kept(tmp_path, bea, capsys):
    bea.answer = lambda n, p, rows: (200, {"BEAAPI": {"Results": {"Data": [{**rows[0], "Note": SECRET.lower()}]}}})
    assert RD.main(["--out", str(tmp_path / "r")]) == 2
    assert "holds the key" in capsys.readouterr().out and sorted(os.listdir(tmp_path / "r")) == ["_read.json"]


def test_no_data_is_an_answer(tmp_path, bea):
    good = bea.answer
    bea.answer = lambda n, p, rows: (200, {"BEAAPI": {"Results": {"Error": {"APIErrorDescription": "No data"}}}}) if p["Year"] == "2022" else good(n, p, rows)
    assert RD.main(["--out", str(tmp_path / "r")]) == 0
    assert json.loads((tmp_path / "r" / "_read.json").read_text(encoding="utf-8"))["answers"]["MNE.inward_Country.2022"]["rows"] == 0


def test_a_list_of_bea_that_changed_stops_the_reading(bea):
    more = {**PV, "InputOutput": {"TableID": [*PV["InputOutput"]["TableID"], {"Key": "300", "Desc": "new"}]}}
    with pytest.raises(SystemExit, match="300"):
        RD.questions(more, bea._keys)


def test_the_worker_and_the_resolver_have_the_same_lists():
    ts = open(os.path.join(ROOT, "api", "worker", "src", "replacedIds.ts"), encoding="utf-8").read()
    lists = {n: tuple(re.findall(r'"([^"]+)"', re.search(rf"{n}[^=]*= \[(.*?)\]", ts, re.S)[1])) for n in ("BEA_IO_TABLES", "BEA_ITA_FREQUENCIES", "BEA_MNE_FILES")}
    assert lists == {"BEA_IO_TABLES": B.IO_TABLES, "BEA_ITA_FREQUENCIES": tuple(B.ITA_FREQ), "BEA_MNE_FILES": tuple(f"{d}:{c}" for d, c in B.MNE_FILES)}
    assert set(re.search(r"T\(\?:([0-9|]+)\)", ts)[1].split("|")) == set(B.GDP_TABLES)
    sys.path.insert(0, os.path.join(ROOT, "clients", "python"))
    from econdl import _resolve
    assert [(f.pattern, n) for f, n in _resolve._BEA_FILES] == [(f.pattern, n) for f, n in B._KEYS]
