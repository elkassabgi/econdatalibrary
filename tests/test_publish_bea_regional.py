"""tools/publish_bea_regional.py on a small copy: one id for each BEA table, from the plan to the old rows out."""
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from core import sync_catalog_d1 as S
from core.catalog_sync_manifest import Manifest
from core import catalog_path, csv_proof, cutover
from tools import fetch_bea_regional_api as F
from tools import publish_bea_regional as P
from tools.build_bea_regional import sha256
from tools.derive_csv_bulk import csv_key
from updater import blob, config

os.environ.setdefault("BEA_API_KEY", "test-key-not-real")
from jobs.ingest_bea_full import cell as _cell, pdate as _day  # noqa: E402 - the real ones; the rest of the module is Bea below

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
Y, Q = [dt.date(y, 12, 31) for y in (2020, 2021, 2022)], [dt.date(2022, m, 1) for m in (1, 4, 7)]


def _rows(table, series, days):
    out = [(f"{table}:{k}", d, v, n) for k, cells in series.items() for d, (v, n) in zip(days, cells)]
    return pa.table({"series_key": pa.array([r[0] for r in out], pa.string()), "obs_date": pa.array([r[1] for r in out], pa.date32()),
                     "value": pa.array([r[2] for r in out], pa.float64()), "value_note": pa.array([r[3] for r in out], pa.string())})


def _names(table, keys):
    rows = [(f"{table}:{k}", k.split(":")[1], "Alabama", k.split(":")[0], "Wages", "Dollars", "Income", f"Wages, Alabama, Dollars ({table})") for k in keys]
    return pa.table({c: pa.array([r[i] for r in rows], pa.string()) for i, c in enumerate(
        ("series_key", "geo_fips", "geo_name", "line_code", "description", "unit", "parents", "title"))})


def _old(series, days):
    return pa.table({"series_key": pa.array([k for k in series for _ in days], pa.string()), "obs_date": pa.array(days * len(series), pa.date32()),
                     "value": pa.array([v for vs in series.values() for v in vs], pa.float64())})


NEW = {"SAINC4": ({"50:01000": [(1.0, None), (None, "(D)"), (0.0, None)], "50:02000": [(0.0, "(*)"), (2.5, None), (None, "(NA)")]}, Y),
       "SQINC4": ({"50:01000": [(7.0, None), (8.0, None), (9.0, None)]}, Q)}
STORED = {"SAINC4": _old({"50:01000": [1, 0, 0], "50:02000": [0, 2.5, 0], "51:01000": [0, 0, 0]}, Y),       # 51: only marks at BEA
          "SQINC4": _old({"50:01000": [7, 8, 9]}, Q), "TASUMMARY1": _old({"50:01000": [3, 0, 0], "52:01000": [0, 0, 0]}, Y)}
STAY = ["bea:A191RC:Q", "bea:22|22", "bea:3:X:12345", "ecb:50:01000"]


@pytest.fixture
def place(tmp_path):
    """build/, old/ and copy/ as the tool wants them; TASUMMARY1 is a kept table."""
    b, o, c = tmp_path / "build", tmp_path / "old", tmp_path / "copy"
    for d in (b / "_series", b / "_older" / "_series", o, c / "clean_full" / "bea" / "Regional"):
        d.mkdir(parents=True)
    info = {}
    for t, (series, days) in NEW.items():
        pq.write_table(_rows(t, series, days), b / f"{t}.parquet")
        pq.write_table(_names(t, series), b / "_series" / f"{t}.parquet")
        info[t] = {"sha256": sha256(str(b / f"{t}.parquet")), "release": "December 2, 2026-- new", "keep_stored": False}
    info["TASUMMARY1"] = {"keep_stored": True, "release": "May 1, 2024.", "sha256": "x"}
    pq.write_table(_names("TASUMMARY1", ["50:01000", "52:01000", "99:01000"]), b / "_older" / "_series" / "TASUMMARY1.parquet")
    pq.write_table(_rows("TASUMMARY1", {"50:01000": [(None, "(D)"), (None, "(D)")]}, Y[:2]), b / "_older" / "TASUMMARY1.parquet")   # 52: only marks
    (b / "_build.json").write_text(json.dumps(info), encoding="utf-8")
    ids = set()
    for t, x in STORED.items():
        pq.write_table(x, o / f"{t}.parquet")
        pq.write_table(x, c / "clean_full" / "bea" / "Regional" / f"{t}.parquet")
        ids.update("bea:" + k for k in x.column("series_key").to_pylist())
    db = sqlite3.connect(c / "catalog.db")
    db.execute(f"CREATE TABLE series ({', '.join(x + ' TEXT' for x in P.COLS)}, PRIMARY KEY (series_id))")
    db.executescript("""CREATE TABLE license (license_id TEXT PRIMARY KEY, name TEXT, reservable INTEGER, commercial_ok INTEGER,
        attribution_required INTEGER, no_modify INTEGER, url TEXT);
      CREATE TABLE source (source_id TEXT PRIMARY KEY, name TEXT, homepage TEXT, license_id TEXT, attribution TEXT, terms_url TEXT);
      CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title, geography);
      INSERT INTO source VALUES ('bea','BEA',NULL,'us-public-domain','BEA',NULL);
      INSERT INTO license VALUES ('us-public-domain','pd',1,1,0,0,'');""")
    for i in [*sorted(ids), *STAY]:
        db.execute("INSERT INTO series (series_id, source_id, title, license_id) VALUES (?,?,?,'us-public-domain')", (i, i.split(":")[0], "old " + i))
    db.execute("INSERT INTO series_fts SELECT series_id, title, geography FROM series")
    db.commit()
    db.close()
    return tmp_path


def _prepare(place, *more):
    return P.main(["prepare", "--build", str(place / "build"), "--old", str(place / "old"),
                   "--out", str(place / "p"), "--only", *STORED, *more])


def _step(place, name, *more):
    p = str(place / "p")
    return P.main([name, p, "--plan-sha", sha256(os.path.join(p, "plan.json")), "--copy", str(place / "copy"), *more])


def _csv(place, key):
    f = place / "copy" / csv_key("series", "bea", key)
    return f.read_text(encoding="utf-8") if f.exists() else None


def _db(place):
    return sqlite3.connect(place / "copy" / "catalog.db")


def _all(place):
    assert _prepare(place) == 0
    for s in ("store", "csvs", "rows", "d1"):
        assert _step(place, s) == 0
    assert _step(place, "old-out", "--expect", "4") == 0


def test_the_whole_way(place):
    before = _db(place)
    d1 = sqlite3.connect(":memory:")
    before.backup(d1)
    old_rows = before.execute("SELECT * FROM series WHERE series_id GLOB 'bea:[0-9]*:[0-9][0-9]*' AND title LIKE 'old bea:5%' ORDER BY 1").fetchall()
    before.close()
    _all(place)
    # quarters and years are apart, a mark is an empty cell, a real 0 is a 0
    assert _csv(place, "SAINC4:50:01000") == "series_id,obs_date,value\nSAINC4:50:01000,2020-12-31,1.0\nSAINC4:50:01000,2021-12-31,\nSAINC4:50:01000,2022-12-31,0.0\n"
    assert _csv(place, "SQINC4:50:01000").splitlines()[1:] == [f"SQINC4:50:01000,2022-0{m}-01,{v}" for m, v in ((1, "7.0"), (4, "8.0"), (7, "9.0"))]
    assert _csv(place, "TASUMMARY1:50:01000").splitlines()[1:] == [f"TASUMMARY1:50:01000,{y}-12-31,{v}" for y, v in ((2020, "3.0"), (2021, ""), (2022, "0.0"))], \
        "a 0 becomes a mark only where BEA's older file has one; a number never does"
    assert _csv(place, "TASUMMARY1:52:01000") is None
    db = _db(place)
    got = {r[0]: r for r in db.execute(f"SELECT {','.join(P.COLS)} FROM series")}
    assert set(got) == {*STAY, "bea:SAINC4:50:01000", "bea:SAINC4:50:02000", "bea:SQINC4:50:01000", "bea:TASUMMARY1:50:01000"}
    r = dict(zip(P.COLS, got["bea:SAINC4:50:02000"]))
    assert (r["frequency"], r["unit"], r["geography"], r["start_date"], r["end_date"]) == \
        ("A", "Dollars", "Alabama", "2020-12-31", "2021-12-31"), "the dates of the first and the last number"
    assert {x[10] for i, x in got.items() if i not in STAY} == {None}, "the date of the last good pass is shown, not a day that stays"
    assert json.loads(r["metadata"]) == {"table": "SAINC4", "line": "50", "area": "02000", "parents": "Income"}
    assert got["bea:SQINC4:50:01000"][3] == "Q"
    fts = db.execute("SELECT series_id, title, geography FROM series_fts ORDER BY 1").fetchall()
    assert fts == db.execute("SELECT series_id, title, geography FROM series ORDER BY 1").fetchall()
    # the SQL brings a D1 that was equal before to the same state
    for t in (*sorted(STORED), "_old"):
        for f in sorted((place / "p" / "d1" / t).glob("*.sql")):
            for _ in range(2 if t == "_old" else 1):                                 # the files of the old rows can run twice
                d1.executescript(f.read_text(encoding="utf-8"))
    for q in ("SELECT * FROM series ORDER BY 1", "SELECT series_id, title, geography FROM series_fts ORDER BY 1"):
        assert d1.execute(q).fetchall() == db.execute(q).fetchall()
    assert d1.execute("SELECT n FROM source_counts WHERE source_id = 'bea'").fetchone() == (7,)
    # the way back: the old files and the old rows
    for t in STORED:
        assert sha256(str(place / "p" / "back" / f"{t}.parquet")) == sha256(str(place / "old" / f"{t}.parquet"))
    kept = pq.read_table(place / "p" / "back" / "old_rows.parquet")
    assert [tuple(x.values()) for x in kept.to_pylist()] == old_rows and len(old_rows) == 4


def test_the_resolver_reads_the_table_of_the_id(place):
    import sys
    sys.path.insert(0, os.path.join(ROOT, "clients", "python"))
    from econdl import _resolve
    _all(place)
    root = str(place / "copy" / "clean_full")
    res = _resolve._resolve_bea("bea:SAINC4:50:01000", root)
    assert res.parquet_path.endswith("SAINC4.parquet")
    df = _resolve.native_to_tidy(res, _resolve.read_native(res))
    assert list(df["value"].isna()) == [False, True, False] and set(df["series_id"]) == {"SAINC4:50:01000"}
    assert _resolve._resolve_bea("bea:NOTABLE:50:01000", root).parquet_path == os.path.join(root, "bea")


@pytest.mark.parametrize("change, text", [
    (lambda r, n: (pa.concat_tables([r, r.slice(0, 1)]), n), "second row for a key and a date"),
    (lambda r, n: (r.set_column(1, "obs_date", pa.array([*Y, Y[0], Q[1], Y[2]], pa.date32())), n), "not all quarters or all years"),
    (lambda r, n: (r.set_column(3, "value_note", pa.nulls(6, pa.string())), n), "without a mark of BEA"),
    (lambda r, n: (r.set_column(3, "value_note", pa.array(["(D)", "(D)", None, "(*)", None, "(NA)"])), n), "a mark with a number"),
    (lambda r, n: (r.set_column(3, "value_note", pa.array(["(X)", "(D)", None, "(*)", None, "(NA)"])), n), "a note that is not known"),
    (lambda r, n: (r.set_column(3, "value_note", pa.array(["(*)", "(D)", None, "(*)", None, "(NA)"])), n), "with another number than 0"),
    (lambda r, n: (r.set_column(2, "value", pa.array([float("nan"), None, 0, 0, 2.5, None], pa.float64())), n), "not a finite number"),
    (lambda r, n: (r.set_column(0, "series_key", pa.array(["50:01000"] * 6)), n), "a key of another table"),
    (lambda r, n: (r, n.slice(0, 1)), "ids without a name"),
    (lambda r, n: (r, pa.concat_tables([n, n.slice(0, 1)])), "an id with two names"),
])
def test_prepare_refuses(change, text):
    rows, names = _rows("SAINC4", *NEW["SAINC4"]), _names("SAINC4", NEW["SAINC4"][0])
    assert P.check("SAINC4", rows, names) == "A"
    with pytest.raises(P.Refused, match=text):
        P.check("SAINC4", *change(rows, names))


ART = "SAACArtsEmp"


def _bea(line, fips, *cells):
    """The answers of BEA's service for one line and one area."""
    return [(line, {"Code": f"{ART}-{line}", "GeoFips": fips, "GeoName": {"01000": "Alabama", "02000": "Alaska *"}[fips], "TimePeriod": str(2020 + i),
                    "CL_UNIT": "Number of jobs", "DataValue": v}) for i, v in enumerate(cells)]


LINES = {"1": "Arts and culture", "2": "Museums 1/"}
ANSWERS = [*_bea("1", "01000", "1,200", "(D)", "0"), *_bea("2", "01000", "5", "6", "7"), *_bea("2", "02000", "(D)", "(D)", "(D)")]


def _fetched(place, answers=ANSWERS):
    rows, names, only = F.table_of_answers(ART, "Arts employment", LINES, answers, _cell, _day)
    (place / "f" / "_series").mkdir(parents=True, exist_ok=True)
    pq.write_table(rows, place / "f" / f"{ART}.parquet")
    pq.write_table(names, place / "f" / "_series" / f"{ART}.parquet")
    (place / "f" / "_fetch.json").write_text(json.dumps({ART: {"sha256": sha256(str(place / "f" / f"{ART}.parquet")), "day": "2026-12-26",
        "names_sha256": sha256(str(place / "f" / "_series" / f"{ART}.parquet")), "only_marks": only, "no_rows": {}}}), encoding="utf-8")
    return ["--fetched", str(place / "f"), "--only", ART]


def test_a_table_from_the_service_of_bea(place):
    pq.write_table(_old({"1:01000": [1200, 0, 0], "2:02000": [0, 0, 0]}, Y), place / "old" / f"{ART}.parquet")
    args = _fetched(place)
    with pytest.raises(P.Refused, match=f"{ART}: not in --fetched"):
        _prepare(place, "--only", ART)
    os.rename(place / "p", place / "p0")
    _prepare(place, *args)
    rows = pq.read_table(place / "p" / "Regional" / f"{ART}.parquet").to_pylist()
    assert [(r["series_key"], r["value"], r["value_note"]) for r in rows] == [
        (f"{ART}:1:01000", 1200.0, None), (f"{ART}:1:01000", None, "(D)"), (f"{ART}:1:01000", 0.0, None),
        *((f"{ART}:2:01000", v, None) for v in (5.0, 6.0, 7.0))], "marks are empty, a zero of BEA stays, no series without a number"
    cat = pq.read_table(place / "p" / "rows" / f"{ART}.parquet").to_pylist()
    assert [(r["title"], r["unit"], r["geography"], r["last_updated"]) for r in cat] == [
        (f"{n}, Alabama, Number of jobs (Arts employment, {ART})", "Number of jobs", "Alabama", None) for n in ("Arts and culture", "Museums")]


def test_a_fetched_table_that_loses_a_number_is_refused(place):
    for old in ({"1:01000": [1200, 3, 0]}, {"7:01000": [4, 0, 0]}):                    # a mark in place of a number; a line that is gone
        pq.write_table(_old(old, Y), place / "old" / f"{ART}.parquet")
        with pytest.raises(P.Refused, match="stored numbers other than 0 have no number"):
            _prepare(place, *_fetched(place))
        os.rename(place / "p", place / ("p" + str(list(old)[0][0])))
    for i, (name, other) in enumerate([(f"{ART}.parquet", _rows(ART, {"1:01000": [(1.0, None)] * 3}, Y)), (f"_series/{ART}.parquet", _names(ART, {"1:01000": 0}))]):
        args = _fetched(place)
        pq.write_table(other, place / "f" / name)
        with pytest.raises(P.Refused, match="not the one that was fetched"):
            _prepare(place, *args)
        os.rename(place / "p", place / f"q{i}")


@pytest.mark.parametrize("change, text", [
    ({"Code": "SAACArtsVA-1"}, "a row of 'SAACArtsVA-1'"), ({"GeoName": "Texas"}, "area 01000"), ({"CL_UNIT": "Dollars"}, "unit of line 1"),
    ({"DataValue": ""}, "neither a number nor a mark"), ({"TimePeriod": "2021"}, "two values"), ({"TimePeriod": "x"}, "period 'x'"),
    ({"GeoFips": "1000"}, "area '1000'")])
def test_an_answer_that_does_not_fit_is_refused(change, text):
    answers = _bea("1", "01000", "1", "2")
    answers[0][1].update(change)
    with pytest.raises(F.R.BadTable, match=re.escape(text)):
        F.table_of_answers(ART, "x", LINES, answers, _cell, _day)


SECRET = "0F1E2D3C-SECRET"


class Bea:
    """BEA's service behind a session: the real call() of the job is not on this branch in every form, so this one asks as it does."""
    KEY, REGIONAL_GEOS = SECRET, ["STATE", "COUNTY"]
    cell, pdate = staticmethod(_cell), staticmethod(_day)
    _pk = staticmethod(lambda p: p["Key"])
    load_manifest = staticmethod(lambda: {"param_values": {"Regional": {"TableName": [{"Key": ART, "Desc": f"[{ART}] Arts employment"}]}}})
    _classify_error = staticmethod(lambda e, strict=False: "nodata" if "no data" in str(e).lower() else "retry")

    def __init__(self, answer):
        self.answer, self.seen = answer, []
        self._session = lambda: self

    def get(self, url, params, timeout, allow_redirects):
        assert allow_redirects is False, "the key must not go to another address"
        self.seen.append(params)
        status, body = self.answer(len(self.seen), params)
        return type("R", (), {"status_code": status, "content": b"", "json": lambda s: body})()

    def call(self, strict=False, **p):
        assert strict is True and p["Year"] == "ALL" and p["TableName"] == ART
        for _ in range(12):
            try:
                body = self._session().get("https://bea", params={"UserID": self.KEY, **p}, timeout=1).json()
                res = body["BEAAPI"]["Results"]
                return [] if "Error" in res else res["Data"]
            except Exception:                                 # as the job does: every Exception is tried again
                continue
        raise RuntimeError("retries exhausted " + self.KEY)


def _run_fetch(monkeypatch, out, answer, *more):
    bea = Bea(answer)
    title = type("T", (), {"_strip_table_tag": staticmethod(lambda d: d.split("]", 1)[1].strip()), "_desc": staticmethod(lambda p, k: p["Desc"]),
                           "_param_values_filtered": staticmethod(lambda *a, **k: [{"Key": c, "Desc": f"[{ART}] {n}"} for c, n in LINES.items()])})
    import jobs
    import pipeline
    monkeypatch.setitem(sys.modules, "jobs.ingest_bea_full", bea)
    monkeypatch.setattr(jobs, "ingest_bea_full", bea, raising=False)
    monkeypatch.setitem(sys.modules, "pipeline.title_bea", title)
    monkeypatch.setattr(pipeline, "title_bea", title, raising=False)
    monkeypatch.setattr(F.logging, "disable", lambda level: None)          # not for the other tests of this process
    return F.main(["--out", str(out), "--tables", ART, *more]), bea


def _good(n, p):
    if p["GeoFips"] != "STATE":
        return 200, {"BEAAPI": {"Results": {"Error": {"APIErrorDescription": "No data"}}}}
    return 200, {"BEAAPI": {"Results": {"Data": [r for c, r in ANSWERS if c == p["LineCode"]]}}}


def test_the_fetch_asks_little(tmp_path, monkeypatch):
    rc, bea = _run_fetch(monkeypatch, tmp_path / "a", _good)
    assert rc == 0
    assert [(p["LineCode"], p["GeoFips"]) for p in bea.seen] == [("1", "STATE"), ("1", "COUNTY"), ("2", "STATE")], "the second line only where the first has rows"
    done = json.loads((tmp_path / "a" / "_fetch.json").read_text(encoding="utf-8"))[ART]
    assert (done["series"], done["rows"], done["marks"]) == (2, 6, 1) and done["sha256"] == sha256(str(tmp_path / "a" / f"{ART}.parquet"))
    assert done["names_sha256"] == sha256(str(tmp_path / "a" / "_series" / f"{ART}.parquet"))
    assert (done["only_marks"], done["no_rows"]) == ([f"{ART}:2:02000"], {})


def _none(*pairs):
    """_good, with 'no data' for these pairs of line and kind of area; COUNTY has the rows of Alaska."""
    def answer(n, p):
        if (p["LineCode"], p["GeoFips"]) in pairs:
            return 200, {"BEAAPI": {"Results": {"Error": {"APIErrorDescription": "No data"}}}}
        fips = {"STATE": "01000", "COUNTY": "02000"}[p["GeoFips"]]
        return 200, {"BEAAPI": {"Results": {"Data": [r for _, r in _bea(p["LineCode"], fips, "1", "2", "3")]}}}
    return answer


def test_a_line_without_rows_is_named_or_refused(tmp_path, monkeypatch, capsys):
    rc, bea = _run_fetch(monkeypatch, tmp_path / "a", _none(("2", "COUNTY")))
    assert rc == 0 and json.loads((tmp_path / "a" / "_fetch.json").read_text(encoding="utf-8"))[ART]["no_rows"] == {"2": ["COUNTY"]}
    assert "'no_rows': {'2': ['COUNTY']}" in capsys.readouterr().out
    for i, pairs in enumerate([(("2", "COUNTY"), ("2", "STATE")), (("1", "COUNTY"), ("2", "STATE")), (("1", "COUNTY"), ("1", "STATE"))]):
        rc, bea = _run_fetch(monkeypatch, tmp_path / f"b{i}", _none(*pairs))
        assert rc == 1 and f"BEA lists line {1 if i == 2 else 2}, and no area has a row of it" in capsys.readouterr().out
        assert not (tmp_path / f"b{i}" / "_fetch.json").exists()


def _raise(n, p):
    raise ConnectionError(f"Max retries exceeded with url: /api/data/?UserID={SECRET}")


@pytest.mark.parametrize("answer, said", [
    (lambda n, p: (429, None), "HTTP 429"), (lambda n, p: (403, None), "HTTP 403"), (lambda n, p: (302, None), "HTTP 302"), (_raise, "ConnectionError"),
    (lambda n, p: (200, {"BEAAPI": {"Request": SECRET, "Error": {"APIErrorCode": "8", "x": SECRET}}}), "BEA answered with an error"),
    (lambda n, p: (200, [SECRET]), "no answer of BEA's service"),
    *((lambda n, p, r=r: (200, {"BEAAPI": {"Request": SECRET, "Results": r}}), "neither rows nor an error") for r in ({}, None, [], {"Data": []}, {"Data": {"a": SECRET}}, {"Notes": []}))])
def test_the_fetch_stops_at_the_first_refusal_and_never_prints_the_key(tmp_path, monkeypatch, capsys, answer, said):
    rc, bea = _run_fetch(monkeypatch, tmp_path / "a", answer)
    assert rc == 2 and len(bea.seen) == 1, "one question, not twelve"
    out = capsys.readouterr()
    assert f"STOPPED at {ART}, question 1: " in out.out and said in out.out
    assert SECRET not in out.out + out.err and not (tmp_path / "a" / "_fetch.json").exists()


def test_the_fetch_has_a_limit_and_takes_the_key_out_of_every_line(tmp_path, monkeypatch, capsys):
    rc, bea = _run_fetch(monkeypatch, tmp_path / "a", _good, "--max-questions", "2")
    assert rc == 2 and len(bea.seen) == 2 and "the limit of 2 questions is reached" in capsys.readouterr().out
    bad = _bea("1", "01000", "1")
    bad[0][1]["Code"] = SECRET.lower()                                 # BEA repeats what it was asked
    rc, bea = _run_fetch(monkeypatch, tmp_path / "b", lambda n, p: (200, {"BEAAPI": {"Results": {"Data": [r for _, r in bad]}}}))
    out = capsys.readouterr()
    assert rc == 1 and "REFUSED" in out.out and "***" in out.out and SECRET.lower() not in (out.out + out.err).lower()


def test_the_fetch_needs_the_reading_of_marks(tmp_path, monkeypatch):
    monkeypatch.delattr(Bea, "cell")
    with pytest.raises(SystemExit, match="has no cell"):
        _run_fetch(monkeypatch, tmp_path / "a", _good)


def test_prepare_refuses_a_changed_build(place):
    pq.write_table(_rows("SAINC4", {"50:01000": [(5.0, None)] * 3}, Y), place / "build" / "SAINC4.parquet")
    with pytest.raises(P.Refused, match="not the one of the build"):
        _prepare(place)


def test_another_stored_file_is_not_replaced(place):
    _prepare(place)
    f = place / "copy" / "clean_full" / "bea" / "Regional" / "SQINC4.parquet"
    pq.write_table(_old({"50:01000": [7, 8, 10]}, Q), f)
    was = sha256(str(f))
    with pytest.raises(P.Refused, match="not the one that prepare read"):
        _step(place, "store")
    assert sha256(str(f)) == was


def test_the_order_and_the_plan(place):
    _prepare(place)
    for s, want in (("csvs", "store"), ("rows", "csvs"), ("d1", "rows")):
        with pytest.raises(P.Refused, match=f"the step {want} is not done"):
            _step(place, s)
    for s in ("store", "csvs", "rows"):
        _step(place, s)
    with pytest.raises(P.Refused, match="the step d1 is not done"):
        _step(place, "old-out", "--expect", "3")
    _step(place, "d1")
    with pytest.raises(P.Refused, match="the catalogue has 4 old rows, not 3"):
        _step(place, "old-out", "--expect", "3")
    db = _db(place)
    db.execute("INSERT INTO series (series_id, source_id) VALUES ('bea:77:01000', 'bea')")
    db.commit()
    with pytest.raises(P.Refused, match="not of a stored Regional table.*77:01000"):
        _step(place, "old-out", "--expect", "4")
    assert db.execute("SELECT count(*) FROM series WHERE series_id = 'bea:50:01000'").fetchone() == (1,), "nothing was taken out"
    p = str(place / "p")
    with pytest.raises(P.Refused, match="not the plan with that sha256"):
        P.main(["csvs", p, "--plan-sha", "0" * 64, "--copy", str(place / "copy")])
    sha = sha256(os.path.join(p, "plan.json"))
    with pytest.raises(P.Refused, match="a part of the tables is for a copy only"):
        P.main(["csvs", p, "--plan-sha", sha, "--live"])
    with pytest.raises(P.Refused, match="used for another place"):
        P.main(["csvs", p, "--plan-sha", sha, "--copy", str(place / "copy2")])


def test_the_csvs_go_on_where_they_stopped(place, monkeypatch):
    from updater import derive
    monkeypatch.setattr(P, "CHUNK", 1)
    _prepare(place)
    _step(place, "store")
    real, seen = derive._put_with_retry, []

    def put(store, key, body):
        seen.append(key)
        return False if len(seen) == 2 else real(store, key, body)

    monkeypatch.setattr(derive, "_put_with_retry", put)
    with pytest.raises(P.Refused, match="a CSV was not written"):
        _step(place, "csvs")
    assert not P.is_done(str(place / "p"), "csvs", "SAINC4")
    _step(place, "csvs")
    assert len(seen) == 5 and seen[1] == seen[2], "the failed one again, the first one not"
    assert all(_csv(place, k) for k in ("SAINC4:50:01000", "SAINC4:50:02000", "SQINC4:50:01000", "TASUMMARY1:50:01000"))
    _step(place, "csvs")
    assert len(seen) == 5


def test_a_run_stops_between_two_blocks_and_goes_on(place, monkeypatch, capsys):
    from updater import derive
    monkeypatch.setattr(P, "CHUNK", 1)
    _prepare(place)
    lock = place / "pass.lock"
    with pytest.raises(SystemExit) as e:
        _step(place, "store", "--until", "2020-01-01T00:00Z")
    assert e.value.code == 3 and not P.is_done(str(place / "p"), "store", "SAINC4")
    assert "it is 00:00Z" in capsys.readouterr().out
    _step(place, "store", "--until", "2099-01-01T00:00Z", "--stop-file", str(lock))
    real, seen = derive._put_with_retry, []

    def put(store, key, body):
        seen.append(key)
        lock.write_text("")                                   # the pass begins while this CSV is written
        return real(store, key, body)

    monkeypatch.setattr(derive, "_put_with_retry", put)
    for n in (1, 2):
        with pytest.raises(SystemExit):
            _step(place, "csvs", "--stop-file", str(lock))
        assert len(seen) == n, "the CSV in work is finished, no other one begins"
        lock.unlink()
    _step(place, "csvs")
    assert len(seen) == len(set(seen)) == 4
    for step in ("rows", "d1"):
        lock.write_text("")
        with pytest.raises(SystemExit):
            _step(place, step, "--stop-file", str(lock))
        assert not P.is_done(str(place / "p"), step, "SAINC4")
        lock.unlink()
        _step(place, step, "--stop-file", str(lock))


class R2(blob.R2Blob):
    """The CSV store and the store files of R2, in a dict; the ETag is the md5."""

    def __init__(self, files):
        self.files, self.puts, self.between = dict(files), [], None

    def etag(self, key):
        return hashlib.md5(self.files[key]).hexdigest() if key in self.files else None

    def download(self, key, dst_path, if_match=None):
        assert if_match == self.etag(key)
        with open(dst_path, "wb") as f:
            f.write(self.files[key])

    def put_file_if(self, key, src_path, *, if_match=None, if_none_match=False):
        if self.between:
            self.files[key] = self.between
        if self.etag(key) != if_match:
            return None
        self.files[key] = open(src_path, "rb").read()
        self.puts.append(key)
        return self.etag(key)

    def put_atomic(self, key, data, *, plain=False):
        self.files[key] = data


K = "clean_full/bea/Regional/{}.parquet".format


@pytest.fixture
def live(place, monkeypatch):
    """--live, with a dict for R2, a list for D1 and the folder copy/ as this computer."""
    copy = place / "copy"
    (copy / "data").mkdir()
    os.rename(copy / "clean_full", copy / "data" / "clean_full")
    regional = copy / "data" / "clean_full" / "bea" / "Regional"
    r2 = R2({K(t): (regional / f"{t}.parquet").read_bytes() for t in STORED})
    r2.sent, r2.gb, r2.old = [], 7.3, None
    monkeypatch.setattr(P, "TABLES", frozenset(STORED))
    monkeypatch.setattr(P, "ROOT", str(copy))
    monkeypatch.setattr(catalog_path, "LIVE_STORE_ROOT", str(copy))
    monkeypatch.setattr(config, "DATA_ROOT", str(copy / "data" / "clean_full"))
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    monkeypatch.setattr(blob, "csv_store", lambda **k: r2)
    monkeypatch.setattr(catalog_path, "connect", lambda write=False, timeout=0: sqlite3.connect(copy / "catalog.db"))
    monkeypatch.setattr(S, "execute_plans", lambda plans: r2.sent.extend(f for _, _, files in plans for f in files))
    monkeypatch.setattr(S, "execute_remote", lambda files, **k: r2.sent.extend(files))
    monkeypatch.setattr(P, "_tell_manifest", lambda S, what: None)
    r2.asked = []
    monkeypatch.setattr(csv_proof, "refuse_missing", lambda names, bucket, root: r2.asked.append((names, bucket, root)))

    def ask(sql):
        n = r2.old if r2.old is not None else sqlite3.connect(copy / "catalog.db").execute(sql).fetchone()[0]
        return {"results": [{"n": n}], "meta": {"size_after": r2.gb * 1e9 if r2.gb else None}}
    monkeypatch.setattr(P, "d1_ask", ask)
    assert P.main(["prepare", "--build", str(place / "build"), "--old", str(place / "old"), "--out", str(place / "p")]) == 0
    r2.regional, r2.main = regional, lambda name, *more: P.main(
        [name, str(place / "p"), "--plan-sha", sha256(os.path.join(place, "p", "plan.json")), "--live", *more])
    r2.done = lambda step, t: P.is_done(str(place / "p"), step, t)
    return r2


def test_live_before_the_switch(place, live, capsys):
    for step in ("store", "csvs", "rows", "d1"):
        assert live.main(step) == 0
    assert live.puts == [K(t) for t in sorted(STORED)]
    assert all(live.files[K(t)] == (live.regional / f"{t}.parquet").read_bytes() for t in STORED)
    assert csv_key("series", "bea", "SAINC4:50:01000") in live.files and len(live.sent) == 3
    live.old = 5
    with pytest.raises(P.Refused, match="D1 has 5 ids that begin with bea and a digit, this computer 2"):
        live.main("old-out", "--expect", "4")
    live.old, n = None, len(live.sent)
    assert live.main("old-out", "--expect", "4") == 0
    assert len(live.sent) == n, "D1 got the old rows once"
    assert "ids that begin with bea and a digit: 2, here and in D1" in capsys.readouterr().out


def test_a_store_file_that_is_not_here_stops_the_csvs_before_the_first_one(place, live, monkeypatch):
    assert live.main("store") == 0

    def missing(names, bucket, root):
        live.asked.append((names, bucket, root))
        raise SystemExit(2)
    monkeypatch.setattr(csv_proof, "refuse_missing", missing)
    with pytest.raises(SystemExit):
        live.main("csvs")
    assert live.asked == [(["bea"], "econ-data", config.DATA_ROOT)] and not [k for k in live.files if k.startswith("series/")]


def test_another_file_on_r2_is_saved_and_never_written_over(place, live):
    was = (live.regional / "SAINC4.parquet").read_bytes()
    live.files[K("SAINC4")] = b"the only copy"
    with pytest.raises(P.Refused, match="the file on R2 is not the one that prepare read. It is saved"):
        live.main("store")
    assert (place / "p" / "back" / "r2_SAINC4.parquet").read_bytes() == b"the only copy"
    assert live.files[K("SAINC4")] == b"the only copy" and not live.puts
    assert (live.regional / "SAINC4.parquet").read_bytes() == was, "the local file is not changed either"
    del live.files[K("SAINC4")]
    with pytest.raises(P.Refused, match="R2 has no such file"):
        live.main("store")
    live.files[K("SAINC4")] = was
    live.between = b"written by somebody else after the look"
    with pytest.raises(P.Refused, match="changed while this step ran"):
        live.main("store")
    assert live.files[K("SAINC4")] == live.between and not live.done("store", "SAINC4")
    live.between, live.files[K("SAINC4")] = None, (live.regional / "SAINC4.parquet").read_bytes()     # our own write arrived, its answer was lost
    assert live.main("store") == 0
    assert live.puts == [K(t) for t in sorted(STORED) if t != "SAINC4"]


def test_after_the_switch_nothing_goes_to_r2_or_d1(place, live, monkeypatch, capsys):
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    monkeypatch.setattr(P, "d1_ask", lambda sql: pytest.fail("D1 was asked"))
    r2_files = {k: v for k, v in live.files.items() if k.startswith("clean_full")}
    for step in ("store", "csvs", "rows", "d1"):
        assert live.main(step) == 0
    assert live.main("old-out", "--expect", "4") == 0
    assert not live.puts and not live.sent and {k: v for k, v in live.files.items() if k.startswith("clean_full")} == r2_files
    assert capsys.readouterr().out.count("after the switch: D1 is not used, nothing to send") == 2
    ids = {r[0] for r in sqlite3.connect(place / "copy" / "catalog.db").execute("SELECT series_id FROM series")}
    assert "bea:SAINC4:50:01000" in ids and "bea:50:01000" not in ids


def test_some_tables_first_and_the_size_of_d1(live, monkeypatch):
    live.main("store")
    monkeypatch.setattr(P, "CHUNK", 1)
    with pytest.raises(P.Stopped):
        live.main("csvs", "--only", "SAINC4", "--limit", "1")
    assert sum(k.startswith("series/") for k in live.files) == 1 and not live.done("csvs", "SAINC4")
    live.main("csvs", "--only", "SAINC4")
    with pytest.raises(P.Refused, match="the step csvs is not done for 1 tables"):
        live.main("rows", "--only", "SAINC4", "SQINC4")
    live.main("rows", "--only", "SAINC4")
    with pytest.raises(P.Refused, match="not in the plan: .'NOPE'"):
        live.main("d1", "--only", "NOPE")
    live.gb = 9.4999995                                       # 2 new rows need 0.000002 GB
    with pytest.raises(P.Refused, match="more than 9.5. Nothing of this table was sent"):
        live.main("d1", "--only", "SAINC4")
    live.gb = None
    with pytest.raises(P.Refused, match="D1 does not say its size"):
        live.main("d1", "--only", "SAINC4")
    assert not live.sent and not live.done("d1", "SAINC4")
    live.gb = 9.4
    live.main("d1", "--only", "SAINC4")
    assert live.done("d1", "SAINC4") and not live.done("d1", "SQINC4") and len(live.sent) == 1
    with pytest.raises(SystemExit):
        live.main("old-out", "--expect", "4", "--only", "SAINC4")


def test_live_only_from_the_checkout_of_the_data(live, monkeypatch, tmp_path):
    monkeypatch.setattr(P, "ROOT", str(tmp_path))
    with pytest.raises(P.Refused, match="--live: the code is"):
        live.main("store")
    monkeypatch.setattr(P, "ROOT", catalog_path.LIVE_STORE_ROOT)
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path))
    with pytest.raises(P.Refused, match="--live: the store is"):
        live.main("store")
    monkeypatch.setattr(config, "DATA_ROOT", os.path.join(catalog_path.LIVE_STORE_ROOT, "data", "clean_full"))
    monkeypatch.setattr(blob, "csv_store", lambda **k: blob.LocalBlob(str(tmp_path)))
    with pytest.raises(P.Refused, match="the CSV store is not R2"):
        live.main("store")


def test_the_old_rows_in_many_blocks(tmp_path, monkeypatch):
    monkeypatch.setattr(P, "OLD_BLOCK", 3)
    ids = sorted([f"bea:{n}:01000" for n in range(1, 9)])
    files = P.old_sql(ids, str(tmp_path / "x"))
    db = sqlite3.connect(":memory:")
    db.executescript("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT); CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED);"
                     "CREATE TABLE source_counts (source_id TEXT PRIMARY KEY, n INTEGER);")
    stay = ["bea:22|22", "bea:4:X", "bea:SAINC4:1:01000"]
    for i in ids + stay:
        db.execute("INSERT INTO series VALUES (?, 'bea')", (i,))
        db.execute("INSERT INTO series_fts VALUES (?)", (i,))
    db.commit()
    for f in files:
        db.executescript(open(f, encoding="utf-8").read())
    for q in ("series", "series_fts"):
        assert sorted(r[0] for r in db.execute(f"SELECT series_id FROM {q}")) == sorted(stay)
    text = "".join(open(f, encoding="utf-8").read() for f in files)
    assert text.count("DELETE FROM series_fts") == 3 and len({m for m in re.findall(r"beaold-[0-9a-f]+-\d+", text)}) == len(files)
    assert all(open(f, encoding="utf-8").read().count("DELETE FROM series_fts") <= S.FTS_DELETES_PER_FILE for f in files)


def test_the_manifest_forgets_what_is_out(tmp_path):
    m = Manifest(str(tmp_path / "m.db"))
    rows = [{"series_id": f"bea:{n}:01000", "title": "t", "geography": None} for n in range(1000)]
    cols = ["series_id", "title", "geography"]
    m.record(cols, rows)
    m.forget([r["series_id"] for r in rows[1:]])
    assert m.split(cols, rows)[1] == 1
    m.close()


def test_the_worker_knows_the_same_tables():
    text = open(os.path.join(ROOT, "api", "worker", "src", "replacedIds.ts"), encoding="utf-8").read()
    block = text[text.index("BEA_REGIONAL_TABLES"):text.index('.split(" ")')]
    assert " ".join(re.findall(r'"([^"]+)"', block)).split() == sorted(P.TABLES) and len(P.TABLES) == 105
