"""core/bea_regional: the reader of BEA's Regional zips, and tools/build_bea_regional.py."""
import datetime as dt
import json
import os
import sys
import types
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))

import build_bea_regional as B  # noqa: E402
from core import bea_regional as R  # noqa: E402

HEAD = "GeoFIPS,GeoName,Region,TableName,LineCode,IndustryClassification,Description,Unit"
FOOT = ('"Note: See the included footnote file."\r\n"CAX1: County test table 1."\r\n'
        '"Last updated: December  2, 2026-- new statistics for 2025."\r\n"U.S. Bureau of Economic Analysis"\r\n')
HENRY = ' "47079","Henry, TN *",5,CAX1,432,36,"  Electronic, other 1/, 2/ ","Thousands of dollars"'
EMPTY = HENRY.replace("432", "500").replace("Electronic, other", "Paper")
US = ' "00000","United States", ,CAX1,3,"...","Income ","Dollars"'
MEMBER = "CAX1__ALL_AREAS_2021_2025.csv"
YEARS = "2021,2022,2023,2024,2025"
GOOD = f"{HEAD},{YEARS}\r\n{US},1,2,3,4,5\r\n{HENRY},(D),0,(*),\"1,200.5\",(NA)\r\n{EMPTY},(NA),(NA),(D),(NM),(L)\r\n{FOOT}"


def _zip(folder, text=GOOD, member=MEMBER, name="CAX1.zip"):
    os.makedirs(folder, exist_ok=True)
    p = os.path.join(folder, name)
    with zipfile.ZipFile(p, "a") as z:
        z.writestr(member, text.encode("latin-1"))
    return p


def _check_good(M, folder):
    d = M.read_table(_zip(str(folder)), MEMBER)
    rows = [tuple(r.values()) for r in d["rows"].to_pylist()]
    y = [dt.date(k, 12, 31) for k in range(2021, 2026)]
    assert rows == ([("CAX1:3:00000", y[i], float(i + 1), None) for i in range(5)]
                    + [("CAX1:432:47079", y[0], None, "(D)"), ("CAX1:432:47079", y[1], 0.0, None),
                       ("CAX1:432:47079", y[2], 0.0, "(*)"), ("CAX1:432:47079", y[3], 1200.5, None),
                       ("CAX1:432:47079", y[4], None, "(NA)")])
    assert d["series"].to_pylist()[1] == {
        "series_key": "CAX1:432:47079", "geo_fips": "47079", "geo_name": "Henry, TN", "line_code": "432",
        "description": "Electronic, other", "unit": "Thousands of dollars", "parents": "Income",
        "title": "Electronic, other, Henry, TN, Thousands of dollars (County test table, CAX1)"}
    assert (d["lines"], d["periods"], d["no_number"], d["series"].num_rows) == (3, 5, 1, 2)
    assert d["title"] == "County test table" and d["release"] == "December 2, 2026-- new statistics for 2025."
    assert d["rows"].schema.types == [pa.string(), pa.date32(), pa.float64(), pa.string()]


def test_a_table(tmp_path):
    _check_good(R, tmp_path)


def test_blocks_give_the_same_as_one_block(tmp_path, monkeypatch):
    for size in (1, 2, 3):
        monkeypatch.setattr(R, "_BLOCK", size)
        _check_good(R, tmp_path / str(size))


BAD = {
    "a new mark": (",(NM),(L)", ",(NM),(Q)"),
    "an empty cell": (",1,2,3,4,5", ",1,2,,4,5"),
    "a word": (",1,2,3,4,5", ",1,2,nan,4,5"),
    "a number that is too large": (",1,2,3,4,5", ",1,2,1e999,4,5"),
    "a field too few": (",1,2,3,4,5", ",1,2,3,4"),
    "a line twice": (EMPTY, HENRY),
    "a line of another table": (US, US.replace("CAX1", "CAX2")),
    "a line code that is no number": (US, US.replace(",3,", ",3a,")),
    "an area code that is too short": (US, US.replace("00000", "0000")),
    "another header": ("TableName,LineCode", "LineCode,TableName"),
    "a period that is not known": ("2025\r\n", "2025:M1\r\n"),
    "two kinds of period": ("2024,2025\r\n", "2024,2025:Q1\r\n"),
    "a period twice": ("2024,2025\r\n", "2025,2025\r\n"),
    "no release line": ("Last updated", "Updated"),
    "no title line": ('"CAX1: County', '"CAX9: County'),
    "the file ends early": (FOOT, ""),
    "a decimal comma": (",1,2,3,4,5", ',"1,5",2,3,4,5'),
    "a comma at a wrong place": ("1,200.5", "12,00.5"),
    "no unit": ('"Dollars"', '""'),
    "no description": ('"Income "', '" "'),
    "a line code with a zero before it": (US, US.replace(",3,", ",03,")),
    "a line break in a name": ("Henry, TN *", "Henry,\r\n TN *"),
    "a line with two units": (HENRY + ",(D)", US.replace("00000", "01001").replace("Dollars", "Percent") + ",(D)"),
    "a line with two names": (HENRY + ",(D)", US.replace("00000", "01001").replace("Income", "Outgo") + ",(D)"),
    "a line with two depths": (HENRY + ",(D)", US.replace("00000", "01001").replace('"Income', '"  Income') + ",(D)"),
    "the lines of an area not in order": (HENRY + ",(D)", HENRY.replace("432", "600").replace("Electronic", "Tin") + ",1,2,3,4,5\r\n"
                                          + HENRY + ",(D)"),
    "data after the notes": (FOOT, FOOT + US + ",1,2,3,4,5\r\n"),
}


@pytest.mark.parametrize("name", BAD)
def test_a_file_that_is_not_known_is_refused(tmp_path, name):
    old, new = BAD[name]
    assert GOOD.count(old) >= 1, "the text to change must be there"
    with pytest.raises(R.BadTable):
        R.read_table(_zip(str(tmp_path), GOOD.replace(old, new)), MEMBER)


def test_names_of_their_own():
    m = "Millions"
    lines = {"1": (0, "Exports", m), "2": (1, "Goods", m), "3": (2, "Other", m), "4": (1, "Services", m), "5": (2, "Other", m),
             "10": (0, "Imports", m), "11": (1, "Goods", m), "12": (2, "Other", m), "13": (0, "Total", m), "14": (0, "Total", "Percent"),
             "15": (0, "Rest", m), "16": (0, "rest", m)}
    got = R.line_names("X", lines)
    assert {c: got[c][1] for c in lines} == {
        "1": "Exports", "2": "Goods (Exports)", "3": "Other (Goods, Exports)", "4": "Services", "5": "Other (Services)",
        "10": "Imports", "11": "Goods (Imports)", "12": "Other (Goods, Imports)", "13": "Total", "14": "Total",
        "15": "Rest [line 15]", "16": "rest [line 16]"}
    assert got["3"][0] == "Exports > Goods" and got["12"][0] == "Imports > Goods" and got["13"][0] == ""


@pytest.mark.parametrize("member", ["CAX9_ALLAREAS_2021_2025.csv", "CAX9_AL_2021_2025.csv", "CAX1.csv"])
def test_a_file_name_that_is_not_known_is_refused(tmp_path, member):
    _zip(str(tmp_path))
    _zip(str(tmp_path), member="CAX1_AL_2021_2025.csv")              # the file of one state: known
    _zip(str(tmp_path), member="CAX1__definition.xml")
    assert list(R.tables(str(tmp_path))) == ["CAX1"]
    _zip(str(tmp_path), member=member)
    with pytest.raises(R.BadTable, match="not known"):
        R.tables(str(tmp_path))


def test_a_zip_without_a_table_is_refused(tmp_path):
    _zip(str(tmp_path), member="CAX1__definition.xml")
    with pytest.raises(R.BadTable, match="no table"):
        R.tables(str(tmp_path))


def test_a_table_without_a_number_is_refused(tmp_path):
    with pytest.raises(R.BadTable, match="no line with a number"):
        R.read_table(_zip(str(tmp_path), f"{HEAD},2025\r\n{US},(NA)\r\n{FOOT}"), MEMBER)


def test_quarters(tmp_path):
    text = f"{HEAD},2025:Q4,2026:Q1,2026:Q2,2026:Q3\r\n{US},1,2,3,-4.5\r\n{FOOT}"
    d = R.read_table(_zip(str(tmp_path), text), MEMBER)
    assert d["rows"].column("obs_date").to_pylist() == [dt.date(2025, 10, 1), dt.date(2026, 1, 1), dt.date(2026, 4, 1),
                                                         dt.date(2026, 7, 1)]
    assert d["rows"].column("value").to_pylist()[-1] == -4.5


def test_the_dates_are_those_of_the_stored_rows(monkeypatch):
    monkeypatch.setenv("BEA_API_KEY", os.environ.get("BEA_API_KEY") or "test-key-not-real")   # the import asks for one
    from jobs.ingest_bea_full import pdate
    for text, api in (("1929", "1929"), ("2025", "2025"), ("1948:Q1", "1948Q1"), ("2026:Q2", "2026Q2"), ("2026:Q3", "2026Q3"),
                      ("2025:Q4", "2025Q4")):
        assert R.period(text) == pdate(api)


@pytest.mark.parametrize("member, table", [
    ("CAINC1__ALL_AREAS_1969_2025.csv", "CAINC1"), ("CAINC1_AL_1969_2025.csv", None), ("MARPP_MSA_2008_2025.csv", "MARPP"),
    ("PARPP_PORT_2008_2025.csv", "PARPP"), ("SARPI_STATE_2008_2025.csv", "SARPI"), ("PRGDP4-1-1_PR_2012_2022.csv", "PRGDP4-1-1"),
    ("TASUMMARY1__ALL_AREAS_2002_2022.csv", "TASUMMARY1"), ("TASUMMARY1_PR_2002_2022.csv", None),
    ("SAGDP11_FWST_1998_2025.csv", None), ("CAINC1__Footnotes.html", None), ("CAINC1__definition.xml", None)])
def test_the_full_file_of_a_table(member, table):
    assert R.table_of(member) == table


def test_a_table_in_two_zips_is_refused_and_the_older_edition_is_left_out(tmp_path):
    _zip(str(tmp_path))
    _zip(str(tmp_path), name="SAORSA.zip")
    assert R.tables(str(tmp_path)) == {"CAX1": (os.path.join(str(tmp_path), "CAX1.zip"), MEMBER)}
    _zip(str(tmp_path), name="CAX2.zip")
    with pytest.raises(R.BadTable, match="two places"):
        R.tables(str(tmp_path))


@pytest.mark.parametrize("text, want", [
    ("Population (persons) 1/ ", "Population (persons)"), ("  Real GDP 1/, 2/", "Real GDP"), ("Far West *", "Far West"),
    ("GDP 1/ 2/", "GDP"), ("Sales and/or 24/7 trade", "Sales and/or 24/7 trade"), ("Part 1/2 of it", "Part 1/2 of it")])
def test_names_without_footnote_signs(text, want):
    assert R.clean(text) == want


def test_old_id_to_new_ids():
    have = {"CAINC1": {"3:05000", "3:01001"}, "SAINC1": {"3:05000"}, "CAGDP2": {"3:01001"}}
    assert R.new_ids("bea:3:05000", have) == ["bea:CAINC1:3:05000", "bea:SAINC1:3:05000"]
    for other in ("bea:3:99999", "bea:A191RC:Q", "bea:T1:3:05000", "bea:3:05000:x", "3:05000"):
        assert R.new_ids(other, have) == []


def test_smaller():
    old = {"lines": 10, "periods": 5, "series": 9}
    assert R.smaller(old, dict(old)) == [] and R.smaller(old, {"lines": 11, "periods": 6, "series": 9}) == []
    assert R.smaller(old, {"lines": 9, "periods": 4, "series": 8}) == ["lines: 10 -> 9", "periods: 5 -> 4", "series: 9 -> 8"]


FAULTS = {
    "the table is not in the key": ('f"{table}:{line}:{fips}"', 'f"{line}:{fips}"'),
    "a mark is 0": ("pc.if_else(small, \"0\", pc.if_else(number, t, none))", "pc.if_else(small, \"0\", pc.if_else(number, t, \"0\"))"),
    "the mark is lost": ("return value, pc.if_else(number, none, t)", "return value, pc.if_else(number, none, none)"),
    "(*) is empty": ('pc.if_else(small, "0", pc.if_else(number, t, none))', "pc.if_else(number, t, none)"),
    "a line without a number is kept": ("reshape(-1, n).any(axis=1)", "reshape(-1, n).any(axis=1) | True"),
    "every cell must have a number": ("reshape(-1, n).any(axis=1)", "reshape(-1, n).all(axis=1)"),
    "the rows of another line": ("shown.repeat(n)", "shown.repeat(n)[::-1]"),
    "a comma ends the number": ('",", "")', '",", ".")'),
    "the last block is lost": ("        if keys:\n            no_number += block()\n", ""),
    "the first day of the year": ("12, 31)", "1, 1)"),
}


@pytest.mark.parametrize("name", [None, *FAULTS])
def test_each_planted_fault_is_found(tmp_path, name):
    with open(R.__file__, encoding="utf-8") as f:
        src = f.read()
    if name:
        old, new = FAULTS[name]
        assert src.count(old) == 1, "the planted text must be there once"
        src = src.replace(old, new)
    mod = types.ModuleType("planted_bea_regional")
    exec(compile(src, "planted.py", "exec"), mod.__dict__)
    if name is None:
        _check_good(mod, tmp_path)
    else:
        with pytest.raises(Exception):  # noqa: B017 - an assertion, or the planted code stops
            _check_good(mod, tmp_path)


def _old(folder, rows):
    os.makedirs(folder, exist_ok=True)
    pq.write_table(pa.table({"series_key": [r[0] for r in rows], "obs_date": pa.array([dt.date(r[1], 12, 31) for r in rows], pa.date32()),
                             "value": pa.array([r[2] for r in rows], pa.float64())}), os.path.join(folder, "CAX1.parquet"))


def test_a_lost_or_a_new_table_stops_the_build(tmp_path, capsys, monkeypatch):
    zips, out = str(tmp_path / "z"), str(tmp_path / "new")
    _zip(zips)
    assert len(R.EXPECTED) == 98
    for want, text in (({"CAX1", "CAX7"}, "not in the zips: ['CAX7']"), (set(), "not expected: ['CAX1']")):
        monkeypatch.setattr(R, "EXPECTED", frozenset(want))
        assert B.main(["--zips", zips, "--out", out]) == 1 and text in capsys.readouterr().out
        assert not os.path.exists(out)


def test_the_build(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(R, "EXPECTED", frozenset(["CAX1"]))
    zips, out, old = (str(tmp_path / x) for x in ("z", "new", "old"))
    _zip(zips)
    _old(old, [("3:00000", 2021, 1.0), ("3:00000", 2022, 2.5), ("432:47079", 2021, 0.0), ("432:47079", 2023, 0.0),
               ("432:47079", 2025, 7.0), ("9:47079", 2021, 0.0), ("3:00000", 2023, None), ("432:47079", 2021, None)])
    os.link(os.path.join(old, "CAX1.parquet"), os.path.join(old, "CAX8.parquet"))
    assert B.main(["--zips", zips, "--out", out, "--old", old, "--old-day", "2026-06-30"]) == 0
    assert "without a new one: ['CAX8']" in capsys.readouterr().out
    b = json.load(open(os.path.join(out, "_build.json"), encoding="utf-8"))["CAX1"]
    assert b["old"] == {"stored": 8, "same": 3, "other_number": 1, "empty_now": 2, "empty_now_was_not_zero": 1, "number_now": 1,
                        "not_in_new": 1, "not_in_new_was_not_zero": 0}
    assert b["keep_stored"] is False and b["compared"] is True
    assert (b["lines"], b["periods"], b["series"], b["rows"], b["marks"]) == (3, 5, 2, 10, 2)
    assert b["sha256"] == B.sha256(os.path.join(out, "CAX1.parquet"))
    assert pq.read_table(os.path.join(out, "_series", "CAX1.parquet")).num_rows == 2
    with pytest.raises(SystemExit, match="not empty"):
        B.main(["--zips", zips, "--out", out])


def test_an_older_edition_never_replaces_a_stored_table(tmp_path, capsys, monkeypatch):
    """The zip is of 2024, the stored rows are of 2026 and have a newer number (PRGDP and TASUMMARY on 2026-12-24)."""
    monkeypatch.setattr(R, "EXPECTED", frozenset(["CAX1"]))
    zips, old, new = str(tmp_path / "z"), str(tmp_path / "old"), str(tmp_path / "new")
    _zip(zips, GOOD.replace("December  2, 2026-- new statistics for 2025.", "July 31, 2024."))
    _old(old, [("3:00000", 2021, 1.0), ("3:00000", 2026, 6.0)])
    run = ["--zips", zips, "--old", old, "--old-day", "2026-06-30"]
    assert B.main([*run, "--out", new]) == 1
    assert "STOPPED: older editions that --keep-stored does not name: ['CAX1']" in capsys.readouterr().out
    assert os.listdir(os.path.join(new, "_series")) == [] and sorted(os.listdir(new)) == ["_older", "_series"]
    assert B.main([*run, "--out", new + "2", "--keep-stored", "CAX1"]) == 0
    assert sorted(os.listdir(new + "2")) == ["_build.json", "_older", "_series"]
    assert sorted(os.listdir(os.path.join(new + "2", "_older"))) == ["CAX1.parquet", "_series"]
    for bad in (["--keep-stored", "CAX11"], ["--not-stored", "CAX11"], ["--not-stored", "CAX1"]):
        with pytest.raises(SystemExit, match="no such table, or it has a stored copy: .'CAX11?'"):
            B.main([*run, "--out", new + "3", *bad])
    assert json.load(open(os.path.join(new + "2", "_build.json"), encoding="utf-8"))["CAX1"]["keep_stored"] is True
    for bad in (["--old", old], ["--old-day", "2026-06-30"], ["--keep-stored", "CAX1"]):
        with pytest.raises(SystemExit, match="belong together"):
            B.main(["--zips", zips, "--out", str(tmp_path / "x"), *bad])


@pytest.mark.parametrize("with_old", [True, False])
def test_a_table_that_was_not_compared_fails_the_build(tmp_path, capsys, monkeypatch, with_old):
    """A wrong folder, a lost copy or no --old must not open the guard (review of 2026-12-24)."""
    monkeypatch.setattr(R, "EXPECTED", frozenset(["CAX1"]))
    zips, old = str(tmp_path / "z"), str(tmp_path / "old")
    _zip(zips, GOOD.replace("December  2, 2026-- new statistics for 2025.", "July 31, 2024."))
    os.makedirs(old)
    run = ["--zips", zips, *(["--old", old, "--old-day", "2026-06-30"] if with_old else [])]
    assert B.main([*run, "--out", str(tmp_path / "a")]) == 1
    out = capsys.readouterr().out
    assert "STOPPED: not compared" in out and out.rstrip().endswith(": ['CAX1']")
    assert not os.path.exists(tmp_path / "a" / "_build.json")
    assert B.main([*run, "--out", str(tmp_path / "b"), "--not-stored", "CAX1"]) == 0
    assert json.load(open(tmp_path / "b" / "_build.json", encoding="utf-8"))["CAX1"]["compared"] is False


SAME = {"stored": 9, "same": 9, "other_number": 0, "empty_now": 3, "empty_now_was_not_zero": 0, "number_now": 0, "not_in_new": 4,
        "not_in_new_was_not_zero": 0}


@pytest.mark.parametrize("release, change, want", [
    ("July 31, 2024.", {}, False),                                      # old, but every number is the same
    ("July 31, 2024.", {"other_number": 1}, True),
    ("July 31, 2024.", {"not_in_new_was_not_zero": 1}, True),
    ("July 31, 2024.", {"empty_now_was_not_zero": 1}, True),
    ("July 31, 2024.", {"number_now": 1}, True),
    ("June 30, 2026-- revised.", {"other_number": 1}, False),           # the same day: a revision
    ("June 29, 2026-- revised.", {"other_number": 1}, True),
    ("in 2027.", {"other_number": 1}, True),                            # no day that can be read
    ("July 32, 2027.", {"other_number": 1}, True),
])
def test_is_older(release, change, want):
    assert B.is_older(release, {**SAME, **change}, dt.date(2026, 6, 30)) is want


def test_a_refused_table_or_a_part_leaves_no_build_file(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(R, "EXPECTED", frozenset(["CAX1", "CAX2"]))
    zips = str(tmp_path / "z")
    _zip(zips)
    _zip(zips, GOOD.replace("CAX1", "CAX2").replace(",(NM),(L)", ",(NM),(Q)"), MEMBER.replace("CAX1", "CAX2"), "CAX2.zip")
    assert B.main(["--zips", zips, "--out", str(tmp_path / "a")]) == 1 and "REFUSED CAX2" in capsys.readouterr().out
    assert B.main(["--zips", zips, "--out", str(tmp_path / "b"), "--only", "CAX1", "--not-stored", "CAX1"]) == 4
    assert not any(os.path.exists(tmp_path / x / "_build.json") for x in "ab")
    for only in (["CAX7"], []):
        with pytest.raises(SystemExit):
            B.main(["--zips", zips, "--out", str(tmp_path / "c"), "--only", *only])
