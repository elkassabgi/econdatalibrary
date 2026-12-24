"""tools/fill_catalog_fields.py: only empty cells, all or nothing, a true way back; and the noaa unit rule."""
from __future__ import annotations

import contextlib
import io
import os
import sqlite3
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))

import fill_catalog_fields as T  # noqa: E402
import noaa_elements as E  # noqa: E402

SCHEMA = """
CREATE TABLE license (license_id TEXT PRIMARY KEY, reservable INTEGER);
CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, frequency TEXT, unit TEXT, geography TEXT,
  license_id TEXT);
INSERT INTO license VALUES ('open', 1), ('shut', 0);
"""
ROWS = [("a:1", "a", "t1", None, None, "X", "open"), ("a:2", "a", "t2", "", "  ", "X", "open"),
        ("a:3", "a", "t3", "annual", "old unit", "X", "open"), ("a:o'b", "a", "t4", None, None, "X", "open"),
        ("b:1", "b", "t5", None, None, "X", "open"), ("a:shut", "a", "t6", None, None, "X", "shut"),
        ("noaa:gsom:S1:TMAX", "noaa", "n", "M", None, "X", "open"),
        ("noaa:gsoy:S1:DYXT", "noaa", "n", "A", None, "X", "open"),
        ("noaa:gsoy:S1:ZZZZ", "noaa", "n", "A", None, "X", "open")]


@pytest.fixture
def env(tmp_path):
    db = tmp_path / "catalog.db"
    c = sqlite3.connect(db)
    c.executescript(SCHEMA)
    c.executemany("INSERT INTO series VALUES (?,?,?,?,?,?,?)", ROWS)
    c.commit()
    c.close()

    class Env:
        path, receipt = str(db), str(tmp_path / "r.tsv.gz")

        def dump(self):
            c = sqlite3.connect(db)
            try:
                return c.execute("SELECT * FROM series ORDER BY rowid").fetchall()
            finally:
                c.close()

        def cell(self, sid, field="unit"):
            return {r[0]: dict(zip(("frequency", "unit"), r[3:5])) for r in self.dump()}[sid][field]

        def values(self, *rows):
            f = tmp_path / "v.tsv"
            f.write_text("series_id\tfield\tvalue\tcode\n" + "".join("\t".join((*r, "c")) + "\n" for r in rows), encoding="utf-8")
            return str(f)

        def run(self, *args):
            return T.main([*args, "--db", str(db)])

        def apply(self, *args):
            """The two steps of a person: read the hash of the plan, then apply that plan."""
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = self.run(*args)
            sha = out.getvalue().split("plan sha256: ")[1].split()[0] if rc == 0 else "0" * 64
            return self.run(*args, "--plan-sha256", sha, "--receipt", self.receipt, "--apply")
    return Env()


def test_plan_writes_nothing(env, capsys):
    v = env.values(("a:1", "unit", "US dollars, millions"))
    assert env.run("--values", v, "--source", "a") == 0
    assert env.dump() == ROWS and "PLAN ONLY" in capsys.readouterr().out


def test_fills_only_empty_cells_and_goes_back_exactly(env, capsys):
    v = env.values(("a:1", "unit", "US dollars, millions"), ("a:2", "unit", "percent"), ("a:2", "frequency", "annual"),
                   ("a:3", "unit", "new unit"), ("a:o'b", "unit", "persons"), ("a:1", "geography", "Y"))
    assert env.apply("--values", v, "--source", "a") == 0
    out = capsys.readouterr().out
    assert "cells to fill: 4;" in out and "stay as they are: 1" in out and "'geography': 1" in out
    want = [list(r) for r in ROWS]
    want[0][4], want[1][4], want[1][3], want[3][4] = "US dollars, millions", "percent", "annual", "persons"
    assert env.dump() == [tuple(r) for r in want], "the four cells and nothing else"
    assert env.run("--undo", env.receipt) == 0 and env.cell("a:1") == "US dollars, millions", "an undo is a plan too"
    assert env.run("--undo", env.receipt, "--apply") == 0
    assert env.dump() == ROWS, "NULL is NULL again and spaces are spaces"
    assert env.run("--undo", env.receipt, "--apply") == 1, "a receipt that has nothing to undo is a mistake of the caller"


def test_undo_refuses_a_cell_that_changed_since(env):
    v = env.values(("a:1", "unit", "u"), ("a:2", "unit", "u"))
    env.apply("--values", v, "--source", "a")
    c = sqlite3.connect(env.path)
    c.execute("UPDATE series SET unit='later' WHERE series_id='a:2'")
    c.commit()
    c.close()
    assert env.run("--undo", env.receipt, "--apply") == 1
    assert (env.cell("a:1"), env.cell("a:2")) == ("u", "later"), "all or nothing"


@pytest.mark.parametrize("bad", [
    ("a:nope", "unit", "u"), ("b:1", "unit", "u"), ("a:shut", "unit", "u"), ("a:2", "unit", ""), ("a:2", "unit", " u"),
    ("a:2", "unit", "x" * 121), ("a:2", "unit", "u\x0bv"), ("a:1", "unit", "another")])
def test_one_bad_row_refuses_the_whole_list(env, bad, capsys):
    v = env.values(("a:1", "unit", "good"), bad)
    assert env.apply("--values", v, "--source", "a") == 1
    assert "REFUSED" in capsys.readouterr().out
    assert env.dump() == ROWS and not os.path.exists(env.receipt)


def test_a_list_without_the_header_is_refused(env, tmp_path):
    f = tmp_path / "x.tsv"
    f.write_text("a:1\tunit\tu\n", encoding="utf-8")
    assert env.run("--values", str(f), "--source", "a") == 1


def test_apply_needs_a_new_receipt(env):
    v = env.values(("a:1", "unit", "u"))
    for extra in ([], ["--receipt", env.receipt], ["--plan-sha256", "0"], ["--plan-sha256", "0", "--receipt", v]):
        with pytest.raises(SystemExit):
            env.run("--values", v, "--source", "a", "--apply", *extra)
    assert env.dump() == ROWS


def test_another_plan_than_the_reviewed_one_is_refused(env, capsys):
    env.run("--values", env.values(("a:1", "unit", "u")), "--source", "a")
    sha = capsys.readouterr().out.split("plan sha256: ")[1].split()[0]
    for other in (("a:1", "unit", "v"), ("a:2", "unit", "u"), ("a:o'b", "unit", "u")):
        w = env.values(other)
        assert env.run("--values", w, "--source", "a", "--plan-sha256", sha, "--receipt", env.receipt, "--apply") == 1
    assert env.dump() == ROWS and not os.path.exists(env.receipt)


def test_a_failed_receipt_writes_nothing(env, monkeypatch):
    def broken(*_a):
        raise OSError("disk full")
    monkeypatch.setattr(T, "_write_receipt", broken)
    with pytest.raises(OSError):
        env.apply("--values", env.values(("a:1", "unit", "u")), "--source", "a")
    assert env.dump() == ROWS


def test_d1_files_change_the_same_cells_and_obey_the_limits(env, tmp_path, monkeypatch):
    monkeypatch.setattr(T, "STMT_BYTES", 125)
    monkeypatch.setattr(T, "MAX_FILE_BYTES", 150)
    v = env.values(("a:1", "unit", "it's"), ("a:2", "unit", "it's"), ("a:o'b", "unit", "it's"), ("a:3", "unit", "n"))
    out = tmp_path / "sql"
    assert env.run("--values", v, "--source", "a", "--d1-sql", str(out)) == 0
    files = sorted(os.listdir(out / "undo"))
    assert len(files) > 1 and sorted(os.listdir(out)) == [*files, "econ-catalog.measure.sql", "undo"]
    measure = (out / "econ-catalog.measure.sql").read_text(encoding="utf-8")
    assert measure.startswith("SELECT COUNT(*) FROM series WHERE (unit IS NULL")
    c = sqlite3.connect(env.path)
    assert c.execute(measure).fetchone()[0] >= 1
    assert "sqlite_autoindex_series_1" in str(c.execute("EXPLAIN QUERY PLAN " + measure).fetchall()), "a seek, not a scan"
    for f in files:
        text = (out / f).read_text(encoding="utf-8")
        assert len(text.encode()) <= 150 and all(len(s) <= 125 for s in text.splitlines())
        c.executescript(text)
    c.close()
    ids = ("a:1", "a:2", "a:o'b", "a:3")
    assert [env.cell(s) for s in ids] == ["it's"] * 3 + ["old unit"]
    c = sqlite3.connect(env.path)
    c.execute("UPDATE series SET unit='later' WHERE series_id='a:2'")
    c.commit()
    for f in files:
        c.executescript((out / "undo" / f).read_text(encoding="utf-8"))
    c.close()
    assert [env.cell(s) for s in ids] == [None, "later", None, "old unit"], "the way back leaves a later value"
    assert env.run("--values", v, "--source", "a", "--d1-sql", str(out)) == 1, "never into a folder with old files"


def test_the_noaa_rule_and_its_shard(env, tmp_path, capsys):
    out = tmp_path / "sql"
    assert env.run("--rule", "noaa", "--d1-sql", str(out)) == 0
    assert "'ZZZZ': 1" in capsys.readouterr().out, "a code without a unit is counted, not guessed"
    assert {f.rsplit(".", 2)[0] for f in os.listdir(out) if f != "undo"} == {"econ-catalog-climate"}
    assert env.apply("--rule", "noaa") == 0
    assert (env.cell("noaa:gsom:S1:TMAX"), env.cell("noaa:gsoy:S1:DYXT"), env.cell("noaa:gsoy:S1:ZZZZ")) == (
        "degrees Celsius", "date (YYYYMMDD)", None)


def test_every_labelled_noaa_code_has_a_unit():
    codes = [*E.ELEMENTS, *(f"FZF{k}" for k in range(10)), "MX01", "LN87"]
    assert [c for c in codes if E.unit_for(c) is None] == []
    assert set(E.UNITS) == set(E.ELEMENTS), "a unit for a code without a label is a spelling error"
    assert sum(len(v.split()) for v in E._UNIT_CODES.values()) == len(E.UNITS), "no code under two units"
    assert [E.unit_for(c) for c in ("ZZZZ", "", "MXAB", "FZFX")] == [None] * 4
    assert (E.unit_for("AWND"), E.unit_for("WDF2"), E.unit_for("HTDD"), E.unit_for("FZF3")) == (
        "meters per second", "degrees (compass direction)", "Celsius degree days", "degrees Celsius")


def test_catalog_noaa_writes_the_unit_and_does_not_empty_it_again(tmp_path, monkeypatch):
    """catalog_noaa.py replaces whole rows: without the unit there, its next run would undo the fill."""
    duckdb = pytest.importorskip("duckdb")
    import catalog_noaa as cn
    d = tmp_path / "data" / "clean_full" / "noaa"
    d.mkdir(parents=True)
    duckdb.connect().execute(f"""COPY (SELECT 'gsom:S1:TMAX' series_key, 'S1' station, 'TMAX' element, 'Park' "name", 'M' frequency,
        '1900-01-31' "start", '2025-12-31' "end", 'US' country_code, 1.0 latitude, 2.0 longitude, 3.0 elevation)
        TO '{(d / "gsom__US__series.parquet").as_posix()}' (FORMAT parquet)""")
    db = tmp_path / "c.db"
    c = sqlite3.connect(db)
    c.executescript("""CREATE TABLE license (license_id TEXT, name TEXT, reservable INTEGER);
        INSERT INTO license VALUES ('us-public-domain', 'x', 1);
        CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, frequency TEXT, unit TEXT, geography TEXT,
          category TEXT, license_id TEXT, start_date TEXT, end_date TEXT, last_updated TEXT, metadata TEXT);
        INSERT INTO series (series_id, source_id, unit) VALUES ('noaa:gsom:S1:TMAX', 'noaa', 'degrees Celsius');""")
    c.close()
    monkeypatch.setattr(cn, "ROOT", str(tmp_path))
    monkeypatch.setattr(cn, "countries", lambda: {"US": "United States"})
    monkeypatch.setattr(cn.catalog_path, "connect", lambda **_k: sqlite3.connect(db))
    monkeypatch.setattr(sys, "argv", ["catalog_noaa.py", "--apply"])
    assert cn.main() == 0
    c = sqlite3.connect(db)
    assert c.execute("SELECT unit, geography FROM series").fetchall() == [("degrees Celsius", "United States")]
    c.close()
