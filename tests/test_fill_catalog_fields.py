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
    assert env.run("--undo", env.receipt, "--apply") == 0 and env.dump() == ROWS, "a second undo changes nothing"


def test_a_wrong_value_is_replaced_only_when_the_list_names_it(env, tmp_path, capsys):
    v = tmp_path / "w.tsv"
    head = "series_id\tfield\tvalue\told\n"
    v.write_text(head + "a:3\tunit\tnew unit\tother\na:1\tunit\tu\t\n", encoding="utf-8")
    assert env.apply("--values", str(v), "--source", "a") == 0 and env.cell("a:3") == "old unit", "another value than the list says"
    assert env.run("--undo", env.receipt, "--apply") == 0
    os.remove(env.receipt)
    v.write_text(head + "a:3\tunit\tnew unit\told unit\na:1\tunit\tu\told unit\n", encoding="utf-8")
    assert env.apply("--values", str(v), "--source", "a") == 0
    assert (env.cell("a:3"), env.cell("a:1")) == ("new unit", "u")
    assert env.run("--values", str(v), "--source", "a") == 0 and "cells to fill: 0; already have this value: 2" in capsys.readouterr().out
    assert env.run("--undo", env.receipt, "--apply") == 0 and env.dump() == ROWS


def test_d1_replaces_a_named_value(env, d1, tmp_path):
    v = tmp_path / "w.tsv"
    v.write_text("series_id\tfield\tvalue\told\na:3\tunit\tnew unit\told unit\n", encoding="utf-8")
    os.remove(env.receipt)
    assert env.apply("--values", str(v), "--source", "a") == 0
    sha = T.plan_sha256([(*x, None) for x in T.read_receipt(env.receipt)])
    assert T.main(["--d1", "apply", "--of", env.receipt, "--plan-sha256", sha, "--receipt", d1.undo]) == 0
    assert [x[4] for x in d1.dump() if x[0] == "a:3"] == ["new unit"]
    assert T.main(["--d1", "undo", "--of", d1.undo]) == 0 and d1.dump() == ROWS


@pytest.mark.parametrize("theirs", ["u", "theirs"])
def test_a_cell_changed_by_another_writer_between_two_batches_stops_the_run(env, monkeypatch, capsys, theirs):
    """Each batch is its own transaction. "u" is the value we wanted too: the cell is not ours, so it may not be undone as ours."""
    monkeypatch.setattr(T, "BATCH", 1)

    def other_writer(_s):
        c = sqlite3.connect(env.path, timeout=1)
        c.execute("UPDATE series SET unit=? WHERE series_id='a:2'", (theirs,))
        c.commit()                                      # possible only if we hold no lock between the batches
        c.close()
    monkeypatch.setattr(T.time, "sleep", other_writer)
    v = env.values(("a:1", "unit", "u"), ("a:2", "unit", "u"), ("a:o'b", "unit", "u"))
    assert env.apply("--values", v, "--source", "a") == 1
    assert "STOPPED: 1 of 3 cells are written" in capsys.readouterr().out
    assert [env.cell(s) for s in ("a:1", "a:2", "a:o'b")] == ["u", theirs, None]


def test_batches_fill_everything_and_a_part_run_can_be_undone(env, monkeypatch):
    monkeypatch.setattr(T, "BATCH", 2)
    monkeypatch.setattr(T, "PAUSE", 0)
    v = env.values(("a:1", "unit", "u"), ("a:2", "unit", "u"), ("a:o'b", "unit", "u"))
    assert env.apply("--values", v, "--source", "a") == 0
    assert [env.cell(s) for s in ("a:1", "a:2", "a:o'b")] == ["u"] * 3
    c = sqlite3.connect(env.path)
    c.execute("UPDATE series SET unit='  ' WHERE series_id='a:2'")          # as if its batch had never run
    c.commit()
    c.close()
    assert env.run("--undo", env.receipt, "--apply") == 0 and env.dump() == ROWS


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


def test_the_way_back_reads_every_cell_of_a_long_receipt():
    con = sqlite3.connect(":memory:", isolation_level=None)
    con.executescript(SCHEMA)
    con.executemany("INSERT INTO series VALUES (?,'a','t',NULL,?,'X','open')", [(f"a:{i}", "u" if i % 3 else None) for i in range(1100)])
    receipt = [(f"a:{i}", "unit", None, "u") for i in range(1100)]
    out, back = T.still_filled(con, receipt)
    assert back == 367 and sorted(out) == sorted((f"a:{i}", "unit", "u", None) for i in range(1100) if i % 3)
    con.execute("DELETE FROM series WHERE series_id='a:999'")
    with pytest.raises(T.Refused, match="no row"):
        T.still_filled(con, receipt)


class D1:
    """A stand-in for D1: core.d1_remote.run_json on a file, with a count of the rows read by the plan of SQLite."""

    def __init__(self, env, monkeypatch, path):
        self.con, self.sent, self.fault, self.dbs = sqlite3.connect(path, isolation_level=None), [], None, set()
        self.con.executescript(SCHEMA)
        self.con.executemany("INSERT INTO series VALUES (?,?,?,?,?,?,?)", ROWS)
        monkeypatch.setattr(T.d1_remote, "run_json", self)
        monkeypatch.setattr(T, "PAUSE", 0)

    def __call__(self, db, sql):
        self.dbs.add(db)
        self.sent.append(sql)
        out, parts = [], sql.split("; ")
        for s in parts:
            assert "sqlite_autoindex_series_1" in str(self.con.execute("EXPLAIN QUERY PLAN " + s).fetchall()), "a seek, not a scan"
            if s.startswith("UPDATE") and self.fault == "lost":
                out.append({"results": [], "meta": {"changes": 0, "rows_read": 1}})
                continue
            c = self.con.execute(s)
            got = [dict(zip(("series_id", "v"), x)) for x in c.fetchall()]
            out.append({"results": got, "meta": {"rows_read": 10**6 if self.fault == "scan" else 0 if self.fault == "none" else 1,
                                                 "changes": max(c.rowcount, 0), "rows_written": max(c.rowcount, 0)}})
        return out

    def dump(self):
        return self.con.execute("SELECT * FROM series ORDER BY rowid").fetchall()


@pytest.fixture
def d1(env, tmp_path, monkeypatch):
    d = D1(env, monkeypatch, tmp_path / "d1.db")
    v = env.values(("a:1", "unit", "it's, a"), ("a:2", "unit", "it's, a"), ("a:o'b", "unit", "x"), ("a:2", "frequency", "A"))
    assert env.apply("--values", v, "--source", "a") == 0
    d.sha = T.plan_sha256([(*x, None) for x in T.read_receipt(env.receipt)])
    d.undo = str(tmp_path / "d1_undo.tsv")
    monkeypatch.setattr(T.catalog_path, "catalog_path", lambda: env.path)
    d.args = ("--of", env.receipt, "--plan-sha256", d.sha)
    return d


def test_d1_gets_the_cells_of_the_local_receipt_and_goes_back(env, d1, monkeypatch, capsys):
    monkeypatch.setattr(T, "SQL_CHARS", 210)
    assert T.main(["--d1", "probe", *d1.args]) == 0 and T.main(["--d1", "verify", *d1.args]) == 0 and d1.dump() == ROWS, "reads only"
    assert T.main(["--d1", "apply", *d1.args, "--receipt", d1.undo]) == 0
    assert d1.dump() == env.dump() != ROWS and d1.dbs == {"econ-catalog"}
    assert "'changes': 4" in capsys.readouterr().out and len(T.d1_blocks(T.read_receipt(env.receipt))) >= 3
    n = len(d1.sent)
    assert T.main(["--d1", "apply", *d1.args, "--receipt", d1.undo + "2"]) == 0, "a second start"
    assert not any("UPDATE" in s for s in d1.sent[n:]) and not os.path.exists(d1.undo + "2")
    assert T.main(["--d1", "undo", "--of", d1.undo]) == 0
    assert d1.dump() == ROWS, "blank text comes back as it was"


def test_d1_gets_nothing_before_the_local_fill_is_complete(env, d1, capsys):
    c = sqlite3.connect(env.path)
    c.execute("UPDATE series SET unit=NULL WHERE series_id='a:1'")
    c.commit()
    c.close()
    assert T.main(["--d1", "apply", *d1.args, "--receipt", d1.undo]) == 1
    assert "not complete: 1 of 4" in capsys.readouterr().out and d1.sent == [] and not os.path.exists(d1.undo)


def test_d1_undo_after_a_run_that_died_in_its_receipt(env, d1, capsys):
    assert T.main(["--d1", "apply", *d1.args, "--receipt", d1.undo]) == 0
    with open(d1.undo, "a", encoding="utf-8", newline="") as fh:
        fh.write("a:99\tunit\tN")
    assert T.main(["--d1", "verify", "--of", d1.undo, "--plan-sha256", "0" * 64]) == 1 and "not a whole receipt" in capsys.readouterr().out
    assert T.main(["--d1", "undo", "--of", d1.undo]) == 0 and "is left out" in capsys.readouterr().out
    assert d1.dump() == ROWS


def test_d1_blocks_fit_the_command_line_and_hold_every_cell(monkeypatch):
    monkeypatch.setattr(T, "SQL_CHARS", 900)
    rows = [(f"{s}:{i:03d}'", f, w, f"unit {i % 7}") for s in ("noaa", "a") for f in T.FIELDS for w in (None, " ") for i in range(40)]
    blocks = T.d1_blocks(rows)
    assert sorted(map(str, ((s, f, w, t) for _db, f, bl in blocks for s, w, t in bl))) == sorted(map(str, rows))
    for db, f, bl in blocks:
        assert {s.split(":")[0] for s, _w, _t in bl} == ({"noaa"} if db == "econ-catalog-climate" else {"a"})
        sql = "; ".join([*T.d1_updates(f, bl), "SELECT series_id, frequency AS v FROM series WHERE series_id IN ("
                         + ",".join(T._lit(b[0]) for b in bl) + ")"])
        assert len(sql) <= 900


@pytest.mark.parametrize("fault", ["scan", "none", "lost", "another", "missing"])
def test_d1_stops(env, d1, fault, capsys):
    if fault == "another":
        d1.con.execute("UPDATE series SET unit='theirs' WHERE series_id='a:2'")
    elif fault == "missing":
        d1.con.execute("DELETE FROM series WHERE series_id='a:2'")
    else:
        d1.fault = fault
    before = d1.dump()
    assert T.main(["--d1", "apply", *d1.args, "--receipt", d1.undo]) == 1 and "REFUSED" in capsys.readouterr().out
    after = d1.dump()
    assert [r[4] for r in after] == [r[4] for r in before], "no unit is written"
    assert fault in ("another", "missing") or after == before


def test_d1_undo_leaves_nothing_of_another_writer_and_another_plan_is_refused(env, d1):
    assert T.main(["--d1", "apply", "--of", env.receipt, "--plan-sha256", "0" * 64, "--receipt", d1.undo]) == 1 and d1.dump() == ROWS
    assert T.main(["--d1", "apply", *d1.args, "--receipt", d1.undo]) == 0
    d1.con.execute("UPDATE series SET unit='later' WHERE series_id='a:1'")
    before = d1.dump()
    assert T.main(["--d1", "undo", "--of", d1.undo]) == 1
    assert [r for r in d1.dump() if r[0] == "a:1"] == [r for r in before if r[0] == "a:1"]


@pytest.mark.parametrize("args", [["--d1", "apply"], ["--d1", "apply", "--of", "x", "--plan-sha256", "0"], ["--of", "x"],
                                  ["--d1", "apply", "--of", "x", "--plan-sha256", "0", "--receipt", "x.gz"]])
def test_d1_needs_its_arguments(args):
    with pytest.raises(SystemExit):
        T.main(args)


def test_the_noaa_rule(env, capsys):
    assert env.run("--rule", "noaa") == 0
    assert "'ZZZZ': 1" in capsys.readouterr().out, "a code without a unit is counted, not guessed"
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
