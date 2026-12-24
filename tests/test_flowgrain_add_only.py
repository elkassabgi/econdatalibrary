"""catalog_pxweb_flowgrain.py --add-only: a table without a row gets one; no old row is written, and a wrong number writes nothing."""
import datetime as dt
import hashlib
import importlib.util
import json
import os
import sqlite3
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OLD = [("cso:CSO:A1", "cso", "A title repaired by hand", "A", "EUR", "Ireland", "c", "cc-by-4.0", "2001-12-31", "2002-12-31", "x", '{"k": 1}'),
       ("cso:CSO:GONE", "cso", "Not in the store", None, None, None, None, "cc-by-4.0", "2001-12-31", "2002-12-31", None, "{}"),
       ("ssb:N:1", "ssb", "Another source", None, None, None, None, "x", None, None, None, "{}")]
NEW = {"cso:CSO:B1", "cso:CSO:B2", "cso:CSO:T"}


@pytest.fixture
def env(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("flowgrain_under_test", os.path.join(ROOT, "tools", "catalog_pxweb_flowgrain.py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    store = tmp_path / "clean_full" / "cso"
    store.mkdir(parents=True)
    keys = ["CSO:A1:STATISTIC=A1:C=1", "CSO:B1:STATISTIC=B1:C=1", "CSO:B1:STATISTIC=B1:C=2", "CSO:B2:STATISTIC=B2:C=1", "CSO:T", "CSO:OLD:STATISTIC=O"]
    days = [dt.date(2001, 12, 31), dt.date(2010, 12, 31), dt.date(2012, 12, 31), dt.date(2020, 12, 31), dt.date(2021, 12, 31), dt.date(1000, 1, 1)]
    pq.write_table(pa.table({"series_key": keys, "obs_date": pa.array(days, pa.date32()), "value": [1.0] * 6}), store / "1_x.parquet")
    (store / "_catalog.json").write_text(json.dumps([{"MtrCode": "A1", "MtrTitle": "The publisher's title"}, {"MtrCode": "B1", "MtrTitle": "B one"},
                                                    {"MtrCode": "B2", "MtrTitle": "B two"}, {"MtrCode": "T", "MtrTitle": "Only time"}]))
    db = str(tmp_path / "c.db")
    c = sqlite3.connect(db)
    c.execute("CREATE TABLE source(source_id TEXT PRIMARY KEY, license_id TEXT)")
    c.executemany("INSERT INTO source VALUES (?,?)", [("cso", "cc-by-4.0"), ("ssb", "x")])
    c.execute("CREATE TABLE series(series_id TEXT PRIMARY KEY, " + ", ".join(f"{x} TEXT" for x in m.COLS[1:]) + ")")
    c.executemany(f"INSERT INTO series VALUES ({','.join('?' * 12)})", OLD)
    c.execute("CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title, geography)")
    c.execute("INSERT INTO series_fts SELECT series_id, title, geography FROM series")
    c.execute("INSERT INTO series_fts VALUES ('cso:CSO:B2', 'a search row that was left behind', NULL)")
    c.commit()
    c.close()
    monkeypatch.setattr(m, "DATA", str(tmp_path / "clean_full"))
    monkeypatch.setattr(m.catalog_path, "connect", lambda write=False, timeout=0: sqlite3.connect(db if write else f"file:{db}?mode=ro", uri=not write))
    m.db, m.tmp = db, tmp_path

    def run(*a):
        if "--add-only" in a and "--dry-run" not in a and "--report" not in a:
            a += ("--report", str(tmp_path / "w"))
        monkeypatch.setattr(sys, "argv", ["x", "--source", "cso", *a])
        m.main()
    m.run = run
    return m


def read(m):
    c = sqlite3.connect(m.db)
    try:
        return (sorted(c.execute("SELECT * FROM series"), key=str), sorted(c.execute("SELECT series_id, title, geography FROM series_fts"), key=str))
    finally:
        c.close()


def test_only_new_rows_are_written_and_they_can_be_found(env, capsys):
    env.run("--add-only", "--expect", "3")
    series, fts = read(env)
    assert set(OLD) <= set(series) and {r[0] for r in series} - {r[0] for r in OLD} == NEW, "OLD:... starts in the year 1000: no row"
    b1 = next(r for r in series if r[0] == "cso:CSO:B1")
    assert (b1[1], b1[2], b1[7], b1[8], b1[9]) == ("cso", "B one", "cc-by-4.0", "2010-12-31", "2012-12-31")
    assert sorted(r[0] for r in fts) == sorted(r[0] for r in series), "one search row for each row, also where an old one was left"
    assert "2 rows before, 5 after" in capsys.readouterr().out
    env.run("--add-only", "--expect", "0")
    assert read(env) == (series, fts), "the same command again finds nothing new"


@pytest.mark.parametrize("args", [(), ("--expect", "2"), ("--expect", "4")])
def test_another_number_than_the_reviewed_one_writes_nothing(env, args):
    was = read(env)
    with pytest.raises(SystemExit, match="expect"):
        env.run("--add-only", *args)
    assert read(env) == was


def test_leave_out(env):
    p = env.tmp / "out.txt"
    p.write_text("cso:CSO:B2\n\n")
    env.run("--add-only", "--leave-out", str(p), "--expect", "2")
    assert "cso:CSO:B2" not in {r[0] for r in read(env)[0]}


@pytest.mark.parametrize("line", ["cso:CSO:A1", "B2", "cso:CSO:NONE"])
def test_a_leave_out_line_that_fits_no_new_table_is_refused(env, line):
    p, was = env.tmp / "out.txt", read(env)
    p.write_text(line + "\n")
    with pytest.raises(SystemExit, match="leave-out"):
        env.run("--add-only", "--leave-out", str(p), "--expect", "3")
    assert read(env) == was


def test_the_dry_run_writes_nothing_and_names_what_a_full_run_does_to_old_rows(env, capsys):
    was, rep = read(env), env.tmp / "rep"
    env.run("--add-only", "--dry-run", "--report", str(rep))
    out = capsys.readouterr().out
    assert read(env) == was and "3 new; a full run would change 1 old row(s) and take 1 away" in out and "3 new row(s)" in out
    old = [x.split("\t") for x in (rep / "cso_old.tsv").read_text(encoding="utf-8").splitlines()[1:]]
    assert {r[1] for r in old if r[0] == "cso:CSO:A1"} == {"title", "frequency", "unit", "geography", "category", "end_date", "last_updated", "metadata"}
    assert [r[0] for r in old if r[1] == "the row goes away"] == ["cso:CSO:GONE"]
    assert {x.split("\t")[0] for x in (rep / "cso_new.tsv").read_text(encoding="utf-8").splitlines()[1:]} == NEW


def test_a_fault_in_the_search_takes_the_rows_back(env, monkeypatch):
    c = sqlite3.connect(env.db)
    c.execute("DROP TABLE series_fts")
    c.execute("CREATE TABLE series_fts(series_id TEXT, title TEXT NOT NULL, geography TEXT NOT NULL)")
    c.commit()
    c.close()
    was = read(env)
    with pytest.raises(sqlite3.IntegrityError):
        env.run("--add-only", "--expect", "3")
    assert read(env) == was


def test_rows_that_the_search_does_not_have_are_counted_and_taken_back(env):
    c = sqlite3.connect(env.db)
    c.execute("DROP TABLE series_fts")
    c.execute("CREATE TABLE series_fts(series_id TEXT, title TEXT, geography TEXT)")
    c.execute("CREATE TRIGGER lost AFTER INSERT ON series_fts WHEN new.series_id = 'cso:CSO:B1' BEGIN "
              "DELETE FROM series_fts WHERE series_id = new.series_id; END")
    c.commit()
    c.close()
    was = read(env)
    with pytest.raises(SystemExit, match="NOTHING WRITTEN.*3 new, 2 in the search"):
        env.run("--add-only", "--expect", "3")
    assert read(env) == was


def test_a_new_row_needs_the_title_of_the_publisher(env):
    (env.tmp / "clean_full" / "cso" / "_catalog.json").write_text(json.dumps([{"MtrCode": "B1", "MtrTitle": "B one"}, {"MtrCode": "T", "MtrTitle": "Only time"}]))
    was, p = read(env), env.tmp / "titles.tsv"
    with pytest.raises(SystemExit, match="1 new row.* without a title"):
        env.run("--add-only", "--expect", "3")
    assert read(env) == was
    p.write_text("cso:CSO:B2\tFrom the publisher's list\ncso:CSO:B1\tB one 2010-2026\ncso:CSO:A1\tnot used\n")
    env.run("--add-only", "--expect", "3", "--titles", str(p))
    t = {r[0]: r[2] for r in read(env)[0]}
    assert (t["cso:CSO:B2"], t["cso:CSO:B1"], t["cso:CSO:A1"]) == ("From the publisher's list", "B one 2010-2026", OLD[0][2]), "the file wins for a new row, never for an old one"
    assert ("cso:CSO:B2", "From the publisher's list", None) in read(env)[1]


def test_a_source_without_a_licence_is_refused(env):
    c = sqlite3.connect(env.db)
    c.execute("UPDATE source SET license_id = NULL WHERE source_id = 'cso'")
    c.commit()
    c.close()
    was = read(env)
    with pytest.raises(SystemExit, match="licence"):
        env.run("--add-only", "--expect", "3")
    assert read(env) == was


@pytest.mark.parametrize("args", [("--add-only", "--source", "ssb"), ("--dry-run", "--expect", "3"), ("--dry-run", "--leave-out", "x"), ("--dry-run", "--titles", "x")])
def test_wrong_use(env, args):
    was = read(env)
    with pytest.raises(SystemExit) as e:
        env.run(*args)
    assert e.value.code == 2 and read(env) == was


@pytest.mark.parametrize("away,change,ok", [("1", "1", True), ("0", "1", False), ("2", "1", False), ("1", "0", False), ("1", "2", False), ("0", "0", False)])
def test_a_normal_run_needs_the_two_exact_numbers(env, away, change, ok, capsys):
    was = read(env)
    env.run("--dry-run", "--report", str(env.tmp / "rep"))
    sha = hashlib.sha256((env.tmp / "rep" / "cso_old.tsv").read_bytes()).hexdigest()
    assert f"--old-list {sha}" in capsys.readouterr().out
    if ok:
        with pytest.raises(SystemExit, match="not the rows of --old-list"):
            env.run("--take-away", away, "--change", change, "--old-list", "0" * 64)
        assert read(env) == was
        env.run("--take-away", away, "--change", change, "--old-list", sha)
        now = read(env)
        assert "cso:CSO:GONE" not in {r[0] for r in now[0]} and len(now[0]) == len(now[1]) == 2
        assert "3 new table(s) get no row in this run" in capsys.readouterr().out
        assert next(r[2] for r in now[0] if r[0] == "cso:CSO:A1") == "The publisher's title"
    else:
        with pytest.raises(SystemExit, match="nothing is written: cso: 1 old row.* go away, for example cso:CSO:GONE, and 1 would change"):
            env.run("--take-away", away, "--change", change, "--old-list", sha)
        assert read(env) == was


@pytest.mark.parametrize("args", [(), ("--take-away", "1", "--old-list", "x"), ("--change", "1", "--old-list", "x"), ("--take-away", "1", "--change", "1"), ("--report", "x")])
def test_without_the_numbers_the_tool_is_a_dry_run_only(env, args, capsys):
    was = read(env)
    with pytest.raises(SystemExit) as e:
        env.run(*args)
    assert e.value.code == 2 and "dry run only" in capsys.readouterr().err and read(env) == was


@pytest.mark.parametrize("src", [[], ["--source", "ssb"], ["--source", "hagstofa"], ["--source", "ssb", "--source", "cso", "--take-away", "0", "--change", "0", "--old-list", "x"]])
def test_this_is_so_for_each_source_and_for_all_at_once(env, monkeypatch, src):
    was = read(env)
    monkeypatch.setattr(sys, "argv", ["x", *src])
    with pytest.raises(SystemExit) as e:
        env.main()
    assert e.value.code == 2 and read(env) == was


@pytest.fixture
def added(env):
    (env.tmp / "clean_full" / "cso" / "_catalog.json").write_text(json.dumps([{"MtrCode": "B1", "MtrTitle": "B one"}]))
    (env.tmp / "titles.tsv").write_text("cso:CSO:T\tFrom the publisher\n")
    (env.tmp / "left.txt").write_text("cso:CSO:B2\n")
    env.run("--add-only", "--expect", "2", "--report", str(env.tmp / "rep"), "--titles", str(env.tmp / "titles.tsv"), "--leave-out", str(env.tmp / "left.txt"))
    env.out = env.tmp / "take_out.txt"
    env.written = next((env.tmp / "rep").glob("cso_written_*.tsv"))
    env.take = ("--take-out", str(env.out), "--added", str(env.written))
    return env


def test_the_list_of_the_added_rows_is_the_list_after_leave_out_and_titles(added):
    x = added.written.read_text(encoding="utf-8").splitlines()
    assert x == ["series_id\tstart_date\tend_date\ttitle", "cso:CSO:B1\t2010-12-31\t2012-12-31\tB one", "cso:CSO:T\t2021-12-31\t2021-12-31\tFrom the publisher"]


def test_the_same_command_again_keeps_the_list_whole(added):
    was = added.written.read_bytes()
    with pytest.raises(SystemExit, match="--expect is 2, but 0"):
        added.run("--add-only", "--expect", "2", "--report", str(added.tmp / "rep"), "--leave-out", str(added.tmp / "left.txt"))
    added.run("--add-only", "--expect", "0", "--report", str(added.tmp / "rep"), "--leave-out", str(added.tmp / "left.txt"))
    assert added.written.read_bytes() == was and [p.name for p in (added.tmp / "rep").iterdir()] == [added.written.name]


def test_the_dry_run_writes_the_list_that_is_reviewed_and_it_is_the_one_of_the_rows(added):
    added.out.write_text("cso:CSO:B1\ncso:CSO:T\n")
    added.run(*added.take, "--expect", "2")
    added.run("--add-only", "--dry-run", "--report", str(added.tmp / "dry"), "--titles", str(added.tmp / "titles.tsv"), "--leave-out", str(added.tmp / "left.txt"))
    assert (added.tmp / "dry" / "cso_added.tsv").read_bytes() == added.written.read_bytes()


def test_no_list_no_rows(env, monkeypatch):
    was = read(env)

    def full(*_a, **_k):
        raise OSError("the disk is full")
    monkeypatch.setattr(env, "write_rows", full)
    with pytest.raises(OSError):
        env.run("--add-only", "--expect", "3")
    assert read(env) == was


def test_an_old_row_that_changes_takes_all_back(env):
    c = sqlite3.connect(env.db)
    c.execute("CREATE TRIGGER harm AFTER INSERT ON series BEGIN UPDATE series SET unit = 'x' WHERE series_id = 'cso:CSO:A1'; END")
    c.commit()
    c.close()
    was = read(env)
    with pytest.raises(SystemExit, match="an old row is not as it was"):
        env.run("--add-only", "--expect", "3")
    assert read(env) == was


def test_another_writer_cannot_come_between(env, monkeypatch):
    real = env.compare

    def compare(conn, src, rows):
        c = sqlite3.connect(env.db, timeout=0)
        try:
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                c.execute("BEGIN IMMEDIATE")
        finally:
            c.close()
        return real(conn, src, rows)
    monkeypatch.setattr(env, "compare", compare)
    env.run("--add-only", "--expect", "3")


def test_take_out(added):
    was = read(added)
    added.out.write_text("cso:CSO:B1\ncso:CSO:T\n")
    added.run(*added.take, "--dry-run")
    for n in ((), ("--expect", "1")):
        with pytest.raises(SystemExit, match="--expect"):
            added.run(*added.take, *n)
    assert read(added) == was
    added.run(*added.take, "--expect", "2")
    assert read(added) == tuple([r for r in x if r[0] not in ("cso:CSO:B1", "cso:CSO:T")] for x in was)


@pytest.mark.parametrize("case", ["old row", "unknown", "changed later", "search row lost"])
def test_take_out_takes_no_other_row(added, case):
    added.out.write_text({"old row": "cso:CSO:A1", "unknown": "cso:CSO:B2"}.get(case, "cso:CSO:B1") + "\ncso:CSO:T\n")
    c = sqlite3.connect(added.db)
    if case == "changed later":
        c.execute("UPDATE series SET end_date = '2030-12-31' WHERE series_id = 'cso:CSO:B1'")
    if case == "search row lost":
        c.execute("DELETE FROM series_fts WHERE series_id = 'cso:CSO:B1'")
    c.commit()
    c.close()
    was = read(added)
    with pytest.raises(SystemExit, match="NOTHING WRITTEN" if case == "search row lost" else "refused: 1 id"):
        added.run(*added.take, "--expect", "2")
    assert read(added) == was


@pytest.mark.parametrize("args", [("--add-only", "--change", "1"), ("--dry-run", "--add-only", "--old-list", "x"), ("--source", "ssb", "--take-away", "1"), ("--take-out", "x"), ("--added", "x"),
                                  ("--take-out", "x", "--added", "x", "--add-only")])
def test_wrong_use_of_the_numbers(env, args):
    was = read(env)
    with pytest.raises(SystemExit) as e:
        env.run(*args)
    assert e.value.code == 2 and read(env) == was


def test_a_run_that_writes_needs_a_place_for_its_list(env, monkeypatch):
    was = read(env)
    monkeypatch.setattr(sys, "argv", ["x", "--source", "cso", "--add-only", "--expect", "3"])
    with pytest.raises(SystemExit) as e:
        env.main()
    assert e.value.code == 2 and read(env) == was


def test_only_these_new_tables_get_a_row_and_the_others_are_named_in_the_report(env):
    f = env.tmp / "only.txt"
    f.write_text("cso:CSO:B2\n")
    env.run("--add-only", "--dry-run", "--only", str(f), "--report", str(env.tmp / "o"))
    assert [x.split("\t")[0] for x in (env.tmp / "o" / "cso_added.tsv").read_text(encoding="utf-8").splitlines()[1:]] == ["cso:CSO:B2"]
    assert len((env.tmp / "o" / "cso_new.tsv").read_text(encoding="utf-8").splitlines()) == 4
    env.run("--add-only", "--expect", "1", "--only", str(f))
    c = sqlite3.connect(env.db)
    try:
        assert [r[0] for r in c.execute("SELECT series_id FROM series WHERE series_id IN ('cso:CSO:B1', 'cso:CSO:B2', 'cso:CSO:T')")] == ["cso:CSO:B2"]
    finally:
        c.close()


@pytest.mark.parametrize("ids", ["", "cso:CSO:B2\ncso:CSO:NOPE\n", "cso:CSO:A1\n"])
def test_only_refuses_what_is_not_a_new_table(env, ids):
    was = read(env)
    (env.tmp / "only.txt").write_text(ids)
    with pytest.raises(SystemExit, match="of --only are not new tables"):
        env.run("--add-only", "--expect", "1", "--only", str(env.tmp / "only.txt"))
    assert read(env) == was


@pytest.mark.parametrize("a", [("--dry-run", "--only", "x"), ("--add-only", "--dry-run", "--only", "x", "--leave-out", "y")])
def test_only_belongs_to_add_only_and_not_to_leave_out(env, a):
    with pytest.raises(SystemExit) as e:
        env.run(*a)
    assert e.value.code == 2


def test_a_title_of_the_file_wins_where_two_folders_have_the_same_last_part(env):
    d = env.tmp / "clean_full" / "cso"
    pq.write_table(pa.table({"series_key": ["one:SAME:S=1", "two:SAME:S=1"], "obs_date": pa.array([dt.date(2020, 12, 31)] * 2, pa.date32()), "value": [1.0, 2.0]}), d / "9_same.parquet")
    cat = json.loads((d / "_catalog.json").read_text())
    (d / "_catalog.json").write_text(json.dumps([*cat, {"id": "one/SAME", "text": "Newspapers"}, {"id": "two/SAME", "text": "Magazines"}]))
    (env.tmp / "t.tsv").write_text("cso:two:SAME\tMagazines\n")
    env.run("--add-only", "--dry-run", "--titles", str(env.tmp / "t.tsv"), "--report", str(env.tmp / "o"))
    got = {r[0]: r[3] for r in (x.split("\t") for x in (env.tmp / "o" / "cso_added.tsv").read_text(encoding="utf-8").splitlines())}
    assert (got["cso:one:SAME"], got["cso:two:SAME"]) == ("Newspapers", "Magazines")


def test_a_title_of_the_file_stays_when_the_list_does_not_have_the_table(env):
    """A later full run takes the title of the row, where the publisher's list has no table at this address."""
    p = env.tmp / "clean_full" / "cso" / "_catalog.json"
    p.write_text(json.dumps([x for x in json.loads(p.read_text()) if x["MtrCode"] != "T"]))
    (env.tmp / "t.tsv").write_text("cso:CSO:T\tFrom the publisher\n")
    env.run("--add-only", "--expect", "3", "--titles", str(env.tmp / "t.tsv"))
    env.run("--dry-run", "--report", str(env.tmp / "o"))
    changed = {x.split("\t")[0] for x in (env.tmp / "o" / "cso_old.tsv").read_text(encoding="utf-8").splitlines()[1:]}
    assert changed == {"cso:CSO:A1", "cso:CSO:GONE"} and "From the publisher" in {r[2] for r in read(env)[0]}


def test_a_dry_run_can_read_a_copy_and_does_not_open_the_live_catalogue(env, monkeypatch, tmp_path):
    live, copy = tmp_path / "live.db", tmp_path / "copy.db"
    copy.write_bytes(open(env.db, "rb").read())
    live.write_bytes(copy.read_bytes())

    def never(**k):
        raise AssertionError("the live catalogue was opened")
    monkeypatch.setattr(env.catalog_path, "connect", never)
    monkeypatch.setattr(env.catalog_path, "catalog_path", lambda: str(live))
    env.run("--dry-run", "--add-only", "--catalogue", str(copy), "--report", str(tmp_path / "o"))
    assert {x.split("\t")[0] for x in (tmp_path / "o" / "cso_added.tsv").read_text(encoding="utf-8").splitlines()[1:]} == NEW
    for bad in (live, tmp_path / "none.db"):
        with pytest.raises(SystemExit, match="is not a file, or it is the live"):
            env.run("--dry-run", "--catalogue", str(bad))


def test_a_copy_is_only_for_a_dry_run(env):
    was = read(env)
    with pytest.raises(SystemExit) as e:
        env.run("--add-only", "--expect", "3", "--catalogue", env.db)
    assert e.value.code == 2 and read(env) == was


def test_a_copy_that_is_not_finished_is_refused(env, tmp_path):
    copy = tmp_path / "copy.db"
    copy.write_bytes(open(env.db, "rb").read())
    for x in ("-wal", "-journal", "-shm"):
        side = tmp_path / ("copy.db" + x)
        side.write_bytes(b"")
        with pytest.raises(SystemExit, match=f"not a finished copy, {x} stands beside it"):
            env.run("--dry-run", "--catalogue", str(copy))
        side.unlink()
    env.run("--dry-run", "--catalogue", str(copy))


def test_the_live_catalogue_of_another_checkout_is_no_copy(env, monkeypatch, tmp_path):
    """Before the switch catalog_path() is the file of this checkout, and the live one is BUILD_PATH."""
    live = tmp_path / "live.db"
    live.write_bytes(open(env.db, "rb").read())
    monkeypatch.setattr(env.catalog_path, "catalog_path", lambda: str(tmp_path / "none.db"))
    monkeypatch.setattr(env.catalog_path, "BUILD_PATH", str(live))
    with pytest.raises(SystemExit, match="it is the live"):
        env.run("--dry-run", "--catalogue", str(live))


def test_a_full_run_with_an_empty_scan_writes_nothing(env, monkeypatch):
    was = read(env)
    monkeypatch.setattr(env, "scan_prefixes", lambda src: {})
    sha = env.old_sha([], sorted(r[0] for r in OLD if r[1] == "cso"))
    with pytest.raises(SystemExit, match="the scan of cso found no table"):
        env.run("--take-away", "2", "--change", "0", "--old-list", sha)
    assert read(env) == was


def test_take_out_for_a_row_without_a_date(env, monkeypatch):
    was = read(env)
    real = env.scan_prefixes
    monkeypatch.setattr(env, "scan_prefixes", lambda src: {**real(src), "CSO:B1": [None, None, 0]})
    env.run("--add-only", "--expect", "3")
    assert next(r[8:10] for r in read(env)[0] if r[0] == "cso:CSO:B1") == (None, None)
    (env.tmp / "ids.txt").write_text("\n".join(NEW))
    env.run("--take-out", str(env.tmp / "ids.txt"), "--added", str(next((env.tmp / "w").glob("cso_written_*.tsv"))), "--expect", "3")
    assert read(env)[0] == was[0]


def test_nobody_writes_between_the_look_and_the_way_out(added, monkeypatch):
    seen = []
    real = added.catalog_path.connect

    class Con:
        def __init__(self, c):
            object.__setattr__(self, "c", c)

        def execute(self, q, *a):
            if q.startswith("SELECT series_id, start_date"):
                seen.append(self.c.in_transaction)
            return self.c.execute(q, *a)

        def __getattr__(self, n):
            return getattr(self.c, n)

        def __setattr__(self, n, v):
            setattr(self.c, n, v)
    monkeypatch.setattr(added.catalog_path, "connect", lambda **k: Con(real(**k)))
    (added.tmp / "one.txt").write_text("cso:CSO:T\n")
    added.run("--take-out", str(added.tmp / "one.txt"), "--added", str(next((added.tmp / "rep").glob("cso_written_*.tsv"))), "--expect", "1")
    assert seen == [True]
