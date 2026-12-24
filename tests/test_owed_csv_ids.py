"""tools/selfhost/owed_csv_ids.py: the list of series with an owed CSV, for `sweep_catalogue_dates.py plan --leave-out`."""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from tools.selfhost import owed_csv_ids as tool  # noqa: E402
from updater.state import StateStore  # noqa: E402

SOO = tool.SOO
CATALOGUE = [("full:b", "full"), ("full:a", "full"), ("full:\u00c1 x", "other_column"), ("byname:1", "full"),
             ("full2:a", "full2"), ("fuller:a", "fuller"), ("zz:not_owed", "zz"), ("gg:secret", "gg"),
             ("cc:closed:1", "cc"), ("cc:open:1", "cc"), ("sec_edgar:X", "sec_edgar"), (f"{SOO}:A", SOO)]


@pytest.fixture
def rig(tmp_path, monkeypatch, capsys):
    db = tmp_path / "copy.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT)")
    con.executemany("INSERT INTO series VALUES (?, ?)", CATALOGUE)
    con.commit()
    con.close()
    monkeypatch.setattr(tool.sweep.gen_denylist, "committed_gate", lambda: {"gg"})
    monkeypatch.setattr(tool.sweep.gen_denylist, "required_carveouts", lambda _src: {"cc": ["closed"]})
    path, out = tmp_path / "state.db", tmp_path / "owed.txt"
    store = StateStore(str(path))                            # the real tables; it stays open, so there is a log beside it

    def owe(retry=(), desktop=(), full=()):
        store.db.executemany("INSERT INTO csv_retry_queue(series_id, source_id) VALUES (?, ?)", retry)
        store.db.executemany("INSERT INTO csv_desktop_owed(series_id, source_id) VALUES (?, ?)", desktop)
        store.db.executemany("INSERT INTO full_rederive_owed(source_id) VALUES (?)", [(s,) for s in full])
        store.db.commit()

    def run(*more):
        assert tool.main(["--out", str(out), "--state", str(path), "--catalog", str(db), *more]) == 0
        r = json.loads((tmp_path / "owed.txt.receipt.json").read_text(encoding="utf-8"))
        return out.read_bytes() if out.exists() else None, r, capsys.readouterr().out
    yield owe, run, tmp_path
    store.close()


def test_the_three_kinds_of_debt_make_one_list(rig):
    owe, run, _tmp = rig
    owe(retry=[("q:2", "q"), ("q:1", "q"), ("full:a", "full"), ("q:not catalogued", "q")],
        desktop=[("q:1", "q"), ("d:1", "d")], full=["full"])
    body, r, said = run()
    want = ["byname:1", "d:1", "full:a", "full:b", "full:\u00c1 x", "q:1", "q:2", "q:not catalogued"]
    assert body == "".join(s + "\n" for s in want).encode("utf-8"), "each id one time, LF, UTF-8, not full2 and not fuller"
    assert (r["ids"], r["sha256"]) == (8, hashlib.sha256(body).hexdigest())
    assert r["sources"] == {"byname": 1, "d": 1, "full": 3, "q": 3}
    assert r["rows"] == {"csv_retry_queue": {"full": 1, "q": 3}, "csv_desktop_owed": {"d": 1, "q": 1},
                         "csv_no_numbers": {}, "full_rederive_owed": {"full": 4}}
    assert r["sha256"] in said and "--leave-out" in said
    assert tool.sweep._ids(r["list"]) == (set(want), r["sha256"]), "`plan` reads this list"


def test_a_series_without_a_published_number_is_in_the_list(rig):
    owe, run, tmp = rig
    owe(retry=[("q:1", "q")])
    con = sqlite3.connect(tmp / "state.db")
    con.executemany("INSERT INTO csv_no_numbers(series_id, source_id, word, told) VALUES (?, ?, ?, ?)",
                    [("n:marked", "n", "withheld", 1), ("n:waits", "n", "not_shown", 0), ("n:number is back", "n", "", 0),
                     ("gg:secret", "gg", "withheld", 1)])
    con.commit()
    con.close()
    body, r, _said = run()
    assert body == b"n:marked\nn:waits\nq:1\n" and r["rows"]["csv_no_numbers"] == {"n": 2}


def test_a_state_from_before_that_table_is_read(rig):
    owe, run, tmp = rig
    owe(retry=[("q:1", "q")])
    con = sqlite3.connect(tmp / "state.db")
    con.execute("DROP TABLE csv_no_numbers")
    con.commit()
    con.close()
    body, r, _said = run()
    assert body == b"q:1\n" and r["rows"]["csv_no_numbers"] == {}


def test_what_the_sweep_never_reads_leaves_no_word(rig):
    owe, run, tmp = rig
    owe(retry=[("gg:secret", "gg"), ("no_colon", "gg"), ("q:1", "gg"), ("gg:2", "q"), ("cc:closed:1", "cc"), ("q:1x", "q")],
        desktop=[("sec_edgar:X", "sec_edgar")], full=["cc", "gg", "sec_edgar"])
    body, r, said = run()
    assert body == b"cc:open:1\nq:1x\n" and r["ids"] == 2
    said += body.decode() + (tmp / "owed.txt.receipt.json").read_text(encoding="utf-8")
    assert not [w for w in ("gg", "secret", "closed", "sec_edgar", "no_colon") if w in said.replace(str(tmp), "")]
    assert r["rows"]["full_rederive_owed"] == {"cc": 1}


@pytest.mark.parametrize("closed_only", (False, True))
def test_no_owed_id_says_run_plan_without_the_option(rig, closed_only):
    owe, run, _tmp = rig
    if closed_only:
        owe(retry=[("gg:secret", "gg")])
    body, r, said = run()
    assert body is None and (r["list"], r["sha256"], r["ids"]) == (None, None, 0)
    assert "WITHOUT --leave-out" in said


def test_an_owed_source_with_no_series_is_said(rig):
    owe, run, _tmp = rig
    owe(full=["empty"])
    _body, r, said = run()
    assert "LOOK: empty" in said and r["rows"]["full_rederive_owed"] == {"empty": 0}


def test_soo_queue_rows_leave_only_with_two_receipts(rig):
    owe, run, tmp = rig
    owe(retry=[(f"{SOO}:A", SOO), ("q:1", "q")])
    fold, csvs, empty = tmp / "fold.json", tmp / "csvs.json", tmp / "empty.json"
    fold.write_text("fold")
    csvs.write_text("csvs")
    empty.write_text(" ")
    for bad, why in (((fold, tmp / "absent"), "cannot be read"), ((fold, empty), "is empty"), ((fold, fold), "two different")):
        with pytest.raises(SystemExit, match=why):
            run("--soo-done", *map(str, bad))
        assert not (tmp / "owed.txt").exists()
    body, r, _said = run("--soo-done", str(fold), str(csvs))
    assert body == b"q:1\n"
    assert r["soo_done"] == {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in (fold, csvs)}


def test_soo_stays_in_the_list_without_receipts(rig):
    owe, run, _tmp = rig
    owe(retry=[(f"{SOO}:A", SOO)])
    body, r, _said = run()
    assert body == f"{SOO}:A\n".encode() and r["soo_done"] is None


@pytest.mark.parametrize("option", (False, True))
def test_soo_in_full_rederive_owed_stops(rig, option):
    owe, run, tmp = rig
    owe(full=[SOO])
    (tmp / "a").write_text("a")
    (tmp / "b").write_text("b")
    with pytest.raises(SystemExit, match="A person looks"):
        run(*(["--soo-done", str(tmp / "a"), str(tmp / "b")] if option else []))
    assert not (tmp / "owed.txt").exists() and not (tmp / "owed.txt.receipt.json").exists()


@pytest.mark.parametrize("sid", ("q", "q:", ":1"))
def test_a_queue_row_that_is_no_public_id_stops(rig, sid):
    owe, run, tmp = rig
    owe(desktop=[(sid, "q")])
    with pytest.raises(SystemExit, match="not a full public id"):
        run()
    assert not (tmp / "owed.txt").exists()


def test_an_id_with_a_line_break_gives_no_receipt(rig):
    owe, run, tmp = rig
    owe(retry=[("q:1\nq:2", "q")])
    with pytest.raises(SystemExit, match="Do not use it"):
        run()
    assert not (tmp / "owed.txt.receipt.json").exists()


@pytest.mark.parametrize("name", ("owed.txt", "owed.txt.receipt.json"))
def test_it_writes_over_nothing(rig, name):
    owe, run, tmp = rig
    owe(retry=[("q:1", "q")])
    (tmp / name).write_text("old")
    with pytest.raises(SystemExit, match="already there"):
        run()
    assert (tmp / name).read_text() == "old"


def test_a_state_that_is_absent_or_has_no_table_is_no_empty_debt(rig, tmp_path):
    _owe, run, tmp = rig
    with pytest.raises(SystemExit, match="no state at"):
        run("--state", str(tmp / "absent.db"))
    assert not (tmp / "absent.db").exists()
    sqlite3.connect(tmp / "bare.db").close()
    with pytest.raises(SystemExit, match="cannot be read"):
        run("--state", str(tmp / "bare.db"))
    assert not (tmp / "owed.txt.receipt.json").exists()


def test_both_files_are_opened_read_only(rig, monkeypatch):
    owe, run, _tmp = rig
    owe(retry=[("q:1", "q")])
    uris, real = [], sqlite3.connect
    monkeypatch.setattr(sqlite3, "connect", lambda p, *a, **k: uris.append(str(p)) or real(p, *a, **k))
    run()
    assert len(uris) == 2 and all(u.endswith("?mode=ro") for u in uris)
