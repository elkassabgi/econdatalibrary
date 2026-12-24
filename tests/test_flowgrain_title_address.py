"""tools/catalog_pxweb_flowgrain.py: a table gets the title of its own address.

A publisher can use the same last part of an id in several folders, so the last part alone does not name a table.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import sqlite3

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load(name):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, "tools", name + ".py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def cat(tmp_path, monkeypatch):
    mod = _load("catalog_pxweb_flowgrain")
    monkeypatch.setattr(mod, "DATA", str(tmp_path))

    def titles(entries):
        (tmp_path / "src").mkdir(exist_ok=True)
        (tmp_path / "src" / "_catalog.json").write_text(json.dumps(entries), encoding="utf-8")
        return mod.build_title_map("src")
    mod.titles = titles
    return mod


ICE = [{"db": "Db", "path": "a/a1/T05301.px", "id": "T05301.px", "text": "First"},
       {"db": "Db", "path": "b/b1/T05301.px", "id": "T05301.px", "text": "Second"},
       {"db": "Db", "path": "a/T05000.px", "id": "T05000.px", "text": "Third"}]


@pytest.mark.parametrize("order", [ICE, ICE[::-1]])
def test_one_last_part_at_two_addresses(cat, order):
    m = cat.titles(order)
    assert cat.title_for(m, "ICE:Db:a:a1:T05301.px") == "First"
    assert cat.title_for(m, "ICE:Db:b:b1:T05301.px") == "Second"


def test_no_title_is_better_than_the_title_of_another_table(cat):
    """One namesake is not enough: the table is gone from its address, and the one other table with this last part is about something else."""
    m = cat.titles(ICE)
    assert cat.title_for(m, "ICE:Db:moved:T05301.px") is None
    assert cat.title_for(m, "ICE:Db:moved:T05000.px") is None
    assert cat.title_for(m, "folder:T05000.px") is None                            # a folder, not our label


def test_the_last_part_decides_only_without_a_folder(cat):
    m = cat.titles([{"path": "al/al03/A1Skog", "id": "A1Skog", "text": "Forest"}, {"id": "B2", "text": "No address"},
                    {"path": "x/C3", "id": "C3", "text": "one"}, {"id": "C3", "text": "two"}])
    assert cat.title_for(m, "SSB:A1Skog") == cat.title_for(m, "A1Skog") == "Forest"
    assert cat.title_for(m, "SSB:other:A1Skog") is None                              # here the key has a folder, and it is another one
    assert cat.title_for(m, "ICE:some:folder:B2") == "No address"
    assert cat.title_for(m, "SSB:C3") is None and cat.title_for(m, "x:C3") == "one"
    assert cat.title_for(m, "y:C3") is None                                          # two titles for one last part


@pytest.mark.parametrize("entry, prefix", [
    ({"path": "AM/AM7001/ArbKraft", "id": "ArbKraft"}, "AM:AM7001:ArbKraft"),         # no database, no first part
    ({"path": "matk/117s.px", "id": "117s.px"}, "matk:117s.px"),
    ({"path": "kesk/KK208.PX", "id": "KK208.PX"}, "EE:kesk:KK208.PX"),
    ({"path": "al/al03/A1Skog", "id": "A1Skog"}, "SSB:A1Skog"),                       # the store has no folder
    ({"id": "FOLK1A"}, "DST:FOLK1A"), ({"id": "FOLK1A"}, "DST:folk1a"),
    ({"MtrTitle": "T", "MtrCode": "AAA01"}, "CSO:AAA01"),
])
def test_each_form_of_a_list(cat, entry, prefix):
    if "MtrTitle" not in entry:
        entry = {"text": "T", **entry}
    m = cat.titles([entry])
    assert cat.title_for(m, prefix) == "T"
    assert cat.title_for(m, prefix + "x") is None


def test_the_title_refresher_asks_for_a_table_whose_last_part_is_two_tables(cat, monkeypatch):
    rt = _load("refresh_pxweb_titles")
    cat.titles(ICE)
    monkeypatch.setattr(cat, "scan_prefixes", lambda src: {
        "ICE:Db:b:b1:T05301.px": None, "ICE:Db:moved:T05301.px": None})
    bare, titled = rt.missing_tables(cat, "src")
    assert bare == [("T05301", "ICE/Db/moved/T05301.px")] and titled == ["T05301"]


def test_the_rows_that_a_run_writes_have_the_title_of_their_address(cat, monkeypatch, tmp_path):
    db = str(tmp_path / "c.db")
    con = sqlite3.connect(db)
    con.executescript("CREATE TABLE source(source_id, license_id); INSERT INTO source VALUES('src', 'l');"
                      "CREATE TABLE series(series_id PRIMARY KEY, source_id, title, frequency, unit, geography, category, license_id,"
                      " start_date, end_date, last_updated, metadata);"
                      "CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title, geography);")
    con.executemany("INSERT INTO series(series_id, source_id, title) VALUES(?, 'src', ?)", [
        ("src:ICE:Db:gone:T05000.px", "My own title"), ("src:ICE:Db:b:b1:T05301.px", "First"), ("src:ICE:Db:moved:T05301.px", "T05301")])
    con.commit()
    con.close()
    cat.titles(ICE)
    monkeypatch.setattr(cat, "scan_prefixes", lambda src: {
        p: ["2000-12-31", "2001-12-31", 2] for p in ("ICE:Db:b:b1:T05301.px", "ICE:Db:moved:T05301.px",
                                                     "ICE:Db:gone:T05000.px")})
    monkeypatch.setattr(cat.catalog_path, "connect", lambda **kw: sqlite3.connect(db))
    monkeypatch.setattr(cat, "known_store_defects", lambda src: set())
    cat.main(["--source", "src", "--dry-run", "--report", str(tmp_path / "dry")])
    old = hashlib.sha256((tmp_path / "dry" / "src_old.tsv").read_bytes()).hexdigest()
    cat.main(["--source", "src", "--take-away", "0", "--change", "3", "--old-list", old])
    want = {"src:ICE:Db:b:b1:T05301.px": "Second", "src:ICE:Db:moved:T05301.px": "T05301",
            "src:ICE:Db:gone:T05000.px": "My own title"}
    con = sqlite3.connect(db)
    assert dict(con.execute("SELECT series_id, title FROM series")) == want == dict(con.execute("SELECT series_id, title FROM series_fts"))
