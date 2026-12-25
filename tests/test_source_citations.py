"""The texts of six sources (tools/repair_source_citations.py, T0 item B41).

Every catalogue here is a small made-up file in tmp_path; the flag, the lock and the live folder are pointed there too."""
import json
import os
import sqlite3

import pytest
import yaml

from core import build_series_metadata, catalog_path as cp, cutover
from tools import repair_source_citations as R
from updater import blob, config

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SHA, ROWS = R.read_texts(R.TEXTS)
OLD = {(s, f): o for s, _t, f, o, _n in ROWS}
NEW = {(s, f): n for s, _t, f, _o, n in ROWS}
SOURCES = sorted({r[0] for r in ROWS})
PER = 3                                                          # series of each source


def _text(sid, field, default):
    return OLD.get((sid, field), default)


@pytest.fixture
def live(tmp_path, monkeypatch):
    """The live folder after T0: <tmp>/data/catalog.db, the flag set, nobody else at work."""
    db = tmp_path / "data" / "catalog.db"
    db.parent.mkdir()
    con = sqlite3.connect(db)
    con.executescript("CREATE TABLE source(source_id TEXT PRIMARY KEY, name TEXT, homepage TEXT, license_id TEXT, attribution TEXT, "
                      "terms_url TEXT); CREATE TABLE series(series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, end_date TEXT, "
                      "metadata TEXT); CREATE INDEX ix ON series(source_id);")
    for s in SOURCES + ["other"]:
        con.execute("INSERT INTO source VALUES (?,?,?,?,?,?)", (s, _text(s, "name", "N " + s), "h", "lic",
                    _text(s, "attribution", OLD["fao_rp", "attribution"]), _text(s, "terms_url", "T")))
        for i in range(PER):
            meta = {"x": 1.5, "citation_short": _text(s, "citation_short", "cs"),
                    "citation_long": _text(s, "citation_long", OLD["maddison", "citation_long"]), "k": ["é—\\u00e9", None, 10 ** 17]}
            con.execute("INSERT INTO series VALUES (?,?,?,?,?)", (f"{s}:{i}", s, f"Título {i}", "2024",
                        json.dumps(meta, ensure_ascii=bool(i % 2))))
    con.commit()
    con.close()
    monkeypatch.setattr(cp, "CHECKOUT_PATH", str(db))
    monkeypatch.setattr(cp, "BUILD_PATH", str(db))
    monkeypatch.setattr(cp, "LIVE_STORE_ROOT", str(tmp_path))
    monkeypatch.setattr(blob, "_code_root", lambda: str(tmp_path))        # after T0 only the live checkout gets the lock
    monkeypatch.setattr(config, "ROOT", str(tmp_path))
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path / "data" / "clean_full"))
    monkeypatch.delenv("ECONDL_DATA", raising=False)
    monkeypatch.delenv("ECONDL_CATALOG", raising=False)
    monkeypatch.setattr(cp, "LOCK_PATH", str(tmp_path / "state" / "writer.lock"))
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    monkeypatch.setattr(R, "RECEIPTS", str(tmp_path / "receipts"))
    (tmp_path / "CUTOVER").write_text("")
    return tmp_path


def _db(live):
    return live / "data" / "catalog.db"


def _dump(live):
    con = sqlite3.connect(_db(live).resolve().as_uri() + "?mode=ro", uri=True)
    try:
        return (con.execute("SELECT * FROM source ORDER BY 1").fetchall(), con.execute("SELECT * FROM series ORDER BY 1").fetchall())
    finally:
        con.close()


def _sql(live, sql, *args):
    with cp.write_session():
        con = cp.connect(write=True)
        con.execute(sql, args)
        con.commit()
        con.close()


def _run(*argv):
    if "--apply" in argv:
        with cp.write_session():
            return R.main(list(argv))
    return R.main(list(argv))


def _apply(*more, n=PER * len(SOURCES), sha=SHA):
    return _run(*more, "--apply", "--texts-sha256", sha, "--expect-rows", str(n))


def _saved(live):
    runs = sorted((live / "receipts").iterdir())
    return str(runs[-1] / "old_rows.jsonl")


# ---- the runner ----------------------------------------------------------------------------------------------------------

def test_the_dry_run_counts_every_cell_and_writes_nothing(live, capsys):
    before = _dump(live)
    assert _run() == 0
    out = capsys.readouterr().out
    lines = [ln for ln in out.splitlines() if ln.startswith("  ") and " source." in ln or " series." in ln]
    assert len(lines) == len(ROWS) == 23
    assert all(ln.endswith((": 1, 1, 0, 0", ": 3, 3, 0, 0")) for ln in lines), lines
    assert f"--expect-rows {PER * len(SOURCES)}" in out and SHA in out
    assert _dump(live) == before and not (live / "receipts").exists()


def test_apply_changes_only_the_named_cells_and_saves_the_old_rows(live, capsys):
    before = _dump(live)
    assert _apply() == 0
    assert "OK: 18 series rows" in capsys.readouterr().out
    after = _dump(live)
    cols = {"name": 1, "attribution": 4, "terms_url": 5}
    for old, new in zip(before[0], after[0]):
        want = list(old)
        for f, i in cols.items():
            want[i] = NEW.get((old[0], f), old[i])
        assert list(new) == want
    for old, new in zip(before[1], after[1]):
        assert old[:4] == new[:4]
        want = json.loads(old[4])
        want.update({f: NEW[old[1], f] for f in R.FIELDS["series"] if (old[1], f) in NEW})
        assert json.loads(new[4]) == want
    rows = {(r[0], r[1]): r for r in R.read_saved(_saved(live))}
    assert len(rows) == len(SOURCES) * (1 + PER)
    for r in before[1]:
        if r[1] != "other":
            assert rows["series", r[0]][-1] == r[4]
    assert cp._held is None


def test_a_second_run_is_refused_and_writes_nothing(live):
    _apply()
    before = _dump(live)
    with pytest.raises(R.Refused, match="NOT READY"):
        _apply()
    assert _dump(live) == before


BAD = {
    "another citation": "UPDATE series SET metadata=json_set(metadata,'$.citation_long','x') WHERE series_id='fao_ga:1'",
    "no metadata": "UPDATE series SET metadata=NULL WHERE series_id='fao_ge:2'",
    "broken JSON": "UPDATE series SET metadata='{' WHERE series_id='maddison:0'",
    "another credit line": "UPDATE source SET attribution='x' WHERE source_id='fao_rp'",
    "a NULL name": "UPDATE source SET name=NULL WHERE source_id='fao_qp'",
    "no source row": "DELETE FROM source WHERE source_id='maddison'",
    "no series": "DELETE FROM series WHERE source_id='fao_gb'",
}


@pytest.mark.parametrize("case", sorted(BAD))
def test_one_wrong_cell_stops_everything(live, case, monkeypatch):
    """Twice: the count before the transaction shows it, and the CHECK inside the transaction stops alone."""
    _sql(live, BAD[case])
    before = _dump(live)
    assert _run() == 1
    with pytest.raises(R.Refused, match="NOT READY"):
        _apply()
    assert _dump(live) == before
    con = cp.connect_path(str(_db(live)), write=False)
    R.start(con, ROWS)
    with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
        for s in R.statements("check_before"):
            con.execute(s)
    con.close()


def test_wrong_hash_or_wrong_number_is_refused(live):
    before = _dump(live)
    with pytest.raises(R.Refused, match="texts-sha256"):
        _apply(sha="0" * 64)
    with pytest.raises(R.Refused, match="expect-rows"):
        _apply(n=17)
    assert _dump(live) == before


def test_apply_runs_only_on_the_live_catalogue_after_t0_and_beside_no_pass(live, monkeypatch):
    before = _dump(live)
    (live / "logs").mkdir()
    lock = live / "logs" / "local_heavy.lock"
    lock.write_text("1")
    with pytest.raises(R.Refused, match="desktop pass"):
        _apply()
    lock.unlink()
    monkeypatch.setattr(cp, "LIVE_STORE_ROOT", str(live / "elsewhere"))
    with pytest.raises(cutover.NotLiveCheckout, match="the code's own checkout is"):     # the lock refuses first (R1253)
        _apply()
    with pytest.raises(R.Refused, match="the catalogue is"):                             # and so does the tool's own check
        R.quiet(str(_db(live)))
    (live / "CUTOVER").unlink()
    with pytest.raises(R.Refused, match="after the T0 flag"):
        _apply()
    assert _dump(live) == before


def test_apply_needs_the_writer_lock(live):
    with pytest.raises(cutover.CutoverRefused):
        R.main(["--apply", "--texts-sha256", SHA, "--expect-rows", str(PER * len(SOURCES))])


@pytest.mark.parametrize("where", ["save", "after the writes"])
def test_an_error_rolls_back_and_proves_that_every_cell_is_old(live, monkeypatch, capsys, where):
    before = _dump(live)
    if where == "save":
        monkeypatch.setattr(R, "read_saved", lambda p: [])
        error = R.Refused
    else:
        real = R.statements
        monkeypatch.setattr(R, "statements", lambda n: real(n) + (["SELECT no_such_column"] if n == "check_after" else []))
        error = sqlite3.OperationalError
    with pytest.raises(error):
        _apply()
    assert "still holds the old text" in capsys.readouterr().out
    assert _dump(live) == before and cp._held is None


def test_the_way_back_restores_the_saved_bytes(live, capsys):
    before = _dump(live)
    _apply()
    saved = _saved(live)
    changed = _dump(live)
    assert _run("--reverse", saved) == 0 and _dump(live) == changed, "dry by default"
    assert _apply("--reverse", saved) == 0
    assert "hold the old texts" in capsys.readouterr().out
    assert _dump(live) == before


def test_the_way_back_refuses_a_cell_that_somebody_changed(live):
    _apply()
    saved = _saved(live)
    _sql(live, "UPDATE series SET metadata=json_set(metadata,'$.x',2) WHERE series_id='fao_ga:1'")
    before = _dump(live)
    with pytest.raises(R.Refused, match="fao_ga:1"):
        _apply("--reverse", saved)
    assert _dump(live) == before


@pytest.mark.parametrize("lost", ["source", "series"])
def test_the_way_back_refuses_a_cut_file(live, lost):
    _apply()
    saved = _saved(live)
    rows = R.read_saved(saved)
    rows.remove(next(r for r in rows if r[0] == lost))
    with open(saved, "w", encoding="utf-8", newline="\n") as fh:
        fh.writelines(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)
    before = _dump(live)
    with pytest.raises(R.Refused):
        _apply("--reverse", saved)
    assert _dump(live) == before


def _classify(path, cells):
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE cells(tbl, key, source, col, cls, decision, local_value, d1_value, sublabels)")
    con.executemany("INSERT INTO cells VALUES (?,?,?,?,?,?,NULL,NULL,'')", cells)
    con.commit()
    con.close()
    return str(path)


def test_check_classify(tmp_path):
    held = [("source", s, s, f, "LIC-HELD", "held") for s, t, f, *_ in ROWS if f in ("attribution", "terms_url")]
    assert len(held) == 7
    fine = held + [("source", "fao_ga", "fao_ga", "name", "DEFAULT", "local"), ("series", "fao_ga:1", "fao_ga", "metadata", "DEFAULT", "local"),
                   ("series", "zz:1", "zz", "metadata", "C1", "d1"), ("source", "zz", "zz", "terms_url", "LIC-HELD", "held")]
    assert _run("--check-classify", _classify(tmp_path / "a", fine)) == 0
    assert _run("--check-classify", _classify(tmp_path / "b", fine[1:])) == 1, "a held cell is missing"
    assert _run("--check-classify", _classify(tmp_path / "c", fine + [("source", "fao_ga", "fao_ga", "terms_url", "LIC-HELD", "held")])) == 1
    assert _run("--check-classify", _classify(tmp_path / "d", fine + [("series", "maddison:1", "maddison", "metadata", "C1", "d1")])) == 1


# ---- the files that write the texts again -----------------------------------------------------------------------------------

def _yaml(name):
    with open(os.path.join(ROOT, "configs", name), encoding="utf-8") as fh:
        return yaml.safe_load(fh)["sources"]


def test_the_two_config_files_hold_the_new_texts():
    seed, meta = _yaml("sources.yaml"), _yaml("series_metadata.yaml")
    for s, t, f, _old, new in ROWS:
        assert (seed if t == "source" else meta)[s][f] == new, (s, f)
    assert "cepii_baci" not in SOURCES, "its texts name a release and a date"


def test_the_builder_keeps_the_texts(live):
    _apply()
    want = {r[0]: {f: json.loads(r[4])[f] for f in R.FIELDS["series"]} for r in _dump(live)[1] if r[1] != "other"}
    want["maddison:0"]["citation_short"] = _yaml("series_metadata.yaml")["maddison"]["citation_short"]
    with cp.write_session():
        build_series_metadata.main()
    now = {r[0]: r[4] for r in _dump(live)[1]}
    assert json.loads(now["fao_ga:0"])["citation_long"] == want["fao_ga:0"]["citation_long"]
    assert json.loads(now["maddison:0"])["citation_long"] == NEW["maddison", "citation_long"]
    assert json.loads(now["maddison:0"])["citation_short"] == want["maddison:0"]["citation_short"]
