"""maddison:* carries ONE named edition (2023), written over the old one and never merged with it (2026-12-24).

Before, the ids held the 2020 edition while the terms link named the 2023 one. A merge would have kept the
observations that the 2023 edition no longer publishes beside its new values. Hermetic: requests is faked and
the store is a local temp directory."""
from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import os
import sqlite3
import sys

import pytest
import yaml

openpyxl = pytest.importorskip("openpyxl")
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import cutover  # noqa: E402
from jobs import ingest_maddison as ig  # noqa: E402
from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.strategies.fetchers import maddison as M  # noqa: E402

HDR = ["countrycode", "country", "region", "year", "gdppc", "pop"]
BOOK = [["ITA", "Italy", "Western Europe", 1451, 3000.0, None],
        ["ITA", "Italy", "Western Europe", 2018, 34000.0, 60000],
        ["ITA", "Italy", "Western Europe", 2022, 36000.0, 59000],
        ["USA", "United States", "Western Offshoots", 2018, 55454.7, 327000],
        ["USA", "United States", "Western Offshoots", 2022, 58487.5, 333000]]
D = lambda y: dt.date(y, 12, 31)  # noqa: E731
OLD = [("gdppc:ITA", D(1450), 2900.0), ("gdppc:ITA", D(1451), 2950.0), ("gdppc:ITA", D(2018), 34000.0),
       ("gdppc:USA", D(2018), 55335.0), ("pop:ITA", D(2018), 60000.0), ("pop:ITA", D(2022), 59000.0),
       ("pop:USA", D(2018), 327000.0), ("pop:USA", D(2022), 333000.0)]


def _book(rows=BOOK, extra=None):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Full data"
    for r in [HDR] + rows:
        ws.append(r)
    for name, sheet in (extra or {}).items():
        ws = wb.create_sheet(name)
        for r in sheet:
            ws.append(r)
    b = io.BytesIO()
    wb.save(b)
    return b.getvalue()


def _token(body):
    return f"{ig.DATAVERSE_FILE}:{hashlib.sha1(body).hexdigest()}:{len(body)}"


@pytest.fixture
def run(tmp_path, monkeypatch):
    """After T0, with the edition asked for by hand; the tests of the hold take these two away."""
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    monkeypatch.setenv("MADDISON_ADOPT_EDITION", "2023")
    monkeypatch.setattr(M.config, "source_dir", lambda s: str(tmp_path / s))
    path = tmp_path / "maddison" / "maddison.parquet"
    path.parent.mkdir()

    def _store(rows):
        k, d, v = zip(*rows)
        pq.write_table(pa.table({"series_key": pa.array(k, pa.string()), "obs_date": pa.array(d, pa.date32()),
                                 "value": pa.array(v, pa.float64())}), path)

    def _go(body, token="same"):
        asked = []

        class R:
            content = body

            def raise_for_status(self):
                pass

        monkeypatch.setattr(M, "_dv_vintage", lambda fid: _token(body) if token == "same" else token)
        monkeypatch.setattr(M.requests, "get", lambda url, **k: asked.append(url) or R())
        return M.update(None, None), asked

    def _rows():
        t = pq.read_table(path)
        return sorted(zip(*(t.column(c).to_pylist() for c in ("series_key", "obs_date", "value"))))

    _go.store, _go.rows, _go.dir = _store, _rows, path.parent
    return _go


def test_the_new_edition_replaces_the_old_one_and_leaves_no_old_row(run):
    run.store(OLD)
    res, asked = run(_book())
    assert res.status == "ok" and asked == [f"https://dataverse.nl/api/access/datafile/{ig.DATAVERSE_FILE}"]
    want = sorted((f"{v}:{r[0]}", D(r[3]), float(r[i])) for r in BOOK for v, i in (("gdppc", 4), ("pop", 5))
                  if r[i] is not None)
    assert run.rows() == want, "a merge would keep gdppc:ITA of 1450"


ALL = {k: "2022-12-31" for k in ("gdppc:ITA", "gdppc:USA", "pop:ITA", "pop:USA")}


def test_the_adoption_hands_over_every_series(run):
    run.store(OLD)
    res, _ = run(_book())
    assert res.status == "ok" and res.changed_keys == ALL, "pop:* is equal in both editions and is handed over too"


@pytest.mark.parametrize("stop_after", ["merge", "sidecar"])
def test_a_cut_adoption_is_repaired_by_running_it_again(run, monkeypatch, stop_after):
    """Without this the second run finds nothing changed, and the user's files stay on the old edition."""
    run.store(OLD)
    owner, name = (M.merge, "merge_and_write") if stop_after == "merge" else (M.blob, "write_bytes_atomic")
    real = getattr(owner, name)

    def stopped(*a, **k):
        real(*a, **k)
        raise KeyboardInterrupt

    monkeypatch.setattr(owner, name, stopped)
    with pytest.raises(KeyboardInterrupt):
        run(_book())
    monkeypatch.setattr(owner, name, real)
    assert (run.dir / M.SIDECAR).exists() == (stop_after == "sidecar")
    assert max(d for _, d, _ in run.rows()) == D(2022) and ("gdppc:ITA", D(1450), 2900.0) not in run.rows(), "stored"
    res, asked = run(_book())
    assert res.status == "ok" and res.changed_keys == ALL and len(asked) == 1


def test_a_normal_pass_names_each_changed_series_and_no_other(run, monkeypatch):
    """A series that only LOSES a row is a change too."""
    run.store(OLD)
    run(_book())
    monkeypatch.delenv("MADDISON_ADOPT_EDITION")
    # 9 rows to 9: gdppc:ITA loses 1500 and gains nothing, pop:USA gains 2022 (a net loss would meet the 97 % guard)
    run.store([("gdppc:ITA", D(1500), 1.0)] + [r for r in run.rows() if r[:2] != ("pop:USA", D(2022))])
    res, _ = run(_book(), token=None)
    assert res.status == "ok" and res.changed_keys == {"gdppc:ITA": "1500-12-31", "pop:USA": "2022-12-31"}


@pytest.mark.parametrize("side", [None, {"primary": 'W/"69d3b691"', "url": "https://www.rug.nl/mpd2020.xlsx"}])
@pytest.mark.parametrize("cut_over", [False, True])
def test_a_normal_pass_never_takes_the_new_edition(run, monkeypatch, cut_over, side):
    """A merge of this code alone changes nothing: no request, no write, before and after T0."""
    monkeypatch.delenv("MADDISON_ADOPT_EDITION")
    monkeypatch.setattr(cutover, "is_cut_over", lambda: cut_over)
    run.store(OLD)
    if side:
        (run.dir / M.SIDECAR).write_text(json.dumps(side))
    before, files = run.rows(), sorted(os.listdir(run.dir))
    res, asked = run(_book())
    assert res.status == "no_change" and asked == [] and "is held" in res.error, res
    assert not getattr(res, "changed_keys", None) and not res.series_cursors
    assert run.rows() == before and sorted(os.listdir(run.dir)) == files


def test_the_new_edition_is_refused_before_t0_even_when_asked_for(run, monkeypatch):
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    run.store(OLD)
    before = run.rows()
    with pytest.raises(DefinitiveError, match="only after T0"):
        run(_book())
    assert run.rows() == before


def test_a_normal_pass_works_again_once_the_edition_is_stored(run, monkeypatch):
    run.store(OLD)
    run(_book(), token=None)                                 # Dataverse gave no vintage: the edition is still recorded
    monkeypatch.delenv("MADDISON_ADOPT_EDITION")
    res, asked = run(_book(BOOK[:-1] + [["USA", "United States", "x", 2022, 58500.0, 333000]]))
    assert res.status == "ok" and len(asked) == 1 and res.changed_keys == {"gdppc:USA": "2022-12-31"}


def test_the_ingest_script_does_not_go_around_the_hold(tmp_path, monkeypatch, capsys):
    """With no parquet its main() used to write the workbook: no hold, no SHA-1 check, no sidecar."""
    monkeypatch.chdir(tmp_path)
    assert ig.main() == 1 and "REFUSED" in capsys.readouterr().out
    assert not os.listdir(tmp_path) and not hasattr(ig, "requests") and not hasattr(ig, "pq")


def test_the_printed_command_is_the_launcher_of_the_live_checkout():
    """After T0 updater.run exits 2 without the self-hosted backend or from another checkout; the launcher sets both."""
    from core.catalog_path import LIVE_STORE_ROOT
    launcher = os.path.join("tools", "run_local_heavy.ps1")
    assert os.path.exists(os.path.join(ROOT, launcher))
    cmd = ig.ADOPT_COMMAND
    assert cmd.startswith(f"$env:{M.ADOPT}='{ig.EDITION}'; try {{ & powershell.exe ")
    assert f"-File '{LIVE_STORE_ROOT}\\tools\\run_local_heavy.ps1' -Only {M.SOURCE} -Force;" in cmd
    assert cmd.endswith(f"finally {{ Remove-Item Env:{M.ADOPT} }}"), "the variable never stays set"
    assert cmd in ig.REFUSAL.splitlines()


def test_the_printed_proof_is_the_result_of_the_unit_and_not_an_exit_code(run, capsys):
    """updater.run ends with 0 whatever the unit did; the line of the fetcher and the status are the proof."""
    said = ig.REFUSAL.splitlines()[-1]
    assert "exit code 0 is no proof" in said and "local_heavy_updater_" in said
    assert "338 series changed" in said and "status ok" in said
    run.store(OLD)
    res, _ = run(_book())
    assert res.status == "ok" and f"{len(ALL)} series changed" in capsys.readouterr().out, "the fetcher prints these words"


def test_the_same_workbook_is_not_downloaded_twice(run, monkeypatch):
    run.store(OLD)
    body = _book()                                           # once: openpyxl writes the clock into each file, so a second one has another SHA-1
    run(body)
    monkeypatch.delenv("MADDISON_ADOPT_EDITION")
    res, asked = run(body)
    assert res.status == "no_change" and asked == []
    side = json.loads((run.dir / M.SIDECAR).read_text())
    assert side["edition"] == "2023" and side["primary"].startswith(ig.DATAVERSE_FILE + ":")


def test_a_store_with_the_2020_sidecar_takes_the_2023_edition(run):
    run.store(OLD)
    (run.dir / M.SIDECAR).write_text(json.dumps({"primary": 'W/"69d3b691"', "url": "https://www.rug.nl/mpd2020.xlsx"}))
    res, asked = run(_book())
    assert res.status == "ok" and len(asked) == 1


def test_a_workbook_that_lacks_a_stored_id_writes_nothing(run):
    run.store(OLD + [("gdppc:SUN", D(1950), 2841.0)])
    before = run.rows()
    with pytest.raises(DefinitiveError, match="lacks 1 stored id"):
        run(_book())
    assert run.rows() == before and not (run.dir / M.SIDECAR).exists()


def test_a_download_with_another_sha1_writes_nothing(run):
    run.store(OLD)
    before = run.rows()
    with pytest.raises(TransientError, match="SHA-1"):
        run(_book(), token=_token(b"another file"))
    assert run.rows() == before


def test_two_values_for_one_year_write_nothing(run):
    run.store(OLD)
    before = run.rows()
    with pytest.raises(DefinitiveError, match="two values for one year"):
        run(_book(BOOK + [["USA", "United States", "x", 2022, 1.0, None]]))
    assert run.rows() == before


def test_a_sheet_without_a_country_code_is_never_filed_under_the_world():
    body = _book(extra={"GDPpc": [["year", "AFG", "ALB"], [1950, 1156.0, 1307.0]]})
    assert not any(k.endswith(":WLD") for k in ig.parse_xlsx(body, log=lambda m: None)[0])


def test_the_edition_is_named_wherever_the_source_is_described():
    """The terms link named 2023 while the data was 2020. Code and configuration now name ONE edition."""
    assert ig.EDITION == "2023" and len(ig.URLS) == 1
    with open(os.path.join(ROOT, "configs", "sources.yaml"), encoding="utf-8") as f:
        text = f.read()
    entry = text.split("\n  maddison:\n")[1].split("\n  nasa_giss:\n")[0]
    assert entry.count("2023") == 3, "name, terms link and attribution"
    with open(os.path.join(ROOT, "configs", "series_metadata.yaml"), encoding="utf-8") as f:
        meta = yaml.safe_load(f)["sources"]["maddison"]
    assert "Database 2023" in meta["description_key"][0] and "2023" in meta["citation_short"]


# ---------------------------------------------------------------- the labels in the catalogue

@pytest.fixture
def labels(tmp_path, monkeypatch):
    from tools import label_editions as L
    db = tmp_path / "catalog.db"
    con = sqlite3.connect(db)
    con.executescript(
        "CREATE TABLE source (source_id TEXT PRIMARY KEY, name TEXT, homepage TEXT, license_id TEXT, attribution TEXT, terms_url TEXT);"
        "CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, geography TEXT, metadata TEXT);"
        "CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title, geography);"
        "INSERT INTO source VALUES ('maddison','old name','h','cc-by-4.0','old','t'), ('ggdc','GGDC','h','cc-by-4.0','a','t');")
    for sid, src, title in (("maddison:gdppc:ITA", "maddison", "Real GDP per capita (2011 US$) - Italy"),
                            ("ggdc:MADDISON:gdppc:ITA", "ggdc", "Real GDP per capita in 2011$ - Italy"),
                            ("ggdc:MADDISON23:gdppc:ITA", "ggdc", "Real GDP per capita in 2011$ - Italy"),
                            ("ggdc:PWT10:pop:ITA", "ggdc", "Population (in millions) - Italy"),
                            ("ggdc:PWT11:pop:ITA", "ggdc", "Population (in millions) - Italy")):
        con.execute("INSERT INTO series VALUES (?,?,?,NULL,?)", (sid, src, title, json.dumps({"table": "keep"})))
        con.execute("INSERT INTO series_fts VALUES (?,?,NULL)", (sid, title))
    con.commit()
    con.close()
    monkeypatch.setattr(L.catalog_path, "connect", lambda *, write=False, timeout=60: sqlite3.connect(db))
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    monkeypatch.setattr(L, "stored_edition", lambda: "2023")

    def rows(sql):
        c = sqlite3.connect(db)
        try:
            return c.execute(sql).fetchall()
        finally:
            c.close()

    return L, rows


def test_each_set_gets_its_own_titles_and_release_page(labels):
    L, rows = labels
    L.main(["--apply"])
    title = dict(rows("SELECT series_id, title FROM series"))
    assert title == {"maddison:gdppc:ITA": "Real GDP per capita (2011 US$), Maddison 2023 - Italy",
                     "ggdc:MADDISON:gdppc:ITA": "Real GDP per capita in 2011$, Maddison 2020 - Italy",
                     "ggdc:MADDISON23:gdppc:ITA": "Real GDP per capita in 2011$, Maddison 2023 - Italy",
                     "ggdc:PWT10:pop:ITA": "Population (in millions), PWT 10.0 - Italy",
                     "ggdc:PWT11:pop:ITA": "Population (in millions), PWT 11.0 - Italy"}
    # the search index of the build has the same titles, each once: the swap copies it to the user
    assert dict(rows("SELECT series_id, title FROM series_fts")) == title and len(rows("SELECT 1 FROM series_fts")) == 5
    assert [r[0] for r in rows("SELECT series_id FROM series_fts WHERE series_fts MATCH 'maddison AND 2020'")] == ["ggdc:MADDISON:gdppc:ITA"]
    meta = {s: json.loads(m) for s, m in rows("SELECT series_id, metadata FROM series")}
    assert "maddison-project-database-2020?" in meta["ggdc:MADDISON:gdppc:ITA"]["description_key"][0]
    assert "maddison-project-database-2023?" in meta["ggdc:MADDISON23:gdppc:ITA"]["description_key"][0]
    assert any("493 observations" in y for y in meta["maddison:gdppc:ITA"]["description_key"])
    assert "Table 10.0" in meta["ggdc:PWT10:pop:ITA"]["citation_short"] and "11.0" in meta["ggdc:PWT11:pop:ITA"]["citation_short"]
    assert all(m["table"] == "keep" for m in meta.values())
    assert rows("SELECT name FROM source ORDER BY source_id") == [("GGDC",), ("Maddison Project Database 2023 (Groningen)",)]


def test_a_second_run_changes_nothing_and_a_dry_run_writes_nothing(labels):
    L, rows = labels
    before = rows("SELECT * FROM series")
    L.main([])
    assert rows("SELECT * FROM series") == before
    L.main(["--apply"])
    after = rows("SELECT * FROM series")
    L.main(["--apply"])
    assert rows("SELECT * FROM series") == after != before


def test_titles_that_would_still_be_shared_write_nothing(labels, monkeypatch):
    L, rows = labels
    before = rows("SELECT * FROM series"), rows("SELECT * FROM source")
    monkeypatch.setattr(L, "EDITIONS", tuple((p, "one label") for p, _ in L.EDITIONS))
    with pytest.raises(SystemExit, match="still be shared"):
        L.main(["--apply"])
    assert (rows("SELECT * FROM series"), rows("SELECT * FROM source")) == before


@pytest.mark.parametrize("cut_over,edition,said", [(False, "2023", "only after T0"), (True, "2020", "carries edition 2020")])
def test_the_label_is_refused_too_early(labels, monkeypatch, cut_over, edition, said):
    L, rows = labels
    before = rows("SELECT * FROM series")
    monkeypatch.setattr(cutover, "is_cut_over", lambda: cut_over)
    monkeypatch.setattr(L, "stored_edition", lambda: edition)
    with pytest.raises(SystemExit, match=said):
        L.main(["--apply"])
    assert rows("SELECT * FROM series") == before


def test_the_stored_edition_is_read_from_the_fetcher_s_sidecar(monkeypatch):
    from tools import label_editions as L
    from updater import blob
    for body, want in ((b'{"primary": "x", "edition": "2023"}', "2023"), (b'{"primary": "x"}', "2020"), (None, "none")):
        asked = []
        reader = type("R", (), {"get": lambda self, k, b=body: asked.append(k) or b})()
        monkeypatch.setattr(blob, "store_reader", lambda r=reader: r)
        assert L.stored_edition() == want and asked == [f"clean_full/maddison/{M.SIDECAR}"]
