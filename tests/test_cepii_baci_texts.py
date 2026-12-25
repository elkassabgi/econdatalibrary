"""The credit line and the citation of cepii_baci: its loader writes them, with the release in the store and the date that CEPII
states for it (T0 item B41). Every catalogue here is a small made-up file (the `live` fixture of test_source_citations)."""
import datetime as dt
import json
import os
import pathlib
import sqlite3
import sys
import threading
import time
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from core import build_series_metadata, catalog_path as cp                                       # noqa: E402
from test_cepii_baci_release_gate import env, _publish_release                                    # noqa: E402,F401 - a fixture
from test_source_citations import ROOT, _db, _dump, _sql, live                                     # noqa: E402,F401 - a fixture
from tools import catalog_cepii_baci as B                                                          # noqa: E402
from updater.errors import TransientError                                                          # noqa: E402
from updater.strategies.fetchers import cepii_baci as F                                            # noqa: E402

PAGE = ("<p>This is the 202601 version</p> BACI_HS96_V202601.zip BACI_HS17_V202601.zip BACI_HS96_V202501.zip "
        "<b>Last update</b>&nbsp;: January 30, 2026")


@pytest.mark.parametrize("page, release, want", [
    (PAGE, "V202601", "January 30, 2026"),
    (PAGE, "V202501", None),                                             # the date belongs to the newest release only
    (PAGE.replace("January 30", "Janvier 30"), "V202601", None),
    (PAGE.replace("January 30", "February 30"), "V202601", None),
    (PAGE.replace("January 30, 2026", "December 30, 2025"), "V202601", None),   # before the release
    (PAGE.replace("January 30, 2026", "January 30, 2199"), "V202601", None),
    (PAGE + " Last update: March 1, 2026", "V202601", None),               # two dates: which one?
    (PAGE.replace("Last update", "Updated"), "V202601", None),
])
def test_the_date_that_cepii_states(page, release, want):
    assert F._stated_date(page, release) == want


@pytest.fixture
def baci(live, monkeypatch):
    out = live / "store"
    out.mkdir()
    state = {"release": "V202601", "rows": 5, "rederive_owed": True}
    (out / F.PAIRS_SIDECAR).write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(F, "_pairs_state", lambda d: json.loads((pathlib.Path(d) / F.PAIRS_SIDECAR).read_text(encoding="utf-8")))
    monkeypatch.setattr(F, "_codes_release", lambda d: "V202601")
    monkeypatch.setattr(F, "_page_text", lambda sess=None: PAGE)
    _sql(live, "INSERT INTO source VALUES ('cepii_baci','B','h','etalab-2.0','old credit','T')")
    for i in range(3):
        _sql(live, "INSERT INTO series VALUES (?,?,?,?,?)", f"cepii_baci:{i}", "cepii_baci", f"t{i} — BACI HS96 V202601", "2024",
             json.dumps({"citation_long": "old", "dataset_version": "V202601", "last_update": "2026-01-22", "description_processing": "é"}, ensure_ascii=False))
    return out


def _baci_rows(live):
    src, ser = _dump(live)
    return ([r for r in src if r[0] == "cepii_baci"][0][4], [json.loads(r[4]) for r in ser if r[1] == "cepii_baci"])


def test_the_pass_writes_release_and_date_and_keeps_the_rest(live, baci):
    others = [r for r in _dump(live)[1] if r[1] != "cepii_baci"]
    F.write_owed_texts(str(baci))
    assert F.texts_problem(str(baci)) is None
    credit, metas = _baci_rows(live)
    today = dt.date.today()
    read = f"(read on {F.MONTHS[today.month - 1]} {today.day}, {today.year})"
    assert credit == ("Source: CEPII, BACI database, version V202601, Licence Ouverte / Open Licence 2.0 (Etalab); last update stated by "
                      f"CEPII: January 30, 2026 {read}.")
    for m in metas:
        assert "version V202601" in m["citation_long"] and f"January 30, 2026 {read}; summed over" in m["citation_long"]
        assert m["last_update"] == "January 30, 2026" and m["dataset_version"] == "V202601" and m["description_processing"] == "é"
    state = json.loads((baci / F.PAIRS_SIDECAR).read_text(encoding="utf-8"))
    assert state["rederive_owed"] is True and state["stated_last_update"] == "January 30, 2026"
    assert [r for r in _dump(live)[1] if r[1] != "cepii_baci"] == others


def test_the_date_is_read_once_for_each_release(live, baci, monkeypatch):
    F.write_owed_texts(str(baci))

    def no_page(sess=None):
        raise AssertionError("the page is read again")
    monkeypatch.setattr(F, "_page_text", no_page)
    before = _dump(live)
    F.write_owed_texts(str(baci))
    assert _dump(live) == before
    # the next release replaces the sidecar, so its date is read again
    (baci / F.PAIRS_SIDECAR).write_text(json.dumps({"release": "V202701", "rows": 5}), encoding="utf-8")
    monkeypatch.setattr(F, "_codes_release", lambda d: "V202701")
    monkeypatch.setattr(F, "_stated_date", lambda page, rel: "January 28, 2027" if rel == "V202701" else None)
    monkeypatch.setattr(F, "_page_text", lambda sess=None: "x")
    F.write_owed_texts(str(baci))
    credit, metas = _baci_rows(live)
    assert "V202701" in credit and "January 28, 2027" in credit and "V202601" not in credit
    assert all("V202701" in m["citation_long"] and "2026-01" not in m["citation_long"] for m in metas)


def _no_date(sess=None):
    return "BACI_HS96_V202601.zip"


def test_a_known_date_is_never_lost(live, baci, monkeypatch):
    """R136: the page gives no date today, and the catalogue holds one for the same release: every road writes nothing."""
    monkeypatch.setattr(F, "_page_text", _no_date)
    monkeypatch.setattr("updater.config.source_dir", lambda s: str(baci))
    before = _dump(live)
    F.write_owed_texts(str(baci))
    assert "the old text for V202601 stays, it is right (2026-01-22)" in F.texts_problem(str(baci))
    with cp.write_session():
        assert B.texts_only(apply=True) == 1
    assert B.texts_only(apply=False) == 1
    assert _dump(live) == before
    # the page gives the date again: the next pass writes it
    monkeypatch.setattr(F, "_page_text", lambda sess=None: PAGE)
    F.write_owed_texts(str(baci))
    assert F.texts_problem(str(baci)) is None and "January 30, 2026" in _baci_rows(live)[0]


def test_a_new_release_without_a_date_names_the_release_only(live, baci, monkeypatch):
    _sql(live, "UPDATE series SET metadata=json_set(metadata,'$.dataset_version','V202501') WHERE source_id='cepii_baci'")
    monkeypatch.setattr(F, "_page_text", _no_date)
    F.write_owed_texts(str(baci))
    credit, metas = _baci_rows(live)
    assert credit == "Source: CEPII, BACI database, version V202601, Licence Ouverte / Open Licence 2.0 (Etalab)."
    assert all("last_update" not in m and "last update" not in m["citation_long"] for m in metas)
    assert "states no usable date for V202601" in F.texts_problem(str(baci))
    before = _dump(live)
    F.write_owed_texts(str(baci))
    assert _dump(live) == before


def _down(sess=None):
    raise TransientError("down")


@pytest.mark.parametrize("why", ["the page is down", "the codes are of another release", "one series has no metadata"])
def test_a_failure_writes_nothing_and_the_next_pass_tries_again(live, baci, monkeypatch, why):
    with monkeypatch.context() as m:
        if why == "the page is down":
            m.setattr(F, "_page_text", _down)
        elif why == "the codes are of another release":
            m.setattr(F, "_codes_release", lambda d: "V202501")
        else:
            _sql(live, "UPDATE series SET metadata=NULL WHERE series_id='cepii_baci:2'")
        before = _dump(live)
        F.write_owed_texts(str(baci))
        assert "are not written" in F.texts_problem(str(baci)) and _dump(live) == before
    if why == "one series has no metadata":
        _sql(live, "UPDATE series SET metadata='{}' WHERE series_id='cepii_baci:2'")
    F.write_owed_texts(str(baci))
    assert F.texts_problem(str(baci)) is None


def test_a_page_that_never_ends_does_not_hold_the_pass(live, baci, monkeypatch):
    end = threading.Event()
    monkeypatch.setattr(F, "PAGE_LIMIT_S", 0.2)
    monkeypatch.setattr(F, "_page_text", lambda sess=None: end.wait(60) and PAGE)
    before, t0 = _dump(live), time.monotonic()
    try:
        F.write_owed_texts(str(baci))
        assert time.monotonic() - t0 < 30
        assert "did not end within" in F.texts_problem(str(baci)) and _dump(live) == before
    finally:
        end.set()


def test_before_t0_nothing_is_read_or_written(live, baci, monkeypatch):
    (live / "CUTOVER").unlink()
    monkeypatch.setattr(F, "_page_text", _down)
    before, side = _dump(live), (baci / F.PAIRS_SIDECAR).read_text(encoding="utf-8")
    F.write_owed_texts(str(baci))
    monkeypatch.setattr("updater.config.source_dir", lambda s: str(baci))
    assert B.texts_only(apply=True) == 1
    assert _dump(live) == before and (baci / F.PAIRS_SIDECAR).read_text(encoding="utf-8") == side


def test_texts_only_is_dry_by_default(live, baci, monkeypatch, capsys):
    monkeypatch.setattr("updater.config.source_dir", lambda s: str(baci))
    before, side = _dump(live), (baci / F.PAIRS_SIDECAR).read_text(encoding="utf-8")
    monkeypatch.setattr("sys.argv", ["x", "--texts-only"])
    assert B.main() == 0
    assert "1 source row and 3 of 3 series would change" in capsys.readouterr().out
    assert _dump(live) == before and (baci / F.PAIRS_SIDECAR).read_text(encoding="utf-8") == side
    monkeypatch.setattr("sys.argv", ["x", "--texts-only", "--apply"])
    with cp.write_session():
        assert B.main() == 0
    assert "January 30, 2026" in _baci_rows(live)[0] and F.texts_problem(str(baci)) is None


def test_a_title_of_another_release_is_reported_and_not_changed(live, baci, capsys):
    _sql(live, "UPDATE series SET title='t — BACI HS96 V202501' WHERE series_id='cepii_baci:1'")
    F.write_owed_texts(str(baci))
    assert "1 titles do not name V202601" in capsys.readouterr().out
    assert "1 titles do not name V202601: a person runs" in F.texts_problem(str(baci))
    assert [r[2] for r in _dump(live)[1] if r[0] == "cepii_baci:1"] == ["t — BACI HS96 V202501"]


def test_the_builder_leaves_baci_alone(live, baci):
    with open(os.path.join(ROOT, "configs", "series_metadata.yaml"), encoding="utf-8") as fh:
        assert yaml.safe_load(fh)["sources"]["cepii_baci"] == {"managed_by": "tools/catalog_cepii_baci.py"}
    before = _baci_rows(live)
    with cp.write_session():
        build_series_metadata.main()
    assert _baci_rows(live) == before


def test_the_full_run_after_t0_reads_the_local_store_and_repairs_the_titles(live, baci, monkeypatch):
    """The command that the mail names. It set AQUEDUCT_BACKEND=r2, and after T0 the R2 client refuses."""
    monkeypatch.setenv("AQUEDUCT_BACKEND", "x")
    monkeypatch.delenv("AQUEDUCT_BACKEND")
    monkeypatch.setattr("updater.config.source_dir", lambda s: str(baci))
    (baci / F.CODES_SIDECAR).write_text(json.dumps({"release": "V202601", "codes": {}}), encoding="utf-8")
    pq.write_table(pa.table({"series_key": ["BACI:tv:AAA:BBB", "BACI:tv:AAA:BBB"], "obs_date": [dt.date(2020, 12, 31), dt.date(2024, 12, 31)]}),
                   baci / F.PAIRS_BASENAME)
    zp = live / "HS96.zip"
    with zipfile.ZipFile(zp, "w") as z:
        z.writestr("country_codes_V202601.csv", "country_code,country_name,country_iso2,country_iso3\n1,Aland,AA,AAA\n2,Beland,BB,BBB\n")
    for sql in ("CREATE TABLE license(license_id TEXT PRIMARY KEY, name TEXT, reservable INTEGER)",
                "INSERT INTO license VALUES ('etalab-2.0', 'Etalab', 1)", "DELETE FROM series WHERE source_id='cepii_baci'",
                *(f"ALTER TABLE series ADD COLUMN {c} TEXT" for c in ("frequency", "unit", "geography", "category", "license_id",
                                                                        "start_date", "last_updated")),
                "INSERT INTO series(series_id, source_id, title, metadata, last_updated) VALUES ('cepii_baci:BACI:tv:AAA:BBB', "
                "'cepii_baci', 'x — BACI HS96 V202501', '{\"dataset_version\": \"V202501\", \"last_update\": \"old\"}', '2026-12-01')"):
        _sql(live, sql)
    F.write_owed_texts(str(baci))
    assert "1 titles do not name V202601" in F.texts_problem(str(baci))
    monkeypatch.setattr("sys.argv", ["x", "--vintage", "V202601", "--zip", str(zp), "--apply"])
    with cp.write_session():
        assert B.main() == 0
    assert os.environ.get("AQUEDUCT_BACKEND") != "r2"
    con = sqlite3.connect(_db(live).resolve().as_uri() + "?mode=ro", uri=True)
    title, start, end, updated = con.execute("SELECT title, start_date, end_date, last_updated FROM series WHERE source_id='cepii_baci'").fetchone()
    con.close()
    assert title.endswith("BACI HS96 V202601") and "Aland (AAA)" in title
    assert (start, end, updated) == ("2020-12-31", "2024-12-31", "2026-12-01"), "the time of the last update stays"
    assert F.texts_problem(str(baci)) is None


def test_a_failed_text_write_books_no_csv_work(live, env, monkeypatch):                             # noqa: F811
    """The run stays `ok` with its vintage, so the source is not due again. The next pass writes the texts at its end and
    leaves the data, the projection and the signal of the re-derive alone."""
    _publish_release(env, "V202601", [2020, 2021])
    monkeypatch.setattr(F, "_page_text", _down)
    res = F.update(None, None)
    assert res.status == "ok" and res.new_vintage == F._token(env.release.items()) and res.cursor_cap_hit
    assert "are not written" in F.texts_problem()
    side = env.out / F.PAIRS_SIDECAR
    state, files = json.loads(side.read_text(encoding="utf-8")), {p.name: p.stat().st_mtime_ns for p in env.out.glob("*.parquet")}
    monkeypatch.setattr(F, "update", lambda *a: pytest.fail("the data work ran again"))
    monkeypatch.setattr(F, "_page_text", lambda sess=None: PAGE)
    _sql(live, "INSERT INTO source VALUES ('cepii_baci','B','h','etalab-2.0','old credit','T')")
    _sql(live, "INSERT INTO series VALUES ('cepii_baci:1','cepii_baci','t — BACI HS96 V202601','2024','{}')")
    F.write_owed_texts()
    assert F.texts_problem() is None and "January 30, 2026" in _baci_rows(live)[0]
    now = json.loads(side.read_text(encoding="utf-8"))
    assert {k: now[k] for k in ("release", "rows", "rederive_owed")} == {k: state[k] for k in ("release", "rows", "rederive_owed")}
    assert {p.name: p.stat().st_mtime_ns for p in env.out.glob("*.parquet")} == files
