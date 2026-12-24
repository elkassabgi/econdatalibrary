"""efw reads the publisher's workbook (efotw.org rebuilt 2026-12-07; the JSON API answers 404).

A small synthetic workbook in the 2026 layout: three banner rows, the header row, BOTH Area 2
columns (without / with gender adjustment) holding different values, a component column under
the "Area 1: Size of Government" banner, numeric text cells, blanks. Every test drives the real
fetcher with requests.get replaced, against a local store under tmp_path.
"""
from __future__ import annotations

import datetime as dt
import io
import os
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

openpyxl = pytest.importorskip("openpyxl")

from jobs import ingest_efw as ing                       # noqa: E402
from updater.errors import DefinitiveError               # noqa: E402
from updater.strategies.fetchers import efw             # noqa: E402

XLSX_URL = "https://efotw.org/downloads/EFW_2027_For_Researchers.xlsx"
PAGE = ('<html><head><script type="application/ld+json">{"@context": "https://schema.org", '
        '"@type": "Dataset", "name": "EFW", "distribution": [{"@type": "DataDownload", '
        '"contentUrl": "%s"}]}</script></head><body>dataset</body></html>' % XLSX_URL)

HEADER = ["Year", "ISO_Code", "Countries", "ECONOMIC FREEDOM ALL AREAS", "EFW RANK", "EFW QUARTILE",
          "1Ai Government consumption", "data", "Area 1 Size of Government", "Area 1 Rank",
          "Gender Disparity Index",
          "Area 2 Legal System & Property Rights -- Without Gender Adjustment",
          "Area 2 Legal System & Property Rights -- With Gender Adjustment", "Area 2 Rank",
          "Area 3 Sound Money", "Area 3 Rank",
          "Area 4 Freedom to trade internationally", "Area 4 Rank",
          "Area 5 Regulation", "Area 5 Rank"]


def _row(year, iso, name, base):
    """One jurisdiction-year; values derived from `base` so every measure is distinguishable."""
    return [year, iso, name, f"{base:.2f}", 1 if iso == "AAA" else 2, "1",
            base + 0.111, "12.3", base + 0.101, 3,                 # 1Ai, data, area1, area1_rank
            0.9, base + 0.202, base + 0.303, 4,                    # GDI, area2 WITHOUT, area2 WITH, rank
            str(base + 0.404), 5, base + 0.505, 6, base + 0.606, 7]


def make_xlsx(rows=None, header=HEADER, sheet="EFW Ratings") -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = sheet
    ws.append([None] * 6 + ["Area 1: Size of Government"])     # banner over the 1Ai column
    ws.append([None] * 6 + ["1A"])
    ws.append([None] * 6 + ["1Ai"])
    ws.append(header)
    if rows is None:
        rows = [_row(2024, "AAA", "Aland", 7.0), _row(2024, "BBB", "Borduria", 5.0),
                _row(2000, "AAA", "Aland", 6.0), _row(2000, "BBB", "Borduria", 4.0)]
        rows[3][8] = ""                       # a blank cell: BBB area1 2000 has no value
    for r in rows:
        ws.append(r)
    wb.create_sheet("EFW Panel Dataset").append(["Year", "ISO_Code", "Countries"])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


class _Resp:
    def __init__(self, status=200, content=b"", ctype="text/html"):
        self.status_code = status
        self.content = content
        self.text = content.decode("utf-8", "replace")
        self.headers = {"Content-Type": ctype}


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    monkeypatch.setattr(efw.config, "source_dir", lambda sid: str(tmp_path / sid))
    monkeypatch.setattr(efw.config, "STATE_DB", str(tmp_path / "state.db"))
    efw._PROBED.clear()
    return tmp_path / "efw" / "efw.parquet"


def serve(monkeypatch, workbook=None, page=PAGE, page_status=200, xlsx_status=200, xlsx_exc=None):
    body = make_xlsx() if workbook is None else workbook

    def fake_get(url, headers=None, timeout=None):
        if url == ing.DATASET_PAGE:
            return _Resp(page_status, page.encode())
        if xlsx_exc is not None:
            raise xlsx_exc
        return _Resp(xlsx_status, body, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    monkeypatch.setattr(efw.requests, "get", fake_get)


def table(path):
    t = pq.read_table(path)
    return {(k, d): v for k, d, v in zip(*(t.column(c).to_pylist()
                                          for c in ("series_key", "obs_date", "value")))}


# ---------------------------------------------------------------- parse + mapping

def test_parse_maps_all_13_measures_by_header():
    tbl, countries, labels, skipped = ing.build_table_xlsx(make_xlsx())
    got = {(k, d): v for k, d, v in zip(*(tbl.column(c).to_pylist()
                                          for c in ("series_key", "obs_date", "value")))}
    d = dt.date(2024, 12, 31)
    assert got[("AAA:index", d)] == 7.0
    assert got[("AAA:rank", d)] == 1.0 and got[("BBB:rank", d)] == 2.0
    assert got[("AAA:quartile", d)] == 1.0
    assert got[("AAA:area1", d)] == pytest.approx(7.101)          # not the 1Ai column (7.111)
    assert got[("AAA:area2", d)] == pytest.approx(7.303)          # WITH gender adjustment
    assert got[("AAA:area3", d)] == pytest.approx(7.404)          # numeric text parsed
    assert got[("AAA:area4", d)] == pytest.approx(7.505)
    assert got[("AAA:area5", d)] == pytest.approx(7.606)
    assert [got[(f"AAA:area{i}_rank", d)] for i in range(1, 6)] == [3, 4, 5, 6, 7]
    assert {k.split(":")[1] for k, _ in got} == set(ing.MEASURES) and len(ing.MEASURES) == 13
    assert ("BBB:area1", dt.date(2000, 12, 31)) not in got        # blank cell -> no row
    assert len(got) == 4 * 13 - 1 and skipped == 0
    assert countries == {"AAA": "Aland", "BBB": "Borduria"}
    assert labels["area2"] == "Legal Sys & Prop. Rights (Adj.)"   # API-era label kept (no retitle)


def test_area2_is_the_gender_adjusted_column_not_the_unadjusted_one():
    tbl, *_ = ing.build_table_xlsx(make_xlsx())
    v = dict(zip(zip(tbl.column("series_key").to_pylist(), tbl.column("obs_date").to_pylist()),
                 tbl.column("value").to_pylist()))
    assert v[("BBB:area2", dt.date(2024, 12, 31))] == pytest.approx(5.303)
    assert v[("BBB:area2", dt.date(2024, 12, 31))] != pytest.approx(5.202)


def test_header_found_by_content_not_banner_rows():
    # one extra banner row pushes the header to row 5; the banner "Area 1: Size of Government"
    # sits over the 1Ai column and must never be read as the area1 header
    wb = openpyxl.load_workbook(io.BytesIO(make_xlsx()))
    wb["EFW Ratings"].insert_rows(1)
    buf = io.BytesIO(); wb.save(buf)
    tbl, *_ = ing.build_table_xlsx(buf.getvalue())
    assert tbl.num_rows == 4 * 13 - 1


@pytest.mark.parametrize("mutate", ["drop_area2_with", "duplicate_rank", "no_iso_header"])
def test_missing_or_ambiguous_header_is_a_layout_error(mutate):
    h = list(HEADER)
    if mutate == "drop_area2_with":
        h[12] = "Area 2 Something Else"
    elif mutate == "duplicate_rank":
        h[13] = "Area 1 Rank"
    else:
        h[1] = "ISO"
    with pytest.raises(ing.LayoutError):
        ing.build_table_xlsx(make_xlsx(header=h))


def test_missing_sheet_and_non_xlsx_are_layout_errors():
    with pytest.raises(ing.LayoutError):
        ing.build_table_xlsx(make_xlsx(sheet="Ratings"))
    with pytest.raises(ing.LayoutError):
        ing.build_table_xlsx(b"PK\x03\x04 not really a zip")


def test_discover_reads_jsonld_then_links_and_stays_on_the_publisher_host():
    assert ing.discover_xlsx_url(PAGE) == XLSX_URL
    assert ing.discover_xlsx_url('<a href="/downloads/EFW_2028_X.xlsx">x</a>') == \
        "https://efotw.org/downloads/EFW_2028_X.xlsx"
    assert ing.discover_xlsx_url('<a href="https://evil.example/EFW_2029.xlsx">x</a>') is None
    assert ing.discover_xlsx_url("<html>nothing</html>") is None
    two = PAGE + '<a href="https://efotw.org/downloads/EFW_2026_For_Researchers.xlsx">old</a>'
    assert ing.discover_xlsx_url(two.replace("application/ld+json", "x")) == XLSX_URL  # newest edition


# ---------------------------------------------------------------- the fetcher

def test_update_writes_the_store_through_blob(store, monkeypatch):
    serve(monkeypatch)
    calls = []
    real = efw.blob.write_table_atomic
    monkeypatch.setattr(efw.blob, "write_table_atomic",
                        lambda p, t, **kw: (calls.append(p), real(p, t, **kw)))
    res = efw.update(None, None)
    assert res.status == "ok"
    assert calls == [str(store)]                  # R36: the store write is blob-routed
    got = table(store)
    assert len(got) == 51 and got[("AAA:area2", dt.date(2024, 12, 31))] == pytest.approx(7.303)
    assert res.series_cursors["AAA:index"] == "2024-12-31" and len(res.series_cursors) == 26


def test_probe_token_names_the_url_and_update_parses_the_probed_bytes(store, monkeypatch):
    serve(monkeypatch)
    tok = efw.current_vintage(None)
    assert tok.startswith(XLSX_URL + "#sha1:")
    monkeypatch.setattr(efw.requests, "get", lambda *a, **k: pytest.fail("update re-downloaded"))
    assert efw.update(None, None).status == "ok"


def test_fallback_url_when_the_page_lists_no_workbook(store, monkeypatch):
    seen = []
    body = make_xlsx()

    def fake_get(url, headers=None, timeout=None):
        seen.append(url)
        if url == ing.DATASET_PAGE:
            return _Resp(200, b"<html>no links</html>")
        return _Resp(200, body)
    monkeypatch.setattr(efw.requests, "get", fake_get)
    res = efw.update(None, None)
    assert res.status == "ok"
    assert seen[-1] == ing.FALLBACK_XLSX_URL
    assert "fallback" in res.error and ing.FALLBACK_XLSX_URL in res.error   # said, not silent


def test_a_tie_between_listed_workbooks_is_structural_not_the_fallback(store, monkeypatch):
    seen = []
    page = ('<a href="https://efotw.org/downloads/EFW_2027_For_Researchers.xlsx">a</a>'
            '<a href="https://efotw.org/downloads/EFW_2027_Researchers_Panel.xlsx">b</a>')

    def fake_get(url, headers=None, timeout=None):
        seen.append(url)
        if url == ing.DATASET_PAGE:
            return _Resp(200, page.encode())
        return _Resp(200, make_xlsx())
    monkeypatch.setattr(efw.requests, "get", fake_get)
    with pytest.raises(DefinitiveError, match="EFW_2027_Researchers_Panel"):
        efw.update(None, None)
    assert seen == [ing.DATASET_PAGE]          # the fallback (last edition) was NOT read


def test_researchers_file_is_preferred_before_the_year():
    page = ('<a href="https://efotw.org/downloads/EFW_2027_Panel.xlsx">p</a>'
            '<a href="https://efotw.org/downloads/EFW_2027_For_Researchers.xlsx">r</a>')
    assert ing.discover_xlsx_url(page) == "https://efotw.org/downloads/EFW_2027_For_Researchers.xlsx"
    assert ing.choose_xlsx(["https://efotw.org/downloads/A_2027.xlsx",
                            "https://efotw.org/downloads/B_2027.xlsx"]) is None


def test_repeated_jurisdiction_year_is_a_layout_error():
    rows = [_row(2024, "AAA", "Aland", 7.0), _row(2024, "AAA", "Aland", 7.1)]
    with pytest.raises(ing.LayoutError, match="appears twice"):
        ing.build_table_xlsx(make_xlsx(rows=rows))


def test_absent_store_is_a_first_write_and_says_so(store, monkeypatch):
    serve(monkeypatch)
    res = efw.update(None, None)
    assert res.status == "ok" and "no overwrite guard applied" in res.error and "absent" in res.error


def test_unreadable_store_is_transient_and_keeps_the_store(store, monkeypatch):
    _seed(store, [("AAA:index", dt.date(2000, 12, 31), 1.0)])
    before = store.read_bytes()

    def boom(*a, **k):
        raise OSError("footer read failed")
    monkeypatch.setattr(efw.blob, "read_table", boom)
    serve(monkeypatch)
    res = efw.update(None, None)
    assert res.status == "partial" and "cannot be read" in res.error
    assert store.read_bytes() == before


def test_skipped_cells_are_counted_in_the_note(store, monkeypatch):
    rows = [_row(2024, "AAA", "Aland", 7.0), _row(2024, "BBB", "Borduria", 5.0)]
    rows[1][14] = "n.a.x"                       # non-numeric text in a mapped column
    serve(monkeypatch, workbook=make_xlsx(rows=rows))
    res = efw.update(None, None)
    assert res.status == "ok" and "1 workbook cell(s)/row(s) skipped" in res.error


def test_html_404_for_the_workbook_is_structural_and_says_404(store, monkeypatch):
    serve(monkeypatch, workbook=b"<!DOCTYPE html><title>Page not found</title>", xlsx_status=404)
    with pytest.raises(DefinitiveError, match="HTTP 404"):
        efw.update(None, None)
    assert not store.exists()


def test_200_html_body_is_structural_not_xlsx(store, monkeypatch):
    serve(monkeypatch, workbook=b"<!DOCTYPE html><title>Page not found</title>")
    with pytest.raises(DefinitiveError, match="not an xlsx"):
        efw.update(None, None)


def test_workbook_without_the_sheet_is_structural(store, monkeypatch):
    serve(monkeypatch, workbook=make_xlsx(sheet="Other"))
    with pytest.raises(DefinitiveError, match="EFW Ratings"):
        efw.update(None, None)


@pytest.mark.parametrize("exc", [requests.ConnectionError("reset"), requests.Timeout("slow")])
def test_network_error_is_transient(store, monkeypatch, exc):
    serve(monkeypatch, xlsx_exc=exc)
    res = efw.update(None, None)
    assert res.status == "partial" and "transient" in res.error


def test_5xx_is_transient(store, monkeypatch):
    serve(monkeypatch, page_status=503)
    assert efw.update(None, None).status == "partial"


def test_probe_returns_none_instead_of_raising(store, monkeypatch):
    serve(monkeypatch, workbook=b"<html>404</html>", xlsx_status=404)
    assert efw.current_vintage(None) is None


def _seed(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                             "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                             "value": pa.array([float(r[2]) for r in rows], pa.float64())}), path)


def test_never_shrink_keeps_the_store(store, monkeypatch):
    rows = [(f"AAA:x{i}", dt.date(2000 + i % 20, 12, 31), i) for i in range(200)]
    _seed(store, rows)
    serve(monkeypatch)
    with pytest.raises(DefinitiveError, match="never-shrink"):
        efw.update(None, None)
    assert len(table(store)) == 200


def test_key_containment_refuses_a_snapshot_that_loses_a_series(store, monkeypatch):
    _seed(store, [("ZZZ:index", dt.date(2000, 12, 31), 1.0)])
    serve(monkeypatch)
    with pytest.raises(DefinitiveError, match="key containment"):
        efw.update(None, None)


def test_newest_year_may_not_go_back(store, monkeypatch):
    _seed(store, [("AAA:index", dt.date(2025, 12, 31), 1.0)])
    serve(monkeypatch)
    with pytest.raises(DefinitiveError, match="older than the stored"):
        efw.update(None, None)


def test_withdrawn_points_are_bounded_and_named(store, monkeypatch):
    # 4 jurisdiction-years in the store, one (BBB 2000) withdrawn by the new edition
    full = ing.build_table_xlsx(make_xlsx())[0]
    _seed(store, list(zip(full.column("series_key").to_pylist(),
                          full.column("obs_date").to_pylist(), full.column("value").to_pylist())))
    rows = [_row(2024, "AAA", "Aland", 7.5), _row(2024, "BBB", "Borduria", 5.0),
            _row(2000, "AAA", "Aland", 6.0), _row(2000, "BBB", "Borduria", 4.0),
            _row(2001, "AAA", "Aland", 6.1)]
    rows[3][3] = ""                                   # BBB index 2000 withdrawn
    rows[3][8] = ""
    serve(monkeypatch, workbook=make_xlsx(rows=rows))
    monkeypatch.setattr(efw, "DROP_FLOOR", 0.5)
    res = efw.update(None, None)
    assert res.status == "ok" and "BBB:index@2000-12-31" in res.error and "withdrawn" in res.error
    monkeypatch.setattr(efw, "DROP_FLOOR", 0.001)
    _seed(store, list(zip(full.column("series_key").to_pylist(),
                          full.column("obs_date").to_pylist(), full.column("value").to_pylist())))
    with pytest.raises(DefinitiveError, match="withdraws 1 of 51"):
        efw.update(None, None)


def test_identical_snapshot_is_no_change_and_revision_is_a_change(store, monkeypatch):
    serve(monkeypatch)
    res = efw.update(None, None)
    assert res.status == "ok"
    con = sqlite3.connect(efw.config.STATE_DB)        # the CSV step of that pass is recorded
    con.execute("CREATE TABLE build_receipt(source_id TEXT, unit_id TEXT, receipt TEXT)")
    con.execute("INSERT INTO build_receipt VALUES('efw', '_all', ?)", (res.build_receipt,))
    con.commit()
    con.close()
    res = efw.update(None, None)
    assert res.status == "no_change" and res.merged_rows == 0
    rows = [_row(2024, "AAA", "Aland", 7.0), _row(2024, "BBB", "Borduria", 5.0),
            _row(2000, "AAA", "Aland", 6.0), _row(2000, "BBB", "Borduria", 4.0)]
    rows[3][8] = ""
    rows[0][14] = "9.99"                              # a revised area3 value, same row count
    serve(monkeypatch, workbook=make_xlsx(rows=rows))
    res = efw.update(None, None)
    assert res.status == "ok" and res.merged_rows == 51
    assert table(store)[("AAA:area3", dt.date(2024, 12, 31))] == 9.99


def test_no_url_of_the_dead_api_remains():
    src = open(efw.__file__, encoding="utf-8").read().split('"""', 2)[2]
    assert "api/v1/ftw_get_all_data" not in src
    assert "api/v1/ftw_get_all_data" not in open(ing.__file__, encoding="utf-8").read().split('"""', 2)[2]
