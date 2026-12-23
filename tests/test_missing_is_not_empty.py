"""A missing answer for something of which we hold rows is an error, never "no data" (2026-12-23).

Nine dead addresses of epu read as a quiet month for as long as they were dead, because a 404 was counted as an empty
sub-unit. Other fetchers did the same. Each source below has one planted fault: the publisher no longer serves one
thing that we hold. The pass must name it, be partial, and still merge the rest.
"""
import datetime as dt
import json
import types

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from updater.errors import DefinitiveError
from updater.strategies.fetchers import _ended_tables
from updater.strategies.fetchers._common import HeldKeys, Tally, finalize

UNIT = types.SimpleNamespace(unit_id="_all", key="x/_all", config={})
LONG_AGO = dt.date(2000, 12, 31)


def _store(path, keys, dates=None):
    """A stored parquet with one row for each key."""
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"series_key": pa.array(keys, pa.string()),
                             "obs_date": pa.array(dates or [LONG_AGO] * len(keys), pa.date32()),
                             "value": pa.array([1.0] * len(keys), pa.float64())}), path)
    return path


def _answer(status=200, content=b"", js=None, headers=None):
    return types.SimpleNamespace(status_code=status, content=content, headers=headers or {}, json=lambda: js)


@pytest.fixture
def here(monkeypatch, tmp_path):
    """The source's store is tmp_path, and no test waits."""
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)

    def go(module):
        monkeypatch.setattr(module.config, "source_dir", lambda s: str(tmp_path))
        if hasattr(module, "RATE"):
            monkeypatch.setattr(module, "RATE", 0)
        if hasattr(module, "time"):
            monkeypatch.setattr(module.time, "sleep", lambda s: None)
        return tmp_path
    return go


@pytest.fixture
def ended(monkeypatch):
    """Write one name into the list of ended things, as a person does."""
    def go(source, name):
        monkeypatch.setitem(_ended_tables.ENDED, source, {name: ("2026-12-23", "seen by a person on the page")})
    return go


# ---- the rule -------------------------------------------------------------------------------------------------------

def test_missing_with_stored_rows_is_partial_and_named():
    t = Tally()
    t.added_unit(5)
    t.missing_unit("src", "TAB1", "HTTP 404", held=True)
    res = finalize(t, 10, None, source="src")
    assert res.status == "partial" and "TAB1: HTTP 404" in res.error


def test_missing_without_stored_rows_is_empty_as_before():
    t = Tally()
    t.missing_unit("src", "TAB1", "HTTP 404", held=False)
    assert (t.empty, t.transient) == (1, 0) and finalize(t, 0, None, source="src").status == "no_change"


def test_an_ended_table_is_no_error_and_the_note_counts_it(ended, capsys):
    ended("src", "TAB1")
    t = Tally()
    t.missing_unit("src", "TAB1", "HTTP 404", held=True)
    t.missing_unit("other", "TAB1", "HTTP 404", held=True)
    assert t.transient == 1, "the list belongs to one source"
    t = Tally()
    t.missing_unit("src", "TAB1", "HTTP 404", held=True)
    res = finalize(t, 10, None, source="src")
    assert res.status == "no_change" and "1 ended by the publisher" in res.error
    assert "TAB1" in capsys.readouterr().out
    assert "csv_derive failed" in (res.error + "; csv_derive failed 3/36")[:72], "the mail shows about 72 characters"


def test_a_whole_publisher_that_answers_404_is_still_a_stop():
    """The old guard: more than ten sub-units and every one empty or missing."""
    t = Tally()
    for i in range(10):
        t.missing_unit("src", f"TAB{i}", "HTTP 404", held=True)
    t.empty_unit()
    with pytest.raises(DefinitiveError, match="TAB0"):
        finalize(t, 10, None, source="src")


@pytest.mark.parametrize("entry", [("2026-12-23", "gone"), ("23 Dec 2026", "x" * 60), ("2999-01-01", "x" * 60), "x"])
def test_an_ended_entry_without_a_date_or_evidence_is_refused(entry):
    with pytest.raises(ValueError, match="TAB1"):
        _ended_tables.check({"src": {"TAB1": entry}})


def test_the_list_in_the_code_is_admissible():
    _ended_tables.check(_ended_tables.ENDED)


def test_held_keys_reads_the_first_parts_of_the_stored_keys(tmp_path):
    held = HeldKeys(str(_store(tmp_path / "s.parquet", ["A:x:1", "A:y:1"])), 2)
    assert "A:x" in held and "A:z" not in held
    assert "A:x" not in HeldKeys(str(tmp_path / "absent.parquet"), 2)


# ---- one planted fault for each source --------------------------------------------------------------------------------


def test_edgar_jrc(here, monkeypatch):
    from updater.strategies.fetchers import edgar_jrc as m
    d = here(m)
    _store(d / "edgar_jrc.parquet", ["EDGAR:G1:USA", "EDGAR:G2:USA"])
    monkeypatch.setattr(m, "DATASETS", [(g, f"{g}.zip", "http://x/") for g in ("G1", "G2", "G3")])
    monkeypatch.setattr(m, "_parse_zip", lambda data, gas: ([f"EDGAR:{gas}:USA"], [dt.date(2024, 12, 31)], [2.0]))
    monkeypatch.setattr(m.requests, "get", lambda url, **k: _answer(200, b"PK" + b"x" * 2000) if "G2" in url else _answer(404))
    res = m.update(UNIT, None)
    assert res.status == "partial" and "G1: HTTP 403 or 404 at http://x/G1.zip" in res.error
    assert "G3" not in res.error, "nothing of G3 is stored"
    assert pq.read_metadata(d / "edgar_jrc.parquet").num_rows == 3, "G2 is merged, and the row of G1 stays"


def test_edgar_jrc_a_page_of_the_server_with_status_200_is_an_outage(here, monkeypatch):
    from updater.strategies.fetchers import edgar_jrc as m
    d = here(m)
    _store(d / "edgar_jrc.parquet", ["EDGAR:G1:USA", "EDGAR:G2:USA"])
    monkeypatch.setattr(m, "DATASETS", [(g, f"{g}.zip", "http://x/") for g in ("G1", "G2")])
    page = b"<!DOCTYPE html>This service is temporarily unavailable" + b" " * 2000
    monkeypatch.setattr(m.requests, "get", lambda url, **k: _answer(200, page))
    res = m.update(UNIT, None)
    assert res.status == "partial" and "G1: fetch failed" in res.error, "no schema break: the source must not raise"
    assert pq.read_metadata(d / "edgar_jrc.parquet").num_rows == 2


def test_damodaran(here, monkeypatch):
    from updater.strategies.fetchers import damodaran as m
    d = here(m)
    _store(d / "damodaran.parquet", ["DAMODARAN:a:x:US", "DAMODARAN:b:x:US"])
    ing = types.SimpleNamespace(
        ANNUAL_DATASETS=[(n, f"http://x/{n}.xlsx", "country") for n in ("a", "b", "c")],
        parse_dataset=lambda data, ds, url, sheets: ([f"DAMODARAN:{ds}:x:US"], [dt.date(2026, 1, 1)], [2.0]))
    monkeypatch.setattr(m, "_ingest_mod", lambda: ing)
    monkeypatch.setattr(m.requests, "get",
                        lambda url, **k: _answer(200, b"x" * 2000) if "/b." in url else _answer(404, b"gone"))
    res = m.update(UNIT, None)
    assert res.status == "partial" and "a: HTTP 404, 4 bytes, no workbook at http://x/a.xlsx" in res.error
    assert "c.xlsx" not in res.error, "nothing of c is stored"
    assert pq.read_metadata(d / "damodaran.parquet").num_rows == 3


def test_ggdc(here, monkeypatch):
    from updater.strategies.fetchers import ggdc as m
    d = here(m)
    _store(d / "pwt10.parquet", ["PWT10:USA:rgdpe"])
    monkeypatch.setattr(m, "_ingest_mod", lambda: types.SimpleNamespace(
        PWT_URL="http://x/10", PWT11_URL="http://x/11", MADDISON_URL="http://x/20", MAD23_URL="http://x/23",
        PWT_ID_COLS=set()))
    monkeypatch.setattr(m, "_parse_panel", lambda *a: (["PWT11:USA:rgdpe"], [dt.date(2023, 12, 31)], [2.0]))
    monkeypatch.setattr(m.requests, "get",
                        lambda url, **k: _answer(200, b"x" * 20_000) if url.endswith("/11") else _answer(404))
    res = m.update(UNIT, None)
    assert res.status == "partial" and "pwt10.parquet: HTTP 404, 0 bytes, no workbook at http://x/10" in res.error
    assert "maddison" not in res.error, "nothing of it is stored"
    assert (d / "pwt11.parquet").exists() and pq.read_metadata(d / "pwt10.parquet").num_rows == 1


@pytest.mark.parametrize("fault,says", [(_answer(404), "HTTP 404 at http://x/a"), (_answer(200, b"-"), "0 rows")])
def test_un_wpp(here, monkeypatch, fault, says):
    from updater.strategies.fetchers import un_wpp as m
    d = here(m)
    _store(d / "a.parquet", ["WPP:a:1"])
    monkeypatch.setattr(m, "_targets", lambda: [(n, f"http://x/{n}", f"{n}.parquet") for n in ("a", "b")])
    monkeypatch.setattr(m.ig, "parse_wpp_csv", lambda content, label: (
        ([], [], []) if content == b"-" else ([f"WPP:{label}:1"], [dt.date(2026, 1, 1)], [2.0])))
    monkeypatch.setattr(m.requests, "get", lambda url, **k: fault if url.endswith("/a") else _answer(200, b"good"))
    res = m.update(UNIT, None)
    assert res.status == "partial" and "a: " in res.error and says in res.error
    assert (d / "b.parquet").exists(), "the other file is merged"


@pytest.mark.parametrize("fault,says", [(_answer(404), "HTTP 404"), (_answer(200, b"<html>"), "0 rows")])
def test_rba(here, monkeypatch, fault, says):
    from updater.strategies.fetchers import rba as m
    d = here(m)
    a, b, c = (f"/statistics/tables/csv/{n}.csv" for n in "abc")
    _store(d / m.PARQUET, ["SA"])
    m._save_sidecar(str(d), {a: "Mon, 01 Dec 2025 00:00:00 GMT"})
    page = "".join(f'<a href="{x}">' for x in (a, b, c)).encode()
    good = ("\n" * 10 + "Series ID,SB\n01-Nov-2026,2.0\n").encode()
    monkeypatch.setattr(m.requests.Session, "get", lambda self, url, **k: (
        fault if url.endswith((a, c)) else _answer(200, good if url.endswith(b) else page)))
    res = m.update(UNIT, None)
    assert res.status == "partial" and a in res.error and says in res.error
    assert c not in res.error, "the file c never gave a row"
    assert set(pq.read_table(d / m.PARQUET).column("series_key").to_pylist()) == {"SA", "SB"}


def test_ssb(here, monkeypatch):
    from updater.strategies.fetchers import ssb as m
    d = here(m)
    _store(d / "grp_Aa.parquet", ["SSB:Aa0:x", "SSB:Aa1:x"])
    monkeypatch.setattr(m, "_load_catalog", lambda out_dir: [{"id": f"Aa{i}"} for i in range(4)])
    monkeypatch.setattr(m, "_group_of", lambda tid: tid[:2])
    metas = {"Aa1": {"variables": [{"code": "Tid", "time": True, "values": ["2024", "2025"]}]}}
    monkeypatch.setattr(m, "_get_meta", lambda sess, tid: metas.get(tid))
    monkeypatch.setattr(m, "_post_data", lambda sess, tid, body: None)
    res = m.update(UNIT, None)
    assert res.status == "partial"
    assert "Aa0: HTTP 400 or 404 for its metadata" in res.error
    assert "Aa1: HTTP 400 or 404 for its newer periods" in res.error
    assert "Aa2" not in res.error and "Aa3" not in res.error, "nothing of them is stored"


# The PxWeb sources. Two tables are held: one has no metadata any more, one refuses the query. A third was never stored.
META = {"variables": [{"code": "C", "values": ["x"]}, {"code": "Tid", "values": ["2000", "2001"], "time": True}]}


def _names(res, gone, refused, new):
    assert res.status == "partial", res.error
    assert f"{gone}: HTTP 400 or 404" in res.error, res.error
    assert f"{refused}: " in res.error and "2/" in res.error, res.error
    assert new not in res.error, "nothing of it is stored"


def test_stat_estonia(here, monkeypatch):
    from updater.strategies.fetchers import stat_estonia as m
    d = here(m)
    paths = ["subj/GONE.PX", "subj/REFUSED.PX", "subj/NEW.PX"]
    (d / "_catalog.json").write_text(json.dumps([{"path": p} for p in paths]), encoding="utf-8")
    _store(d / "subj.parquet", [m._table_prefix(p) + ":C=x" for p in paths[:2]])
    monkeypatch.setattr(m, "_ingester", lambda: types.SimpleNamespace(BASE="https://x", parse_jsonstat2=None))
    monkeypatch.setattr(m, "_get_meta", lambda sess, url: META if "REFUSED" in url else None)
    monkeypatch.setattr(m, "_plan_table", lambda ing, variables, stored_max, **kw: {
        "tcode": "Tid", "queries": [[{"q": 1}]], "dates": None, "n_new": 1, "n_boundary": 0, "n_rev": 0,
        "grain": "full", "per_period": 1, "d1": False, "tail_grain_changed": False})
    monkeypatch.setattr(m, "_post_data", lambda sess, url, body: None)
    _names(m.update(UNIT, None), *paths)


def test_stat_slovenia(here, monkeypatch):
    from updater.strategies.fetchers import stat_slovenia as m
    d = here(m)
    monkeypatch.setattr(m, "_out_dir", lambda: str(d))
    ids = ["AAA01S", "AAA02S", "AAA03S"]
    (d / "_catalog.json").write_text(json.dumps([{"id": f"{t}.px"} for t in ids]), encoding="utf-8")
    _store(d / "AAA.parquet", [f"SI:{t}:C=x" for t in ids[:2]])
    monkeypatch.setattr(m, "_get_meta", lambda sess, tid: {"title": "t", **META} if "02S" in tid else None)
    monkeypatch.setattr(m, "_post_query", lambda sess, tid, body: None)
    _names(m.update(UNIT, None), *ids)


def test_statfin(here, monkeypatch):
    from updater.strategies.fetchers import statfin as m
    d = here(m)
    paths = ["aaa/11a.px", "aaa/11b.px", "aaa/11c.px"]
    _store(d / "aaa.parquet", [p.replace("/", ":") + ":C=x" for p in paths[:2]])
    monkeypatch.setattr(m, "_session", lambda: None)
    monkeypatch.setattr(m, "_crawl_catalog", lambda sess: [{"path": p} for p in paths])
    monkeypatch.setattr(m, "_get_meta", lambda sess, path: META if "11b" in path else None)
    monkeypatch.setattr(m, "_post_data", lambda sess, path, body: m._NO_DATA)
    _names(m.update(UNIT, None), *paths)


def test_stat_latvia(here, monkeypatch):
    from updater.strategies.fetchers import stat_latvia as m
    d = here(m)
    tables = [{"db": "OSP_PUB", "path": f"EMP/T{i}.px"} for i in (1, 2, 3)]
    prefixes = [m._table_prefix(t["db"], t["path"]) for t in tables]
    (d / "_catalog.json").write_text(json.dumps(tables), encoding="utf-8")
    _store(d / m._group_filename("OSP_PUB", "EMP/T1.px"), [p + ":C=x" for p in prefixes[:2]])
    monkeypatch.setattr(m, "_get", lambda sess, url: META if "T2.px" in url else None)
    monkeypatch.setattr(m, "_post", lambda sess, url, body: None)
    _names(m.update(UNIT, None), *prefixes)


def test_scb(here, monkeypatch):
    from updater.strategies.fetchers import scb as m
    d = here(m)
    paths = ["AM/T1", "AM/T2", "AM/T3"]
    (d / "_catalog.json").write_text(json.dumps([{"path": p} for p in paths]), encoding="utf-8")
    _store(d / "AM.parquet", [p.replace("/", ":") + ":C=x" for p in paths[:2]])
    monkeypatch.setattr(m, "_get_meta", lambda sess, url: (META, False) if url.endswith("T2/") else (None, True))
    monkeypatch.setattr(m, "_post_data", lambda sess, url, body: (None, True))
    _names(m.update(UNIT, None), *paths)


@pytest.mark.parametrize("fault,says", [(None, "HTTP 400 or 404"), ({"value": []}, "0 rows")])
def test_who(here, monkeypatch, ended, fault, says):
    from updater.strategies.fetchers import _who_base as m
    here(m)
    monkeypatch.setattr(m, "_published_indicators", lambda source_id, prefix: ["GONE", "GOOD"])
    good = {"value": [{"IndicatorCode": "GOOD", "SpatialDim": "FRA", "TimeDim": 2024, "NumericValue": 3.0}]}
    monkeypatch.setattr(m, "_get", lambda url: good if url.endswith("GOOD") else fault)
    res = m.run("who_sdg", "WHO_SDG")
    assert res.status == "partial" and "GONE: " in res.error and says in res.error
    ended("who_sdg", "GONE")
    res = m.run("who_sdg", "WHO_SDG")
    assert res.status in ("ok", "no_change") and "1 ended by the publisher" in res.error, "a person looked"


def test_worldbank_wdi(here, monkeypatch):
    from updater.strategies.fetchers import worldbank_wdi as m
    d = here(m)
    path = _store(d / "s.parquet", ["WDI:GONE:FRA", "WDI:QUIET:FRA"])
    good = [{"pages": 2}, [{"value": 3.0, "countryiso3code": "FRA", "date": "2024"}]]
    says = [{"message": [{"id": "175", "value": "The indicator was not found."}]}]
    answers = {("GONE", 1): says, ("NEW", 1): None, ("QUIET", 1): [{"pages": 1}, []], ("GOOD", 1): good,
               ("GOOD", 2): None}
    monkeypatch.setattr(m, "_get_json", lambda url, params: answers[url.rsplit("/", 1)[1], params["page"]])
    t, keys, dates, vals = Tally(), [], [], []
    for code in ("GONE", "NEW", "QUIET", "GOOD"):
        m._fetch_indicator(code, "2020:2026", {}, t, keys, dates, vals, HeldKeys(str(path), 2))
    assert [x.split(":")[0] for x in t.transient_ids] == ["GONE", "GOOD"], t.transient_ids
    assert t.missing == 1 and t.empty == 2, "NEW is not stored; QUIET has a data part without rows"
    assert keys == ["WDI:GOOD:FRA"], "the page that came is kept"


@pytest.mark.parametrize("fault,says", [(None, "HTTP 400 or 404"), ({"items": []}, "without rows")])
def test_unhcr(here, monkeypatch, fault, says):
    from updater.strategies.fetchers import unhcr as m
    d = here(m)
    year = dt.date.today().year
    monkeypatch.setattr(m, "ENDPOINTS", ("population", "idmc"))
    monkeypatch.setattr(m, "LOOKBACK_YEARS", 0)
    _store(d / m.PARQUET, ["population:refugees:FRA:DEU"], [dt.date(year - 1, 12, 31)])
    good = {"items": [{"year": year, "coo_iso": "FRA", "coa_iso": "DEU", "refugees": 5}], "maxPages": 1}
    monkeypatch.setattr(m, "_get_json", lambda sess, url: (
        good if "population" in url and f"year={year}" in url else fault))
    res = m.update(UNIT, None)
    assert res.status == "partial" and f"population {year - 1}: " in res.error and says in res.error
    assert "idmc" not in res.error, "nothing of idmc is stored"
    assert pq.read_metadata(d / m.PARQUET).num_rows == 2
