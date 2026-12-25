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
    def go(source, *names, again=30):
        """`again`: look again this many days from today."""
        day = dt.date.today()
        entry = ((day - dt.timedelta(days=60)).isoformat(), "seen by a person on the page of the publisher",
                 (day + dt.timedelta(days=again)).isoformat())
        _ended_tables.check({source: dict.fromkeys(names, entry)})
        monkeypatch.setitem(_ended_tables.ENDED, source, dict.fromkeys(names, entry))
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


def test_the_list_does_not_excuse_a_refused_query(ended):
    """The metadata came, so the table is there. Its newer periods are what we do not get."""
    ended("src", "TAB1")
    t = Tally()
    t.missing_unit("src", "TAB1", "query refused", held=True, refused=True)
    res = finalize(t, 10, None, source="src")
    assert res.status == "partial" and "TAB1: query refused" in res.error and not t.ended_ids


def test_an_entry_excuses_nothing_from_its_date_on(ended):
    for again, excused in ((1, True), (0, False), (-5, False)):
        ended("src", "TAB1", again=again)
        t = Tally()
        t.missing_unit("src", "TAB1", "HTTP 404", held=True)
        assert bool(t.ended_ids) is excused, again
        assert excused or "TAB1: HTTP 404, stored rows kept, its _ended_tables entry is old" in t.transient_ids[0]


def test_a_whole_publisher_that_answers_404_is_still_a_stop():
    """The old guard: more than ten sub-units and every one empty or missing."""
    t = Tally()
    for i in range(10):
        t.missing_unit("src", f"TAB{i}", "HTTP 404", held=True)
    t.empty_unit()
    with pytest.raises(DefinitiveError, match="TAB0"):
        finalize(t, 10, None, source="src")


@pytest.mark.parametrize("entry", [
    ("2026-12-23", "gone", "2027-12-23"), ("23 Dec 2026", "x" * 60, "2027-12-23"),
    ("2999-01-01", "x" * 60, "2999-06-01"), "x", ("2026-12-23", "x" * 60), ("2026-12-23", "x" * 60, "2028-12-23"),
    ("2026-12-23", "x" * 60, "2026-12-23"), ("2026-12-23", "x" * 60, "never")])
def test_an_ended_entry_without_dates_or_evidence_is_refused(entry):
    with pytest.raises(ValueError, match="TAB1"):
        _ended_tables.check({"src": {"TAB1": entry}})


def test_the_list_in_the_code_is_admissible():
    _ended_tables.check(_ended_tables.ENDED)


def test_no_two_sources_look_again_on_the_same_day():
    days = {s: {e[2] for e in names.values()} for s, names in _ended_tables.ENDED.items()}
    every = [d for ds in days.values() for d in ds]
    assert len(every) == len(set(every)), days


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
    assert res.status == "partial" and "G1: 200, not a ZIP" in res.error, "no schema break: the source must not raise"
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


def test_ssb(here, monkeypatch, ended):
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
    ended("ssb", "Aa0", "Aa1")
    res = m.update(UNIT, None)
    assert "Aa1: " in res.error and "Aa0" not in res.error, "a refused query is never an ended table"


@pytest.mark.parametrize("held", [True, False])
def test_ssb_a_403_for_a_table_that_we_hold_is_named(here, monkeypatch, held):
    """SSB answers 403 when a query is too large. The held table did not get its newer periods: it must not stand still in silence."""
    from updater.strategies.fetchers import ssb as m
    d = here(m)
    _store(d / "grp_Aa.parquet", ["SSB:Aa1:x" if held else "SSB:Aa9:x"])
    monkeypatch.setattr(m, "_load_catalog", lambda out_dir: [{"id": "Aa1"}])
    monkeypatch.setattr(m, "_group_of", lambda tid: tid[:2])
    monkeypatch.setattr(m, "_get_meta", lambda sess, tid: {
        "variables": [{"code": "Tid", "time": True, "values": ["2024", "2025"] if tid == "Aa1" else ["1990"]}]})
    posted = []

    def _post(sess, tid, body):
        posted.append(tid)
        sess.forbidden.append(tid)
    monkeypatch.setattr(m, "_post_data", _post)
    res = m.update(UNIT, None)
    assert posted == ["Aa1"] and res.status == ("partial" if held else "no_change"), res.error
    assert ("Aa1: HTTP 403 (too many cells) for its newer periods, stored rows kept" in res.error) is held, res.error


def test_ssb_asks_only_the_group_with_the_lost_table_again(here, monkeypatch):
    from updater.strategies.fetchers import ssb as m
    d, asked = here(m), []
    _store(d / "grp_Aa.parquet", ["SSB:Aa0:x"])
    _store(d / "grp_Bb.parquet", ["SSB:Bb0:x"])
    monkeypatch.setattr(m, "_load_catalog", lambda out_dir: [{"id": "Aa0"}, {"id": "Bb0"}])
    monkeypatch.setattr(m, "_group_of", lambda tid: tid[:2])
    monkeypatch.setattr(m, "_get_meta", lambda sess, tid: asked.append(tid) or (
        {"variables": [{"code": "Tid", "time": True, "values": ["1990"]}]} if tid == "Bb0" else None))
    assert _passes(m, asked) == [["Aa0", "Bb0"], ["Aa0"], ["Aa0"]]


# The PxWeb sources. Two tables are held: one has no metadata any more, one refuses the query. A third was never stored.
# Where the source stops when every table of a whole pass is empty, a fourth (BUSY) times out, so the pass is not that.
META = {"variables": [{"code": "C", "values": ["x"]}, {"code": "Tid", "values": ["2000", "2001"], "time": True}]}


def _meta_of(m, refused):
    """The faked metadata: only the refused table has some, and BUSY times out."""
    def go(sess, where):
        if "BUSY" in where:
            raise m.TransientError("pretend it timed out")
        return {"title": "t", **META} if refused in where else None
    return go


def _names(m, ended, store, gone, refused, new):
    """`store`: the source's directory. The list of ended tables excuses `gone`, and never `refused`."""
    res = m.update(UNIT, None)
    assert res.status == "partial", res.error
    assert f"{gone}: HTTP 400 or 404" in res.error, res.error
    assert f"{refused}: " in res.error and res.error.count("stored rows kept") == 2, res.error
    assert new not in res.error, "nothing of it is stored"
    ended(m.SOURCE, gone, refused)
    for f in store.glob("_*cycle.json"):
        f.unlink()
    res = m.update(UNIT, None)
    assert res.status == "partial" and f"{refused}: " in res.error and f"{gone}: " not in res.error, res.error


def test_stat_estonia(here, monkeypatch, ended):
    from updater.strategies.fetchers import stat_estonia as m
    d = here(m)
    paths = ["subj/GONE.PX", "subj/REFUSED.PX", "subj/NEW.PX"]
    (d / "_catalog.json").write_text(json.dumps([{"path": p} for p in [*paths, "subj/BUSY.PX"]]), encoding="utf-8")
    _store(d / "subj.parquet", [m._table_prefix(p) + ":C=x" for p in paths[:2]])
    monkeypatch.setattr(m, "_ingester", lambda: types.SimpleNamespace(
        BASE="https://x", parse_jsonstat2=None, parse_date=lambda c: dt.date(int(c), 12, 31), MAX_CELLS=1000))
    monkeypatch.setattr(m, "_get_meta", _meta_of(m, "REFUSED"))
    monkeypatch.setattr(m, "_plan_table", lambda ing, variables, stored_max, **kw: {
        "tcode": "Tid", "queries": [[{"code": "Tid", "selection": {"filter": "item", "values": ["2001"]}}]], "dates": None, "n_new": 1, "n_boundary": 0, "n_rev": 0,
        "grain": "full", "per_period": 1, "d1": False, "tail_grain_changed": False})
    monkeypatch.setattr(m, "_post_data", lambda sess, url, body: None)
    _names(m, ended, d, *paths)


def test_stat_slovenia(here, monkeypatch, ended):
    from updater.strategies.fetchers import stat_slovenia as m
    d = here(m)
    monkeypatch.setattr(m, "_out_dir", lambda: str(d))
    ids = ["AAA01S", "AAA02S", "AAA03S"]
    monkeypatch.setattr(m, "_load_catalog", lambda out_dir: [f"{t}.px" for t in [*ids, "AAABUSY"]])
    _store(d / "AAA.parquet", [f"SI:{t}:C=x" for t in ids[:2]])
    monkeypatch.setattr(m, "_get_meta", _meta_of(m, "02S"))
    monkeypatch.setattr(m, "_post_query", lambda sess, tid, body: None)
    _names(m, ended, d, *ids)


def test_statfin(here, monkeypatch, ended):
    from updater.strategies.fetchers import statfin as m
    d = here(m)
    paths = ["aaa/11a.px", "aaa/11b.px", "aaa/11c.px"]
    _store(d / "aaa.parquet", [p.replace("/", ":") + ":C=x" for p in paths[:2]])
    monkeypatch.setattr(m, "_session", lambda: None)
    monkeypatch.setattr(m, "_crawl_catalog", lambda sess: [{"path": p} for p in [*paths, "aaa/BUSY.px"]])
    monkeypatch.setattr(m, "_get_meta", _meta_of(m, "11b"))
    monkeypatch.setattr(m, "_post_data", lambda sess, path, body: m._NO_DATA)
    _names(m, ended, d, *paths)


def test_stat_latvia(here, monkeypatch, ended):
    from updater.strategies.fetchers import stat_latvia as m
    d = here(m)
    tables = [{"db": "OSP_PUB", "path": f"EMP/T{i}.px"} for i in (1, 2, 3)]
    prefixes = [m._table_prefix(t["db"], t["path"]) for t in tables]
    (d / "_catalog.json").write_text(json.dumps(tables), encoding="utf-8")
    _store(d / m._group_filename("OSP_PUB", "EMP/T1.px"), [p + ":C=x" for p in prefixes[:2]])
    monkeypatch.setattr(m, "_get", lambda sess, url: META if "T2.px" in url else None)
    monkeypatch.setattr(m, "_post", lambda sess, url, body: None)
    _names(m, ended, d, *prefixes)


def test_scb(here, monkeypatch, ended):
    from updater.strategies.fetchers import scb as m
    d = here(m)
    paths = ["AM/T1", "AM/T2", "AM/T3"]
    (d / "_catalog.json").write_text(json.dumps([{"path": p} for p in paths]), encoding="utf-8")
    _store(d / "AM.parquet", [p.replace("/", ":") + ":C=x" for p in paths[:2]])
    monkeypatch.setattr(m, "_get_meta", lambda sess, url: (META, False) if url.endswith("T2/") else (None, True))
    monkeypatch.setattr(m, "_post_data", lambda sess, url, body: (None, True))
    _names(m, ended, d, *paths)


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
    cut = [{"pages": 2}, [{"value": 4.0, "countryiso3code": "FRA", "date": "2024"}]]
    says = [{"message": [{"id": "175", "value": "The indicator was not found."}]}]
    answers = {("GONE", 1): says, ("NEW", 1): None, ("QUIET", 1): [{"pages": 1}, []], ("GOOD", 1): good,
               ("GOOD", 2): None, ("CUT", 1): cut, ("CUT", 2): [{"pages": 2}, []]}
    monkeypatch.setattr(m, "_get_json", lambda url, params: answers[url.rsplit("/", 1)[1], params["page"]])
    t, keys, dates, vals = Tally(), [], [], []
    for code in ("GONE", "NEW", "QUIET", "GOOD", "CUT"):
        m._fetch_indicator(code, "2020:2026", {}, t, keys, dates, vals, HeldKeys(str(path), 2))
    assert [x.split(":")[0] for x in t.transient_ids] == ["GONE", "GOOD", "CUT"], t.transient_ids
    assert t.transient_ids[2] == "CUT: page 2 of 2 came without rows" and not t.added
    assert t.missing == 1 and t.empty == 2, "NEW is not stored; QUIET has a data part without rows"
    assert keys == ["WDI:GOOD:FRA", "WDI:CUT:FRA"], "the page that came is kept"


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
        good if "/population/?" in url and f"year={year}" in url else fault))       # the base address has the word too
    res = m.update(UNIT, None)
    assert res.status == "partial" and f"population {year - 1}: " in res.error and says in res.error
    assert "idmc" not in res.error, "nothing of idmc is stored"
    assert pq.read_metadata(d / m.PARQUET).num_rows == 2


# ---- a known fault must not cost a full sweep on every run -----------------------------------------------------------

def _passes(m, asked, n=3):
    """What each of n passes asked. Every pass is partial and names the fault."""
    out = []
    for _ in range(n):
        asked.clear()
        res = m() if callable(m) else m.update(UNIT, None)
        assert res.status == "partial", res.error
        out.append(sorted(set(asked)))
    return out


def test_edgar_jrc_asks_only_the_missing_file_again(here, monkeypatch):
    from updater.strategies.fetchers import edgar_jrc as m
    d, asked = here(m), []
    _store(d / "edgar_jrc.parquet", ["EDGAR:G1:USA"])
    monkeypatch.setattr(m, "DATASETS", [(g, f"{g}.zip", "http://x/") for g in ("G1", "G2", "G3")])
    monkeypatch.setattr(m, "_parse_zip", lambda data, gas: ([f"EDGAR:{gas}:USA"], [dt.date(2024, 12, 31)], [2.0]))
    monkeypatch.setattr(m.requests, "get", lambda url, **k: asked.append(url[-6:-4]) or (
        _answer(404) if "G1" in url else _answer(200, b"PK" + b"x" * 2000)))
    assert _passes(m, asked) == [["G1", "G2", "G3"], ["G1"], ["G1"]]


def test_damodaran_asks_only_the_missing_workbook_again(here, monkeypatch):
    from updater.strategies.fetchers import damodaran as m
    d, asked = here(m), []
    _store(d / "damodaran.parquet", ["DAMODARAN:a:x:US"])
    monkeypatch.setattr(m, "_ingest_mod", lambda: types.SimpleNamespace(
        ANNUAL_DATASETS=[(n, f"http://x/{n}.xlsx", "country") for n in ("a", "b", "c")],
        parse_dataset=lambda data, ds, url, sheets: ([f"DAMODARAN:{ds}:x:US"], [dt.date(2026, 1, 1)], [2.0])))
    monkeypatch.setattr(m.requests, "get", lambda url, **k: asked.append(url[9]) or (
        _answer(404) if "/a." in url else _answer(200, b"x" * 2000)))
    assert _passes(m, asked) == [["a", "b", "c"], ["a"], ["a"]]


def test_edgar_jrc_a_refused_merge_visits_nothing_and_stays_visible(here, monkeypatch):
    """No row was stored, so every file is asked on each run, and each note has the refusal and the missing file."""
    from updater.strategies.fetchers import edgar_jrc as m
    d, asked = here(m), []
    _store(d / "edgar_jrc.parquet", ["EDGAR:G1:USA"])
    monkeypatch.setattr(m, "DATASETS", [(g, f"{g}.zip", "http://x/") for g in ("G1", "G2", "G3")])
    monkeypatch.setattr(m, "_parse_zip", lambda data, gas: ([f"EDGAR:{gas}:USA"], [dt.date(2024, 12, 31)], [2.0]))
    monkeypatch.setattr(m.requests, "get", lambda url, **k: asked.append(url[-6:-4]) or (
        _answer(404) if "G1" in url else _answer(200, b"PK" + b"x" * 2000)))

    def _refuse(*a, **k):
        raise DefinitiveError("refusing shrink")
    monkeypatch.setattr(m.merge, "merge_and_write", _refuse)
    for _ in range(3):
        asked.clear()
        res = m.update(UNIT, None)
        assert res.status == "partial" and res.error.startswith("BLOCKER"), res.error
        assert "1/3 sub-unit(s) transient-failed; will retry [G1: " in res.error, res.error
        assert "rest note" not in res.error, "nothing rests"
        assert asked == ["G1", "G2", "G3"] and not (d / "_cycle.json").exists()


@pytest.mark.parametrize("days", [0, 3, 20])
def test_damodaran_a_new_edition_during_a_rest_does_not_wait_a_year(here, monkeypatch, days):
    """An ANNUAL source. a is lost, the new edition of b and c comes out, and a comes back, early or late in the rest."""
    from updater.strategies.fetchers import damodaran as m
    d, asked, lost, edition = here(m), [], ["/a."], [2026]
    _store(d / "damodaran.parquet", ["DAMODARAN:a:x:US"])
    monkeypatch.setattr(m, "_ingest_mod", lambda: types.SimpleNamespace(
        ANNUAL_DATASETS=[(n, f"http://x/{n}.xlsx", "country") for n in ("a", "b", "c")],
        parse_dataset=lambda data, ds, url, sheets: (
            [f"DAMODARAN:{ds}:x:US"], [dt.date(edition[0], 1, 1)], [2.0])))
    monkeypatch.setattr(m.requests, "get", lambda url, **k: asked.append(url[9]) or (
        _answer(404) if any(x in url for x in lost) else _answer(200, b"x" * 2000)))
    assert _passes(m, asked, 2) == [["a", "b", "c"], ["a"]]
    f = d / "_cycle.json"
    began = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
    f.write_text(json.dumps({**json.loads(f.read_text()), "resting_since": began}))
    lost.clear()
    edition[0] = 2027
    asked.clear()
    res = m.update(UNIT, None)
    assert asked == ["a"] and res.status == "partial" and "2 deferred by budget" in res.error, res.error
    asked.clear()
    res = m.update(UNIT, None)
    assert asked == ["a", "b", "c"] and res.status == "ok", res.error
    t = pq.read_table(d / "damodaran.parquet")
    assert ("DAMODARAN:b:x:US", dt.date(2027, 1, 1)) in set(
        zip(t["series_key"].to_pylist(), t["obs_date"].to_pylist()))


def test_ggdc_asks_only_the_missing_workbook_again(here, monkeypatch):
    from updater.strategies.fetchers import ggdc as m
    d, asked = here(m), []
    _store(d / "pwt10.parquet", ["PWT10:USA:rgdpe"])
    monkeypatch.setattr(m, "_ingest_mod", lambda: types.SimpleNamespace(
        PWT_URL="http://x/10", PWT11_URL="http://x/11", MADDISON_URL="http://x/20", MAD23_URL="http://x/23",
        PWT_ID_COLS=set()))
    monkeypatch.setattr(m, "_parse_panel", lambda data, sheets, prefix, *a: (
        [f"{prefix}:USA:x"], [dt.date(2023, 12, 31)], [2.0]))
    monkeypatch.setattr(m.requests, "get", lambda url, **k: asked.append(url[-2:]) or (
        _answer(404) if url.endswith("/10") else _answer(200, b"x" * 20_000)))
    assert _passes(m, asked) == [["10", "11", "20", "23"], ["10"], ["10"]]
    assert m.update(UNIT, None).obs == 4, "the files that were not asked still count"


def test_who_asks_only_the_emptied_indicator_again(here, monkeypatch):
    from updater.strategies.fetchers import _who_base as m
    here(m)
    asked = []
    monkeypatch.setattr(m, "_published_indicators", lambda source_id, prefix: ["GONE", "GOOD", "WELL"])

    def _get(url):
        code = url.rsplit("/", 1)[1]
        asked.append(code)
        return {"value": [] if code == "GONE" else [
            {"IndicatorCode": code, "SpatialDim": "FRA", "TimeDim": 2024, "NumericValue": 3.0}]}
    monkeypatch.setattr(m, "_get", _get)
    assert _passes(lambda: m.run("who_sdg", "WHO_SDG"), asked) == [["GONE", "GOOD", "WELL"], ["GONE"], ["GONE"]]


def _deadline(allow):
    """Lets `allow` units start in one pass."""
    left = [allow]

    def spent():
        left[0] -= 1
        return left[0] < 0
    return types.SimpleNamespace(spent=spent, elapsed_min=lambda: 30.0, budget_min=30.0)


def _wdi_by_api(m, monkeypatch, d):
    """The way indicator by indicator, that a pass takes when the one file does not come."""
    monkeypatch.setattr(m, "update", lambda unit, since: m._from_api(str(d), str(d / "worldbank_wdi.parquet"), since))


def test_worldbank_wdi_passes_share_one_cycle(here, monkeypatch):
    """A pass that the budget stopped read ok. Now the passes complete one sweep, and then ask only what is gone."""
    from updater.strategies.fetchers import worldbank_wdi as m
    d, asked = here(m), []
    _wdi_by_api(m, monkeypatch, d)
    _store(d / "worldbank_wdi.parquet", ["WDI:GONE:FRA"])
    monkeypatch.setattr(m, "BATCH", 1)                       # one by one: what this test is about
    monkeypatch.setattr(m, "_country_map", lambda: {})
    monkeypatch.setattr(m, "_list_indicators", lambda: ["A", "B", "C", "GONE"])
    monkeypatch.setattr(m, "_window", lambda path, since: (2020, 2026))

    def _get(url, params):
        code = url.rsplit("/", 1)[1]
        asked.append(code)
        return None if code == "GONE" else [{"pages": 1}, [{"value": 3.0, "countryiso3code": "FRA", "date": "2024"}]]
    monkeypatch.setattr(m, "_get_json", _get)
    monkeypatch.setattr(m, "Deadline", lambda minutes=None: _deadline(2))
    res = m.update(UNIT, None)
    assert asked == ["A", "B"] and res.status == "partial" and "2 deferred by budget" in res.error, res.error
    monkeypatch.setattr(m, "Deadline", lambda minutes=None: _deadline(99))
    assert _passes(m, asked) == [["C", "GONE"], ["GONE"], ["GONE"]]
    assert set(pq.read_table(d / "worldbank_wdi.parquet").column("series_key").to_pylist()) == {
        "WDI:A:FRA", "WDI:B:FRA", "WDI:C:FRA", "WDI:GONE:FRA"}


def test_worldbank_wdi_a_merge_that_raises_leaves_every_indicator_owed(here, monkeypatch):
    from updater.strategies.fetchers import worldbank_wdi as m
    _wdi_by_api(m, monkeypatch, here(m))
    asked = []
    monkeypatch.setattr(m, "BATCH", 1)                       # one by one: what this test is about
    monkeypatch.setattr(m, "_country_map", lambda: {})
    monkeypatch.setattr(m, "_list_indicators", lambda: ["A", "B"])
    monkeypatch.setattr(m, "_get_json", lambda url, params: asked.append(url.rsplit("/", 1)[1]) or [
        {"pages": 1}, [{"value": 3.0, "countryiso3code": "FRA", "date": "2024"}]])

    def _refuse(*a, **k):
        raise DefinitiveError("pretend the guard refused")
    for _ in range(2):
        asked.clear()
        with monkeypatch.context() as mp, pytest.raises(DefinitiveError):
            mp.setattr(m.merge, "merge_and_write", _refuse)
            m.update(UNIT, None)
        assert sorted(asked) == ["A", "B"], "nothing was stored, so nothing is done"


def _after_a_refused_merge(run, m, monkeypatch, asked):
    """The budget lets a pass ask two things, and the merge refuses their rows. What does a full pass ask then?"""
    def _refuse(*a, **k):
        raise DefinitiveError("pretend the guard refused")
    monkeypatch.setattr(m, "Deadline", lambda minutes=None: _deadline(2))
    with monkeypatch.context() as mp, pytest.raises(DefinitiveError):
        mp.setattr(m.merge, "merge_and_write", _refuse)
        run()
    assert len(asked) == 2, asked
    asked.clear()
    monkeypatch.setattr(m, "Deadline", lambda minutes=None: _deadline(99))
    run()
    return sorted(asked)


def test_worldbank_wdi_a_refused_merge_of_a_part_of_the_list_marks_nothing(here, monkeypatch):
    from updater.strategies.fetchers import worldbank_wdi as m
    _wdi_by_api(m, monkeypatch, here(m))
    asked = []
    monkeypatch.setattr(m, "BATCH", 1)                       # one by one: what this test is about
    monkeypatch.setattr(m, "_country_map", lambda: {})
    monkeypatch.setattr(m, "_list_indicators", lambda: ["A", "B", "C"])
    monkeypatch.setattr(m, "_get_json", lambda url, params: asked.append(url.rsplit("/", 1)[1]) or [
        {"pages": 1}, [{"value": 3.0, "countryiso3code": "FRA", "date": "2024"}]])
    assert _after_a_refused_merge(lambda: m.update(UNIT, None), m, monkeypatch, asked) == ["A", "B", "C"]


def test_who_a_refused_merge_of_a_part_of_the_list_marks_nothing(here, monkeypatch):
    from updater.strategies.fetchers import _who_base as m
    here(m)
    asked = []
    monkeypatch.setattr(m, "_published_indicators", lambda source_id, prefix: ["A", "B", "C"])
    monkeypatch.setattr(m, "_get", lambda url: asked.append(url[-1]) or {"value": [
        {"IndicatorCode": url[-1], "SpatialDim": "FRA", "TimeDim": 2024, "NumericValue": 3.0}]})
    assert _after_a_refused_merge(lambda: m.run("who_sdg", "WHO_SDG"), m, monkeypatch, asked) == ["A", "B", "C"]


def test_unhcr_a_refused_merge_of_a_part_of_the_grid_marks_nothing(here, monkeypatch):
    from updater.strategies.fetchers import unhcr as m
    d, asked = here(m), []
    year = dt.date.today().year
    monkeypatch.setattr(m, "ENDPOINTS", ("population", "idmc"))
    monkeypatch.setattr(m, "LOOKBACK_YEARS", 0)
    _store(d / m.PARQUET, ["population:refugees:FRA:DEU"], [dt.date(year - 1, 12, 31)])
    monkeypatch.setattr(m, "_get_json", lambda sess, url: asked.append(url) or {"maxPages": 1, "items": [
        {"year": int(url.rsplit("=", 1)[1]), "coo_iso": "FRA", "coa_iso": "DEU", "refugees": 5}]})
    assert len(_after_a_refused_merge(lambda: m.update(UNIT, None), m, monkeypatch, asked)) == 4


def test_damodaran_a_refused_merge_marks_nothing(here, monkeypatch):
    """a is lost. After two passes it would be quarantined, and b and c would rest though no row of them is stored."""
    from updater.strategies.fetchers import damodaran as m
    d, asked = here(m), []
    _store(d / "damodaran.parquet", ["DAMODARAN:a:x:US"])
    monkeypatch.setattr(m, "_ingest_mod", lambda: types.SimpleNamespace(
        ANNUAL_DATASETS=[(n, f"http://x/{n}.xlsx", "country") for n in ("a", "b", "c")],
        parse_dataset=lambda data, ds, url, sheets: ([f"DAMODARAN:{ds}:x:US"], [dt.date(2026, 1, 1)], [2.0])))
    monkeypatch.setattr(m.requests, "get", lambda url, **k: asked.append(url[9]) or (
        _answer(404) if "/a." in url else _answer(200, b"x" * 2000)))

    def _refuse(*a, **k):
        raise DefinitiveError("pretend the guard refused")
    monkeypatch.setattr(m.merge, "merge_and_write", _refuse)
    for _ in range(3):
        asked.clear()
        with pytest.raises(DefinitiveError):
            m.update(UNIT, None)
        assert asked == ["a", "b", "c"]


def test_damodaran_a_store_with_the_old_keys_marks_nothing(here, monkeypatch):
    """Nothing is merged then, so no workbook counts as visited: after the store is repaired each one is asked."""
    from updater.strategies.fetchers import damodaran as m
    d, asked = here(m), []
    _store(d / "damodaran.parquet", ["DAMODARAN:a:EV:US"])
    monkeypatch.setattr(m, "_ingest_mod", lambda: types.SimpleNamespace(
        ANNUAL_DATASETS=[(n, f"http://x/{n}.xlsx", "country") for n in ("a", "b", "c")],
        parse_dataset=lambda data, ds, url, sheets: ([f"DAMODARAN:{ds}:EV__All:US"], [dt.date(2026, 1, 1)], [2.0])))
    monkeypatch.setattr(m.requests, "get", lambda url, **k: asked.append(url[9]) or _answer(200, b"x" * 2000))
    with pytest.raises(DefinitiveError, match="DOUBLED"):
        m.update(UNIT, None)
    asked.clear()
    _store(d / "damodaran.parquet", ["DAMODARAN:a:EV__All:US"])
    m.update(UNIT, None)
    assert asked == ["a", "b", "c"]


def test_who_a_whole_pass_where_everything_is_missing_is_still_a_stop(here, monkeypatch):
    from updater.strategies.fetchers import _who_base as m
    here(m)
    monkeypatch.setattr(m, "_published_indicators", lambda source_id, prefix: [f"I{i:02d}" for i in range(12)])
    monkeypatch.setattr(m, "_get", lambda url: None)
    with pytest.raises(DefinitiveError, match="all 12 attempted"):
        m.run("who_sdg", "WHO_SDG")


def test_unhcr_passes_share_one_cycle(here, monkeypatch):
    from updater.strategies.fetchers import unhcr as m
    d, asked = here(m), []
    year = dt.date.today().year
    monkeypatch.setattr(m, "ENDPOINTS", ("population", "idmc"))
    monkeypatch.setattr(m, "LOOKBACK_YEARS", 0)
    _store(d / m.PARQUET, ["population:refugees:FRA:DEU"], [dt.date(year - 1, 12, 31)])

    def _get(sess, url):
        what = f"{url.split('/')[-2]} {url.rsplit('=', 1)[1]}"
        asked.append(what)
        return None if what == f"population {year - 1}" else {"items": [], "maxPages": 1}
    monkeypatch.setattr(m, "_get_json", _get)
    monkeypatch.setattr(m, "Deadline", lambda minutes=None: _deadline(3))
    gone = f"population {year - 1}"
    assert _passes(m, asked) == [sorted([gone, f"population {year}", f"idmc {year - 1}"]),
                                 sorted([gone, f"idmc {year}"]), [gone]]


def test_who_a_pass_that_the_budget_stopped_is_not_ok(here, monkeypatch):
    from updater.strategies.fetchers import _who_base as m
    here(m)
    monkeypatch.setattr(m, "_published_indicators", lambda source_id, prefix: ["A", "B", "C"])
    monkeypatch.setattr(m, "_get", lambda url: {"value": [
        {"IndicatorCode": url[-1], "SpatialDim": "FRA", "TimeDim": 2024, "NumericValue": 3.0}]})
    monkeypatch.setattr(m, "Deadline", lambda minutes=None: _deadline(2))
    res = m.run("who_sdg", "WHO_SDG")
    assert res.status == "partial" and "1 deferred by budget" in res.error, res.error
    assert m.run("who_sdg", "WHO_SDG").status == "ok"


def test_unhcr_a_pass_that_the_budget_stopped_is_not_ok(here, monkeypatch):
    """Nothing fails. The pass reached 2 of 4, and an `ok` would make the other two wait a year."""
    from updater.strategies.fetchers import unhcr as m
    d = here(m)
    year = dt.date.today().year
    monkeypatch.setattr(m, "ENDPOINTS", ("population", "idmc"))
    monkeypatch.setattr(m, "LOOKBACK_YEARS", 0)
    _store(d / m.PARQUET, ["population:refugees:FRA:DEU"], [dt.date(year - 1, 12, 31)])
    monkeypatch.setattr(m, "_get_json", lambda sess, url: {"maxPages": 1, "items": [
        {"year": int(url.rsplit("=", 1)[1]), "coo_iso": "FRA", "coa_iso": "DEU", "refugees": 5}]})
    monkeypatch.setattr(m, "Deadline", lambda minutes=None: _deadline(2))
    res = m.update(UNIT, None)
    assert res.status == "partial" and "2 deferred by budget" in res.error, res.error
    assert m.update(UNIT, None).status == "ok", "the second pass reached the other two"


def _two_groups(m, monkeypatch, d, gone):
    """Two held groups of stat_slovenia. The tables in `gone` have no metadata; the others are current."""
    monkeypatch.setattr(m, "_out_dir", lambda: str(d))
    ids = ["AAA01S", "AAA02S", "BBB01S", "BBB02S", "BBB03S"]
    monkeypatch.setattr(m, "_load_catalog", lambda out_dir: [f"{t}.px" for t in ids])
    for g in ("AAA", "BBB"):
        _store(d / f"{g}.parquet", [f"SI:{t}:C=x" for t in ids if t[:3] == g], None)
    asked = []
    current = {"title": "t", "variables": [{"code": "C", "values": ["x"]},
                                           {"code": "Tid", "values": ["2000"], "time": True}]}
    monkeypatch.setattr(m, "_get_meta", lambda sess, tid: asked.append(tid[:6]) or (
        None if tid[:6] in gone else current))
    monkeypatch.setattr(m, "_post_query", lambda sess, tid, body: pytest.fail("nothing is newer"))
    return asked


def test_stat_slovenia_a_second_pass_of_only_missing_tables_is_no_outage(here, monkeypatch):
    """The second pass asks only the group that failed. All of its tables are missing, and SURS is well."""
    from updater.strategies.fetchers import stat_slovenia as m
    d = here(m)
    gone = ["BBB01S", "BBB02S", "BBB03S"]
    asked = _two_groups(m, monkeypatch, d, gone)
    assert m.update(UNIT, None).status == "partial"
    for _ in range(3):
        asked.clear()
        res = m.update(UNIT, None)                    # raised DefinitiveError: "all 3 attempted sub-units"
        assert res.status == "partial" and "3/3" in res.error and "BBB02S" in res.error, res.error
        assert asked == gone


def test_stat_slovenia_a_whole_pass_where_everything_is_missing_is_still_a_stop(here, monkeypatch):
    from updater.strategies.fetchers import stat_slovenia as m
    d = here(m)
    _two_groups(m, monkeypatch, d, ["AAA01S", "AAA02S", "BBB01S", "BBB02S", "BBB03S"])
    with pytest.raises(DefinitiveError, match="all 5 attempted"):
        m.update(UNIT, None)


def test_statfin_a_second_pass_of_only_missing_tables_is_no_outage(here, monkeypatch):
    from updater.strategies.fetchers import statfin as m
    d = here(m)
    paths = ["aaa/11a.px", "bbb/12a.px", "bbb/12b.px"]
    _store(d / "aaa.parquet", ["aaa:11a.px:C=x"])
    _store(d / "bbb.parquet", ["bbb:12a.px:C=x", "bbb:12b.px:C=x"])
    monkeypatch.setattr(m, "_session", lambda: None)
    monkeypatch.setattr(m, "_crawl_catalog", lambda sess: [{"path": p} for p in paths])
    asked = []
    monkeypatch.setattr(m, "_query_table", lambda sess, path, since: asked.append(path) or (
        ([], "missing") if "bbb" in path else ([], "empty")))
    monkeypatch.setattr(m, "Deadline", lambda minutes=None: _deadline(1))
    assert m.update(UNIT, None).status == "partial", "the budget stopped it after aaa: one empty table is no outage"
    monkeypatch.setattr(m, "Deadline", lambda minutes=None: _deadline(99))
    assert _passes(m, asked) == [paths[1:]] * 3


@pytest.mark.parametrize("n", [10, 11])
def test_statfin_a_first_part_of_a_cycle_where_everything_is_missing(here, monkeypatch, n):
    """The budget stops the pass after aaa. More than 10 tables, all missing, and nothing skipped: an outage."""
    from updater.strategies.fetchers import statfin as m
    d = here(m)
    paths = [f"aaa/{i}a.px" for i in range(n)] + ["bbb/12a.px"]
    _store(d / "aaa.parquet", [f"aaa:{i}a.px:C=x" for i in range(n)])
    _store(d / "bbb.parquet", ["bbb:12a.px:C=x"])
    monkeypatch.setattr(m, "_session", lambda: None)
    monkeypatch.setattr(m, "_crawl_catalog", lambda sess: [{"path": p} for p in paths])
    monkeypatch.setattr(m, "_query_table", lambda sess, path, since: ([], "missing"))
    monkeypatch.setattr(m, "Deadline", lambda minutes=None: _deadline(1))
    if n > 10:
        with pytest.raises(DefinitiveError, match="all 11 attempted"):
            m.update(UNIT, None)
    else:
        assert m.update(UNIT, None).status == "partial"


def test_statfin_a_later_part_of_a_cycle_where_everything_is_missing_is_no_outage(here, monkeypatch):
    """aaa was well in the first pass. The second reaches only bbb, with 11 missing tables, and the budget stops it."""
    from updater.strategies.fetchers import statfin as m
    d = here(m)
    paths = ["aaa/1a.px"] + [f"bbb/{i}b.px" for i in range(11)] + ["ccc/1c.px"]
    for s in ("aaa", "bbb", "ccc"):
        _store(d / f"{s}.parquet", [p.replace("/", ":") + ":C=x" for p in paths if p.startswith(s)])
    monkeypatch.setattr(m, "_session", lambda: None)
    monkeypatch.setattr(m, "_crawl_catalog", lambda sess: [{"path": p} for p in paths])
    monkeypatch.setattr(m, "_query_table", lambda sess, path, since: ([], "missing" if "bbb" in path else "empty"))
    monkeypatch.setattr(m, "Deadline", lambda minutes=None: _deadline(1))
    assert m.update(UNIT, None).status == "partial"
    res = m.update(UNIT, None)
    assert res.status == "partial" and "11/11 sub-unit(s)" in res.error, res.error


# ---- a cloud runner has no _catalog.json: a table that left the publisher's list is asked all the same ----------------

def test_stat_slovenia_asks_a_held_table_and_a_held_group_that_left_the_list(here, monkeypatch, ended):
    from updater.strategies.fetchers import stat_slovenia as m
    d = here(m)
    monkeypatch.setattr(m, "_out_dir", lambda: str(d))
    monkeypatch.setattr(m, "_load_catalog", lambda out_dir: ["AAA01S.px"])
    _store(d / "AAA.parquet", ["SI:AAA01S:C=x", "SI:AAA02S:C=x"])
    _store(d / "ZZZ.parquet", ["SI:ZZZ01S:C=x"])
    asked = []
    monkeypatch.setattr(m, "_get_meta", lambda sess, tid: asked.append(tid) or ({
        "title": "t", "variables": [{"code": "C", "values": ["x"]}, {"code": "Tid", "values": ["2000"], "time": True}]}
        if tid == "AAA01S.px" else None))
    res = m.update(UNIT, None)
    assert asked == ["AAA01S.px", "AAA02S.px", "ZZZ01S.px"]
    assert res.status == "partial" and "AAA02S: HTTP 400 or 404" in res.error and "ZZZ01S: " in res.error, res.error
    assert res.obs == 3
    ended("stat_slovenia", "AAA02S", "ZZZ01S")
    (d / "_cycle.json").unlink()
    res = m.update(UNIT, None)
    assert res.status == "no_change" and "2 ended by the publisher" in res.error, res.error


def test_stat_slovenia_the_suffix_in_capitals_is_the_same_table(here, monkeypatch, capsys):
    """SURS writes '.px' and '.PX'. AAA01S and AAA03S.PX are listed under the other form: they did not leave the
    list. AAA02S.PX did, and it is asked at its own address, not at AAA02S.PX.px. AAA04S is well."""
    from updater.strategies.fetchers import stat_slovenia as m
    d = here(m)
    monkeypatch.setattr(m, "_out_dir", lambda: str(d))
    monkeypatch.setattr(m, "_load_catalog", lambda out_dir: ["AAA01S.PX", "AAA03S.px", "AAA04S.px"])
    _store(d / "AAA.parquet", ["SI:AAA01S:C=x", "SI:AAA02S.PX:C=x", "SI:AAA03S.PX:C=x", "SI:AAA04S:C=x"])
    asked = []
    current = {"title": "t", "variables": [{"code": "C", "values": ["x"]},
                                           {"code": "Tid", "values": ["2000"], "time": True}]}
    monkeypatch.setattr(m, "_get_meta", lambda sess, tid: asked.append(tid) or (
        current if tid == "AAA04S.px" else None))
    res = m.update(UNIT, None)
    assert asked == ["AAA01S.PX", "AAA03S.px", "AAA04S.px", "AAA02S.PX"]
    assert res.status == "partial" and "3/3 sub-unit(s)" in res.error, "we hold rows of all three: " + res.error
    assert "AAA02S.PX: HTTP 400 or 404" in res.error, res.error
    assert "no new periods: AAA01S, AAA03S.PX" in capsys.readouterr().out


def test_stat_slovenia_a_refused_query_of_a_table_held_under_the_other_suffix(here, monkeypatch):
    """Its metadata came and its data query is refused. We hold rows of it, so it is not "current"."""
    from updater.strategies.fetchers import stat_slovenia as m
    d = here(m)
    monkeypatch.setattr(m, "_out_dir", lambda: str(d))
    monkeypatch.setattr(m, "_load_catalog", lambda out_dir: ["AAA01S.PX", "AAA05S.px"])
    _store(d / "AAA.parquet", ["SI:AAA01S:C=x"])
    newer = {"title": "t", "variables": [{"code": "C", "values": ["x"]},
                                         {"code": "Tid", "values": ["2000", "2001"], "time": True}]}
    asked = []
    monkeypatch.setattr(m, "_get_meta", lambda sess, tid: newer)
    monkeypatch.setattr(m, "_post_query", lambda sess, tid, body: asked.append(tid))
    res = m.update(UNIT, None)
    assert asked == ["AAA01S.PX", "AAA05S.px"]
    assert res.status == "partial" and "AAA01S.PX: HTTP 400 or 403" in res.error, res.error
    assert "AAA05S" not in res.error, "nothing of AAA05S is stored"


def test_statfin_asks_a_held_table_and_a_held_subject_that_left_the_list(here, monkeypatch, ended):
    from updater.strategies.fetchers import statfin as m
    d = here(m)
    _store(d / "aaa.parquet", ["aaa:11a.px:C=x", "aaa:11b.px:C=x"])
    _store(d / "zzz.parquet", ["zzz:11z.px:C=x"])
    monkeypatch.setattr(m, "_session", lambda: None)
    monkeypatch.setattr(m, "_crawl_catalog", lambda sess: [{"path": "aaa/11a.px"}])
    asked = []
    monkeypatch.setattr(m, "_query_table", lambda sess, path, since: asked.append(path) or (
        ([("aaa:11a.px:C=x", dt.date(2001, 12, 31), 1.0)], "data") if path == "aaa/11a.px" else ([], "missing")))
    res = m.update(UNIT, None)
    assert asked == ["aaa/11a.px", "aaa/11b.px", "zzz/11z.px"]
    assert res.status == "partial" and "aaa/11b.px: HTTP 400" in res.error and "zzz/11z.px: " in res.error, res.error
    ended("statfin", "aaa/11b.px", "zzz/11z.px")
    (d / "_cycle.json").unlink()
    res = m.update(UNIT, None)
    assert res.status == "ok" and "2 ended by the publisher" in res.error, res.error


def test_unhcr_a_later_page_without_rows_is_not_the_end(here, monkeypatch):
    from updater.strategies.fetchers import unhcr as m
    here(m)
    row = {"year": 2025, "coo_iso": "FRA", "coa_iso": "DEU", "refugees": 5}
    pages = {1: {"items": [row], "maxPages": 3}, 2: {"items": [], "maxPages": 3}}
    monkeypatch.setattr(m, "_get_json", lambda sess, url: pages[int(url.split("&page=")[1].split("&")[0])])
    with pytest.raises(m.TransientError, match="page 2 of 3 came without rows"):
        m._fetch_endpoint_year(None, "population", 2025, [], [], [])
    pages[1]["maxPages"] = 1
    assert m._fetch_endpoint_year(None, "population", 2025, [], [], []) == 1


# ---- held, and not in the publisher's list ---------------------------------------------------------------------------

def test_not_listed_is_a_count_in_every_note_and_names_in_the_log(ended, capsys):
    from updater import health
    ended("src", "OLD")
    for book, status in ((lambda t: t.added_unit(5), "ok"), (lambda t: t.deferred_unit("D"), "partial"),
                         (lambda t: t.transient_unit("X"), "partial")):
        t = Tally()
        t.added_unit(1)
        book(t)
        t.not_listed("src", ["TAB2", "TAB1", "OLD"])
        res = finalize(t, 10, None, source="src")
        assert res.status == status and "list note: 2 held, not in the publisher's list" in res.error, res.error
        assert "TAB1" not in res.error
        out = capsys.readouterr().out
        assert "TAB1, TAB2" in out and "OLD" not in out
        assert health._is_clean_deferral_note(res.error) == ("deferred" in res.error), res.error


def test_nothing_unlisted_leaves_the_note_as_it_was():
    t = Tally()
    t.added_unit(5)
    t.not_listed("src", [])
    assert finalize(t, 10, None, source="src").error == "+5 new rows"


def test_rba_counts_a_file_that_left_the_index(here, monkeypatch, capsys):
    from updater.strategies.fetchers import rba as m
    here(m)
    monkeypatch.setattr(m, "_links", lambda sess: ["/a.csv"])
    monkeypatch.setattr(m, "_load_sidecar", lambda out_dir: {"/a.csv": "x", "/gone.csv": "y"})
    monkeypatch.setattr(m, "_get", lambda sess, url, lm: ("not_modified", None, None))
    res = m.update(UNIT, None)
    assert res.status == "no_change" and "list note: 1 held" in res.error and "/gone.csv" in capsys.readouterr().out


def test_wdi_counts_an_indicator_that_left_the_list(here, monkeypatch, capsys):
    from updater.strategies.fetchers import worldbank_wdi as m
    d = here(m)
    _wdi_by_api(m, monkeypatch, d)
    _store(d / "worldbank_wdi.parquet", ["WDI:A.B:USA", "WDI:GONE:USA"])
    monkeypatch.setattr(m, "_country_map", lambda: {"US": "USA"})
    monkeypatch.setattr(m, "_list_indicators", lambda: ["A.B"])
    monkeypatch.setattr(m, "_get_json", lambda url, params, **k: [
        {"pages": 1}, [{"value": 2.0, "countryiso3code": "USA", "date": "2001"}]])
    res = m.update(UNIT, None)
    assert res.status == "ok" and "list note: 1 held" in res.error, res.error
    assert "not asked: GONE" in capsys.readouterr().out
