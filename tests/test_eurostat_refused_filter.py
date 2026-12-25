"""A flow whose filtered request Eurostat refuses is fetched whole, not booked as a broken schema.

THE DEFECT (runs since 2026-12-02). Eurostat republished the farm-structure flows (ef_*). Each pass asked
for them with &startPeriod=<year>. For 16 of 20 the answer was HTTP 413 "EXTRACTION_TOO_BIG", which http_get
returns as None and fetch_flow booked `structural`, in every pass. The same dataset without the filter answers
HTTP 200 (measured on the publisher 2026-12-23): the 5,000,000-row limit is judged on a filtered extraction.

No request leaves the machine: `http_get` is replaced by a publisher that behaves as measured.
"""
from __future__ import annotations

import datetime as dt
import gzip
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from updater.errors import DefinitiveError
from updater.strategies.fetchers import _giant, eurostat

HEADER = "DATAFLOW,LAST UPDATE,freq,geo,TIME_PERIOD,OBS_VALUE,OBS_FLAG\n"
WHOLE = (HEADER + "ESTAT:EF_X(1.0),02/12/26 23:00:00,A,FR,2020,1.5,\n"
         + "ESTAT:EF_X(1.0),02/12/26 23:00:00,A,FR,2023,2.5,\n").encode()
TAIL = (HEADER + "ESTAT:EF_X(1.0),02/12/26 23:00:00,A,FR,2023,2.5,\n").encode()


@pytest.fixture
def publisher(monkeypatch):
    """publisher(filtered, whole) sets the two answers; .urls is what was asked."""
    urls = []

    def setup(filtered, whole, refusal=413, month=None):
        """month: the answer to a request from one month (&startPeriod=YYYY-MM)."""
        def get(url, accept, timeout, seen=None, **kw):
            urls.append(url)
            start = url.split("startPeriod=")[1] if "startPeriod=" in url else None
            body = whole if start is None else month if "-" in start else filtered
            seen["status"] = refusal if body is None else 200
            return body
        monkeypatch.setattr(eurostat, "http_get", get)

    setup.urls = urls
    return setup


def test_a_refused_filter_falls_back_to_the_whole_dataset(publisher):
    publisher(None, gzip.compress(WHOLE))
    table, status = eurostat.fetch_flow("ef_x", {}, "2020-12-31", None)
    assert status == "ok"
    assert table.column("obs_date").to_pylist() == [dt.date(2020, 12, 31), dt.date(2023, 12, 31)]
    assert len(publisher.urls) == 2
    assert "startPeriod=2020" in publisher.urls[0]
    assert "startPeriod" not in publisher.urls[1] and publisher.urls[1].endswith("&compressed=true")


def test_the_whole_dataset_gives_the_same_series_key_as_the_tail(publisher):
    """The merge can only drop the overlap when both routes build the same key."""
    publisher(TAIL, gzip.compress(WHOLE))
    tail, _ = eurostat.fetch_flow("ef_x", {}, "2020-12-31", None)
    publisher(None, gzip.compress(WHOLE))
    whole, _ = eurostat.fetch_flow("ef_x", {}, "2020-12-31", None)
    assert set(tail.column("series_key").to_pylist()) == set(whole.column("series_key").to_pylist())


def test_a_filter_that_is_accepted_is_asked_once(publisher):
    publisher(TAIL, gzip.compress(WHOLE))
    table, status = eurostat.fetch_flow("ef_x", {}, "2020-12-31", None)
    assert status == "ok" and table.num_rows == 1
    assert len(publisher.urls) == 1


def test_a_flow_that_is_really_gone_is_still_structural(publisher):
    """The gate must keep this red: the filter is too big and the whole dataset is refused."""
    publisher(None, None)
    assert eurostat.fetch_flow("ef_x", {}, "2020-12-31", None) == ({"why": "HTTP 413"}, "structural")
    assert len(publisher.urls) == 2


def test_a_first_fetch_that_is_refused_is_not_asked_twice(publisher):
    """No stored date means no filter, so there is no other request to try."""
    publisher(None, None)
    assert eurostat.fetch_flow("ef_x", {}, None, None) == ({"why": "HTTP 413"}, "structural")
    assert len(publisher.urls) == 1


def test_the_row_ceiling_holds_on_the_whole_dataset(publisher, monkeypatch):
    """A whole dataset over the runner's ceiling is parked as too_big with its measured size."""
    monkeypatch.setattr(eurostat, "MAX_FLOW_ROWS", 1)
    publisher(None, gzip.compress(WHOLE))
    assert eurostat.fetch_flow("ef_x", {}, "2020-12-31", None) == ({"rows": 2}, "too_big")
    assert len(publisher.urls) == 2


# ---- E1: only 413 opens the whole dataset ---------------------------------------------------------

def test_a_400_is_reported_with_both_ends_and_never_answered_with_the_whole_dataset(publisher):
    publisher(None, gzip.compress(WHOLE), refusal=400)
    out, status = eurostat.fetch_flow("road_x", {"end": "2007"}, "2020-12-31", None)
    assert status == "structural" and len(publisher.urls) == 1
    assert "end 2007" in out["why"] and "2020-12-31" in out["why"]


def test_a_404_is_structural_after_one_request(publisher):
    publisher(None, gzip.compress(WHOLE), refusal=404)
    assert eurostat.fetch_flow("ef_x", {}, "2020-12-31", None) == ({"why": "HTTP 404"}, "structural")
    assert len(publisher.urls) == 1


@pytest.mark.parametrize("code", [400, 404, 413, 418])
def test_the_request_tells_its_caller_which_4xx_it_met(code):
    class S:
        def get(self, *a, **k):
            return type("R", (), {"status_code": code, "content": b""})()
    seen = {}
    assert _giant.http_get("u", "a", 1, session=S(), seen=seen) is None
    assert seen == {"status": code}


# ---- E2: a size belongs to one release ------------------------------------------------------------

def test_the_size_in_the_catalogue_saves_the_download(publisher):
    publisher(None, gzip.compress(WHOLE))
    out = eurostat.fetch_flow("ef_big", {"values": 40_910_661}, "2020-12-31", None)
    assert out == ({"rows": 40_910_661}, "too_big") and len(publisher.urls) == 1


# migr_asyumpctm as the publisher had it on 2026-12-23: the last month with a value differs by country.
LATE = {"LI": "2026-11", "DE": "2026-10", "BG": "2026-09", "IS": "2026-07", "FR": "2026-06"}
ASYUM = {"vintage": "22.12.2026", "end": "2026-11", "values": 6_948_189}


def _asyum(countries):
    rows = [f"ESTAT:MIGR_ASYUMPCTM(1.0),22/12/26 23:00:00,M,{c},{m},1.0,\n" for c, m in countries.items()]
    return (HEADER + "".join(rows)).encode()


def test_late_countries_arrive_with_the_whole_dataset(publisher):
    """The store already holds 2026-11 (LI). France's June and Bulgaria's September must still come in."""
    publisher(None, gzip.compress(_asyum(LATE)), month=_asyum({"AT": "2026-11"}))
    table, status = eurostat.fetch_flow("migr_asyumpctm", ASYUM, "2026-11-01", None)
    assert status == "ok" and {k.split("geo=")[1] for k in table.column("series_key").to_pylist()} == set(LATE)
    assert not [u for u in publisher.urls if "startPeriod=2026-" in u], "never a request from one month"


def test_a_monthly_flow_that_is_too_big_whole_is_parked_and_never_ok(publisher, monkeypatch):
    publisher(None, gzip.compress(_asyum(LATE)), month=_asyum({"AT": "2026-11"}))
    big = dict(ASYUM, values=40_910_661)
    assert eurostat.fetch_flow("migr_asyumpctm", big, "2026-11-01", None) == ({"rows": 40_910_661}, "too_big")
    monkeypatch.setattr(eurostat, "MAX_FLOW_ROWS", 3)                # the catalogue gives no size: counted instead
    out = eurostat.fetch_flow("migr_asyumpctm", dict(ASYUM, values=None), "2026-11-01", None)
    assert out == ({"rows": 5}, "too_big")
    assert not [u for u in publisher.urls if "startPeriod=2026-" in u]


def test_a_new_release_judges_a_parked_flow_again():
    cat = {"p1": {"vintage": "18.12.2026", "filename": "P1.parquet"}}
    row = {"status": "too_big", "too_big_rows": 58_000_000, "too_big_ceiling": 20_000_000, "too_big_parser": 1,
           "too_big_vintage": "17.12.2026"}
    cfg = {"ceiling": 20_000_000, "parser": 1}
    now = dt.datetime(2026, 12, 23, tzinfo=dt.timezone.utc)
    assert _giant._plan(cat, {"p1": row}, max_flows=9, now=now, cfg=cfg)["selected"] == ["p1"]
    same = dict(row, too_big_vintage="18.12.2026")
    assert _giant._plan(cat, {"p1": same}, max_flows=9, now=now, cfg=cfg)["selected"] == []
    assert _giant._plan(cat, {"p1": same}, max_flows=9, now=now,
                        cfg={"ceiling": 60_000_000, "parser": 1})["selected"] == ["p1"], "the desktop ceiling"


def test_the_catalogue_gives_the_end_and_the_size():
    toc = ('"title"\t"code"\t"type"\t"last update of data"\t"last table structure change"\t"data start"\t"data end"'
           '\t"values"\n"  Livestock"\t"ef_lsk_main"\t"dataset"\t"17.12.2026"\t"08.05.2026"\t"2005"\t"2023"\t40910661\n'
           '"  No size"\t"zz"\t"dataset"\t"17.12.2026"\t" "\t" "\t" "\t\n')
    cat = eurostat._parse_toc(toc)
    assert cat["ef_lsk_main"] == {"vintage": "17.12.2026", "filename": "EF_LSK_MAIN.parquet", "end": "2023",
                                  "values": 40910661}
    assert cat["zz"]["values"] is None


# ---- E3: a changed set of dimensions is never merged ----------------------------------------------

def _tbl(*keys):
    return pa.table({"series_key": pa.array(keys, pa.string()),
                     "obs_date": pa.array([dt.date(2020, 12, 31)] * len(keys), pa.date32()),
                     "value": pa.array([1.0] * len(keys), pa.float64())})


@pytest.mark.parametrize("stats", [True, False], ids=["footer", "no-statistics"])
def test_other_dimensions_are_named_and_the_same_ones_pass(tmp_path, monkeypatch, stats):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    path = str(tmp_path / "EF_X.parquet")
    pq.write_table(_tbl("freq=A:geo=DE:unit=HA", "freq=A:geo=FR:unit=HA"), path, write_statistics=stats)
    assert _giant._dims_changed(path, _tbl("freq=A:geo=IT:unit=HA")) is None
    why = _giant._dims_changed(path, _tbl("freq=A:geo=FR:so_eur=TOTAL:unit=HA"))
    assert "new: ['so_eur']" in why and "gone: none" in why
    assert "gone: ['unit']" in _giant._dims_changed(path, _tbl("freq=A:geo=FR"))
    assert _giant._dims_changed(str(tmp_path / "absent.parquet"), _tbl("freq=A")) is None


def test_the_sweep_does_not_merge_a_changed_scheme(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(_giant.time, "sleep", lambda s: None)
    path = tmp_path / "EF_X.parquet"
    pq.write_table(_tbl("freq=A:geo=FR"), path)
    before = path.read_bytes()

    def sweep(key, **kw):
        cat = {f: {"vintage": "v2", "filename": f.upper() + ".parquet"} for f in ("ef_x", "ok_1", "ok_2")}
        try:
            _giant.run_giant(SimpleNamespace(out_paths=[str(tmp_path)]), source="zz", fetch_catalog=lambda: cat, csv_accept="", rate=0, timeout=1,
                             fetch_flow=lambda fid, meta, since, sess: (_tbl(key), "ok"), **kw)
        except DefinitiveError as e:
            assert "dimensions changed" in str(e)
        return _giant.load_state(str(tmp_path))["ef_x"]
    row = sweep("freq=A:geo=FR:so_eur=TOTAL", guard_key_dims=True)
    assert row["status"] == "definitive_fail" and "so_eur" in row["error"] and row.get("vintage") != "v2"
    assert path.read_bytes() == before
    assert sweep("freq=A:geo=IT", guard_key_dims=True)["status"] == "ok"
    assert set(pq.read_table(path).column("series_key").to_pylist()) == {"freq=A:geo=FR", "freq=A:geo=IT"}


def test_stored_keys_that_cannot_be_read_stop_the_merge_of_that_flow_only(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(_giant.time, "sleep", lambda s: None)

    def broken(path):
        if "EF_X" in path:
            raise OSError("pretend the store refused the read")
        return set()
    monkeypatch.setattr(_giant, "_stored_key_dims", broken)
    cat = {f: {"vintage": "v2", "filename": f.upper() + ".parquet"} for f in ("ef_x", "ok_1", "ok_2")}
    res = _giant.run_giant(SimpleNamespace(out_paths=[str(tmp_path)]), source="zz", fetch_catalog=lambda: cat,
                           csv_accept="", rate=0, timeout=1, guard_key_dims=True,
                           fetch_flow=lambda fid, meta, since, sess: (_tbl("freq=A:geo=FR"), "ok"))
    assert res.status == "partial" and not (tmp_path / "EF_X.parquet").exists()
    assert (tmp_path / "OK_1.parquet").exists() and (tmp_path / "OK_2.parquet").exists()
    row = _giant.load_state(str(tmp_path))["ef_x"]
    assert row["status"] == "transient_fail" and "vintage" not in row, "with the new vintage it is never fetched again"


def test_eurostat_asks_for_the_guard(monkeypatch):
    got = {}
    monkeypatch.setattr(eurostat._giant, "run_giant", lambda unit, **kw: got.update(kw))
    eurostat._run(None)
    assert got["guard_key_dims"] is True
