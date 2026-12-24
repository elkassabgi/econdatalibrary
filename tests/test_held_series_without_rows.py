"""nyfed, bcrp, cnb: a series that we hold and that comes without a value is a named fault, not "no new data" (2026-12-24).

The request begins at or before a day of which we hold a value, so a healthy answer has at least that value. Until now a
404 or an empty answer for one series counted as a quiet day. Nothing goes to a publisher."""
import datetime as dt

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from updater import config
from updater.strategies.fetchers import bcrp, cnb, nyfed

TODAY = dt.date.today()


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    for m in (nyfed, bcrp, cnb):
        monkeypatch.setattr(m.time, "sleep", lambda s: None)

    def put(name, keys, day=TODAY - dt.timedelta(days=3)):
        pq.write_table(pa.table({"series_key": keys, "obs_date": pa.array([day] * len(keys), pa.date32()), "value": [1.0] * len(keys)}),
                       tmp_path / name)
    return put


@pytest.mark.parametrize("code,body,says", [(400, None, "HTTP 400"), (200, [], "no value for the days"), (200, [{"date": "2026-12-01", "value": "."}], "no value for the days")])
def test_nyfed_one_dead_series_among_good_ones(store, monkeypatch, code, body, says):
    store("sofr.parquet", ["nyfed:sofr"])
    store("obfr.parquet", ["nyfed:obfr"])
    monkeypatch.setattr(nyfed, "_api_key", lambda: "k")

    class R:
        def __init__(self, dead):
            self.status_code = code if dead else 200
            self.body = body if dead else [{"date": TODAY.isoformat(), "value": "4.5"}]

        def json(self):
            return {"observations": self.body}
    monkeypatch.setattr(nyfed.requests, "Session", lambda: type("S", (), {"get": lambda self, u, params=None, **k: R(params["series_id"] == "SOFR")})())
    res = nyfed.update(None, None)
    assert res.status == "partial" and f"sofr: {says}" in res.error and "stored rows kept" in res.error, res
    assert "1/2 sub-unit(s)" in res.error


def test_bcrp_one_dead_series_among_good_ones(store, monkeypatch):
    dead, good = bcrp.SERIES[0][1], bcrp.SERIES[1][1]
    store(bcrp.FILE, [f"BCRP:{dead}", f"BCRP:{good}"])
    monkeypatch.setattr(bcrp, "_get", lambda s, code, a, b: bcrp._EMPTY if code != bcrp.SERIES[1][0] else {"periods": [{"name": "x", "values": ["2"]}]})
    monkeypatch.setattr(bcrp, "_parse_period", lambda name: TODAY)
    res = bcrp.update(None, None)
    assert res.status == "partial" and f"{dead}: no value for the days" in res.error and "1/" in res.error, res
    assert good not in res.error, "and the series that we never held are no fault"


@pytest.mark.parametrize("last,status", [(TODAY, "partial"), (dt.date(TODAY.year - 1, 12, 31), "no_change")])
def test_cnb_a_year_that_we_hold(store, monkeypatch, last, status):
    store(cnb.FILE, ["CNB:USD"], last)
    monkeypatch.setattr(cnb, "_fetch_year", lambda s, year, tries=None: "" if year == TODAY.year else "ok")
    monkeypatch.setattr(cnb, "_parse_year", lambda text: [("CNB:USD", last, 1.0)] if text else [])
    res = cnb.update(None, None)
    assert res.status == status and (f"{TODAY.year}: a file without a rate, stored rows kept" in (res.error or "")) is (status == "partial"), res


@pytest.mark.parametrize("empty", [{"api": 1}, {"values": {}}, {"values": {"OLD": None, "NEW": {}}}, {"values": {"OLD": {"USA": {"2024": None}}}}])
def test_imf_weo_an_indicator_that_we_hold_without_values(store, monkeypatch, empty):
    from updater.strategies.fetchers import imf_weo
    store("imf_weo.parquet", ["OLD:USA", "GOOD:USA"], dt.date(2024, 12, 31))
    monkeypatch.setattr(imf_weo.time, "sleep", lambda s: None)
    good = {"values": {"GOOD": {"USA": {"2024": 1.0}}}}
    monkeypatch.setattr(imf_weo, "_get_json", lambda url: {"indicators": {"OLD": 1, "NEW": 1, "GOOD": 1}} if url.endswith("/indicators")
                        else good if url.endswith("/GOOD") else empty)
    res = imf_weo.update(None, None)
    assert res.status == "partial" and "OLD: an answer without values, stored rows kept" in res.error and "NEW:" not in res.error, res


def test_nasa_giss_an_empty_file_among_good_ones(store, monkeypatch):
    from updater.strategies.fetchers import nasa_giss as m
    seen = []
    monkeypatch.setattr(m, "_parse_giss_csv", lambda body, label: (["K"], [dt.date(2024, 1, 1)], [1.0]) if body else ([], [], []))

    class R:
        status_code = 200

        def __init__(self):
            self.content = b"" if len(seen) == 1 else b"x"
    monkeypatch.setattr(m.requests, "get", lambda *a, **k: seen.append(1) or R())
    store("giss_temp.parquet", ["K"], dt.date(2024, 1, 1))
    res = m.update(None, None)
    assert res.status == "partial" and "an empty file, stored rows kept" in res.error, res
