"""A dead workbook address is an error, never "no data" (2026-12-23).

Nine of the 23 workbook addresses of epu answered 404. The fetcher counted a 404 as an empty sub-unit and then set the
empty count to 0, so each pass read ok or no_change and no run named the nine.
"""
import datetime as dt
import io
import types

import openpyxl
import pyarrow.parquet as pq
import pytest

from updater.errors import DefinitiveError
from updater.strategies.fetchers import epu

JOB = epu._ingest()
URLS = {label: url for label, url, _code in JOB.EPU_SOURCES}


def _book(header, rows=((2026, 10), (2026, 11))):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Year", "Month", *header])
    for y, m in rows:
        ws.append([y, m, *(100.0 + m + i for i in range(len(header)))])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _dated(name, dates):
    """The layout of the Korea and the Netherlands workbooks: one date column, no Year and no Month."""
    wb = openpyxl.Workbook()
    wb.active.append([name, "Some Index"])
    for i, d in enumerate(dates):
        wb.active.append([d, 100.0 + i])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


EUR = ["European_News_Index", "Germany_News_Index", "Italy_News_Index", "UK_News_Index", "France_News_Index",
       "Spain_News_Index"]
BODIES = {URLS["EPU_global"]: _book(["GEPU_current", "France", "US"]), URLS["EPU_EUR"]: _book(EUR),
          URLS["EPU_US"]: _book(["News_Based_Policy_Uncert_Index"]),
          URLS["EPU_KOR"]: _dated("Date", ["11/2020", "12/2020", "1/2021"]),
          URLS["EPU_NLD"]: _dated(None, [dt.datetime(2020, m, 1) for m in (10, 11, 12)])}


@pytest.fixture
def run(monkeypatch, tmp_path):
    def go(answers=None):
        """answers: {url: (status, body)} in place of a good workbook."""
        asked = []

        def get(url, **kw):
            asked.append(url)
            status, body = (answers or {}).get(url, (200, BODIES.get(url) or _book(["Some Index"])))
            return types.SimpleNamespace(status_code=status, content=body)
        monkeypatch.setattr(epu.config, "source_dir", lambda s: str(tmp_path / s))
        monkeypatch.setattr(epu.requests, "get", get)
        res = epu.update(types.SimpleNamespace(source_id="epu", unit_id="_all"), None)
        t = pq.read_table(tmp_path / "epu" / "epu.parquet").to_pydict()
        return res, set(t["series_key"]), asked
    return go


def test_all_workbooks_present_is_ok(run):
    res, keys, asked = run()
    assert res.status == "ok", res.error
    assert sorted(asked) == sorted(URLS.values()), "each address once"
    assert {"EPU:epu:US", "EPU:news_based_policy_uncert_index:USA"} <= keys


@pytest.mark.parametrize("status,body", [(404, b"x" * 5000), (403, b"x" * 5000), (410, b""), (200, b"tiny")],
                         ids=["404", "403", "410", "tiny"])
def test_one_dead_address_is_named_and_the_others_are_merged(run, status, body):
    res, keys, asked = run({URLS["EPU_US"]: (status, body)})
    assert res.status == "partial", "a missing workbook must not read as a quiet month"
    assert "EPU_US" in res.error and URLS["EPU_US"] in res.error and str(status) in res.error, res.error
    assert "EPU:epu:US" in keys and res.series_cursors, "the good workbooks are merged and reported for their CSVs"
    assert asked.count(URLS["EPU_US"]) == 1, "a 404 is not asked again"
    assert f"EPU_US: HTTP {status}" in res.error[:72], "the daily mail shows about 72 characters"


def test_a_renamed_column_of_the_europe_workbook_is_partial_and_the_others_get_their_csvs(run):
    res, keys, _asked = run({URLS["EPU_EUR"]: (200, _book([*EUR[:5], "Spain_Index"]))})
    assert res.status == "partial" and "EPU_EUR: column(s) spain_news_index not in the workbook" in res.error
    assert "EPU:epu:US" in res.series_cursors and not any(k.endswith(":EUR") for k in keys)


def test_another_workbook_that_gives_no_rows_is_still_a_stop(run):
    with pytest.raises(DefinitiveError, match="EPU_JPN"):
        run({URLS["EPU_JPN"]: (200, _dated("Date", ["1/2020", "2/2020", "3/2020"]))})


def test_the_two_workbooks_that_we_cannot_read_are_named_on_every_pass(run):
    for _ in range(2):
        res, _keys, _asked = run()
        assert res.status in ("ok", "no_change")
        assert res.error.endswith("; not read: EPU_KOR, EPU_NLD"), res.error
        assert "csv_derive failed" in (res.error + "; csv_derive failed 3/36 series")[:72], \
            "the mail shows about 72 characters, and the reason of a failed CSV phase comes after this text"


def test_a_dead_address_stays_an_error_in_a_month_without_new_rows(run):
    run()
    res, _keys, _asked = run({URLS["EPU_EUR"]: (404, b"")})
    assert res.status == "partial" and "EPU_EUR" in res.error


def test_the_europe_workbook_gives_only_the_two_indexes_that_all_country_lacks(run):
    _res, keys, _asked = run()
    assert {k for k in keys if k.endswith(":EUR")} == {"EPU:european_news_index:EUR", "EPU:spain_news_index:EUR"}
    with pytest.raises(ValueError, match="spain_news_index"):
        JOB.parse_workbook("EPU_EUR", _book(EUR[:5]), "EUR")


def test_the_dates_are_the_months_of_the_file():
    k, d, v = JOB.parse_workbook("EPU_US", BODIES[URLS["EPU_US"]], "USA")
    assert set(k) == {"EPU:news_based_policy_uncert_index:USA"}
    assert list(zip(d, v)) == [(dt.date(2026, 10, 1), 110.0), (dt.date(2026, 11, 1), 111.0)]
