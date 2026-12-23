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

import pytest

from updater.strategies.fetchers import eurostat

HEADER = "DATAFLOW,LAST UPDATE,freq,geo,TIME_PERIOD,OBS_VALUE,OBS_FLAG\n"
WHOLE = (HEADER + "ESTAT:EF_X(1.0),02/12/26 23:00:00,A,FR,2020,1.5,\n"
         + "ESTAT:EF_X(1.0),02/12/26 23:00:00,A,FR,2023,2.5,\n").encode()
TAIL = (HEADER + "ESTAT:EF_X(1.0),02/12/26 23:00:00,A,FR,2023,2.5,\n").encode()


@pytest.fixture
def publisher(monkeypatch):
    """publisher(filtered, whole) sets the two answers; .urls is what was asked."""
    urls = []

    def setup(filtered, whole):
        def get(url, accept, timeout, **kw):
            urls.append(url)
            return filtered if "startPeriod=" in url else whole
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
    """The gate must keep this red: both routes are refused."""
    publisher(None, None)
    assert eurostat.fetch_flow("ef_x", {}, "2020-12-31", None) == (None, "structural")
    assert len(publisher.urls) == 2


def test_a_first_fetch_that_is_refused_is_not_asked_twice(publisher):
    """No stored date means no filter, so there is no other request to try."""
    publisher(None, None)
    assert eurostat.fetch_flow("ef_x", {}, None, None) == (None, "structural")
    assert len(publisher.urls) == 1


def test_the_row_ceiling_holds_on_the_whole_dataset(publisher, monkeypatch):
    """A whole dataset over the runner's ceiling is parked as too_big with its measured size."""
    monkeypatch.setattr(eurostat, "MAX_FLOW_ROWS", 1)
    publisher(None, gzip.compress(WHOLE))
    assert eurostat.fetch_flow("ef_x", {}, "2020-12-31", None) == ({"rows": 2}, "too_big")
