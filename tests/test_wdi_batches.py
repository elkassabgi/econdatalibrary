"""worldbank_wdi asks many indicators in one request, and stores exactly what one request for each would store.

The fake publisher answers as the real one did on 2026-12-24: rows of all codes together, cut into pages of per_page;
one bad code in a batch refuses the whole batch; a code asked alone has its own answer.
The batches are the second way: update() takes the one file first (tests/test_wdi_bulk_file.py), so run() calls the API way itself.
"""
from __future__ import annotations

import datetime as dt
import math
import os
import sys
import types

import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater.strategies.fetchers import worldbank_wdi as W  # noqa: E402

UNIT = types.SimpleNamespace(source_id="worldbank_wdi", unit_id="_all", key="worldbank_wdi/_all", config={})
REFUSED = [{"message": [{"id": "120", "key": "Invalid value", "value": "The provided parameter value is not valid"}]}]
PLACES = [("US", "USA"), ("FR", "FRA"), ("ZH", ""), ("??", "")]     # ZH: a region, known only by the country list


@pytest.fixture
def wb(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.delenv("AQUEDUCT_BUDGET_MIN_OVERRIDE", raising=False)
    s = types.SimpleNamespace(codes=[f"I.{n:03d}" for n in range(23)], bad=set(), silent=set(), quiet=set(),
                              asked=[], spoil=lambda codes, page, answer: answer)

    def get(url, params, retries=4):
        codes, page, per = url.rsplit("/", 1)[1].split(";"), params["page"], params["per_page"]
        s.asked.append((tuple(codes), page))
        if set(codes) & s.bad:
            return REFUSED
        rows = [{"indicator": {"id": c}, "country": {"id": p2}, "countryiso3code": p3, "date": str(y),
                 "value": None if c in s.quiet or y == 2026 else int(c[-3:]) * 10000 + ord(p2[0]) * 10 + y - 2023}
                for c in codes if c not in s.silent for p2, p3 in PLACES for y in (2023, 2024, 2025, 2026)]
        pages = max(1, math.ceil(len(rows) / per))
        return s.spoil(codes, page, [{"page": page, "pages": pages, "per_page": per, "total": len(rows)},
                                     rows[(page - 1) * per:page * per]])
    monkeypatch.setattr(W, "_get_json", get)
    monkeypatch.setattr(W, "_country_map", lambda: {"US": "USA", "FR": "FRA", "ZH": "AFE"})
    monkeypatch.setattr(W, "_list_indicators", lambda: list(s.codes))
    monkeypatch.setattr(W, "RATE", 0)
    monkeypatch.setattr(W, "BATCH", 10)
    monkeypatch.setattr(W, "PER_PAGE", 100)

    def run(name="a", way=None):
        s.asked.clear()
        d = tmp_path / name
        monkeypatch.setattr(W.config, "source_dir", lambda _s: str(d))
        d.mkdir(exist_ok=True)
        p = d / "worldbank_wdi.parquet"
        res = way(UNIT, None) if way else W._from_api(str(d), str(p), None)
        s.rows = sorted(zip(*(c.to_pylist() for c in pq.read_table(p).columns))) if p.exists() else []
        return res
    s.run = run
    return s


def _one_by_one(wb, monkeypatch):
    with monkeypatch.context() as mp:
        mp.setattr(W, "BATCH", 1)
        res = wb.run("alone")
    assert all(len(c) == 1 for c, _p in wb.asked)
    return res, wb.rows


def test_the_batches_store_what_single_requests_store(wb, monkeypatch):
    alone, rows = _one_by_one(wb, monkeypatch)
    res = wb.run()
    assert (res.status, res.obs, res.series_cursors) == (alone.status, alone.obs, alone.series_cursors) and res.status == "ok"
    assert wb.rows == rows and len(rows) == 23 * 3 * 3 and any(k.endswith(":AFE") for k, _d, _v in rows)
    assert [(len(c), p) for c, p in wb.asked] == [(10, 1), (10, 2), (10, 1), (10, 2), (3, 1)], "every page is read"


@pytest.mark.parametrize("what", ["bad", "silent", "quiet"])
def test_a_code_that_does_not_answer_harms_no_other_one(wb, monkeypatch, what):
    setattr(wb, what, {"I.004"})
    alone, rows = _one_by_one(wb, monkeypatch)
    res = wb.run()
    assert (res.status, res.error, wb.rows) == (alone.status, alone.error, rows)
    assert len(rows) == 22 * 9
    assert len(wb.asked) <= 14, wb.asked


@pytest.mark.parametrize("what", ["bad", "silent"])
def test_a_code_that_we_hold_and_that_gives_nothing_is_asked_alone(wb, what):
    wb.run()
    setattr(wb, what, {"I.004"})
    res = wb.run()
    assert (("I.004",), 1) in wb.asked
    assert len(wb.rows) == 23 * 9, "the stored rows stay"
    if what == "bad":
        assert res.status == "partial" and "I.004" in res.error
    else:
        assert res.status == "no_change", "an answer without rows is a quiet indicator, as before the batches"


def test_without_the_one_file_the_pass_takes_the_batches_and_says_so(wb, monkeypatch):
    def no_file(*a, **k):
        raise W.BulkFault("pretend")
    monkeypatch.setattr(W, "_get_bulk", no_file)
    res = wb.run(way=W.update)
    assert len(wb.rows) == 23 * 9 and max(len(c) for c, _p in wb.asked) == 10
    assert res.status == "partial" and "WDI_CSV.zip not merged (pretend)" in res.error, res.error


def _short(codes, page, a):
    return [a[0], a[1][:-1]] if len(codes) > 5 and page == 1 else a


def _stranger(codes, page, a):
    return [a[0], a[1][:-1] + [{**a[1][-1], "indicator": {"id": "X.Y"}}]] if len(codes) > 5 else a


def _no_page_2(codes, page, a):
    return "transient" if len(codes) > 5 and page == 2 else a


def _no_total(codes, page, a):
    return [{"pages": a[0]["pages"]}, a[1]] if len(codes) > 5 else a


def _twice(codes, page, a):
    """One row comes twice, and another one is missing: the number of rows is right."""
    return [a[0], a[1][:-1] + [a[1][0]]] if len(codes) > 5 and page == 1 else a


@pytest.mark.parametrize("spoil", [_short, _stranger, _no_page_2, _no_total, _twice])
def test_an_answer_that_is_not_whole_is_not_stored_and_asked_again_smaller(wb, monkeypatch, spoil):
    _a, rows = _one_by_one(wb, monkeypatch)
    wb.spoil = spoil
    res = wb.run()
    assert res.status == "ok" and wb.rows == rows
    assert {len(c) for c, _p in wb.asked} == {10, 5, 3}


def test_an_answer_with_too_many_pages_is_cut_in_two(wb, monkeypatch):
    _a, rows = _one_by_one(wb, monkeypatch)
    monkeypatch.setattr(W, "BATCH_MAX_PAGES", 1)
    res = wb.run()
    assert res.status == "ok" and wb.rows == rows
    assert all(p == 1 for _c, p in wb.asked) and {len(c) for c, _p in wb.asked} == {10, 5, 3}


def test_the_budget_stops_between_batches_and_the_next_pass_asks_the_rest(wb, monkeypatch):
    left, start = [0], [2]                       # looks at the clock: before a batch, and before each further page

    class Clock:
        def __init__(self, minutes):
            left[0] = start[0]

        def spent(self):
            left[0] -= 1
            return left[0] < 0

        def elapsed_min(self):
            return 1.0
    monkeypatch.setattr(W, "Deadline", Clock)
    res = wb.run()
    assert res.status == "partial" and "13 deferred by budget" in res.error, res.error
    first = {c for cs, _p in wb.asked for c in cs}
    res = wb.run()
    second = {c for cs, _p in wb.asked for c in cs}
    assert len(first) == len(second) == 10 and not first & second and "3 deferred by budget" in res.error
    res = wb.run()
    assert res.status == "ok" and len(wb.rows) == 23 * 9


@pytest.mark.parametrize("last_part_is_empty", [False, True])
def test_a_round_of_several_passes_leaves_no_seal(wb, monkeypatch, last_part_is_empty):
    """Its first part was perhaps read before the newest release. A seal would hide that release until the next one."""
    assert wb.run("whole").new_vintage != W.NO_STAMP, "a round in one pass may be sealed"
    left = [0]

    class Clock:
        def __init__(self, minutes):
            left[0] = 4                          # two batches of 10

        def spent(self):
            left[0] -= 1
            return left[0] < 0

        def elapsed_min(self):
            return 1.0
    monkeypatch.setattr(W, "Deadline", Clock)
    res = wb.run()
    assert res.status == "partial" and "3 deferred by budget" in res.error, res.error
    if last_part_is_empty:
        wb.quiet.update(wb.codes)
    res = wb.run()
    assert (res.status, res.new_vintage) == ("no_change" if last_part_is_empty else "ok", W.NO_STAMP)


def test_the_budget_ends_between_two_pages_and_the_batch_is_not_asked(wb, monkeypatch):
    looks = [0]

    class Clock:
        def __init__(self, minutes):
            looks[0] = 0

        def spent(self):
            looks[0] += 1
            return looks[0] >= 4                 # batch 1: two looks; batch 2: one before it, one before its page 2

        def elapsed_min(self):
            return 1.0
    monkeypatch.setattr(W, "Deadline", Clock)
    res = wb.run()
    assert res.status == "partial" and "13 deferred by budget" in res.error and "none failed" in res.error, res.error
    assert len(wb.rows) == 10 * 9 and [(len(c), p) for c, p in wb.asked] == [(10, 1), (10, 2), (10, 1)]


def test_the_batch_stays_under_the_limit_of_the_api():
    assert 1 <= W.BATCH <= 60
    assert dt.date(2025, 12, 31) == W._obs({"value": 1, "countryiso3code": "USA", "date": "2025"}, {})[1]
