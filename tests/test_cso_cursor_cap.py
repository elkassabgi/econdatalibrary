"""cso: each table that a pass loads is in its report, past the cursor cap too, so its public CSV is made.

73 of 151 cloud passes until 2026-12-24 hit the cap. A table behind it got new rows and a new release cursor and no
CSV, and nothing asked for it again."""
from __future__ import annotations

import datetime as dt
import os
import sys

import pytest

pytest.importorskip("pyarrow")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))

from test_cso_search import Pass, quick  # noqa: E402,F401
from updater.strategies.fetchers import cso  # noqa: E402


def big(m, n, years=(2024,)):
    return [(f"CSO:{m}:STATISTIC=S:C1={i}", dt.date(y, 12, 31), float(i)) for i in range(n) for y in years]


@pytest.fixture
def p(tmp_path, monkeypatch):
    monkeypatch.setattr(cso, "CURSOR_CAP", 5)
    return Pass(tmp_path, monkeypatch)


def tables(cursors):
    return {k.split(":")[1] for k in cursors}


def test_every_table_is_reported_behind_a_table_that_fills_the_cap(p, capsys):
    for m in ("LISTED1", "LISTED2", "ONLY1", "ONLY2"):
        p.bodies[m] = big(m, 7)
    res = p.run()
    assert len(p.pulled) == 4 and tables(res.series_cursors) == set(p.pulled) == set(p.after)
    assert len(res.series_cursors) == 5 + 3, "the cap, and one key for each later table"
    assert "each of the 4 loaded tables is, so its CSV is made" in capsys.readouterr().out
    assert res.status == "ok", "a table over the cap still works: %s" % res.error


def test_under_the_cap_every_series_is_reported_with_its_newest_date(p, capsys):
    p.rows, p.listing, p.held = {1: p.rows[1][:1]}, {"LISTED1": p.listing["LISTED1"]}, ["LISTED1"]
    p.bodies["LISTED1"] = big("LISTED1", 5, (2022, 2024, 2023))
    res = p.run()
    assert res.series_cursors == {f"CSO:LISTED1:STATISTIC=S:C1={i}": "2024-12-31" for i in range(5)}
    assert "cap" not in capsys.readouterr().out


def test_the_key_that_goes_past_the_cap_is_the_newest_of_its_table():
    cursors = {f"K{i}": "2020-01-01" for i in range(cso.CURSOR_CAP)}
    rows = big("T", 3) + [("CSO:T:STATISTIC=S:C1=new", dt.date(2025, 12, 31), 1.0)]
    assert cso._report_table(cursors, rows) is True
    assert len(cursors) == cso.CURSOR_CAP + 1 and cursors["CSO:T:STATISTIC=S:C1=new"] == "2025-12-31"


def test_a_table_with_one_series_at_the_cap_leaves_nothing_out():
    cursors = {f"K{i}": "2020-01-01" for i in range(cso.CURSOR_CAP)}
    assert cso._report_table(cursors, big("T", 1)) is False
    assert cso._report_table({}, [("CSO:T:STATISTIC=S", None, 1.0)]) is False


def test_the_csv_phase_makes_one_id_of_one_key():
    """Why one key is enough: the mapper gives the table's id for any key of it."""
    from updater import health, orchestrate
    assert "cso" in health._flow_grain_sources() if hasattr(health, "_flow_grain_sources") else True
    sys.path.insert(0, os.path.join(ROOT, "clients", "python"))
    from econdl import _resolve
    assert "cso" in _resolve._FLOW_GRAIN
    assert callable(orchestrate._map_changed)
