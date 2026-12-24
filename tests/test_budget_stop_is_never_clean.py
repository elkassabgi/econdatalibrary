"""A pass that its time budget stopped is never booked `ok` or `no_change`.

Five fetchers printed that the budget had stopped them, and booked a clean pass: worldbank_esg, adb, bcb, boe and the
UNESCO family (_uis). Run 49697487285 (2026-12-16) of worldbank_esg left 19 of 80 indicators and read no_change. A
clean pass waits its whole cadence, so the rest waited a week, a month (boe, bcb) or a year (adb).

Three parts:
  1. finalize() is the net under every fetcher, also a new one: a pass whose Deadline answered "spent" cannot end
     clean through it. Each fetcher with a Deadline must end through finalize(), or be read and listed here.
  2. Each fetcher with a Deadline names a way to book what is left.
  3. The five repaired ones run here against a fake publisher, with a clock that stops them after two units.
"""
from __future__ import annotations

import ast
import datetime as dt
import functools
import os
import sys
import types

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater.strategies.fetchers import _common as C  # noqa: E402
from updater.strategies.fetchers import _uis, adb, bcb, boe, worldbank_esg  # noqa: E402

FETCHERS = os.path.join(ROOT, "updater", "strategies", "fetchers")
UNIT = types.SimpleNamespace(source_id="x", unit_id="_all", key="x/_all", config={})
Y = dt.date(2024, 12, 31)


def _calls(tree) -> set[str]:
    return {f.attr if isinstance(f, ast.Attribute) else f.id
            for f in (n.func for n in ast.walk(tree) if isinstance(n, ast.Call))
            if isinstance(f, (ast.Attribute, ast.Name))}


@functools.lru_cache(maxsize=None)
def _budgeted() -> dict[str, set[str]]:
    out = {}
    for fn in sorted(os.listdir(FETCHERS)):
        if fn.endswith(".py") and fn != "_common.py":
            with open(os.path.join(FETCHERS, fn), encoding="utf-8") as f:
                calls = _calls(ast.parse(f.read()))
            if "Deadline" in calls:
                out[fn[:-3]] = calls
    return out


# Read 2026-12-24: these three build their own Result. Each calls tally.deferred_unit for every unit after the stop and
# reads tally.deferred into its status.
OWN_RESULT = {"eia", "fed_board", "ilostat"}


# ---------------------------------------------------------------- 1. the net

@pytest.mark.parametrize("name", sorted(_budgeted()))
def test_every_budgeted_fetcher_ends_through_the_net(name):
    calls = _budgeted()[name]
    assert "finalize" in calls or name in OWN_RESULT, (
        f"{name} has a Deadline and does not end through _common.finalize(), so nothing stops a budget stop from being "
        f"booked clean. End it through finalize(), or read its status code and add it to OWN_RESULT.")


def test_the_list_of_own_results_is_not_stale():
    b = _budgeted()
    assert OWN_RESULT <= set(b)
    assert not {n for n in OWN_RESULT if "finalize" in b[n]}
    assert len(b) >= 30, "the scan found too few fetchers"


@pytest.mark.parametrize("rows", [0, 3])
def test_a_stop_that_nobody_booked_is_partial(rows):
    t, dl = C.Tally(), C.Deadline(minutes=0)
    t.added_unit(rows) if rows else t.empty_unit()
    assert dl.spent()
    r = C.finalize(t, 10, "2024-12-31", source="new_one")
    assert r.status == "partial" and r.error.startswith(C.UNBOOKED_STOP), r


def test_a_booked_stop_keeps_the_deferral_sentence():
    t, dl = C.Tally(), C.Deadline(minutes=0)
    t.added_unit(3)
    assert dl.spent()
    t.deferred_unit("B")
    r = C.finalize(t, 10, None, source="x")
    assert r.status == "partial" and "1 deferred by budget, not reached in this pass" in r.error


def test_a_pass_inside_its_budget_reads_clean_also_after_a_stopped_source():
    assert C.Deadline(minutes=0).spent()                      # the source before raised, and never came to finalize
    t, dl = C.Tally(), C.Deadline(minutes=60)
    t.added_unit(3)
    assert not dl.spent()
    assert C.finalize(t, 10, None, source="x").status == "ok"


# ---------------------------------------------------------------- 2. a way to book

@pytest.mark.parametrize("name", sorted(_budgeted()))
def test_every_budgeted_fetcher_books_what_is_left(name):
    # dst counts its rest itself (`remaining`) and replaces the status after finalize.
    assert name == "dst" or _budgeted()[name] & {"deferred_unit", "defer_unvisited"}, (
        f"{name} has a Deadline and books nothing as deferred")


def test_dst_keeps_its_own_sentence_over_the_net():
    with open(os.path.join(FETCHERS, "dst.py"), encoding="utf-8") as f:
        assert "startswith(UNBOOKED_STOP)" in f.read()


# ---------------------------------------------------------------- 3. the five, run

class Clock:
    """A Deadline that is spent after `n` looks. It does not tell finalize: what is tested is the fetcher's booking."""
    looks = 2

    def __init__(self, minutes):
        self.n = Clock.looks

    def spent(self):
        self.n -= 1
        return self.n < 0

    def elapsed_min(self):
        return 1.0


def _put(path, **cols):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.table(cols), path)


def _esg(w, mp):
    for u in w.units:
        _put(str(w.dir / f"{u}.parquet"), country=["USA"], obs_date=[Y], value=[1.0])
    mp.setattr(worldbank_esg.ig, "build_code_map", lambda: {"x": "y"})
    mp.setattr(worldbank_esg, "_published_indicators", lambda: set(w.units))
    mp.setattr(worldbank_esg, "RATE", 0)

    def fetch(ind, window):
        if w.ask(ind):
            raise worldbank_esg.TransientError("down")
        return [{"value": 2.0, "date": "2025", "countryiso3code": "USA"}]
    mp.setattr(worldbank_esg, "_fetch_window", fetch)
    return worldbank_esg, lambda: worldbank_esg.update(UNIT, None)


def _adb(w, mp):
    for u in w.units:
        _put(str(w.dir / f"{u}.parquet"), series_key=[f"ADB:{u}:I:AUS"], obs_date=[Y], value=[1.0])

    def harvest(sess, flow, freq, ind, start, economies):
        if w.ask(flow):
            raise adb.TransientError("down")
        return [(f"ADB:{flow}:I:AUS", dt.date(2025, 12, 31), 2.0)], True
    mp.setattr(adb, "_harvest_indicator", harvest)
    return adb, lambda: adb.update(UNIT, None)


def _bcb(w, mp):
    mp.setattr(bcb, "SERIES", [(i, u, "") for i, u in enumerate(w.units, 1)])
    mp.setattr(bcb.time, "sleep", lambda s: None)
    mp.setattr(bcb, "_series_start", lambda sid, last, since, today: today - dt.timedelta(days=3))

    def get(sid, di, df, sess, *a, **kw):
        if w.ask(w.units[sid - 1]):
            raise bcb.TransientError("down")
        return [{"data": di.strftime("%d/%m/%Y"), "valor": "2"}]
    mp.setattr(bcb, "_get", get)
    return bcb, lambda: bcb.update(UNIT, None)


def _boe(w, mp):
    for u in w.units:
        _put(str(w.dir / f"{u}.parquet"), series_key=[u], obs_date=[Y], value=[1.0])
    mp.setattr(boe, "PREFIX_WAVE", 1)
    mp.setattr(boe, "_fetch_batch_task", lambda batch, a, b: ("transient", []) if w.ask(batch[0]) else (
        "added", [(batch[0], dt.date(2025, 12, 31), 2.0)]))
    return boe, lambda: boe.update(UNIT, None)


def _unesco(w, mp):
    mp.setattr(_uis, "load_cfg", lambda s: {"key_prefix": "P", "indicators": list(w.units)})
    mp.setattr(_uis, "_geounits", lambda: {"USA": ("NATIONAL", "USA")})
    mp.setattr(_uis, "_UIS_CHUNK", 1)

    def get(url, timeout=0):
        u = url.rsplit("=", 1)[1]
        if w.ask(u):
            raise OSError("down")
        return {"records": [{"value": 1, "year": 2024, "geoUnit": "USA", "indicatorId": u}]}
    mp.setattr(_uis, "_get", get)
    return _uis, lambda: _uis.update("x", UNIT, None)


FIVE = {"worldbank_esg": _esg, "adb": _adb, "bcb": _bcb, "boe": _boe, "unesco": _unesco}
CYCLES = sorted(set(FIVE) - {"unesco"})


@pytest.fixture
def world(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.delenv("AQUEDUCT_BUDGET_MIN_OVERRIDE", raising=False)
    w = types.SimpleNamespace(units=["AA", "BB", "CC", "DD", "EE"], dir=tmp_path / "store", asked=[], down=set())
    os.makedirs(w.dir)

    def ask(u):
        w.asked.append(u)
        return u in w.down
    w.ask = ask

    def start(name, looks=2):
        mod, run = FIVE[name](w, monkeypatch)
        monkeypatch.setattr(mod.config, "source_dir", lambda s: str(w.dir))
        monkeypatch.setattr(mod, "Deadline", Clock)
        monkeypatch.setattr(Clock, "looks", looks)

        def go():
            w.asked.clear()
            r = run()
            return r, list(dict.fromkeys(w.asked))
        return go
    w.start = start
    return w


@pytest.mark.parametrize("name", sorted(FIVE))
def test_a_stopped_pass_is_partial_and_says_how_many_are_left(world, name):
    r, asked = world.start(name)()
    assert asked == ["AA", "BB"]
    assert r.status == "partial", r
    assert "3 deferred by budget" in r.error, r.error


@pytest.mark.parametrize("name", sorted(FIVE))
def test_a_full_pass_reads_ok(world, name):
    r, asked = world.start(name, looks=99)()
    assert asked == world.units and r.status == "ok", r


@pytest.mark.parametrize("name", CYCLES)
def test_the_next_passes_ask_only_the_rest_and_the_last_one_reads_ok(world, name):
    go = world.start(name)
    go()
    r, asked = go()
    assert asked == ["CC", "DD"] and r.status == "partial" and "1 deferred by budget" in r.error, (asked, r)
    r, asked = go()
    assert asked == ["EE"] and r.status in ("ok", "no_change"), (asked, r)
    r, asked = go()
    assert len(asked) == 2 and r.status == "partial", "after a complete round every unit is owed again"


@pytest.mark.parametrize("name", CYCLES)
def test_a_failed_unit_stays_owed(world, name):
    go = world.start(name, looks=99)
    world.down = {"BB"}
    r, asked = go()
    assert asked == world.units and r.status == "partial"
    world.down = set()
    r, asked = go()
    assert asked == ["BB"] and r.status in ("ok", "no_change"), (asked, r)


@pytest.mark.parametrize("name", ["adb", "boe", "worldbank_esg"])
def test_the_row_total_describes_the_whole_source_in_every_pass(world, name):
    go = world.start(name)
    assert [go()[0].obs for _ in range(3)] == [7, 9, 10]       # five files of one row, one new row for each asked


def test_an_indicator_that_unesco_did_not_answer_is_not_ok(world):
    world.down = {"BB"}
    r, _asked = world.start("unesco", looks=99)()
    assert r.status == "partial" and "BB" in r.error, r
