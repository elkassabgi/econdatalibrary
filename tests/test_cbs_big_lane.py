"""The big re-pull lane of jobs/ingest_cbs_nl.py. Before it, a revised table over REPULL_MAX_ROWS was recorded and never
taken: 8 held tables were frozen on 2026-12-23. The lane must take them, one a pass, and never hold up the rest."""
import datetime as dt
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from jobs import ingest_cbs_nl as mod
from tests.test_cbs_crawl_resume import _install, _rows, _state, cbs_stands_still  # noqa: F401 - the last is a fixture

REV = "2026-12-01T02:00:00"
LATER = "2026-12-20T02:00:00"


def _hold(d, tid, n, days_old=200):
    f = os.path.join(d, f"{tid}.parquet")
    pq.write_table(pa.table({"series_key": ["k"] * n, "obs_date": pa.array([dt.date(2000, 1, 1)] * n, pa.date32()),
                             "value": [1.0] * n}), f)
    t = (dt.datetime(2026, 12, 1) - dt.timedelta(days=days_old)).timestamp()
    os.utime(f, (t, t))


@pytest.fixture
def d(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "REPULL_MAX_ROWS", 100)
    monkeypatch.setattr(mod, "BIG_REPULL_MAX_ROWS", 1000)
    return str(tmp_path)


def _cat(*ids, modified=REV):
    return [{"Identifier": t, "Modified": modified, "Title": t} for t in ids]


def test_the_ordinary_pass_steps_over_a_big_table_and_the_lane_takes_it(d, monkeypatch):
    _hold(d, "BIG", 150)
    calls = _install(monkeypatch, {None: _rows(None, 160)}, titles_ok=True)
    mod.ingest_table("BIG", "t", d, REV)
    assert _state(d, "BIG")["obs"] == 150 and calls == [], "the ordinary loop asks CBS for nothing"
    assert "BIG" in json.load(open(os.path.join(d, mod.DEFERRED_FILE), encoding="utf-8"))
    big = mod.pick_big_repull(d, _cat("BIG"))
    assert big["Identifier"] == "BIG"
    mod.ingest_table("BIG", "t", d, REV, big_ok=True)
    assert _state(d, "BIG")["obs"] == 160
    assert "BIG" not in json.load(open(os.path.join(d, mod.DEFERRED_FILE), encoding="utf-8")), "it is not owed now"
    assert mod.pick_big_repull(d, _cat("BIG")) is None, "the same revision is not taken twice"


def test_a_table_revised_daily_cannot_fill_every_pass(d, monkeypatch):
    _hold(d, "BIG", 150)
    _install(monkeypatch, {None: _rows(None, 160)}, titles_ok=True)
    mod.ingest_table("BIG", "t", d, REV, big_ok=True)
    os.utime(os.path.join(d, "BIG.parquet"), (0, 0))
    newer = _cat("BIG", modified=LATER)
    assert mod.pick_big_repull(d, newer) is None
    done = os.path.join(d, mod.BIG_DONE_FILE)
    rec = json.load(open(done, encoding="utf-8"))
    rec["BIG"]["noted"] = (dt.datetime.now() - dt.timedelta(days=mod.BIG_REPULL_MIN_DAYS + 1)).isoformat()
    json.dump(rec, open(done, "w", encoding="utf-8"))
    assert mod.pick_big_repull(d, newer)["Identifier"] == "BIG"


def test_the_order_is_in_flight_then_asked_then_oldest(d, monkeypatch):
    for t in ("A", "B", "C"):
        _hold(d, t, 150)
    cat = [*_cat("A", modified=LATER), *_cat("B"), *_cat("C", modified=LATER)]
    assert mod.pick_big_repull(d, cat)["Identifier"] == "B"
    monkeypatch.setattr(mod, "load_repull_requests", lambda out: {"C": {}})
    assert mod.pick_big_repull(d, cat)["Identifier"] == "C"
    monkeypatch.setattr(mod, "repull_in_flight", lambda out, t: LATER if t == "A" else None)
    assert mod.pick_big_repull(d, cat)["Identifier"] == "A"


def test_what_the_lane_leaves_alone(d):
    _hold(d, "SMALL", 50)
    _hold(d, "GIANT", 1500)
    _hold(d, "CURRENT", 150, days_old=-20)
    assert mod.pick_big_repull(d, _cat("SMALL", "GIANT", "CURRENT", "NOT_HELD")) is None
    mod.ingest_table("GIANT", "t", d, REV, big_ok=True)
    assert _state(d, "GIANT")["obs"] == 1500, "over the serving ceiling nothing is asked of CBS"


def test_an_interrupted_big_pull_keeps_the_old_copy_and_is_resumed(d, monkeypatch):
    _hold(d, "BIG", 150)
    rows = {"P1": _rows("P1", 80), "P2": _rows("P2", 80, with_agg=True)}
    _install(monkeypatch, rows, no_page_of="P2", parts=["P1", "P2"])
    mod.ingest_table("BIG", "t", d, REV, big_ok=True)
    s = _state(d, "BIG")
    assert s["obs"] == 150 and s["ckpt"] and s["ckpt"]["written"] == 80
    assert mod.pick_big_repull(d, _cat("BIG"))["Identifier"] == "BIG"
    mod.ingest_table("BIG", "t", d, REV)
    assert _state(d, "BIG")["ckpt"], "the ordinary loop must not clear the lane's checkpoint"
    calls = _install(monkeypatch, rows, titles_ok=True, parts=["P1", "P2"])
    mod.ingest_table("BIG", "t", d, REV, big_ok=True)
    assert _state(d, "BIG")["obs"] == 160 and not [c for c in calls if c.startswith("P1:")]


def test_the_ceiling_is_the_serving_ceiling():
    from tools.derive_one import MAX_ROWS
    assert mod.BIG_REPULL_MAX_ROWS == MAX_ROWS
