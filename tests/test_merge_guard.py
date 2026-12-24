"""The merge refuses a write that takes values away or that brings rows without values, in all of its three forms, and an
answer without a usable value is never a clean pass. No network; everything is in tmp_path."""
from __future__ import annotations

import datetime as dt
import json
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from updater import config, merge, merge_guard as mg
from updater.errors import DefinitiveError, TransientError
from updater.strategies import base
from updater.strategies.fetchers import _common

NAN = float("nan")
FORMS = ("memory", "bounded", "from a file", "replace")


def table(rows):
    return pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                     "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                     "value": pa.array([r[2] for r in rows], pa.float64())})


def day(i):
    return dt.date(2020 + i // 12, i % 12 + 1, 1)


def good(series=30, months=40):                                       # 1,200 numbers, none is 0
    return [(f"S{s:03d}", day(i), float(s + i + 1)) for s in range(series) for i in range(months)]


def change(rows, n, v):
    return [(k, d, v if i < n else x) for i, (k, d, x) in enumerate(rows)]


def write(p, rows, form, **kw):
    t = table(rows)
    if form == "memory":
        return merge.merge_and_write(str(p), t, **kw)
    if form == "replace":
        return merge.merge_and_write(str(p), t, mode="replace", **kw)
    if form == "bounded":
        return merge.merge_and_write_bounded(str(p), t, in_memory_max_new_rows=0, batch_rows=97, **kw)
    f = p.parent.parent / "incoming.parquet"
    pq.write_table(t, f)
    return merge.merge_and_write_bounded(str(p), new_path=str(f), in_memory_max_new_rows=0, batch_rows=97, **kw)


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", str(tmp_path / "duck"))
    p = tmp_path / "clean_full" / "zz_src" / "a.parquet"
    p.parent.mkdir(parents=True)
    merge.merge_and_write(str(p), table(good()))
    monkeypatch.setattr(mg, "WITHDRAWALS_FILE", str(tmp_path / "w.yaml"))
    (tmp_path / "w.yaml").write_text("withdrawals: []\n", encoding="utf-8")
    mg.begin()
    return p


def refused(p, rows, form, what, capsys=None):
    before = p.read_bytes()
    with pytest.raises(mg.ValuesRefused, match=what) as e:
        write(p, rows, form)
    assert p.read_bytes() == before and "zz_src/a.parquet" in str(e.value) and "stored rows kept" in str(e.value)
    assert not [x for x in p.parent.iterdir() if x != p]               # no part of the refused write is left
    return e.value


@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("v, what", [(None, "would become empty"), (NAN, "would become empty"), (float("inf"), "would become empty"),
                                     (0.0, "would become 0")])
def test_a_large_loss_is_refused_and_the_old_file_stays(store, form, v, what):
    refused(store, change(good(), 600, v), form, what)
    assert isinstance(mg.ValuesRefused("x"), DefinitiveError)


@pytest.mark.parametrize("form", FORMS)
def test_the_limits_are_exact(store, form):
    """1,200 stored numbers: 12 (1%) may become empty, 13 may not; 120 (10%) may become 0, 121 may not."""
    refused(store, change(good(), 13, None), form, r"13 of 1,200 stored numbers")
    refused(store, change(good(), 121, 0.0), form, r"121 of 1,200 stored numbers would become 0")
    write(store, change(good(), 12, None), form)
    assert mg._accepted[-1]["cells"] == 12 and mg._accepted[-1]["covered"] == 1200
    assert mg._accepted[-1]["allowed_by"] == "within the limit, no person looked"
    write(store, good(), form)                                        # the values come back
    write(store, change(good(), 120, 0.0), form)
    t = pq.read_table(store)
    assert t.num_rows == 1200 and sum(x == 0 for x in t["value"].to_pylist()) == 120


@pytest.mark.parametrize("form", ["memory", "bounded", "from a file"])
def test_the_share_is_of_the_numbers_that_the_answer_covers(store, form):
    """A small answer that empties all it covers is a loss, also in a large store."""
    refused(store, [(k, d, None) for k, d, _v in good()[:6]], form, "6 of 6 stored numbers")
    write(store, [(k, d, None) for k, d, _v in good()[:5]], form)      # five are always free


@pytest.mark.parametrize("form", FORMS)
def test_stored_zeros_do_not_make_room_for_a_loss(store, form):
    zeros = [(f"Z{i:05d}", day(1), 0.0) for i in range(5000)]
    merge.merge_and_write(str(store), table(good() + zeros + [("Z", day(2), 3.0)]))
    refused(store, change(good(), 13, None) + zeros, form, "13 of 1,200 stored numbers and 0 of 5,000 stored zeros")
    refused(store, good() + change(zeros, 60, None), form, "60 of 5,000 stored zeros")


@pytest.mark.parametrize("form", FORMS)
def test_a_new_period_without_one_value_is_refused(store, form):
    new = [(f"S{s:03d}", day(40), None) for s in range(30)]
    refused(store, good() + new, form, "new period.*without one value")
    write(store, good() + new[:29] + [("S029", day(40), 7.0)], form)   # one value: the period has begun
    assert pq.read_table(store).num_rows == 1230


@pytest.mark.parametrize("form", FORMS)
def test_a_store_that_holds_empty_slots_already_gets_more_of_them(store, form):
    slots = [(f"S{s:03d}", dt.date(2050, 1, 1), None) for s in range(19)]
    write(store, good() + slots, form)                                 # under the smallest period
    more = [(f"S{s:03d}", dt.date(2051, 1, 1), None) for s in range(30)]
    write(store, good() + slots + more, form)


@pytest.mark.parametrize("form", FORMS)
def test_new_rows_with_nan_are_refused_where_the_store_has_none(store, form):
    new = [(f"N{s:03d}", day(1), NAN if s < 7 else 1.0) for s in range(100)]
    refused(store, good() + new, form, "7 of 100 new rows are NaN")
    write(store, good() + new[6:], form)


@pytest.mark.parametrize("form", FORMS)
def test_a_store_that_holds_nan_already_may_get_more(store, form):
    old = good() + [("OLD", day(1), NAN)]
    pq.write_table(table(sorted(old, key=lambda r: r[:2])), str(store))
    write(store, old + [(f"N{s:03d}", day(1), NAN if s < 7 else 1.0) for s in range(100)], form)


@pytest.mark.parametrize("form", FORMS)
def test_a_first_file_without_a_value_is_refused(store, form):
    p = store.parent / "new.parquet"
    if form in ("memory", "replace"):
        with pytest.raises(mg.ValuesRefused, match="a new file of 1,200 rows has not one value"):
            write(p, change(good(), 1200, None), form)
        assert not p.exists()
    write(p, change(good(), 1199, None), "memory")


def test_a_normal_answer_costs_nothing(store, monkeypatch):
    monkeypatch.setattr(mg.Watch, "feed", lambda *a: pytest.fail("not needed"))
    merge.merge_and_write(str(store), table([(k, d, v + 1) for k, d, v in good()]))


def test_a_key_that_comes_twice_is_judged_by_its_last_row(store):
    write(store, change(good(), 600, None) + good(), "memory")         # the good row is last
    refused(store, good() + change(good(), 600, None)[:600], "memory", "600 of 1,200")


def entry(cells, sha, **kw):
    today = dt.datetime.now(dt.timezone.utc).date()
    return {"group": "zz_src/a.parquet", "cells": cells, "cells_sha256": sha,
            "reason_quote": "These figures were withdrawn on request.", "reason_url": "https://stat.example/n/1", "by": "A Person",
            "acked_utc": today.isoformat(), "expires_utc": (today + dt.timedelta(days=7)).isoformat(), **kw}


@pytest.mark.parametrize("form", FORMS)
def test_a_signed_entry_lets_exactly_this_loss_through(store, form, capsys, tmp_path):
    rows = change(good(), 600, None)
    refused(store, rows, form, "600 of 1,200")
    cells, sha = re.search(r"cells (\d+), cells_sha256 ([0-9a-f]{64})", capsys.readouterr().out).groups()
    f = tmp_path / "w.yaml"
    f.write_text(yaml.safe_dump({"withdrawals": [entry(int(cells), sha)]}), encoding="utf-8")
    refused(store, change(good(), 601, None), form, "601 of 1,200")    # another loss
    f.write_text(yaml.safe_dump({"withdrawals": [entry(int(cells), sha, by="")]}), encoding="utf-8")
    refused(store, rows, form, "600 of 1,200")                         # one bad entry voids the file
    assert "is void" in capsys.readouterr().out
    f.write_text(yaml.safe_dump({"withdrawals": [entry(int(cells), sha, acked_utc="2026-01-01", expires_utc="2026-01-05")]}),
                 encoding="utf-8")
    refused(store, rows, form, "600 of 1,200")                         # it has ended
    f.write_text(yaml.safe_dump({"withdrawals": [entry(int(cells), sha)]}), encoding="utf-8")
    write(store, rows, form)
    assert mg._accepted[-1]["cells"] == 600 and "A Person" in mg._accepted[-1]["allowed_by"]


def test_too_many_cells_can_not_be_signed(store, monkeypatch, capsys):
    monkeypatch.setattr(mg, "CELLS_CAP", 100)
    refused(store, change(good(), 600, None), "memory", "600 of 1,200")
    assert "not possible, more than 100 cells" in capsys.readouterr().out


def test_the_file_in_the_repository_is_valid():
    from updater import withdrawals
    path = config.os.path.join(config.os.path.dirname(merge.__file__), "value_withdrawals.yaml")
    assert withdrawals.load(dt.date.today(), path) == ({}, None)


def test_a_caller_with_its_own_rule_keeps_it_and_nan_is_still_judged(store):
    rows = change(good(), 600, None)
    merge.merge_and_write(str(store), table(rows), own_guard=True)
    with pytest.raises(mg.ValuesRefused):
        merge.merge_and_write(str(store), table([(f"N{i}", day(1), NAN) for i in range(50)]), own_guard=True)


def test_the_name_of_a_store_path():
    assert mg._name("E:\\x\\data\\clean_full\\zz\\d\\a.parquet") == ("zz", "d/a.parquet")
    assert mg._name("clean_full/zz/a.parquet") == ("zz", "a.parquet")


# ---------------------------------------------------------------- what the unit says
class S(base.Strategy):
    def __init__(self, do):
        self.do = do

    def discover(self, *a, **k):
        return []

    def detect_change(self, *a, **k):
        return None

    def is_due(self, *a, **k):
        return True

    def run(self, unit, since):
        return self.do()


def test_a_refusal_that_a_fetcher_hides_is_still_not_clean(store):
    def hides():
        try:
            write(store, change(good(), 600, None), "memory")
        except DefinitiveError:
            pass
        return base.Result(status="ok", obs=1)
    r = S(hides).run(None, None)
    assert r.status == "partial" and r.error.startswith("VALUES REFUSED: zz_src/a.parquet: 600 of 1,200 stored numbers")
    assert S(lambda: base.Result(status="ok", obs=1)).run(None, None).status == "ok"      # nothing is carried over


@pytest.mark.parametrize("cls", [TransientError, DefinitiveError])
def test_a_refusal_under_another_error_is_named(store, cls):
    def other():
        try:
            write(store, change(good(), 600, None), "memory")
        except DefinitiveError:
            raise cls("zz: merge failed") from None
    with pytest.raises(cls, match="VALUES REFUSED: zz_src/a.parquet.*zz: merge failed"):
        S(other).run(None, None)


def test_an_accepted_loss_goes_on_record(store):
    def small():
        write(store, change(good(), 3, None), "memory")
        return base.Result(status="ok", obs=1)
    r = S(small).run(None, None)
    assert r.status == "ok" and [(x["group"], x["cells"]) for x in r.withdrawn_numbers] == [("a.parquet", 3)]


def test_every_strategy_ends_in_the_guard():
    from updater import strategies
    for name, cls in strategies.REGISTRY.items():
        assert hasattr(cls.run, "__wrapped__"), name


# ---------------------------------------------------------------- an answer without a usable value
def test_an_answer_without_a_value_is_partial_only_where_we_hold_rows():
    t = _common.Tally()
    t.added_unit(5)
    t.answered_empty("t1", stored_rows=0)
    assert _common.finalize(t, 1, None, source="x").status == "ok"
    t.answered_empty("t2", stored_rows=9)
    r = _common.finalize(t, 1, None, source="x")
    assert r.status == "partial" and "1/3 sub-unit(s) transient-failed" in r.error and "t2: an answer without one usable value" in r.error


SHARED = ("ember", "idb", "ons_uk", "_who_base", "boc", "ipea", "riksbank", "boe")
MISSING = ("rba", "un_wpp", "unhcr", "_who_base")
OWN = {"stats_nz": "nothing merged", "comtrade": "raise TransientError(", "insee_melodi": "transient_unit(", "usda": "J.all_committed("}


def test_the_fetchers_of_the_class_use_the_one_shared_answer():
    d = config.os.path.join(config.os.path.dirname(base.__file__), "fetchers")
    for n in SHARED:
        with open(config.os.path.join(d, n + ".py"), encoding="utf-8") as f:
            assert "tally.answered_empty(" in f.read(), n
    for n in MISSING:
        with open(config.os.path.join(d, n + ".py"), encoding="utf-8") as f:
            assert "tally.missing_unit(" in f.read(), n
    for n, word in OWN.items():
        with open(config.os.path.join(d, n + ".py"), encoding="utf-8") as f:
            assert word in f.read(), n


@pytest.fixture
def home(tmp_path, monkeypatch):
    def put(source, name, keys, last=dt.date(2026, 11, 1)):
        d = tmp_path / source
        d.mkdir(exist_ok=True)
        pq.write_table(table([(k, last, 1.5) for k in keys]), d / name)
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path / s))
    monkeypatch.setattr("time.sleep", lambda s: None)
    return put


def only_partial(r, label):
    assert r.status == "partial" and "without one usable value" in r.error and label in r.error, (r.status, r.error)


def test_stats_nz(home, monkeypatch):
    from updater.strategies.fetchers import stats_nz as m
    monkeypatch.setattr(m, "_discover", lambda *a, **k: ([("https://x/a.csv", "retail", dt.date(2026, 9, 1))], [], []))
    monkeypatch.setattr(m, "http_vintage", lambda *a, **k: "v2")
    monkeypatch.setattr(m.ig, "try_download", lambda url: b"a,b\n1,\n")
    monkeypatch.setattr(m.ig, "ingest_csv", lambda raw, prefix: [])
    home("stats_nz", "retail.parquet", ["K"])
    r = m.update(None, None)                                          # its own sentence: the file's name and why
    assert r.status == "partial" and "retail: a.csv: 0 rows; nothing merged" in r.error


def test_boc(home, monkeypatch):
    from updater.strategies.fetchers import boc as m
    monkeypatch.setattr(m, "_series_names", lambda: ["A", "B"])
    home("boc", "boc.parquet", ["A", "B"])
    row = {"d": "2026-11-01", "A": {"v": ""}}
    monkeypatch.setattr(m, "_get", lambda *a, **k: {"observations": [row]})
    only_partial(m.update(None, None), "batch@0")
    monkeypatch.setattr(m, "_get", lambda *a, **k: {"observations": [{**row, "B": {"v": "1.5"}}]})
    assert m.update(None, None).status in ("ok", "no_change")


def test_ipea(home, monkeypatch):
    from updater.strategies.fetchers import ipea as m

    class R:
        status_code = 200
        body: dict = {}

        def raise_for_status(self):
            pass

        def json(self):
            return self.body

    class Sess:
        def get(self, *a, **k):
            return R()
    monkeypatch.setattr(m, "_session", Sess)
    monkeypatch.setattr(m, "_catalog", lambda *a, **k: [{"SERCODIGO": "A"}, {"SERCODIGO": "NEW"}])
    home("ipea", "ipea.parquet", ["A"])
    R.body = {"value": [{"VALVALOR": None, "VALDATA": "2026-01-01T00:00:00"}]}
    r = m.update(None, None)
    only_partial(r, "A")
    assert "1/2" in r.error                                           # the series that we do not hold is no fault
    R.body = {"value": []}
    only_partial(m.update(None, None), "all 2 series asked")


def test_riksbank(home, monkeypatch, tmp_path):
    from updater.strategies.fetchers import riksbank as m
    home("riksbank", "riksbank.parquet", ["RIKSBANK:A", "RIKSBANK:B"])
    cat = [{"seriesId": s, "observationMaxDate": "2026-12-01", "observationMinDate": "2000-01-01"} for s in ("A", "B")]
    monkeypatch.setattr(m, "_get_json", lambda sess, url, **k: cat if "bservations" not in url else [])
    r = m.update(None, None)                     # no series was ever asked in whole: both are, and each one is named
    assert r.status == "partial" and all(f"{s}: the whole series was asked and nothing came" in r.error for s in "AB"), r.error
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    (tmp_path / "riksbank" / "_whole_asked.json").write_text(json.dumps({s: {"utc": now, "mark": None} for s in "AB"}), encoding="utf-8")
    only_partial(m.update(None, None), "all 2 stored series asked")      # came in whole lately: the newest days only


def test_who(home, monkeypatch):
    from updater.strategies.fetchers import _who_base as m
    monkeypatch.setattr(m, "_published_indicators", lambda *a: ["X_1", "X_2"])
    row = {"IndicatorCode": "X_1", "SpatialDim": "FRA", "TimeDim": 2020, "NumericValue": None, "Value": "No"}
    monkeypatch.setattr(m, "_get", lambda url: {"value": [row] if "X_1" in url else []})
    home("who_zz", "who_zz.parquet", ["K"])
    r = m.run("who_zz", "ZZ")
    only_partial(r, "X_1")
    assert "X_2: WHO answers with 0 rows" in r.error                 # the rule of main (missing_unit), in one text


def test_idb_keeps_asking_for_a_table_that_we_hold(home, monkeypatch, tmp_path):
    from updater.strategies.fetchers import idb as m
    rid = "12345678-aa"
    monkeypatch.setattr(m, "_manifest", lambda **k: [("slug", {"id": rid, "name": "n", "last_modified": "lm2"})])
    monkeypatch.setattr(m.ig, "get_json", lambda *a, **k: {"result": {"total": 0, "fields": []}})
    home("idb", "slug__12345678.parquet", ["K"])
    only_partial(m.update(None, None), "no rows")
    assert rid not in json.loads((tmp_path / "idb" / m.SIDECAR).read_text(encoding="utf-8"))
    # rows came, and no column of them reads as a date with a value: the same, and never booked as seen
    monkeypatch.setattr(m.ig, "get_json", lambda *a, **k: {"result": {"total": 2, "fields": []}})
    monkeypatch.setattr(m.ig, "fetch_resource_all_rows", lambda *a, **k: [{"x": 1}, {"x": 2}])
    monkeypatch.setattr(m.ig, "rows_to_long", lambda *a, **k: ([], [], []))
    only_partial(m.update(None, None), "no date+value pattern in 2 rows")
    assert rid not in json.loads((tmp_path / "idb" / m.SIDECAR).read_text(encoding="utf-8"))


# ---------------------------------------------------------------- round 2 of the review
@pytest.mark.parametrize("n, stops", [(121, True), (120, False)])
def test_a_caller_with_its_own_rule_for_empty_cells_is_judged_for_zeros(store, capsys, n, stops):
    t = table(change(good(), n, 0.0))
    if stops:
        with pytest.raises(mg.ValuesRefused, match="121 of 1,200 stored numbers would become 0"):
            merge.merge_and_write(str(store), t, own_guard=True)
        return
    capsys.readouterr()
    merge.merge_and_write(str(store), t, own_guard=True)                   # below the limit: written, and said
    assert "zz_src/a.parquet: 120 of 1,200 stored number(s) are 0 now, within the limit" in capsys.readouterr().out
    assert not mg._accepted                                                # that table is for cells that became empty


def test_a_stored_forecast_does_not_switch_the_empty_period_rule_off(store):
    write(store, [("S000", dt.date(2090, 1, 1), 5.0)], "memory")
    refused(store, [(f"S{i:03d}", dt.date(2023, 5, 1), None) for i in range(30)], "memory", "new period")
    write(store, [(f"S{i:03d}", dt.date(2089, 1, 1), None) for i in range(30)], "memory")   # an empty slot among forecasts
    refused(store, [(f"S{i:03d}", dt.date(2091, 1, 1), None) for i in range(30)], "memory", "new period")


# ---------------------------------------------------------------- every write path of merge.py asks the guard
class Injected:
    """The store handle that merge_and_write takes as `blob`."""
    def __init__(self, data):
        self.data, self.puts = data, 0

    def get(self, _path):
        return self.data

    def put_atomic(self, _path, data):
        self.data, self.puts = data, self.puts + 1


def _paths(p, rows, stored):
    """{name of the path: call}. `stored`: the bytes of the stored file, or None when there is none."""
    t, big = table(rows), {"in_memory_max_new_rows": 0, "batch_rows": 97}
    f, copy = p.parent.parent / "incoming.parquet", p.parent.parent / "copy.parquet"
    pq.write_table(t, f)
    out = {"memory": lambda: merge.merge_and_write(str(p), t),
           "overwrite": lambda: merge.merge_and_write(str(p), t, mode="overwrite"),
           "sorted on disk, a table": lambda: merge.merge_and_write_bounded(str(p), t, **big),
           "sorted on disk, a file": lambda: merge.merge_and_write_bounded(str(p), new_path=str(f), **big),
           "small input of the bounded merge, a table": lambda: merge.merge_and_write_bounded(str(p), t),
           "small input of the bounded merge, a file": lambda: merge.merge_and_write_bounded(str(p), new_path=str(f))}
    if stored is not None:
        copy.write_bytes(stored)
        out["sorted on disk, a copy of the stored file"] = lambda: merge.merge_and_write_bounded(
            str(p), new_path=str(f), stored_copy=str(copy), **big)
    for mode in ("merge", "overwrite"):
        def injected(mode=mode):
            s = Injected(stored)
            try:
                return merge.merge_and_write(str(p), t, mode=mode, blob=s)
            finally:
                assert s.data == stored and not s.puts
        out[f"an injected store, {mode}"] = injected
    return out


@pytest.mark.parametrize("first", [False, True])
def test_every_write_path_refuses_a_planted_file(store, first):
    if first:
        store.unlink()
    before = None if first else store.read_bytes()
    paths = _paths(store, change(good(), 1200, None), before)
    assert len(paths) == (8 if first else 9)
    for name, call in paths.items():
        with pytest.raises(mg.ValuesRefused, match="not one value" if first else "would become empty"):
            pytest.fail(f"{name}: written {call()}")
        assert [x.name for x in store.parent.iterdir()] == ([] if first else [store.name]), name
        assert first or store.read_bytes() == before, name


def test_no_other_place_in_merge_publishes_a_file():
    """A new write path must ask the guard and must be in _paths. Each call of merge.py to the store, and each call that can
    write or move a file, is either known here as harmless or is one of the three that publish."""
    import ast
    import inspect
    harmless = {("fsblob", n) for n in ("row_count", "read_table", "exists", "stored_size", "local_copy", "stored_rows",
                                              "is_damage", "note_unreadable")} | {
        ("blob", "get"), ("shutil", "disk_usage"), ("shutil", "rmtree")}
    # pq.write_table: into a buffer, and the empty table into the temporary file of the bounded merge
    files = {("_table_to_bytes", "buf"), ("merge_and_write_bounded", "tmp")}
    found = []
    for f in ast.parse(inspect.getsource(merge)).body:
        calls = [n for n in ast.walk(f) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)]
        name = getattr(f, "name", "?")
        asked = [n.lineno for n in calls if n.func.attr == "check" and getattr(n.func.value, "id", "") == "watch"]
        for n in calls:
            by, what = getattr(n.func.value, "id", ""), n.func.attr
            if by in ("fsblob", "blob", "shutil") and (by, what) not in harmless or by == "os" and what in (
                    "replace", "rename", "renames", "link", "symlink"):
                found.append((name, what))
                assert asked and min(asked) < n.lineno, (name, what, "publishes before the guard is asked")
            elif what == "write_table" and by == "pq":
                into = getattr(n.args[1], "id", "?")
                assert (name, into) in files, (name, into, "a file that this test does not know")
    assert sorted(found) == [("merge_and_write", "put_atomic"), ("merge_and_write", "write_table_atomic"),
                             ("merge_and_write_bounded", "commit_local_file")]


def test_the_names_of_the_cells_never_copy_a_whole_text_column(tmp_path, monkeypatch):
    """One empty cell must not cost a copy of the key column of the whole table: it is looked at in steps, and the names are
    the same as without steps."""
    p = tmp_path / "clean_full" / "zz" / "a.parquet"
    p.parent.mkdir(parents=True)
    rows = good()
    write(p, rows, "memory")
    empty = {3, 350, 351, 1_199}
    answer = [(k, d, None if i in empty else v) for i, (k, d, v) in enumerate(rows)]
    seen, held, flat = [], [], mg._flat

    def spy(a):
        if pa.types.is_string(a.type) or pa.types.is_large_string(a.type):
            seen.append(len(a))
        return flat(a)
    monkeypatch.setattr(mg, "_flat", spy)
    monkeypatch.setattr(mg, "NAME_STEP_ROWS", 100)
    monkeypatch.setattr(mg.Watch, "done", lambda self: held.append(self))
    write(p, answer, "memory")
    assert sorted(held[0].cells["lost"]) == sorted(f"{rows[i][0]} {rows[i][1]}" for i in empty)
    assert seen and max(seen) <= 100


def test_flat_does_not_copy_a_single_chunk():
    a = pa.array(["x", "y"])
    assert mg._flat(pa.chunked_array([a])).buffers()[2].address == a.buffers()[2].address
