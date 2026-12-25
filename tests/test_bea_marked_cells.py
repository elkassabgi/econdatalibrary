"""A cell that BEA prints with a mark and no number is stored EMPTY with its mark, never as a number.

The mark is looked for in DataValue and in NoteRef; a "0" with no mark in either field is a zero. Every dataset reads a
cell with jobs/ingest_bea_full.cell(). No request leaves these tests.
"""
from __future__ import annotations

import ast
import datetime as dt
import hashlib
import json
import os
import sys

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pytest.importorskip("duckdb")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.environ.setdefault("BEA_API_KEY", "test-key-not-real")

import jobs.ingest_bea_full as ig  # noqa: E402
from updater.strategies.fetchers import bea  # noqa: E402

Y = dt.date.today().year - 1
REAL_UPDATE, REAL_RECEIPT = bea.update, bea._receipt      # the fixture `store` replaces both


def D(y, m=12, d=31):
    return dt.date(y, m, d)


# ---- one cell ----
@pytest.mark.parametrize("row, want", [
    ({"DataValue": "0"}, (0.0, None)),                                   # a printed zero is a zero
    ({"DataValue": "0.0", "NoteRef": ""}, (0.0, None)),
    ({"DataValue": "0", "NoteRef": "*"}, (0.0, None)),                   # a general footnote says nothing about the value
    ({"DataValue": "0", "NoteRef": "T10101"}, (0.0, None)),              # NIPA puts the table number there
    ({"DataValue": "1,234.5", "NoteRef": "T10101,1"}, (1234.5, None)),
    ({"DataValue": "-7"}, (-7.0, None)),
    ({"DataValue": "(D)"}, (None, "(D)")),                               # the mark as the text
    ({"DataValue": "(NA)", "NoteRef": "(NA)"}, (None, "(NA)")),
    ({"DataValue": "0", "NoteRef": "(D)"}, (None, "(D)")),               # the mark beside a 0
    ({"DataValue": "0", "NoteRef": "(d)"}, (None, "(D)")),
    ({"DataValue": "0", "NoteRef": "3, (NA)"}, (None, "(NA)")),
    ({"DataValue": "0", "NoteRef": "(L) 2"}, (None, "(L)")),
    ({"DataValue": "0", "NoteRef": "(D) (NM)"}, (None, "(D) (NM)")),
    ({"DataValue": "0", "NoteRef": "(D),(*)"}, (None, "(D) (*)")),
    ({"DataValue": "", "NoteRef": "(D)"}, (None, "(D)")),
    ({"DataValue": None, "NoteRef": "(NM)"}, (None, "(NM)")),
    ({"DataValue": "..."}, (None, "...")),
    ({"DataValue": "(*)"}, (0.0, "(*)")),                                # a value that rounds to zero
    ({"DataValue": "0", "NoteRef": "(*)"}, (0.0, "(*)")),
    ({"DataValue": ""}, (None, None)),                                   # blank, no mark: the row is dropped, as before
    ({"DataValue": None, "NoteRef": "*"}, (None, None)),
    ({}, (None, None)),
])
def test_one_cell(row, want):
    assert ig.cell(row) == want


def test_a_mark_wins_over_a_number_and_an_unknown_mark_does_not(monkeypatch):
    monkeypatch.setitem(ig.STATS, "marked", 0)
    monkeypatch.setitem(ig.STATS, "mark_with_number", 0)
    monkeypatch.setitem(ig.STATS, "unknown_mark", 0)
    assert ig.cell({"DataValue": "12", "NoteRef": "(D)"}) == (None, "(D)")
    assert ig.STATS["mark_with_number"] == 1
    assert ig.cell({"DataValue": "12", "NoteRef": "(QQ)"}) == (12.0, "(QQ)")
    assert ig.STATS["unknown_mark"] == 1
    assert ig.cell({"DataValue": "0", "NoteRef": "(QQ)"}) == (None, "(QQ)")


def test_the_unformatted_field_of_mne():
    f = "DataValueUnformatted"
    assert ig.cell({f: "1234.56", "DataValue": "1,235"}, f) == (1234.56, None)
    assert ig.cell({f: "", "DataValue": "1,235"}, f) == (1235.0, None)
    assert ig.cell({f: "0", "DataValue": "(D)"}, f) == (None, "(D)")
    assert ig.cell({f: "0", "DataValue": "0"}, f) == (0.0, None)


# ---- every dataset ----
def test_no_dataset_reads_a_value_without_cell():
    """pval() is called by cell() alone, so a new dataset cannot pass the mark by."""
    tree = ast.parse(open(ig.__file__, encoding="utf-8").read())
    callers, users = set(), 0
    for fn in [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)]:
        for c in ast.walk(fn):
            if isinstance(c, ast.Call) and getattr(c.func, "id", "") == "pval":
                callers.add(fn.name)
    for c in ast.walk(tree):
        users += isinstance(c, ast.Call) and getattr(c.func, "id", "") == "cell"
    assert callers == {"cell"} and users == 12


_MARKED = [("100", None), ("0", "(D)"), ("(NA)", None), ("0", None)]           # value text, NoteRef; one per period
_WANT = [(100.0, None), (None, "(D)"), (None, "(NA)"), (0.0, None)]
_IDS = {"SeriesCode": "S", "Industry": "11", "RowCode": "R", "ColCode": "C", "ColumnCode": "C", "Indicator": "I",
        "Component": "Pos", "Frequency": "A", "TypeOfService": "T", "TradeDirection": "E", "Affiliation": "X",
        "Channel": "Ch", "Destination": "De", "GeoFips": "47079", "SeriesID": "30", "TableID": "1", "TimeSeriesId": "ts"}


def _answer(**p):
    out = []
    for i, (v, n) in enumerate(_MARKED):
        year = str(2001 + i)
        if p.get("datasetname") == "MNE" and p.get("Year") != year:
            continue
        out.append({**_IDS, "TimePeriod": year, "Year": year, "DataValue": v, "NoteRef": n or "1"})
    return out


M = {"param_values": {
    "NIPA": {"TableName": [{"Key": "T1"}]}, "FixedAssets": {"TableName": [{"Key": "F1"}]},
    "UnderlyingGDPbyIndustry": {"Frequency": [{"Key": "A"}], "TableID": [{"Key": "1"}]},
    "InputOutput": {"TableID": [{"Key": "1"}]},
    "ITA": {"AreaOrCountry": [{"Key": "C1"}], "Frequency": [{"Key": "A"}]},
    "IIP": {"TypeOfInvestment": [{"Key": "Gold"}]},
    "IntlServTrade": {"AreaOrCountry": [{"Key": "C1"}]}, "IntlServSTA": {"AreaOrCountry": [{"Key": "C1"}]},
    "Regional": {"TableName": [{"Key": "CAINC5S"}]},
    "MNE": {"DirectionOfInvestment": [{"Key": "out"}], "Classification": [{"Key": "Ind"}],
            "Year": [{"Key": str(2001 + i)} for i in range(4)]}},
    "regional_linecodes": {"CAINC5S": ["432", "433"]}}


@pytest.mark.parametrize("run, rel", [
    (lambda: ig._ingest_table_freq_dataset(M, "NIPA", ("A",), set(), False), "NIPA/T1"),
    (lambda: ig._ingest_fixedassets(M, set(), False), "FixedAssets/F1"),
    (lambda: ig._ingest_gdpbyindustry(M, "GDPbyIndustry", ("A",), set(), False), "GDPbyIndustry/all_freqA"),
    (lambda: ig._ingest_under_gdpbyindustry(M, set(), False), "UnderlyingGDPbyIndustry/T1"),
    (lambda: ig._ingest_inputoutput(M, set(), False), "InputOutput/T1"),
    (lambda: ig._ingest_ita(M, set(), False), "ITA/all_freqA"),
    (lambda: ig._ingest_iip(M, set(), False), "IIP/all"),
    (lambda: ig._ingest_intlservtrade(M, set(), False), "IntlServTrade/all"),
    (lambda: ig._ingest_intlservsta(M, set(), False), "IntlServSTA/all"),
    (lambda: ig._ingest_regional(M, set(), False), "Regional/CAINC5S"),
    (lambda: ig._ingest_mne(M, set(), False), "MNE/out_Ind"),
])
def test_each_dataset_stores_the_mark_and_keeps_a_true_zero(run, rel, tmp_path, monkeypatch):
    monkeypatch.setattr(ig, "OUT", str(tmp_path))
    monkeypatch.setattr(ig, "DONE_FILE", str(tmp_path / "done.json"))
    monkeypatch.setattr(ig, "REGIONAL_GEOS", ["COUNTY"])
    monkeypatch.setattr(ig, "call", lambda method="GetData", strict=False, **p: _answer(**p))
    run()
    t = pq.read_table(str(tmp_path / f"{rel}.parquet"))
    assert t.schema.field("value").type == pa.float64() and t.schema.field("value_note").type == pa.string()
    by_key = {}
    for r in t.sort_by([("series_key", "ascending"), ("obs_date", "ascending")]).to_pylist():
        by_key.setdefault(r["series_key"], []).append((r["value"], r["value_note"]))
        if "time_series_id" in r:
            assert r["time_series_id"] == "ts", "the columns are not exchanged"
    assert len(by_key) == (2 if rel.startswith("Regional") else 1)
    assert all(v == _WANT for v in by_key.values()), by_key


# ---- the updater ----
@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(bea.config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(bea, "api_key", lambda name: "test-key-not-real")
    monkeypatch.setattr(bea, "_live_tables", lambda ig_, ds, cache, stored=None: None)
    monkeypatch.setattr(ig, "load_manifest", lambda: M)
    # run_once records the receipt of a pass that returned; the fake state is one entry
    real, booked = bea.update, []

    def update(unit, since):
        res = real(unit, since)
        booked[:] = [res.build_receipt]
        return res
    monkeypatch.setattr(bea, "update", update)
    monkeypatch.setattr(bea, "_receipt", lambda: booked[0] if booked else None)
    os.makedirs(tmp_path / "NIPA")
    # a store of the old form: no value_note, and a 0 where BEA prints (D)
    pq.write_table(pa.table({"series_key": ["S:A"] * 3, "obs_date": pa.array([D(Y - 2), D(Y - 1), D(Y)], pa.date32()),
                             "value": [5.0, 0.0, 0.0]}), str(tmp_path / "NIPA" / "T1.parquet"))
    return tmp_path


def _nipa(monkeypatch, cells):
    monkeypatch.setattr(ig, "fetch_table_freq", lambda *a, **k: tuple(list(c) for c in zip(*cells)))


def _rows(d):
    t = pq.read_table(str(d / "NIPA" / "T1.parquet")).sort_by([("series_key", "ascending"), ("obs_date", "ascending")])
    return [(r["series_key"], r["obs_date"], r["value"], r["value_note"]) for r in t.to_pylist()]


def test_a_refresh_replaces_the_stored_zero_and_keeps_the_true_one(store, monkeypatch):
    _nipa(monkeypatch, [("S:A", D(Y - 2), 5.0, None), ("S:A", D(Y - 1), None, "(D)"), ("S:A", D(Y), 0.0, None)])
    res = bea.update(None, None)
    assert res.status == "ok", (res.status, res.error)
    assert _rows(store) == [("S:A", D(Y - 2), 5.0, None), ("S:A", D(Y - 1), None, "(D)"), ("S:A", D(Y), 0.0, None)]
    assert set(res.changed_keys) == {"S:A"}, "the CSV of the changed series is written again"
    again = bea.update(None, None)
    assert again.changed_keys == {} and again.status in ("ok", "no_change"), "the second pass is quiet"


def test_a_marked_newest_period_is_not_the_newest_date(store, monkeypatch):
    _nipa(monkeypatch, [("S:A", D(Y - 1), 1.0, None), ("S:A", D(Y), None, "(D)")])
    res = bea.update(None, None)
    assert res.changed_keys == {"S:A": D(Y - 1).isoformat()}
    assert (res.series_cursors or {}).get("S:A") == D(Y - 1).isoformat()


def test_a_series_with_marks_only_is_not_created(store, monkeypatch):
    _nipa(monkeypatch, [("S:A", D(Y), 1.0, None), ("NEW:A", D(Y), None, "(D)"),
                        ("NEW2:A", D(Y - 1), None, "(D)"), ("NEW2:A", D(Y), 3.0, None)])
    res = bea.update(None, None)
    keys = {r[0] for r in _rows(store)}
    assert "NEW:A" not in keys and "NEW:A" not in res.changed_keys
    assert "NEW2:A" in keys, "a new series with a number comes in, with its marked cell"


def test_a_number_beats_a_mark_for_the_same_date_in_any_order(store, monkeypatch, tmp_path):
    t = pa.table({"series_key": ["K", "K", "K", "K"], "obs_date": pa.array([D(2001), D(2001), D(2002), D(2002)], pa.date32()),
                  "value": pa.array([7.0, None, None, 0.0], pa.float64()), "value_note": [None, "(D)", "(D)", None]})
    assert ig.number_before_mark(t).column("value").to_pylist() == [7.0, 0.0]
    for cells in ([("S:A", D(Y), 5.5, None), ("S:A", D(Y), None, "(D)")], [("S:A", D(Y), None, "(D)"), ("S:A", D(Y), 5.5, None)]):
        _nipa(monkeypatch, cells)
        bea.update(None, None)
        assert _rows(store)[-1] == ("S:A", D(Y), 5.5, None)
    monkeypatch.setattr(ig, "OUT", str(tmp_path / "out"))
    assert ig.write_group("NIPA", "G", ["K", "K"], [D(2001), D(2001)], [7.0, None], [None, "(D)"]) == 1


def _many(store, n, value):
    keys = [f"S{i:04d}:A" for i in range(n)]
    pq.write_table(pa.table({"series_key": keys, "obs_date": pa.array([D(Y)] * n, pa.date32()), "value": [value] * n}),
                   str(store / "NIPA" / "T1.parquet"))
    return keys


def _marks(monkeypatch, keys, marked, value):
    _nipa(monkeypatch, [(k, D(Y), None, "(D)") if i < marked else (k, D(Y), value, None) for i, k in enumerate(keys)])


@pytest.mark.parametrize("n, marked, accepted", [(1000, 10, True), (1000, 11, False), (20, 5, True), (20, 6, False)])
def test_many_numbers_that_become_empty_are_refused(store, monkeypatch, capsys, n, marked, accepted):
    keys = _many(store, n, 3.0)
    before = (store / "NIPA" / "T1.parquet").read_bytes()
    _marks(monkeypatch, keys, marked, 3.0)
    res = bea.update(None, None)
    if accepted:
        assert sum(r[2] is None for r in _rows(store)) == marked and res.status == "ok"
        assert "stored number(s) other than 0 became empty" in capsys.readouterr().out
        loss, = res.withdrawn_numbers
        assert (loss["group"], loss["cells"], loss["zeros"], loss["covered"]) == ("NIPA/T1.parquet", marked, 0, n)
        assert loss["allowed_by"] == "within the limit, no person looked"
    else:
        assert (store / "NIPA" / "T1.parquet").read_bytes() == before, "nothing is written"
        assert res.status == "partial" and res.withdrawn_numbers is None
        assert f"{marked} of {n:,} stored numbers other than 0 would become empty" in str(res.error)


def test_the_first_good_pass_is_not_refused_for_the_zeros_that_it_repairs(store, monkeypatch, capsys, tmp_path):
    keys = _many(store, 1000, 0.0)
    _marks(monkeypatch, keys, 900, 0.0)
    res = bea.update(None, None)
    assert res.status == "ok"
    assert sum(r[2] is None for r in _rows(store)) == 900
    assert "900 stored 0 became empty" in capsys.readouterr().out
    loss, = res.withdrawn_numbers
    assert (loss["cells"], loss["zeros"]) == (0, 900), "a stored 0 beside a mark was no number, and it is counted"

    from updater import published_values
    from updater import state as S
    db = S.StateStore(str(tmp_path / "state.db"))
    try:
        db.note_values_withdrawn("bea", res.withdrawn_numbers + [{**loss, "group": "NIPA/T2.parquet", "zeros": 7}])
        line, = published_values.value_lines(db.db, dt.datetime.now(dt.timezone.utc))          # health and both mail bodies print these lines
        assert "bea: 907 stored 0 in 2 group(s) became empty" in line and "may not have been a zero" in line
    finally:
        db.close()


def test_many_zeros_do_not_hide_a_loss_of_numbers(store, monkeypatch):
    """The limit is a share of the numbers other than 0: a group of zeros must not make room for a loss."""
    keys = [f"S{i:04d}:A" for i in range(2000)]
    pq.write_table(pa.table({"series_key": keys, "obs_date": pa.array([D(Y)] * 2000, pa.date32()),
                             "value": [3.0] * 100 + [0.0] * 1900}), str(store / "NIPA" / "T1.parquet"))
    _marks(monkeypatch, keys, 6, 3.0)
    res = bea.update(None, None)
    assert "6 of 100 stored numbers other than 0 would become empty" in str(res.error)


def _sha(keys):
    return hashlib.sha256("\n".join(sorted(f"{k} {D(Y)}" for k in keys)).encode()).hexdigest()


def _entry(**kw):
    e = {"group": "NIPA/T1.parquet", "cells": 300, "cells_sha256": _sha(f"S{i:04d}:A" for i in range(300)), "reason_quote": "Estimates for these cells have been withdrawn.",
         "reason_url": "https://example.org/release", "by": "A. Reviewer", "acked_utc": dt.date.today().isoformat(),
         "expires_utc": (dt.date.today() + dt.timedelta(days=5)).isoformat(), **kw}
    return {k: v for k, v in e.items() if v is not None}


@pytest.fixture
def allow(tmp_path, monkeypatch):
    import yaml
    f = tmp_path / "bea_withdrawals.yaml"
    monkeypatch.setattr(bea, "WITHDRAWALS_FILE", str(f))
    return lambda *entries: f.write_text(yaml.safe_dump({"withdrawals": list(entries)}), encoding="utf-8")


def test_a_named_withdrawal_goes_through_and_is_on_record(store, monkeypatch, allow, tmp_path, capsys):
    keys = _many(store, 1000, 3.0)
    _marks(monkeypatch, keys, 300, 3.0)
    for other in (_entry(cells=299), _entry(cells=301), _entry(cells_sha256=_sha(keys[1:301]))):
        allow(other)
        assert "other cell(s)" in str(bea.update(None, None).error), "the entry is for exactly these cells"
    assert f"cells 300, cells_sha256 {_sha(keys[:300])}" in capsys.readouterr().out, "the refusal gives what an entry needs"
    allow(_entry())
    res = bea.update(None, None)
    loss, = res.withdrawn_numbers
    assert loss["cells"] == 300 and "A. Reviewer" in loss["allowed_by"] and sum(r[2] is None for r in _rows(store)) == 300
    again = bea.update(None, None)
    assert again.withdrawn_numbers == res.withdrawn_numbers, "a pass that lost its result is made good by the next one"

    from updater import published_values
    from updater import state as S
    db = S.StateStore(str(tmp_path / "state.db"))
    try:
        assert published_values.value_lines(db.db, dt.datetime.now(dt.timezone.utc)) == []
        db.note_values_withdrawn("bea", res.withdrawn_numbers)
        db.note_values_withdrawn("bea", again.withdrawn_numbers)
        now = dt.datetime.now(dt.timezone.utc)
        line, = published_values.value_lines(db.db, now)
        assert "bea NIPA/T1.parquet: 300 stored number(s) other than 0 (of 1,000 in the answer) became empty" in line
        assert "accepted by a person as withdrawn (A. Reviewer" in line and "publisher withdrew" not in line
        assert published_values.value_lines(db.db, now + dt.timedelta(days=15)) == []
    finally:
        db.close()


def test_an_entry_is_good_for_one_loss(store, monkeypatch, allow):
    keys = _many(store, 1000, 3.0)
    _marks(monkeypatch, keys, 300, 3.0)
    allow(_entry())
    assert bea.update(None, None).status == "ok"
    _marks(monkeypatch, keys, 0, 3.0)
    assert bea.update(None, None).status == "ok" and all(r[2] == 3.0 for r in _rows(store)), "the numbers came back"
    _marks(monkeypatch, keys, 300, 3.0)
    assert "was used already" in str(bea.update(None, None).error)
    assert all(r[2] == 3.0 for r in _rows(store)), "the same cells a second time: refused"


def test_a_pass_that_was_killed_before_its_merge_does_not_use_up_the_entry(store, monkeypatch, allow):
    _marks(monkeypatch, _many(store, 1000, 3.0), 300, 3.0)
    allow(_entry())
    real = bea.merge.merge_and_write

    def die(*a, **k):
        raise KeyboardInterrupt
    monkeypatch.setattr(bea.merge, "merge_and_write", die)
    with pytest.raises(KeyboardInterrupt):
        bea.update(None, None)
    monkeypatch.setattr(bea.merge, "merge_and_write", real)
    res = bea.update(None, None)
    loss, = res.withdrawn_numbers
    assert res.status == "ok" and loss["merged"] is True, "one record for one loss"


@pytest.mark.parametrize("where", ["in the first step after the save", "between the merge and the save"])
def test_a_pass_that_was_killed_after_its_merge_has_used_the_entry(store, monkeypatch, allow, where):
    keys = _many(store, 1000, 3.0)
    _marks(monkeypatch, keys, 300, 3.0)
    allow(_entry())

    def state():
        return json.loads((store / bea.GROUP_STATE).read_text(encoding="utf-8"))["NIPA/T1.parquet"]["emptied"]
    with monkeypatch.context() as m:
        real = bea.merge.merge_and_write

        def die(*a, **k):
            raise KeyboardInterrupt

        def merge_then_die(*a, **k):
            real(*a, **k)
            raise KeyboardInterrupt
        if where.startswith("between"):
            m.setattr(bea.merge, "merge_and_write", merge_then_die)
        else:
            m.setattr(bea, "cursors_from_table", die)
        with pytest.raises(KeyboardInterrupt):
            bea.update(None, None)
    assert sum(r[2] is None for r in _rows(store)) == 300, "the merge was done"
    assert [x["merged"] for x in state()] == [not where.startswith("between")], "saved directly after the merge"
    _marks(monkeypatch, keys, 0, 3.0)
    assert bea.update(None, None).status == "ok" and all(r[2] == 3.0 for r in _rows(store)), "the numbers came back"
    assert [x["merged"] for x in state()] == [True]
    _marks(monkeypatch, keys, 300, 3.0)
    assert "was used already" in str(bea.update(None, None).error)
    assert all(r[2] == 3.0 for r in _rows(store))


@pytest.mark.parametrize("where", ["the next group", "between the merge and the note"])
def test_the_changed_keys_of_a_killed_pass_are_reported_by_the_next_one(store, monkeypatch, where):
    pq.write_table(pq.read_table(str(store / "NIPA" / "T1.parquet")), str(store / "NIPA" / "T2.parquet"))

    def answer(dataset, table, **k):
        if table == "T2" and die:
            raise KeyboardInterrupt
        key = "S:A" if table == "T1" else "S2:A"
        return [key, "S:A"], [D(Y), D(Y - 2)], [9.0, 5.0], [None, None]
    monkeypatch.setattr(ig, "fetch_table_freq", answer)
    die = True
    with monkeypatch.context() as m:
        if where.startswith("between"):
            real = bea.merge.merge_and_write

            def merge_then_die(*a, **k):
                real(*a, **k)
                raise KeyboardInterrupt
            m.setattr(bea.merge, "merge_and_write", merge_then_die)
        with pytest.raises(KeyboardInterrupt):
            bea.update(None, None)
    assert _rows(store)[-1] == ("S:A", D(Y), 9.0, None), "the merge of group 1 was done"

    with monkeypatch.context() as m:                                # the second pass is killed too, before group 2
        with pytest.raises(KeyboardInterrupt):
            bea.update(None, None)
    die = False
    res = bea.update(None, None)
    assert set(res.changed_keys) == {"S:A", "S2:A"}, "group 1 is reported although its data did not change again"
    assert bea.update(None, None).changed_keys == {}, "a pass that returned and was booked is not repeated"


@pytest.mark.parametrize("error, published", [("UnitTimeout", True), ("OSError", True), ("DefinitiveError", False),
                                              ("ValueError", False)])
def test_only_a_refusal_takes_the_keys_back(store, monkeypatch, error, published):
    from updater.errors import DefinitiveError
    from updater.orchestrate import UnitTimeout
    kind = {"UnitTimeout": UnitTimeout, "OSError": OSError, "DefinitiveError": DefinitiveError, "ValueError": ValueError}[error]
    keys = [f"S{i}:A" for i in range(3)]
    pq.write_table(pa.table({"series_key": keys, "obs_date": pa.array([D(Y)] * 3, pa.date32()), "value": [1.0, 0.0, 3.0]}),
                   str(store / "NIPA" / "T1.parquet"))
    _nipa(monkeypatch, [(keys[0], D(Y), 9.0, None), (keys[1], D(Y), None, "(D)"), (keys[2], D(Y), 3.0, None)])
    real = bea.merge.merge_and_write

    def merge_then_raise(*a, **k):
        if published:
            real(*a, **k)
        raise kind("planted")
    with monkeypatch.context() as m:
        m.setattr(bea.merge, "merge_and_write", merge_then_raise)
        with pytest.raises(UnitTimeout if error == "UnitTimeout" else DefinitiveError, match="planted"):
            bea.update(None, None)
    first = min(pq.read_table(str(store / "NIPA" / "T1.parquet")).to_pylist(), key=lambda r: r["series_key"])
    assert (first["value"] == 9.0) == published
    state = json.loads((store / bea.GROUP_STATE).read_text(encoding="utf-8"))["NIPA/T1.parquet"]
    assert ("changed_in" in state) == published and bool(state.get("emptied")) == published, state
    if not published:                                                # control: the merge works again and reports only its own
        assert set(bea.update(None, None).changed_keys) == set(keys[:2])
        return
    res = bea.update(None, None)
    assert res.status == "ok" and set(res.changed_keys) == set(keys), "nothing changes in this merge; all keys are owed"
    assert bea.update(None, None).changed_keys == {}


def test_a_lost_state_reports_the_keys_again_and_a_missing_key_file_reports_the_whole_group(store, monkeypatch):
    _nipa(monkeypatch, [("S:A", D(Y), 9.0, None)])
    assert set(bea.update(None, None).changed_keys) == {"S:A"}
    monkeypatch.setattr(bea, "_receipt", lambda: None)              # the state of that pass was not kept
    assert set(bea.update(None, None).changed_keys) == {"S:A"}
    os.remove(store / "_changed_keys.NIPA.T1.json")
    assert set(bea.update(None, None).changed_keys) == {"S:A"}


@pytest.fixture
def real_run(store, monkeypatch, tmp_path_factory):
    """(orchestrate, run, state): the real run_once, the real bea.update and the real state, over a catalogue of one id."""
    import sqlite3
    from core import cutover
    from updater import blob as B, orchestrate as O
    from updater.state import StateStore
    box = tmp_path_factory.mktemp("run")
    for k in list(os.environ):
        if k.startswith(("GITHUB_", "AQUEDUCT_")) or k == "ECONDL_DATA":
            monkeypatch.delenv(k, raising=False)
    con = sqlite3.connect(box / "catalog.db")
    con.execute("CREATE TABLE series(series_id TEXT PRIMARY KEY, source_id TEXT, metadata TEXT, start_date TEXT, end_date TEXT)")
    con.execute("INSERT INTO series(series_id, source_id) VALUES('bea:S:A', 'bea')")
    con.commit()
    con.close()
    monkeypatch.setenv("ECONDL_CATALOG", str(box / "catalog.db"))
    monkeypatch.setattr(cutover, "FLAG_PATH", str(box / "no_flag"))
    monkeypatch.setattr(bea.config, "DATA_ROOT", str(box / "clean_full"))
    monkeypatch.setattr(bea.config, "STATE_DIR", str(box))
    monkeypatch.setattr(bea.config, "STATE_DB", str(box / "state.db"))
    monkeypatch.setattr(O, "_RUN_DEADLINE_TS", None)
    monkeypatch.setattr(O, "_REG_ENTRIES", None)
    monkeypatch.setattr(O, "_record_for_catalog_sync", lambda ids: None)
    monkeypatch.setattr(bea, "update", REAL_UPDATE)
    monkeypatch.setattr(bea, "_receipt", REAL_RECEIPT)
    st = StateStore(str(box / "state.db"))

    def run():
        O.run_once(sources=["bea"], store=st, blob=B.R2Blob(), force=True)
        u = st.get_unit("bea", "_all")
        return u["status"], u["last_error"] or "", st.build_receipt("bea", "_all")
    yield O, run, st
    st.close()


@pytest.mark.parametrize("stop", ["crash", "fence"])
def test_a_csv_phase_that_stops_with_nothing_booked_leaves_the_keys_owed(store, monkeypatch, real_run, stop):
    """The real run_once, the real bea.update and the real state. Only the mapping, the derive and BEA's answer are fakes."""
    O, run, st = real_run
    put = []
    from updater import derive
    monkeypatch.setattr(derive, "derive_and_put", lambda ids, blob, **k: put.append(sorted(ids)) or {
        "put": len(ids), "failed": [], "put_ids": list(ids)})
    _nipa(monkeypatch, [("S:A", D(Y), 9.0, None)])
    def stops(*a, **k):
        raise (RuntimeError if stop == "crash" else O.UnitTimeout)("planted")
    with monkeypatch.context() as m:
        m.setattr(O, "_map_changed", stops)
        status, error, receipt = run()
    assert _rows(store)[-1] == ("S:A", D(Y), 9.0, None), "the merge was done"
    assert put == [] and st.csv_retries("bea") == [], "and no CSV was written or queued"
    assert (status, receipt) == ("partial", None) and O.UNHOMED_NOTE in error, error

    status, error, receipt = run()                                  # BEA gives the same data: nothing changes in the merge
    assert put == [["bea:S:A"]] and status == "ok" and receipt, (put, status, error)
    run()
    assert put == [["bea:S:A"]], "control: a booked pass is not repeated"


def _three_groups(store, monkeypatch, act):
    """NIPA T1, T2 and T3, each with one new number. `act(table)` runs before an answer. Returns the list of asked tables."""
    for x in ("T2", "T3"):
        pq.write_table(pq.read_table(str(store / "NIPA" / "T1.parquet")), str(store / "NIPA" / f"{x}.parquet"))
    asked = []

    def answer(dataset, table, **k):
        asked.append(table)
        act(table)
        return [f"{table}:A", "S:A"], [D(Y), D(Y - 2)], [9.0, 5.0], [None, None]
    monkeypatch.setattr(ig, "fetch_table_freq", answer)
    return asked


@pytest.mark.parametrize("where, asked_first, owed", [
    ("the merge of T1", ["T1"], {"T1:A", "S:A"}), ("the fetch of T3", ["T1", "T2", "T3"], {"T1:A", "T2:A"}),
    ("another error with the flag", ["T1", "T2", "T3"], {"T1:A", "T2:A"}),
    ("a fetch that swallowed it", ["T1", "T2", "T3"], {"T1:A", "T2:A"}),
    ("the stored profile of T2", ["T1"], {"T1:A"}), ("the coverage check of T2", ["T1", "T2"], {"T1:A"})])
def test_the_hard_limit_ends_the_pass_and_the_merged_groups_stay_owed(store, monkeypatch, where, asked_first, owed):
    from updater import orchestrate as O
    with monkeypatch.context() as m:
        def limit():
            raise O.UnitTimeout("planted")

        def at_t3(table):
            if table != "T3" or "T3" not in where and "error" not in where and "swallowed" not in where:
                return
            if where.startswith("the fetch"):
                limit()
            m.setattr(O, "UNIT_TIMEOUT_FIRED", True)
            if where.startswith("another"):
                raise RuntimeError("Query interrupted")
        asked = _three_groups(store, m, at_t3)
        if where.startswith("the merge"):
            real = bea.merge.merge_and_write

            def merge_then_limit(*a, **k):
                real(*a, **k)
                limit()
            m.setattr(bea.merge, "merge_and_write", merge_then_limit)
        elif where.endswith("of T2"):
            name = "_stored_profile" if "profile" in where else "_stored_keys_since"
            m.setattr(bea, name, lambda path, *a, _real=getattr(bea, name): (
                limit() if path.endswith("T2.parquet") else _real(path, *a)))
        with pytest.raises(O.UnitTimeout):
            bea.update(None, None)
        assert asked == asked_first
    asked = _three_groups_again(store, monkeypatch)
    res = bea.update(None, None)
    assert owed <= set(res.changed_keys) and "T3" in asked, res.changed_keys
    assert bea.update(None, None).changed_keys == {}


def _three_groups_again(store, monkeypatch):
    asked = []
    monkeypatch.setattr(ig, "fetch_table_freq", lambda dataset, table, **k: asked.append(table) or (
        [f"{table}:A", "S:A"], [D(Y), D(Y - 2)], [9.0, 5.0], [None, None]))
    return asked


def test_the_ingester_does_not_try_again_after_the_hard_limit(monkeypatch):
    from updater import orchestrate as O
    gets = []

    class S:
        def __init__(self, error):
            self.error = error

        def get(self, *a, **k):
            gets.append(1)
            raise self.error
    monkeypatch.setattr(ig, "_rate_limit_acquire", lambda: None)
    monkeypatch.setattr(ig.time, "sleep", lambda s: None)
    monkeypatch.setattr(ig, "_session", lambda: S(O.UnitTimeout("planted")))
    with pytest.raises(O.UnitTimeout):
        ig.call(datasetname="NIPA", strict=True)
    assert len(gets) == 1
    monkeypatch.setattr(ig, "_session", lambda: S(ConnectionError("down")))
    with pytest.raises(ig.CallFailed):
        ig.call(datasetname="NIPA", strict=True)
    assert len(gets) == 13, "control: a network error is tried 12 times"
    monkeypatch.setattr(O, "UNIT_TIMEOUT_FIRED", True)
    with pytest.raises(O.UnitTimeout):
        ig.call(datasetname="NIPA", strict=True)
    assert len(gets) == 13


def test_the_hard_limit_through_run_once(store, monkeypatch, real_run):
    O, run, st = real_run

    def limit(*a, **k):
        raise O.UnitTimeout("planted")
    monkeypatch.setattr(ig, "fetch_table_freq", limit)
    status, error, receipt = run()
    assert (status, receipt) == ("transient_fail", None) and "planted" in error
    assert not st.get_unit("bea", "_all")["last_success_utc"]


def test_the_editions_that_wait_go_through_run_once_into_the_state(store, monkeypatch, real_run):
    _O, run, st = real_run
    from updater.strategies.base import Result
    wait = {"group": "Regional/T.parquet", "since": "2026-12-02", "n": 6, "of": 40, "sample": "T:1:00000 2025-12-31", "id": "a" * 32}
    for said, there in (([wait], 1), (None, 1), ([{**wait, "group": "Regional/U.parquet"}, wait], 2), ([], 0)):
        monkeypatch.setattr(bea, "update", lambda unit, since: Result(status="no_change", obs=1, refused_editions=said))
        run()
        assert st.db.execute("SELECT count(*) FROM editions_refused").fetchone()[0] == there, said


def test_the_receipt_is_read_from_the_state(tmp_path, monkeypatch):
    from updater.state import StateStore
    monkeypatch.setattr(bea.config, "STATE_DB", str(tmp_path / "state.db"))
    assert bea._receipt() is None, "no state"
    st = StateStore(str(tmp_path / "state.db"))
    assert bea._receipt() is None, "no receipt"
    st.note_build_receipt("bea", "_all", "P1")
    assert bea._receipt() == "P1"
    st.close()


def test_a_new_parser_asks_every_year_again_in_the_running_cycle(store, monkeypatch):
    years = []

    def answer(dataset, table, year="ALL", **k):
        years.append(year)
        return ["S:A"], [D(Y)], [9.0], [None]
    monkeypatch.setattr(ig, "fetch_table_freq", answer)
    bea.update(None, None)
    bea.update(None, None)
    assert years[0] == "ALL" and years[1] != "ALL", "control: the second cycle asks the window only"
    p = store / bea.GROUP_STATE
    st = json.loads(p.read_text(encoding="utf-8"))
    del st["NIPA/T1.parquet"]["parser"]                             # a full pull of version 1
    p.write_text(json.dumps(st), encoding="utf-8")
    (store / bea.RotationCycle.FILE).write_text(json.dumps({"visited": ["NIPA/T1.parquet"]}), encoding="utf-8")
    bea.update(None, None)
    assert years[2:] == ["ALL"], "also a group that this cycle has visited"
    assert json.loads(p.read_text(encoding="utf-8"))["NIPA/T1.parquet"]["parser"] == bea.PARSER


def test_a_loss_that_never_happened_leaves_no_record(store, monkeypatch, allow):
    keys = _many(store, 1000, 3.0)
    _marks(monkeypatch, keys, 300, 3.0)
    allow(_entry())
    with monkeypatch.context() as m:
        def die(*a, **k):
            raise KeyboardInterrupt
        m.setattr(bea.merge, "merge_and_write", die)
        with pytest.raises(KeyboardInterrupt):
            bea.update(None, None)
    _marks(monkeypatch, keys, 0, 3.0)
    assert bea.update(None, None).withdrawn_numbers is None, "killed before the merge, and BEA has the numbers again"


@pytest.mark.parametrize("error, on_record", [("DefinitiveError", 0), ("ValueError", 0), ("RuntimeError", 1)])
def test_a_refused_merge_leaves_no_record(store, monkeypatch, error, on_record):
    """The merge refuses with DefinitiveError or ValueError: nothing was published. After any other error it may have
    published, so the loss stays on record, without "merged"."""
    from updater.errors import DefinitiveError
    kind = {"DefinitiveError": DefinitiveError, "ValueError": ValueError, "RuntimeError": RuntimeError}[error]
    keys = _many(store, 1000, 3.0)
    _marks(monkeypatch, keys, 3, 3.0)

    def refuse(*a, **k):
        raise kind("shrink guard")
    monkeypatch.setattr(bea.merge, "merge_and_write", refuse)
    with pytest.raises(DefinitiveError, match="shrink guard"):
        bea.update(None, None)
    left = json.loads((store / bea.GROUP_STATE).read_text(encoding="utf-8"))["NIPA/T1.parquet"]["emptied"]
    assert [x["merged"] for x in left] == [False] * on_record


@pytest.mark.parametrize("value", [3.0, 0.0])
@pytest.mark.parametrize("written", [False, True])
def test_a_loss_is_reported_only_when_the_merge_is_known_to_be_done(store, monkeypatch, tmp_path, written, value):
    """The merge raises an error that is no refusal, before or after its write. The next pass cannot fetch the group, so it
    does not know what happened and reports nothing. The pass after it knows, and the loss is reported once."""
    from updater import state as S
    from updater.errors import DefinitiveError
    keys = _many(store, 1000, value)
    _marks(monkeypatch, keys, 3, value)
    real = bea.merge.merge_and_write

    def stop(*a, **k):
        if written:
            real(*a, **k)
        raise RuntimeError("planted")
    with monkeypatch.context() as m:
        m.setattr(bea.merge, "merge_and_write", stop)
        with pytest.raises(DefinitiveError, match="planted"):
            bea.update(None, None)
    p = store / bea.GROUP_STATE
    st = json.loads(p.read_text(encoding="utf-8"))
    kept, = st["NIPA/T1.parquet"]["emptied"]
    assert kept["merged"] is False
    first = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=1)).isoformat(timespec="seconds")
    kept["noted_utc"] = first                                       # the passes of this test run within one second
    p.write_text(json.dumps(st), encoding="utf-8")

    db = S.StateStore(str(tmp_path / "state.db"))
    try:
        with monkeypatch.context() as m:
            def down(*a, **k):
                raise ConnectionError("down")
            m.setattr(ig, "fetch_table_freq", down)
            res = bea.update(None, None)
        assert res.status == "partial" and "fetch failed" in res.error
        assert res.withdrawn_numbers is None, "it is not known if the numbers are gone"
        for _ in range(2):                                          # the second one changes nothing more
            loss, = bea.update(None, None).withdrawn_numbers
            assert loss["merged"] is True and (loss["cells"], loss["zeros"]) == ((3, 0) if value else (0, 3))
            assert (loss["noted_utc"] == first) == written, "the time of the merge that was done"
            db.note_values_withdrawn("bea", [loss])
        assert db.db.execute("SELECT count(*) FROM values_withdrawn").fetchone()[0] == 1
    finally:
        db.close()
    assert sum(r[2] is None for r in _rows(store)) == 3


@pytest.mark.parametrize("written", [False, True])
def test_a_loss_of_zeros_only_is_settled_by_a_look_at_the_store(store, monkeypatch, written):
    """The next answer has no mark any more: only the stored cell can say if the merge was done."""
    keys = _many(store, 1000, 0.0)
    _marks(monkeypatch, keys, 3, 0.0)
    real = bea.merge.merge_and_write

    def die(*a, **k):
        if written:
            real(*a, **k)
        raise KeyboardInterrupt
    with monkeypatch.context() as m:
        m.setattr(bea.merge, "merge_and_write", die)
        with pytest.raises(KeyboardInterrupt):
            bea.update(None, None)
    _marks(monkeypatch, keys, 0, 0.0)
    got = bea.update(None, None).withdrawn_numbers
    assert [(x["zeros"], x["merged"]) for x in got or []] == ([(3, True)] if written else [])


@pytest.mark.parametrize("refused", [False, True])
@pytest.mark.parametrize("second", [4, 5])
def test_two_losses_of_zeros_only_are_two_losses(store, monkeypatch, second, refused):
    """The first merge was done, but its pass was killed before the record said so. The next answer marks other zeros too,
    also just as many as the first: both losses are reported, also when the second merge is refused once."""
    keys = _many(store, 1000, 0.0)
    _marks(monkeypatch, keys, 2, 0.0)
    real = bea.merge.merge_and_write

    def merge_then_die(*a, **k):
        real(*a, **k)
        raise KeyboardInterrupt

    def refuse(*a, **k):
        raise ValueError("planted")
    with monkeypatch.context() as m:
        m.setattr(bea.merge, "merge_and_write", merge_then_die)
        with pytest.raises(KeyboardInterrupt):
            bea.update(None, None)
    _marks(monkeypatch, keys, second, 0.0)
    if refused:
        from updater.errors import DefinitiveError
        with monkeypatch.context() as m:
            m.setattr(bea.merge, "merge_and_write", refuse)
            with pytest.raises(DefinitiveError, match="planted"):
                bea.update(None, None)
    got = bea.update(None, None).withdrawn_numbers
    assert sum(r[2] is None for r in _rows(store)) == second
    assert [(x["zeros"], x["merged"]) for x in got] == [(2, True), (second - 2, True)]


@pytest.mark.parametrize("bad", [
    {"group": "NIPA/*.parquet"}, {"group": "NoDataset/T1.parquet"}, {"cells": 0}, {"cells": True},
    {"cells": "300"}, {"cells_sha256": None}, {"cells_sha256": "abc"}, {"reason_quote": "short"}, {"reason_quote": "<the verbatim text goes here>"},
    {"reason_url": "a mail"}, {"by": ""}, {"by": None}, {"acked_utc": "2999-01-01", "expires_utc": "2999-01-02"},
    {"expires_utc": (dt.date.today() + dt.timedelta(days=8)).isoformat()}, {"expires_utc": "soon"}, {"extra": 1}])
def test_one_bad_entry_voids_the_file(allow, bad):
    today = dt.date.today()
    good = _entry(group="NIPA/T2.parquet")
    allow(good)
    assert set(bea._withdrawals(today)[0]) == {"NIPA/T2.parquet"}
    allow(good, _entry(**bad))
    entries, why = bea._withdrawals(today)
    assert entries == {} and why


def test_an_expired_entry_does_not_count_and_the_file_of_the_repo_is_valid(allow, tmp_path):
    today = dt.date.today()
    assert bea._withdrawals(today, os.path.join(ROOT, "updater", "bea_withdrawals.yaml")) == ({}, None)
    allow(_entry(acked_utc=(today - dt.timedelta(days=5)).isoformat(), expires_utc=(today - dt.timedelta(days=1)).isoformat()))
    assert bea._withdrawals(today) == ({}, None)
    assert bea._withdrawals(today, str(tmp_path / "absent.yaml"))[1]


def test_cells_that_are_empty_already_do_not_count_against_the_limit(store, monkeypatch):
    keys = [f"S{i}:A" for i in range(20)]
    pq.write_table(pa.table({"series_key": keys, "obs_date": pa.array([D(Y)] * 20, pa.date32()),
                             "value": pa.array([None] * 15 + [1.0] * 5, pa.float64()), "value_note": ["(D)"] * 15 + [None] * 5}),
                   str(store / "NIPA" / "T1.parquet"))
    _nipa(monkeypatch, [(k, D(Y), None, "(D)") if i < 15 else (k, D(Y), 1.0, None) for i, k in enumerate(keys)])
    assert bea.update(None, None).status in ("ok", "no_change")


# ---- a series with no number ----
def _no_numbers(sid, word):
    from econdl import _resolve
    return _resolve.NoNumbers(f"{sid}: no number", word=word, periods=3, publisher="BEA")


@pytest.mark.parametrize("marks_on", [False, True])
def test_a_series_with_marks_only_gets_no_csv_and_is_no_failure(monkeypatch, marks_on):
    from econdl import _resolve
    from updater import config, derive
    monkeypatch.setattr(config, "NO_VALUES_MARKS", marks_on)

    def body(sid, rows_of=None):
        if sid == "bea:X:1":
            raise _no_numbers(sid, "withheld")
        if sid == "bea:X:3":
            raise _resolve.ResolveError("bea:X:3: file absent")
        return b"series_id,obs_date,value\nX:2,2001-12-31,1.0\n"

    class Store:
        def __init__(self):
            self.keys = []

        def put_atomic(self, key, data, plain=False):
            self.keys.append(key)

    monkeypatch.setattr(derive, "_series_csv_bytes", body)
    st = Store()
    out = derive.derive_and_put(["bea:X:1", "bea:X:2", "bea:X:3"], st, budget_min=0)
    assert st.keys == [derive.r2_key("bea:X:2")], "no file for the series without a number"
    assert out["no_numbers"] == {"bea:X:1": {"word": "withheld", "periods": 3}}
    assert out["failed"] == ["bea:X:3"] and out["put"] == 1
    assert out["csv_spans"] == {"bea:X:2": ["2001-12-31", "2001-12-31"]}


@pytest.fixture
def catalogue(tmp_path, monkeypatch):
    """A catalogue of three rows, a state store, and the list of ids that go to the catalogue sync."""
    import sqlite3
    from updater import orchestrate
    from updater import state as S
    monkeypatch.setattr(orchestrate.config, "NO_VALUES_MARKS", True)
    f = tmp_path / "catalog.db"
    c = sqlite3.connect(f)
    c.execute("CREATE TABLE series(series_id TEXT PRIMARY KEY, source_id TEXT, metadata TEXT, start_date TEXT, end_date TEXT)")
    c.executemany("INSERT INTO series VALUES(?,'bea',?,'1998-12-31','2000-12-31')", [
        ("bea:X:1", '{"citation_short": "BEA (2026)"}'), ("bea:X:2", None), ("bea:X:9", "not json")])
    c.commit()
    c.close()
    sent = []
    monkeypatch.setattr(orchestrate, "_catalogue_file", lambda: str(f))
    monkeypatch.setattr(orchestrate, "_record_for_catalog_sync", lambda ids: sent.extend(ids))
    monkeypatch.setattr(orchestrate, "_served_store", lambda blob: blob == "served")
    db = S.StateStore(str(tmp_path / "state.db"))

    def meta():
        c = sqlite3.connect(f)
        try:
            return dict(c.execute("SELECT series_id, metadata FROM series").fetchall())
        finally:
            c.close()
    yield orchestrate, db, meta, sent, f
    db.close()


def test_the_mark_is_written_with_the_right_word_and_taken_away_when_a_number_is_served(catalogue):
    import json
    import sqlite3
    orch, db, meta, sent, f = catalogue

    def dates():
        c = sqlite3.connect(f)
        try:
            return {r[0]: r[1:] for r in c.execute("SELECT series_id, start_date, end_date FROM series")}
        finally:
            c.close()
    db.note_csv_desktop_owed("bea", [("bea:X:1", None, "an old debt")])
    none = {"bea:X:1": {"word": "withheld", "periods": 3}, "bea:X:2": {"word": "not_shown", "periods": 1}}
    orch._book_no_numbers(db, "bea", {"no_numbers": none, "put_ids": []}, "served")
    assert json.loads(meta()["bea:X:1"]) == {"citation_short": "BEA (2026)", "no_values": "withheld"}, "the other key stays"
    assert json.loads(meta()["bea:X:2"]) == {"no_values": "not_shown"}
    assert dates() == {"bea:X:1": (None, None), "bea:X:2": (None, None), "bea:X:9": ("1998-12-31", "2000-12-31")}, \
        "no number, so no first and no last date"
    assert sorted(sent) == ["bea:X:1", "bea:X:2"], "the catalogue sync sends the marked rows"
    assert db.csv_desktop_owed("bea") == [], "nobody can pay a debt for a number that is not published"
    assert [(r["series_id"], r["word"], r["told"]) for r in db.csv_no_numbers("bea")] == [
        ("bea:X:1", "withheld", 1), ("bea:X:2", "not_shown", 1)]

    orch._book_no_numbers(db, "bea", {"put_ids": ["bea:X:1"]}, "a local folder")
    assert "no_values" in meta()["bea:X:1"], "the users' store did not get the CSV: the mark stays"
    db.told_csv_no_numbers(["bea:X:1"])
    db.db.execute("DELETE FROM csv_no_numbers WHERE series_id='bea:X:1'")          # a mark without a booking
    orch._book_no_numbers(db, "bea", {"put_ids": ["bea:X:1", "bea:X:7"], "csv_spans": {"bea:X:1": ["2001-12-31", "2004-12-31"]}},
                          "served")
    assert json.loads(meta()["bea:X:1"]) == {"citation_short": "BEA (2026)"}
    assert dates()["bea:X:1"] == ("2001-12-31", "2004-12-31"), "the dates of the CSV with the number"
    assert [r["series_id"] for r in db.csv_no_numbers("bea")] == ["bea:X:2"]


def test_dates_that_an_earlier_flush_still_owes_are_not_written_beside_a_mark(catalogue, monkeypatch):
    import sqlite3
    from core import coverage_dates
    orch, db, meta, _sent, f = catalogue

    def dates():
        c = sqlite3.connect(f)
        try:
            return {r[0]: r[1:] for r in c.execute("SELECT series_id, start_date, end_date FROM series")}
        finally:
            c.close()
    monkeypatch.setattr(coverage_dates, "active", lambda: True)
    monkeypatch.setattr(coverage_dates, "_noted", {"bea:X:2": ("1998-12-31", "2001-12-31", None)})
    monkeypatch.setattr(coverage_dates, "_store", None)
    db.book_coverage({"bea:X:1": ("1998-12-31", "2001-12-31"), "bea:X:9": ("1998-12-31", "2001-12-31")}, {})
    db.db.execute("INSERT INTO coverage_refused(series_id, source_id, reason) VALUES('bea:X:2', 'bea', 'an older reason')")
    db.db.commit()
    before = db.coverage_owed()
    coverage_dates.flush(db, str(f) + ".absent/no.db", "a flush that fails")
    assert set(before) < set(db.coverage_owed()), "the dates stay owed, and X:2 was booked too"
    coverage_dates._noted["bea:X:2"] = ("1998-12-31", "2001-12-31", None)
    db.db.execute("INSERT OR REPLACE INTO coverage_refused(series_id, source_id, reason) VALUES('bea:X:2', 'bea', 'x')")
    db.db.commit()
    none = {"bea:X:1": {"word": "withheld", "periods": 3}, "bea:X:2": {"word": "not_shown", "periods": 1}}
    orch._book_no_numbers(db, "bea", {"no_numbers": none, "put_ids": []}, "served")
    assert set(db.coverage_owed()) == {"bea:X:9"} and db.coverage_refused_counts() == {}
    coverage_dates.flush(db, str(f), "the next flush")
    assert dates() == {"bea:X:1": (None, None), "bea:X:2": (None, None), "bea:X:9": ("1998-12-31", "2001-12-31")}
    assert "no_values" in meta()["bea:X:1"] and db.coverage_owed() == {}


def test_a_number_that_came_back_does_not_take_the_dates_that_are_owed(catalogue, monkeypatch):
    """The CSV has numbers again, but its dates are not in this answer: what was booked for the catalogue row stays owed."""
    import sqlite3
    from core import coverage_dates
    orch, db, meta, _sent, f = catalogue
    monkeypatch.setattr(coverage_dates, "active", lambda: True)
    monkeypatch.setattr(coverage_dates, "_noted", {})
    monkeypatch.setattr(coverage_dates, "_store", None)
    orch._book_no_numbers(db, "bea", {"no_numbers": {"bea:X:1": {"word": "withheld", "periods": 3}}, "put_ids": []}, "served")
    db.book_coverage({"bea:X:1": ("2001-12-31", "2004-12-31")}, {})
    orch._book_no_numbers(db, "bea", {"put_ids": ["bea:X:1"]}, "served")
    assert "no_values" not in meta()["bea:X:1"] and set(db.coverage_owed()) == {"bea:X:1"}
    coverage_dates.flush(db, str(f), "the next flush")
    c = sqlite3.connect(f)
    try:
        assert c.execute("SELECT start_date, end_date FROM series WHERE series_id='bea:X:1'").fetchone() == (
            "2001-12-31", "2004-12-31")
    finally:
        c.close()


def test_no_mark_is_written_while_the_setting_is_off(catalogue, monkeypatch):
    from updater import published_values
    orch, db, meta, sent, f = catalogue
    before = f.read_bytes()
    monkeypatch.setattr(orch.config, "NO_VALUES_MARKS", False)
    out = {"no_numbers": {"bea:X:1": {"word": "withheld", "periods": 3}, "bea:X:2": {"word": "not_shown", "periods": 1}}}
    orch._book_no_numbers(db, "bea", out, "served")
    orch._book_no_numbers(db, "bea", {"put_ids": ["bea:X:2"], "csv_spans": {"bea:X:2": ["2001-12-31", "2004-12-31"]}}, "served")
    assert f.read_bytes() == before and not sent, "no mark, no date, nothing for the catalogue sync"
    assert [(r["series_id"], r["word"], r["told"]) for r in db.csv_no_numbers("bea")] == [
        ("bea:X:1", "withheld", 0), ("bea:X:2", "", 0)], "all is booked"
    line, = published_values.value_lines(db.db, dt.datetime.now(dt.timezone.utc))
    assert "NOT WRITTEN YET (NO_VALUES_MARKS is off)" in line
    assert "an older CSV can still be served, with the old numbers, for 1 of them" in line, "X:2 has a number again"

    monkeypatch.setattr(orch.config, "NO_VALUES_MARKS", True)
    orch._book_no_numbers(db, "bea", {}, "served")
    assert '"no_values": "withheld"' in meta()["bea:X:1"] and "no_values" not in (meta()["bea:X:2"] or "")
    assert db.csv_no_numbers("bea", untold=True) == [], "the first derive after it is on writes what waited"
    line, = published_values.value_lines(db.db, dt.datetime.now(dt.timezone.utc))
    assert "no new CSV was written" in line and "older CSV" not in line, \
        "the mark makes the API refuse the old file once PR 435 is live"


def test_a_mark_that_could_not_be_written_is_not_lost(catalogue, monkeypatch):
    from updater import published_values
    orch, db, meta, sent, f = catalogue
    good = orch._catalogue_file
    monkeypatch.setattr(orch, "_catalogue_file", lambda: str(f) + ".absent")
    now = dt.datetime.now(dt.timezone.utc)
    orch._book_no_numbers(db, "bea", {"no_numbers": {"bea:X:1": {"word": "withheld", "periods": 3},
                                                     "bea:X:9": {"word": "withheld", "periods": 3}}}, "served")
    assert not sent and "NOT WRITTEN YET" in published_values.value_lines(db.db, now)[0]
    monkeypatch.setattr(orch, "_catalogue_file", good)
    orch._book_no_numbers(db, "bea", {}, "served")
    assert sent == ["bea:X:1"] and meta()["bea:X:9"] == "not json", "metadata that is no object is not replaced"
    line, = published_values.value_lines(db.db, now)
    assert "2 series without a published number (2 withheld" in line and "mark of 1 is NOT WRITTEN YET" in line


@pytest.fixture
def after_t0(catalogue, tmp_path, monkeypatch):
    """The fixture `catalogue` as the build after T0, and a list: was the writer lock held at each write open?"""
    from core import catalog_path as cp
    from core import cutover
    f, flag, seen, real = catalogue[4], tmp_path / "CUTOVER", [], cp.connect_path
    monkeypatch.setattr(cp, "BUILD_PATH", str(f))
    monkeypatch.setattr(cp, "CHECKOUT_PATH", str(f))
    monkeypatch.setattr(cp, "LOCK_PATH", str(tmp_path / "lock" / "writer.lock"))
    monkeypatch.setattr(cutover, "FLAG_PATH", str(flag))
    flag.write_text("")

    def spy(path, **k):
        if k.get("write"):
            seen.append(cp._held is not None)
        return real(path, **k)
    monkeypatch.setattr(cp, "connect_path", spy)
    yield cp, flag, seen


def test_the_mark_is_written_under_the_writer_lock_after_t0(catalogue, after_t0, monkeypatch):
    import contextlib
    orch, db, meta, sent, _ = catalogue
    cp, flag, seen = after_t0

    def book(*ids):
        orch._book_no_numbers(db, "bea", {"no_numbers": {i: {"word": "withheld", "periods": 3} for i in ids}}, "served")
    with monkeypatch.context() as m:
        m.setattr(cp, "write_session", contextlib.nullcontext)
        book("bea:X:1")
    assert seen == [False] and not sent, "control: without the lock the write is refused"
    assert [r["series_id"] for r in db.csv_no_numbers("bea", untold=True)] == ["bea:X:1"], "and the mark stays owed"
    book()
    assert seen == [False, True] and sent == ["bea:X:1"]
    assert cp._held is None, "the lock is let go"
    with cp.writer_lock():                                           # a pass holds it for its whole run
        book("bea:X:2")
        assert cp._held is not None, "the pass still holds its lock"
    assert seen == [False, True, True] and sent == ["bea:X:1", "bea:X:2"]
    flag.unlink()
    assert '"no_values": "withheld"' in meta()["bea:X:1"] and '"no_values": "withheld"' in meta()["bea:X:2"]


def test_other_sources_are_not_touched(catalogue):
    orch, db, meta, sent, _ = catalogue
    before = meta()
    orch._book_no_numbers(db, "ecb", {"put_ids": ["bea:X:1"], "no_numbers": {"ecb:A": {"word": "withheld", "periods": 1}}},
                          "served")
    assert meta() == before and not sent and not db.csv_no_numbers("ecb")


@pytest.mark.parametrize("marks, word, sentence", [
    (["(D)", "(D)"], "withheld", "BEA withholds all values of this series"),
    (["(D)", "(NA)"], "not_shown", "BEA shows no number for this series"),
    (["(D)", None], "not_shown", "BEA shows no number for this series"),
    (None, "not_shown", "BEA shows no number for this series")])                  # an old tree without the column
def test_csv_rows_refuses_a_series_without_a_number_and_gives_the_word(marks, word, sentence):
    from core import no_values
    from econdl import _resolve
    res = _resolve.Resolution("bea:1:2", "bea", "x", "series_key", None)
    cols = {"series_key": ["1:2"] * 2, "obs_date": pa.array([D(2001), D(2002)], pa.date32()),
            "value": pa.array([None, None], pa.float64())}
    if marks:
        cols["value_note"] = pa.array(marks, pa.string())
    with pytest.raises(_resolve.NoNumbers, match="2 period") as e:
        _resolve.csv_rows(res, pa.table(cols))
    assert (e.value.word, e.value.periods, e.value.sentence) == (word, 2, sentence)
    assert no_values.word_of(marks or [None]) == word, "one rule in both places"
    assert issubclass(_resolve.NoNumbers, _resolve.ResolveError)


def test_the_mark_keeps_the_text_and_refuses_an_unknown_word():
    from core import no_values
    assert no_values.with_mark('{"a": "é"}', "withheld") == '{"a": "é", "no_values": "withheld"}'
    assert no_values.with_mark('{"a": 1, "no_values": "withheld"}', None) == '{"a": 1}'
    assert no_values.with_mark('{ "a": 1}', None) == '{ "a": 1}', "nothing to do: the text is the same"
    assert no_values.word_of([]) == "not_shown"
    with pytest.raises(ValueError):
        no_values.with_mark("{}", "(D)")
    with pytest.raises(ValueError):
        no_values.with_mark("[1]", "withheld")


def test_the_nipa_connector_reads_a_mark_beside_a_zero():
    from connectors.bea import connector as C
    assert C._MARK.search("T10101,(D)") and not C._MARK.search("T10101,1") and not C._MARK.search("(*)")


# ---- the CSV ----
def test_the_csv_leaves_the_marked_cell_out(tmp_path, monkeypatch):
    from core import derive_csv
    from econdl import _resolve
    d = tmp_path / "bea"
    for sub, vals in (("A", [1.0, None, 0.0]), ("B", [9.0, 9.0, 9.0])):      # B holds the same key: the first file wins
        os.makedirs(d / sub)
        pq.write_table(pa.table({"series_key": ["432:47079"] * 3, "obs_date": pa.array([D(2000), D(2001), D(2002)], pa.date32()),
                                 "value": pa.array(vals, pa.float64())}), str(d / sub / "t.parquet"))
    res = _resolve.Resolution("bea:432:47079", "bea", str(d), "series_key",
                              __import__("pyarrow.compute", fromlist=["x"]).field("series_key") == "432:47079")
    res.dedup_on = ("series_key", "obs_date")
    monkeypatch.setattr(_resolve, "resolve", lambda sid: res)
    body = derive_csv._series_csv_bytes("bea:432:47079").decode()
    assert body == ("series_id,obs_date,value\n432:47079,2000-12-31,1.0\n432:47079,2002-12-31,0.0\n"), \
        "no 'nan', the true zero stays, and the other table's 9.0 does not take the empty place"


def test_the_bulk_csv_tool_refuses_bea_and_health_names_the_right_one(tmp_path, monkeypatch, capsys):
    """That tool has no rule for a cell without a number: its files would differ from the files of a pass."""
    from econdl import _resolve
    from tools import derive_csv_bulk
    from updater import config, health
    from updater.state import StateStore
    for more in ([], ["--dry-run"], ["--allow-stale-mirror"]):
        monkeypatch.setattr(sys, "argv", ["derive_csv_bulk.py", "--source", "bea", "--bucket", "econ-data", *more])
        assert derive_csv_bulk.main() == 2
        assert "core.derive_csv --bucket econ-data --source bea --only all" in capsys.readouterr().out
    monkeypatch.setattr(config, "STATE_DIR", str(tmp_path))
    monkeypatch.setattr(config, "STATE_DB", str(tmp_path / "state.db"))
    st = StateStore()
    try:
        for sid in _resolve._EMPTY_VALUES_NOT_IN_CSV:
            st.note_full_rederive_owed(sid, note="planted")
        rows = {r["source"]: r for r in health.assess(store=st)["sources"]}
    finally:
        st.close()
    for sid in _resolve._EMPTY_VALUES_NOT_IN_CSV:
        text = " ".join(rows[sid]["attention"])
        assert f"core.derive_csv --bucket econ-data --source {sid} --only all" in text and "--clear-owed-only" in text
        assert f"derive_csv_bulk.py --source {sid};" not in text
        assert f"let no {sid} pass run beside it" in text


def test_the_clear_of_a_full_debt_gives_the_next_pass_each_id_whose_mark_is_not_right(tmp_path, monkeypatch, capsys):
    """The run wrote every CSV with a number. Only a pass can set the mark of a series without one, or take it away."""
    import json
    import subprocess
    import types
    from core import csv_proof
    from tools import derive_csv_bulk as B
    from updater import config
    from updater.state import StateStore
    monkeypatch.setattr(config, "STATE_DIR", str(tmp_path))
    monkeypatch.setattr(config, "STATE_DB", str(tmp_path / "state.db"))
    monkeypatch.setattr(B, "ROOT", str(tmp_path))
    monkeypatch.setattr(B, "_writers_quiet", lambda manual, window_min=30: True)
    runs = []
    monkeypatch.setattr(subprocess, "run", lambda args, **kw: runs.append(args[-1]) or types.SimpleNamespace(
        returncode=0, stdout=""))
    st = StateStore()
    st.note_full_rederive_owed("bea", note="planted")
    st.note_csv_no_numbers("bea", [("bea:SAME:1", "withheld", 2, None, None), ("bea:BACK:1", "not_shown", 2, None, None)])
    st.close()
    proof = tmp_path / "proof.json"
    proof.write_text(json.dumps({"source": "bea", "started": "2999-01-01T00:00:00+00:00", "owed": 9, "written": 7,
                                 "no_number": ["bea:NEW:1", "bea:SAME:1"]}), encoding="utf-8")
    assert csv_proof.started_of("bea", str(proof))
    monkeypatch.setattr(sys, "argv", ["derive_csv_bulk.py", "--source", "bea", "--clear-owed-only", "--proof", str(proof)])
    assert B.main() == 0 and runs == ["--pull-state", "--push-state"]
    st = StateStore()
    try:
        assert not st.full_rederives_owed()
        assert [r["series_id"] for r in st.db.execute("SELECT * FROM csv_retry_queue ORDER BY series_id")] == [
            "bea:BACK:1", "bea:NEW:1"]
        assert {r["series_id"]: r["word"] for r in st.csv_no_numbers("bea")} == {
            "bea:SAME:1": "withheld", "bea:BACK:1": "not_shown"}, "the tool books no mark itself"
    finally:
        st.close()
    assert "2 id(s) of bea go to csv_retry_queue" in capsys.readouterr().out
