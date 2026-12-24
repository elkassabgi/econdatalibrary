"""updater/edition.py: a whole new edition takes out the numbers that the publisher no longer gives, and only them."""
import datetime as dt
import io
import json
import os
import types

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from updater import blob, config, edition, registry
from updater.errors import DefinitiveError, TransientError

SRC, FILE = "src", "f.parquet"
RULE = {"file": FILE, "current": r"(?P<family>[a-z_]+):(?P<country>[A-Z]{3}|ZZ[A-Z]\.\w+)", "other": r"[a-z_]+:(?![A-Z]{3}$)[A-Z][a-z].*",
        "one_period": ["rank"]}
SHA = {n: format(i, "x") * 64 for i, n in enumerate(("e1", "e2", "e3", "e4"), 1)}
D = {y: dt.date(y, 12, 31) for y in range(1990, 2030)}
C = [f"{a}{b}A" for a in "ABCDE" for b in "ABCDEFGH"]                      # 40 countries


class Dead(BaseException):
    """The job is killed: no except clause of the code sees it."""


class FakeR2:
    bucket = "b"

    def __init__(self):
        self.o, self.puts = {}, []

    def etag(self, k):
        import hashlib
        return hashlib.md5(self.o[k]).hexdigest() if k in self.o else None

    def get(self, k):
        return self.o.get(k)

    def exists(self, k):
        return k in self.o

    def list_keys(self, p):
        return [k for k in self.o if k.startswith(p)]

    def put_if(self, k, data, *, if_match=None, if_none_match=False):
        if (if_none_match and k in self.o) or (if_match is not None and self.etag(k) != if_match):
            return None
        self.o[k] = data
        self.puts.append(k)
        return self.etag(k)

    def put_atomic(self, k, data, **_kw):
        raise AssertionError(f"a write without a condition: {k}")


@pytest.fixture(params=["local", "r2"])
def store(request, tmp_path, monkeypatch):
    from core import cutover
    monkeypatch.setattr(cutover, "is_cut_over", lambda *a, **k: False)
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path / "data" / "clean_full"))
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path / "data" / "clean_full" / s))
    r2 = FakeR2() if request.param == "r2" else None
    monkeypatch.setattr(blob, "_r2_routed", lambda: r2)
    if r2:
        monkeypatch.setattr(blob, "read_table", lambda p, columns=None: pq.read_table(io.BytesIO(r2.o[blob._path_to_key(p)]), columns=columns))
    s = types.SimpleNamespace(r2=r2, path=str(tmp_path / "data" / "clean_full" / SRC / FILE), root=tmp_path / "data")
    s.rows = lambda: {(k, d): v for k, d, v in edition._rows(blob.read_table(s.path))}
    s.aside = lambda: [k.rsplit("/", 1)[1] for k in blob.superseded_list(f"_superseded/{SRC}/f/")]

    def seed(rows):
        data = edition._bytes(table(rows))
        if r2:
            r2.o[blob._path_to_key(s.path)] = data
        else:
            blob._write_file_atomic(s.path, data)
    s.seed = seed
    return s


def table(rows):
    return pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()), "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                     "value": pa.array([r[2] for r in rows], pa.float64())})


def full(first=2000, last=2019, families=("hdi", "gni"), add=0.0, drop=(), countries=C):
    return [(f"{f}:{c}", D[y], y + add) for f in families for c in countries for y in range(first, last + 1)
            if (f"{f}:{c}", y) not in drop and f"{f}:{c}" not in drop]


def go(store, rows, name="e1", rule=RULE, sha=None):
    return edition.publish(SRC, store.path, rule, None if rows is None else table(rows), edition=name if rows is not None else None,
                           sha256=(sha or SHA[name]) if rows is not None else None)


ANNEX = [("hdi:Afghanistan", D[2005], 1.0), ("hdi:Chad", D[2005], 2.0)]


def test_only_the_rows_that_the_publisher_no_longer_gives_leave(store):
    store.seed(full() + ANNEX)
    new = full(last=2020, drop={("hdi:AAA", 2003), ("gni:ABA", 2000)})
    out = go(store, new)
    assert out.stop is None and store.rows() == {(k, d): v for k, d, v in new + ANNEX}
    assert (out.rows, out.added) == (len(new) + 2, 80)
    assert out.withdrawn[0]["cells"] == 2 and out.withdrawn[0]["group"] == FILE
    assert "hdi:AAA" in out.ids and out.last == "2020-12-31"
    rows = pq.read_table(io.BytesIO(blob.superseded_get(f"_superseded/{SRC}/f/e1.{SHA['e1'][:12]}.1.parquet"))).to_pylist()
    assert [(r["series_key"], r["obs_date"], r["value"], r["kind"], r["edition"]) for r in rows] == [
        ("gni:ABA", D[2000], 2000.0, "left", "e1"), ("hdi:AAA", D[2003], 2003.0, "left", "e1")]
    assert edition.finish(out.marks, True) is None
    again = go(store, new)
    assert (again.stop, again.ids, again.marks, again.notes) == (None, {}, None, [])


def test_a_series_whose_only_change_is_a_lost_row_gets_a_new_csv(store):
    store.seed(full())
    out = go(store, full(drop={("hdi:AAA", 2003)}))
    assert out.ids == {"hdi:AAA": "2019-12-31"} and out.added == 0


def test_a_cell_without_a_value_is_not_given(store):
    store.seed(full())
    new = [(k, d, float("nan") if (k, d) == ("hdi:AAA", D[2003]) else v) for k, d, v in full()]
    assert go(store, new).ids == {"hdi:AAA": "2019-12-31"} and ("hdi:AAA", D[2003]) not in store.rows()


def test_an_ended_series_keeps_its_rows_is_said_once_and_can_come_back(store):
    store.seed(full(countries=C * 1, families=("hdi", "gni", "ihdi")))
    fam = ("hdi", "gni", "ihdi")
    new = full(families=fam, drop={"ihdi:AAA"})
    out = go(store, new)
    assert out.stop is None and len([k for k in store.rows() if k[0] == "ihdi:AAA"]) == 20
    assert "1 series ended and keep their old values: ihdi:AAA" in out.notes[0] and not out.withdrawn
    assert edition.finish(out.marks, out.marks["csvs"]) is None
    assert go(store, full(families=fam, add=1, drop={"ihdi:AAA"}), "e2").notes[0].find("ended") == -1
    back = go(store, full(families=fam, add=2, drop={("ihdi:AAA", 2001)}), "e3")
    assert back.stop is None and ("ihdi:AAA", D[2001]) not in store.rows()


@pytest.mark.parametrize("new, says", [
    (full(last=2018), "(a) the newest period is missing"),
    (full(drop={("hdi:AAA", y) for y in range(2000, 2005)}), "(b) more than 10% of the rows leave in 1 countries (AAA)"),
    (full(first=2002), "(c) 160 of 1,600 rows leave"),
    (full(drop={"hdi:AAA"}), "(d) 1 of 80 series end"),
    (full(families=("hdi",)) + full(families=("gnx",)), "(e) a family ends and another begins (gni / gnx)"),
    (full(countries=C[:-1] + ["ZZX.W"]), "(e) a country ends and another begins"),
    (full(first=2002), "(f) the new edition has 1,440 rows"),
    (full() + [("hdi:Chad", D[2019], 1.0)], "ids fit no pattern or two (hdi:Chad)"),
])
def test_a_stop_writes_nothing_and_says_the_numbers(store, new, says):
    store.seed(full())
    old = store.rows()
    out = go(store, new)
    assert says in out.stop and not out.ids and out.marks is None
    assert store.rows() == old and store.aside() == []


def test_a_stored_id_that_fits_no_pattern_stops(store):
    store.seed(full() + [("hdi:AFGX", D[2019], 1.0)])
    assert "ids fit no pattern or two (hdi:AFGX)" in go(store, full(add=1)).stop


def test_an_ended_series_with_a_nan_ends_once(store):
    fam = ("hdi", "gni", "ihdi")
    store.seed([(k, d, float("nan") if (k, d) == ("ihdi:AAA", D[2003]) else v) for k, d, v in full(families=fam)])
    new = full(families=fam, drop={"ihdi:AAA"})
    first = go(store, new)
    assert "1 series ended" in first.notes[0] and edition.finish(first.marks, True) is None
    files = store.aside()
    again = go(store, new)
    assert (again.notes, again.marks, store.aside()) == ([], None, files)


def test_the_limits_count_from_the_file_before_the_first_try(store):
    """AAA has 40 rows before the first try and 56 after it: 5 lost rows are over 10% of 40, and under 10% of 56."""
    store.seed(full())
    first = go(store, full(last=2029, drop={("hdi:AAA", y) for y in range(2000, 2004)}))
    assert first.stop is None and edition.finish(first.marks, True) is None
    out = go(store, full(last=2029, drop={("hdi:AAA", y) for y in range(2000, 2005)}), sha=SHA["e2"])
    assert "(b) more than 10% of the rows leave in 1 countries (AAA)" in (out.stop or "")


def test_the_withdrawn_numbers_are_given_again_after_the_mark(store):
    """The state of the pass that wrote the mark can be lost. The state keeps one row for each time."""
    store.seed(full())
    out = go(store, NEW)
    edition.finish(out.marks, True)
    again = go(store, NEW)
    assert again.withdrawn == out.withdrawn and len(out.withdrawn) == 1 and not again.ids and again.marks is None


def test_a_family_with_one_period_in_each_edition_is_not_counted_by_a_and_b(store):
    r = [(f"rank:{c}", D[2018], 1.0) for c in C]
    store.seed(full() + r)
    out = go(store, full() + [(k, D[2019], v) for k, _d, v in r])
    assert out.stop is None and {d for k, d in store.rows() if k.startswith("rank:")} == {D[2019]}


def test_small_losses_of_one_edition_name_add_up(store):
    store.seed(full())
    lost = {("hdi:AAA", y) for y in range(2000, 2004)}
    one = go(store, full(drop=lost), "e1", sha=SHA["e1"])
    assert one.stop is None and edition.finish(one.marks, True) is None
    two = go(store, full(drop=lost | {("hdi:AAA", 2004)}), "e1", sha=SHA["e2"])
    assert "(b) more than 10%" in two.stop, "4 and 1 of 40"
    assert go(store, full(drop=lost | {("hdi:AAA", 2004)}), "e2").stop is None, "a new edition begins again"


def _allow(**kw):
    return {**RULE, "allow": {"edition": "e1", "sha256": SHA["e1"], "left": 5, "ended": 0, "families": [], "countries": ["AAA"], **kw}}


BIG = full(drop={("hdi:AAA", y) for y in range(2000, 2005)})


@pytest.mark.parametrize("wrong", [{"left": 4}, {"ended": 1}, {"countries": []}, {"countries": ["AAA", "ABA"]}, {"families": ["hdi"]},
                                   {"sha256": SHA["e2"]}, {"edition": "e2"}])
def test_a_permission_holds_only_for_exactly_its_numbers(store, wrong):
    store.seed(full())
    assert go(store, BIG, rule=_allow(**wrong)).stop
    assert go(store, BIG, rule=_allow()).stop is None


def test_a_permission_closes_with_the_mark(store):
    store.seed(full())
    rule = _allow()
    out = go(store, BIG, rule=rule)
    assert edition.permission_open(SRC, rule) is None
    assert edition.finish(out.marks, True) is None
    assert "its permission is still in the registry" in edition.permission_open(SRC, rule)
    assert go(store, BIG, rule=rule).stop is None, "the same edition again takes nothing away"
    store.seed(full())                                                     # the old file is back: the same numbers again
    assert "(b)" in go(store, BIG, rule=rule).stop


def test_a_permission_does_not_lift_a_change_of_name(store):
    store.seed(full())
    new = full(families=("hdi",)) + full(families=("gnx",))
    s = go(store, new).stop
    rule = _allow(left=0, ended=40, families=[], countries=[])
    assert "(e)" in s and "series that end 40" in s and "(e)" in go(store, new, rule=rule).stop


NEW = full(add=0.0, last=2020, drop={("hdi:AAA", 2003)})
NEW = [(k, d, v + 5 if (k, d) == ("gni:ABA", D[2001]) else v) for k, d, v in NEW]


def _die(monkeypatch, name, after):
    real = getattr(blob, name)
    left = [after]

    def f(*a, **k):
        if left[0] == 0:
            raise Dead
        left[0] -= 1
        return real(*a, **k)
    monkeypatch.setattr(blob, name, f)
    return lambda: monkeypatch.setattr(blob, name, real)


@pytest.mark.parametrize("name, after, files", [("superseded_put", 0, 0), ("superseded_put", 1, 1), ("write_tagged", 0, 2)])
def test_a_job_that_dies_before_the_live_write_begins_again(store, monkeypatch, name, after, files):
    store.seed(full())
    undo = _die(monkeypatch, name, after)
    with pytest.raises(Dead):
        go(store, NEW)
    undo()
    assert len(store.aside()) == files and store.rows() == {(k, d): v for k, d, v in full()}
    out = go(store, NEW)
    assert out.stop is None and store.rows() == {(k, d): v for k, d, v in NEW} and {"hdi:AAA", "gni:ABA"} <= set(out.ids)
    assert edition.finish(out.marks, True) is None
    n = 2 if files == 1 else 1                                             # rows without a record are not used again
    assert f"e1.{SHA['e1'][:12]}.{n}.done.json" in store.aside() and len([x for x in store.aside() if x.endswith("done.json")]) == 1


def test_a_job_that_dies_after_the_live_write_gives_the_csvs_and_the_numbers_again(store):
    store.seed(full())
    first = go(store, NEW)                                                 # and dies here: no CSV, no mark, no state
    if store.r2:
        os.remove(store.path)                                              # the next runner has no local copy
    out = go(store, NEW)
    assert out.ids == first.ids and out.withdrawn == first.withdrawn and len(store.aside()) == 2
    assert os.path.exists(store.path), "the CSV step reads the local copy"
    assert go(store, None).ids == first.ids, "also when the publisher does not answer"
    assert "not all CSVs are made" in edition.finish(out.marks, False)
    assert go(store, NEW).ids == first.ids
    assert edition.finish(out.marks, True) is None and go(store, NEW).ids == {}


def test_a_new_edition_after_an_open_one_takes_its_csvs_along(store):
    store.seed(full())
    go(store, NEW)
    out = go(store, full(last=2020, drop={("hdi:AAA", 2003), ("gni:ACA", 2002)}), "e2")
    assert {"hdi:AAA", "gni:ABA", "gni:ACA"} <= set(out.ids) and len(out.marks["done"]) == 2 and len(out.withdrawn) == 2


def test_a_record_that_was_never_used_gets_its_own_mark(store, monkeypatch):
    store.seed(full())
    undo = _die(monkeypatch, "write_tagged", 0)
    with pytest.raises(Dead):
        go(store, full(drop={("hdi:AAA", 2003), ("hdi:ABA", 2003)}))      # our reader lost one row too many
    undo()
    out = go(store, full(drop={("hdi:AAA", 2003)}))                        # it is repaired: the same file, other rows
    assert set(out.ids) == {"hdi:AAA"} and [w["cells"] for w in out.withdrawn] == [1]
    assert edition.finish(out.marks, True) is None
    marks = [x.split(".", 2)[2] for x in store.aside() if x.count(".") == 4]
    assert sorted(marks) == ["1.notused.json", "2.done.json"]
    again = go(store, full(drop={("hdi:AAA", 2003)}))
    assert (again.ids, again.withdrawn, again.marks) == ({}, out.withdrawn, None)


def test_a_live_file_that_fits_no_record_is_for_a_person(store):
    store.seed(full())
    go(store, NEW)
    store.seed(full(add=7))
    before, files = store.rows(), store.aside()
    out = go(store, NEW)
    assert "a person must look" in out.stop and out.marks is None and not out.ids
    assert store.rows() == before and store.aside() == files


def test_another_writer_in_between_stops_the_write(store, monkeypatch):
    store.seed(full())
    real = blob.write_tagged

    def f(path, data, tag):
        store.seed(full(add=1))
        return real(path, data, tag)
    monkeypatch.setattr(blob, "write_tagged", f)
    with pytest.raises(TransientError):
        go(store, NEW)
    assert store.rows() == {(k, d): v for k, d, v in full(add=1)}


def test_the_first_file_of_a_source(store):
    out = go(store, full())
    assert out.stop is None and out.added == 1600 and store.rows()


def test_a_kept_file_is_never_written_over(store):
    blob.superseded_put("_superseded/a/b/c.json", b"1")
    with pytest.raises(FileExistsError):
        blob.superseded_put("_superseded/a/b/c.json", b"2")
    assert blob.superseded_get("_superseded/a/b/c.json") == b"1"


@pytest.mark.parametrize("key", ["clean_full/a.parquet", "_superseded/../clean_full/a", "_superseded/C:/a", "_superseded/a\\b", "series/x.csv"])
def test_no_other_place_can_be_named(store, key):
    for f in (lambda: blob.superseded_put(key, b"1"), lambda: blob.superseded_get(key), lambda: blob.superseded_list(key)):
        with pytest.raises(ValueError):
            f()


def test_a_local_run_makes_no_bucket_client(tmp_path, monkeypatch):
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path / "data" / "clean_full"))
    monkeypatch.setattr(blob, "R2Blob", lambda *a, **k: pytest.fail("a bucket client"))
    blob.superseded_put("_superseded/a/b/c.json", b"1")
    assert (tmp_path / "data" / "_superseded" / "a" / "b" / "c.json").read_bytes() == b"1"


def test_after_the_switch_the_file_is_local_and_needs_the_writer_lock(tmp_path, monkeypatch):
    from core import catalog_path, cutover
    monkeypatch.setattr(cutover, "is_cut_over", lambda *a, **k: True)
    monkeypatch.setattr(blob, "_r2_routed", lambda: pytest.fail("the bucket after the switch"))
    monkeypatch.setattr(blob, "refuse_unless_live_checkout", lambda what: None)
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path / "data" / "clean_full"))
    monkeypatch.setattr(catalog_path, "_held", None)
    with pytest.raises(cutover.CutoverRefused):
        blob.superseded_put("_superseded/a/b/c.json", b"1")
    monkeypatch.setattr(catalog_path, "_held", object())
    blob.superseded_put("_superseded/a/b/c.json", b"1")
    assert blob.superseded_list("_superseded/a/b/") == ["_superseded/a/b/c.json"]


# ---- the registry, the fetchers, the orchestrator
def _registry():
    with open(os.path.join(os.path.dirname(registry.__file__), "registry.yaml"), encoding="utf-8") as f:
        return yaml.safe_load(f)["sources"]


def test_no_source_has_a_whole_edition_yet():
    assert [e["source_id"] for e in _registry() if "whole_edition" in e] == []


@pytest.mark.parametrize("change, says", [
    ({}, None), ({"file": "../x.parquet"}, "must name one parquet file"), ({"current": "x"}, "groups family and country"),
    ({"current": "("}, "a pattern is missing or wrong"), ({"one_period": "rank"}, "must be a list"), ({"alow": 1}, "unknown key"),
    ({"allow": {"edition": "e1"}}, "needs exactly"), ({"allow": {**_allow()["allow"], "left": "5"}}, "whole_edition.allow: edition"),
    ({"allow": _allow()["allow"]}, None)])
def test_a_wrong_block_is_named(change, says):
    got = edition.problems({**RULE, **change})
    assert (got == []) if says is None else any(says in p for p in got), got


UNIT = types.SimpleNamespace(source_id="gcb", unit_id="_all", config={"whole_edition": {
    "file": "gcb_fossil_flat.parquet", "current": r"GCB:fossil_flat:(?P<family>[^:]+):(?P<country>.+)"}})


@pytest.fixture
def gcb(store, monkeypatch):
    from updater.strategies.fetchers import gcb as m
    store.path = os.path.join(config.source_dir("gcb"), "gcb_fossil_flat.parquet")
    st = {"flat": "ok", "years": range(2000, 2020), "drop": (), "url": "https://zenodo.org/x/GCB2026v11_MtCO2_flat.csv/content"}

    def csv():
        return "\n".join(["Country,Year,Coal,Oil"] + [
            f"{c},{y},{'' if (c, y) in st['drop'] else y},1.5" for c in C for y in st["years"]]).encode()
    monkeypatch.setattr(m, "_zenodo_flat_url", lambda: (st["url"], "ok") if st["flat"] == "ok" else (None, st["flat"]))
    monkeypatch.setattr(m, "_fetch", lambda url: (csv(), "ok") if "zenodo" in url else (b"x", "ok"))
    monkeypatch.setattr(m, "_component", lambda t, c, s, content, path, fn, min_ratio=0.97: t.empty_unit() or 0)
    monkeypatch.setattr(m.blob, "row_count", lambda p: 0)
    return m, st


def test_gcb_takes_out_what_left_and_says_it(gcb, store):
    m, st = gcb
    store.seed([(f"GCB:fossil_flat:{f}:{c}", D[y], v) for c in C for y in st["years"] for f, v in (("Coal", float(y)), ("Oil", 1.5))])
    st["drop"] = {("AAA", 2003)}
    r = m.update(UNIT, None)
    assert r.status == "ok" and r.error.startswith("edition 2026v11 stored: 0 new rows, 1 series changed; 1 values that the publisher"), r.error
    assert r.edition["done"] and r.withdrawn_numbers[0]["cells"] == 1 and "GCB:fossil_flat:Coal:AAA" in r.series_cursors
    st["flat"] = "transient"
    again = m.update(UNIT, None)
    assert again.status == "partial" and set(again.series_cursors) == {"GCB:fossil_flat:Coal:AAA"} and again.edition["done"]


def test_a_stop_of_gcb_is_named_and_the_pass_is_not_ok(gcb, store):
    m, st = gcb
    store.seed([(f"GCB:fossil_flat:{f}:{c}", D[y], 1.0) for c in C for y in range(2000, 2021) for f in ("Coal", "Oil")])
    r = m.update(UNIT, None)
    assert r.status == "partial" and "edition 2026v11 is not stored: (a) the newest period is missing" in r.error


def _seed_gcb(store):
    store.seed([(f"GCB:fossil_flat:{f}:{c}", D[y], v) for c in C for y in range(2000, 2020)
                for f, v in (("Coal", float(y)), ("Oil", 1.5))])


def test_a_stopped_edition_of_gcb_brings_no_date(gcb, store):
    m, st = gcb
    _seed_gcb(store)
    st["years"], st["drop"] = range(2000, 2022), {("AAA", y) for y in range(2000, 2009)}
    r = m.update(UNIT, None)
    assert "(b) more than 10% of the rows leave in 1 countries (AAA)" in r.error
    assert not r.series_cursors and str(r.last_obs_date or "") <= "2019-12-31"


@pytest.mark.parametrize("how, says", [("name", "the edition has no name or no sha256 (None)"), ("writer", "flat file: "),
                                       ("unknown live file", "a person must look")])
def test_a_flat_file_that_cannot_be_stored_never_raises_after_the_other_three(gcb, store, monkeypatch, how, says):
    """Their CSVs are made only when update() returns."""
    m, st = gcb
    _seed_gcb(store)
    st["drop"] = {("AAA", 2003)}
    if how == "name":
        st["url"] = "https://zenodo.org/x/GCB2026_MtCO2_flat.csv/content"
    elif how == "writer":
        monkeypatch.setattr(blob, "write_tagged", lambda *a: (_ for _ in ()).throw(TransientError("another writer")))
    else:
        m.update(UNIT, None)
        store.seed([("GCB:fossil_flat:Coal:AAA", D[2000], 9.0)])
    monkeypatch.setattr(m, "_component", lambda t, c, s, content, path, fn, min_ratio=0.97: c.update({"GCB:budget:x": D[2024]}) or t.added_unit(1) or 1)
    before = store.rows()
    r = m.update(UNIT, None)
    assert r.status == "partial" and says in r.error and store.rows() == before
    assert set(r.series_cursors) == {"GCB:budget:x"}, "the three others are reported"


def test_gcb_without_the_block_does_what_it_did(gcb, monkeypatch):
    m, _st = gcb
    monkeypatch.setattr(edition, "publish", lambda *a, **k: pytest.fail("an edition"))
    assert m.update(types.SimpleNamespace(config={}), None).edition is None and m.update(None, None).edition is None


@pytest.mark.parametrize("made, marks, says", [(True, 1, None), (False, 0, "EDITION OPEN")])
def test_the_mark_comes_only_after_the_csvs(store, made, marks, says):
    store.seed(full())
    out = go(store, NEW)
    got = edition.finish(out.marks, made)
    assert (got is None) if says is None else says in got
    assert len([x for x in store.aside() if x.endswith("done.json")]) == marks


def test_a_mark_that_cannot_be_written_leaves_the_edition_open(store, monkeypatch):
    store.seed(full())
    out = go(store, NEW)
    monkeypatch.setattr(blob, "superseded_put", lambda *a: (_ for _ in ()).throw(OSError("full")))
    assert "the mark was not written (OSError)" in edition.finish(out.marks, True)


def test_the_record_names_every_series_that_the_write_changes(store):
    store.seed(full())
    go(store, NEW)
    rec = json.loads(blob.superseded_get(f"_superseded/{SRC}/f/e1.{SHA['e1'][:12]}.1.json"))
    assert len(rec["ids"]) == 80 and rec["base"]["rows"] == 1600 and rec["left"] == {"rows": 1, "families": {"hdi": 1}, "countries": {"AAA": 1}}
