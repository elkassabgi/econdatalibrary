"""The value check must go red on each planted fault, and must stay quiet on a normal day.

The first part shows what the merge does with such faults: what the merge guard refuses, and what still passes.
The second part plants each fault in a small store and runs the real check, two days in a row, over it.
Nothing here touches the network or a path outside tmp_path.
"""
from __future__ import annotations

import datetime as dt
import gzip
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from updater import merge
from updater import value_check as vc
from updater.errors import DefinitiveError

D0 = dt.datetime(2026, 12, 21, 12, tzinfo=dt.timezone.utc)
DAY = dt.timedelta(days=1)
NAN = float("nan")
ENTRIES = {s: {"source_id": s, "cadence": "monthly", "live": True} for s in ("src", "other")}


def table(rows, typ=pa.float64()):
    return pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                     "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                     "value": pa.array([r[2] for r in rows], typ)})


def month(i):
    return dt.date(2017 + i // 12, i % 12 + 1, 1)


def good_rows(series=10, months=119):            # up to 2026-11-01
    return [(f"S{s:03d}", month(i), float(s + i + 1)) for s in range(series) for i in range(months)]


class World:
    def __init__(self, root):
        self.root, self.now, self.base, self.res = str(root), D0, None, None
        self.write("src", "a", good_rows())
        self.write("other", "b", good_rows())

    def path(self, src, name):
        return os.path.join(self.root, src, name + ".parquet")

    def write(self, src, name, rows, typ=pa.float64(), **kw):
        p = self.path(src, name)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        pq.write_table(rows if isinstance(rows, pa.Table) else table(sorted(rows, key=lambda r: r[:2]), typ), p, **kw)
        t = self.now.timestamp()
        os.utime(p, (t, t))

    def check(self, step=DAY, **kw):
        self.now += step
        self.base, self.res = vc.run(vc.LocalStore(self.root), self.base, kw.pop("entries", ENTRIES),
                                     kw.pop("withheld", set()), now=self.now, **kw)
        self.base = json.loads(json.dumps(self.base))           # it must survive its own file format
        return self.res

    def rules(self, src="src"):
        return {f["rule"] for f in self.res["sources"][src]["faults"]}


@pytest.fixture
def w(tmp_path):
    x = World(tmp_path / "store")
    x.check()
    assert x.res["red"] == [] and x.res["first_run"]
    return x


# ---------------------------------------------------------------- 1. what the merge does
@pytest.mark.parametrize("fault", ["empty over real", "NaN over real", "zero over real"])
def test_the_merge_guard_refuses_what_the_rows_and_the_date_do_not_show(tmp_path, fault):
    p = str(tmp_path / "x.parquet")
    merge.merge_and_write(p, table(good_rows()))
    v = {"empty over real": None, "NaN over real": NAN, "zero over real": 0.0}[fault]
    bad = table([(k, d, v) for k, d, _ in good_rows()])
    with pytest.raises(DefinitiveError, match="merge guard"):
        merge.merge_and_write(p, bad)
    assert vc.real(vc.full_profile(pq.ParquetFile(p), "2026-12-23", True)) == 1190         # the old file stays
    pq.write_table(bad, p)                                # written by another way: rows and dates look healthy
    pf = vc.full_profile(pq.ParquetFile(p), "2026-12-23", True)
    assert vc.real(pf) == 0 or pf["zero"] == 1190


def test_merge_today_accepts_new_rows_without_values_and_moves_the_date(tmp_path):
    p = str(tmp_path / "x.parquet")
    merge.merge_and_write(p, table(good_rows()))
    n, last = merge.merge_and_write(p, table([(f"S{s:03d}", dt.date(2026, 12, 1), None) for s in range(10)]))
    assert (n, last) == (1200, "2026-12-01")              # the newest date is a slot, no value is there


def test_merge_today_accepts_a_first_file_with_no_value(tmp_path):
    assert merge.merge_and_write(str(tmp_path / "x.parquet"), table([("S", month(1), None)]))[0] == 1


def test_merge_today_refuses_text_and_a_short_overwrite_but_not_a_short_merge(tmp_path):
    p = str(tmp_path / "x.parquet")
    merge.merge_and_write(p, table(good_rows()))
    with pytest.raises(Exception):
        merge.merge_and_write(p, table([("S000", month(1), "n/a")], pa.string()))
    with pytest.raises(DefinitiveError):
        merge.merge_and_write(p, table(good_rows()[:100]), mode="overwrite")
    assert merge.merge_and_write(p, table(good_rows()[:1]))[0] == 1190                     # nothing says it was short


# ---------------------------------------------------------------- 2. a normal day is quiet
def test_normal_days_are_green(w):
    w.write("src", "a", good_rows() + [(f"S{s:03d}", dt.date(2026, 12, 1), 5.0) for s in range(10)])
    w.check()
    assert w.res["red"] == [] and w.res["files_changed"] == 1
    r = w.res["sources"]["src"]
    assert (r["rows"], r["empty"], r["nan"], r["zero"], r["newest_real"]) == (1200, 0, 0, 0, "2026-12-01")
    w.check()
    assert w.res["files_changed"] == 0 and w.res["red"] == []       # an unchanged file is not read again


def test_a_normal_revision_and_a_few_withdrawn_values_are_green(w):
    rows = good_rows()
    rows[3] = (rows[3][0], rows[3][1], None)                         # one suppressed value: a note
    rows[7] = (rows[7][0], rows[7][1], 99.5)
    w.write("src", "a", rows)
    w.check()
    assert w.res["red"] == []
    assert [n["rule"] for n in w.res["sources"]["src"]["notes"]] == ["VALUES_LOST"]


# ---------------------------------------------------------------- 3. every planted fault is red
def plant_all_empty(w):
    w.write("src", "a", [(k, d, None) for k, d, _ in good_rows()])
    return "NO_VALUES"


def plant_all_nan(w):
    w.write("src", "a", [(k, d, NAN) for k, d, _ in good_rows()])
    return "NO_VALUES"


def plant_new_rows_empty(w):
    w.write("src", "a", good_rows() + [(f"S{s:03d}", dt.date(2026, 12, 1), None) for s in range(10)])
    return "ROWS_WITHOUT_VALUES"


def plant_new_rows_nan(w):
    w.write("src", "a", good_rows() + [(f"S{s:03d}", dt.date(2026, 12, 1), NAN) for s in range(10)])
    return "ROWS_WITHOUT_VALUES"


def plant_future_slots(w):
    w.write("src", "a", good_rows() + [(f"S{s:03d}", dt.date(2027, 6, 1), None) for s in range(10)])
    return "ROWS_WITHOUT_VALUES"


def plant_values_disappear(w):
    w.write("src", "a", [(k, d, None if i < 40 else v) for i, (k, d, v) in enumerate(good_rows())])
    return "VALUES_LOST"


def plant_values_disappear_behind_new_ones(w):
    rows = [(k, d, None if i < 40 else v) for i, (k, d, v) in enumerate(good_rows())]
    w.write("src", "a", rows + [(f"S{s:03d}", dt.date(2026, 12, 1), 7.0) for s in range(10)])
    return "VALUES_LOST"


def plant_newest_disappear(w):
    w.write("src", "a", [(k, d, None if d == dt.date(2026, 11, 1) else v) for k, d, v in good_rows()])
    return "NEWEST_VALUE_WENT_BACK"


def plant_zeros(w):
    w.write("src", "a", [(k, d, 0.0 if i % 3 == 0 else v) for i, (k, d, v) in enumerate(good_rows())])
    return "BECAME_ZERO"


def plant_new_rows_zero(w):
    w.write("src", "a", good_rows() + [(f"T{s:03d}", dt.date(2026, 12, 1), 0.0) for s in range(30)])
    return "NEW_ROWS_ARE_ZERO"


def plant_text(w):
    w.write("src", "a", [(k, d, str(v)) for k, d, v in good_rows()], pa.string())
    return "VALUES_ARE_TEXT"


def plant_short(w):
    w.write("src", "a", good_rows()[:600])
    return "ROWS_LOST"


def plant_series_gone(w):
    w.write("src", "a", [r for r in good_rows() if r[0] != "S004"]
            + [("S001", dt.date(1990 + i // 12, i % 12 + 1, 1), 1.0) for i in range(119)])
    return "SERIES_LOST"


def plant_no_value_column(w):
    w.write("src", "a", table(good_rows()).drop_columns(["value"]))
    return "NO_VALUE_COLUMN"


def plant_file_gone(w):
    os.remove(w.path("src", "a"))
    return "SOURCE_GONE"


PLANTS = [f for n, f in sorted(globals().items()) if n.startswith("plant_")]


@pytest.mark.parametrize("plant", PLANTS, ids=lambda f: f.__name__[6:])
def test_planted_fault_is_red_stays_red_and_ends_when_repaired(w, plant):
    rule = plant(w)
    w.check()
    assert w.res["red"] == ["src"] and rule in w.rules()             # red, and only the faulty source
    w.check()
    assert w.res["files_changed"] == 0 and w.res["red"] == ["src"]   # the next day: no change, still red
    assert rule in w.rules()
    w.write("src", "a", good_rows() + [("S000", dt.date(2026, 12, 1), 3.0)])
    w.check()
    assert w.res["red"] == []                                        # repaired


@pytest.mark.parametrize("plant", [plant_all_empty, plant_all_nan, plant_new_rows_empty, plant_values_disappear,
                                   plant_text, plant_short, plant_file_gone], ids=lambda f: f.__name__[6:])
def test_the_same_faults_are_red_when_only_the_footer_is_read(tmp_path, plant):
    w = World(tmp_path / "s")
    w.check(file_cap=0)
    assert w.res["red"] == [] and w.res["bytes_decoded"] == 0
    rule = plant(w)
    w.check(file_cap=0)
    assert rule in w.rules() and w.res["bytes_decoded"] == 0


def test_one_file_of_many_gone_is_red_and_can_be_accepted(w):
    w.write("src", "a2", good_rows())
    w.check()
    etag = w.base["files"]["clean_full/src/a2.parquet"]["etag"]
    os.remove(w.path("src", "a2"))
    w.check()
    assert w.rules() == {"FILE_GONE"}
    w.check(acks=[{"source": "src", "rule": "FILE_GONE", "file": "a2.parquet", "etag": etag, "reason": "retired"}])
    assert "ACCEPTED src: FILE_GONE" in "\n".join(vc.report_lines(w.res, w.now))
    assert w.res["red"] == []
    w.check()
    assert w.res["red"] == []                                         # accepted once, then forgotten


def test_a_source_that_is_not_in_the_registry_and_loses_all_its_files_is_red(w):
    w.write("loose", "x", good_rows())
    w.check()
    assert w.res["red"] == []
    os.remove(w.path("loose", "x"))
    w.check()
    assert w.res["red"] == ["loose"]
    w.check(withheld={"loose"})
    assert "loose" not in json.dumps([w.res, w.base])


def test_an_empty_file_is_red_the_first_time_it_is_seen(tmp_path):
    w = World(tmp_path / "s")
    w.write("src", "new", [("S", month(i), None) for i in range(5)])
    w.check()
    assert w.rules() == {"NO_VALUES"}


# ---------------------------------------------------------------- 4. "updated" and nothing new
def test_the_same_data_again_is_red_after_the_publishers_own_rhythm(w):
    limit = w.res["sources"]["src"]["rhythm_days"]
    for _ in range(int(limit) - 3):
        w.now += DAY
    w.write("src", "a", good_rows())                                  # written again, same content
    w.write("other", "b", good_rows() + [("S000", w.now.date(), 1.0)])
    w.check()
    assert "NOTHING_NEW" not in w.rules() and w.res["sources"]["src"]["same_again"] == 1
    w.write("src", "a", good_rows())
    w.check(step=4 * DAY)
    assert w.res["red"] == ["src"] and "NOTHING_NEW" in w.rules()


def test_empty_rows_do_not_restart_the_clock(w):
    seen = w.res["sources"]["src"]["last_new"]
    plant_new_rows_empty(w)
    w.check()
    assert w.res["sources"]["src"]["last_new"] == seen


def test_a_future_slot_is_not_the_newest_value(tmp_path):
    w = World(tmp_path / "s")
    old = [(k, d, v) for k, d, v in good_rows() if d.year < 2025]
    w.write("src", "a", old + [("S000", dt.date(2026, 12, 1), None), ("S001", dt.date(2050, 1, 1), 4.0)])
    w.check()
    r = w.res["sources"]["src"]
    assert (r["newest_real"], r["newest_slot"]) == ("2024-12-01", "2050-01-01")
    assert "NEWEST_VALUE_IS_OLD" in w.rules()


def test_a_slow_listing_does_not_use_up_the_time_for_the_reading(tmp_path, monkeypatch):
    w = World(tmp_path / "s")
    clock = [0.0]
    monkeypatch.setattr(vc.time, "monotonic", lambda: clock[0])
    listing = vc.LocalStore.files

    def slow(self):
        clock[0] += 500
        return listing(self)

    monkeypatch.setattr(vc.LocalStore, "files", slow)
    w.check(deadline_s=100)
    assert w.res["files_not_read"] == 0


def test_an_old_store_is_red_also_when_only_the_footer_is_read(tmp_path):
    w = World(tmp_path / "s")
    w.write("src", "a", [r for r in good_rows() if r[1].year < 2025])
    w.check(file_cap=0)
    assert w.rules() == {"NEWEST_VALUE_IS_OLD"} and w.res["sources"]["src"]["newest_real"] is None


def test_old_nan_is_not_a_loss_when_a_file_is_read_in_full_for_the_first_time(tmp_path):
    w = World(tmp_path / "s")
    rows = [(k, d, float("nan") if i % 5 == 0 else v) for i, (k, d, v) in enumerate(good_rows())]
    w.write("src", "a", rows)
    w.check(file_cap=0)
    more = [(k, dt.date(2026, 12, 1), 7.5) for k in {r[0] for r in rows}]
    w.write("src", "a", rows + more)
    w.check()
    s = w.res["sources"]["src"]
    assert w.res["red"] == [] and s["nan"] > 0 and "NAN_FIRST_COUNTED" in {n["rule"] for n in s["notes"]}
    w.write("src", "a", [(k, d, float("nan")) for k, d, _v in rows[:len(rows) // 2]] + rows[len(rows) // 2:] + more)
    w.check()
    assert "VALUES_LOST" in w.rules()                      # from now on NaN is compared


def test_a_file_without_a_date_does_not_make_a_source_old(tmp_path):
    w = World(tmp_path / "s")
    w.write("src", "a", table(good_rows()).drop_columns(["obs_date"]))
    w.check(file_cap=0)
    w.check()
    assert w.res["red"] == []


def test_a_large_file_is_read_by_the_footer_the_first_time_and_in_full_when_it_changes(tmp_path, monkeypatch):
    monkeypatch.setattr(vc, "FIRST_FILE_BYTES", 0)
    w = World(tmp_path / "s")
    w.check()
    assert w.res["bytes_decoded"] == 0
    rule = plant_values_disappear(w)
    w.check()
    assert w.res["bytes_decoded"] > 0 and rule in w.rules()


def test_a_checked_publisher_claim_and_a_static_source_are_not_red(tmp_path):
    w = World(tmp_path / "s")
    e = {"src": {**ENTRIES["src"], "upstream_verified": {"latest_obs": "2026-11-01", "checked": "2027-06-01"}},
         "other": {**ENTRIES["other"], "cadence": "static"}}
    w.check(entries=e)
    w.now = dt.datetime(2027, 6, 5, tzinfo=dt.timezone.utc)
    w.check(entries=e)
    assert w.res["red"] == []


# ---------------------------------------------------------------- 5. the check itself must not fail open
def test_unreadable_is_never_good_and_turns_red(w):
    with open(w.path("src", "a"), "wb") as f:
        f.write(b"not parquet")
    w.check()
    assert w.res["not_measured"] == ["src"] and w.res["files_not_read"] == 1
    w.check(step=4 * DAY)
    assert w.rules() == {"NOT_READ"}


def test_no_time_left_is_not_measured(w):
    plant_all_empty(w)
    w.check(deadline_s=-1)
    assert w.res["not_measured"] == ["src"]
    w.check()
    assert w.res["red"] == ["src"]


def test_an_empty_listing_is_an_error(tmp_path):
    with pytest.raises(RuntimeError):
        vc.run(vc.LocalStore(tmp_path), None, ENTRIES, set())


def test_no_result_or_an_old_result_says_did_not_run(w):
    assert "DID NOT RUN" in vc.report_lines(None)[0]
    assert "DID NOT RUN" in vc.report_lines(w.res, now=w.now + 2 * DAY)[0]
    assert set(vc.health_reds(None)) == {"*"}
    assert vc.health_reds(w.res, now=w.now) == {}
    plant_all_empty(w)
    w.check()
    assert "NO_VALUES" in vc.health_reds(w.res, now=w.now)["src"]
    assert any("RED src / a.parquet: NO_VALUES" in x for x in vc.report_lines(w.res, now=w.now))


def test_a_withheld_source_is_never_named(w):
    w.write("hidden", "x", [("S", month(1), None)])
    w.check(withheld={"hidden"})
    assert "hidden" not in json.dumps(w.res) and "hidden" not in json.dumps(w.base)
    w.check(withheld=None)                                            # the list cannot be read: nothing is judged
    assert w.res["stopped"] and w.res["sources"] == {}
    w.check(withheld=set())
    assert w.res["red"] == ["hidden"]                                 # not registered and not withheld: judged


def test_side_files_are_left_out():
    assert vc.split_key("clean_full/src/_staging_x.parquet") is None
    assert vc.split_key("clean_full/src/_backup/x.parquet") is None
    assert vc.split_key("clean_full/src/m.json") is None
    assert vc.split_key("clean_full/src/d/x.parquet") == ("src", "d/x.parquet")


def test_an_accepted_fault_holds_for_one_version_only(w, tmp_path):
    plant_values_disappear(w)
    w.check()
    f = w.res["sources"]["src"]["faults"][0]
    p = tmp_path / "acks.json"

    def acks(**kw):
        a = {"source": "src", "rule": f["rule"], "file": f["file"], "etag": f["etag"],
             "reason": "the publisher withdrew them", "evidence": "https://stat.example/notice/12", "by": "A Person",
             "accepted_on": "2026-12-22", "until": "2027-01-10", **kw}
        p.write_text(json.dumps({"acks": [a]}), encoding="utf-8")
        return vc.load_acks(str(p), now=w.now)

    assert acks(accepted_on="2026-11-20", until="2026-12-01") == ([], [])           # ended
    assert acks(until="2027-12-01")[1] and acks(etag="")[1] and acks(reason="ok")[1]
    p.write_text("{", encoding="utf-8")
    assert vc.load_acks(str(p))[1]
    good, bad = acks()
    assert not bad
    w.check(acks=good)
    assert w.res["red"] == [] and len(w.res["sources"]["src"]["accepted"]) == 1
    plant_all_empty(w)
    w.check(acks=good)
    assert w.res["red"] == ["src"]


# ---------------------------------------------------------------- 6. the counts, and the command
def test_the_profile_counts(tmp_path):
    p = str(tmp_path / "x.parquet")
    rows = [("b", month(1), 1.0), ("a", month(2), None), ("b", month(3), NAN), ("a", month(4), 0.0),
            ("c", dt.date(2099, 1, 1), float("inf")), (None, None, 2.0)]
    pq.write_table(table(rows), p, row_group_size=2)
    f = vc.full_profile(pq.ParquetFile(p), "2026-12-23", True)
    assert (f["rows"], f["empty"], f["nan"], f["zero"], f["series"]) == (6, 1, 2, 1, 4)
    assert (f["newest"], f["slot"], f["sum"]) == ("2017-05-01", "2099-01-01", 3.0)


def test_series_are_counted_right_over_many_batches(tmp_path, monkeypatch):
    p = str(tmp_path / "x.parquet")
    n = (1 << 19) + 1000
    keys = [f"K{i // 3:07d}" for i in range(n)]
    for order in (keys, keys[::-1], keys[n // 2:] + keys[:n // 2], keys[1000:] + keys[:1000]):
        pq.write_table(pa.table({"series_key": order, "value": pa.array([1.0] * n)}), p)
        assert vc.full_profile(pq.ParquetFile(p), "2026-12-23", True)["series"] == len(set(keys))


def test_ranged_reads_give_the_same_profile(tmp_path):
    from updater.blob import bytes_range
    p = str(tmp_path / "x.parquet")
    pq.write_table(table(good_rows()), p)
    data = open(p, "rb").read()

    class Blob:
        def get_range(self, key, r, if_match=None):
            assert if_match == '"e"'
            return bytes_range(data, r)
    got = vc.profile(pq.ParquetFile(vc._Ranged(Blob(), "k", len(data), "e")), "2026-12-23", 1 << 30)[0]
    assert got == vc.profile(pq.ParquetFile(p), "2026-12-23", 1 << 30)[0] and got["level"] == "full"


def test_the_command(tmp_path, monkeypatch, capsys):
    w = World(tmp_path / "s")
    reg = tmp_path / "registry.yaml"
    reg.write_text("sources:\n- {source_id: src, cadence: static}\n- {source_id: other, cadence: static}\n",
                   encoding="utf-8")
    monkeypatch.setattr("updater.config.REGISTRY", str(reg))
    monkeypatch.setattr("updater.config.STATE_DIR", str(tmp_path / "state"))
    out = str(tmp_path / "out")
    args = ["--store-root", w.root, "--files-dir", out]
    assert vc.main(args) == 1 and not os.path.exists(out)              # look only: nothing is written
    assert vc.main(["--files-dir", out, "--show"]) == 2
    assert vc.main(args + ["--save"]) == 1                             # a first run compares nothing: not clean
    assert vc.main(args + ["--save"]) == 0
    plant_all_empty(w)
    assert vc.main(args + ["--save"]) == 1
    assert vc.main(["--files-dir", out, "--show"]) == 1
    assert "NO_VALUES" in capsys.readouterr().out
    base = json.loads(gzip.decompress(open(os.path.join(out, "baseline.json.gz"), "rb").read()))
    assert base["files"]["clean_full/src/a.parquet"]["good"]["empty"] == 0
    assert vc.main(["--store-root", str(tmp_path / "nothing"), "--files-dir", out]) == 2
