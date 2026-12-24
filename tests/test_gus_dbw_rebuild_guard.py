"""The gus_dbw post-rebuild row-loss guard and the owed-publish record (ledger R1936).

After a COMPLETE refresh sweep, `finish_area` rebuilds a CANDIDATE beside the area's final, compares
it with the final, and replaces the final only when nothing below the refresh window changed and the
tail lost no more than a small floor. A passed rebuild is recorded as owed for publish in the
crawler's own append-only `_publish_owed.jsonl`; a separate publisher (not in the crawler) pays it and
writes `_published.jsonl`. Hermetic: local files only, no network, no store client.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from jobs import gus_dbw_refresh as R          # noqa: E402
from jobs import ingest_gus_dbw as G           # noqa: E402

TAIL = 2025


def _write(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.table({
        "series_key": pa.array([r[0] for r in rows], pa.string()),
        "obs_date": pa.array([r[1] for r in rows], pa.date32()),
        "value": pa.array([r[2] for r in rows], pa.float64()),
    }), path, compression="zstd")
    return path


def _md5(p):
    return hashlib.md5(open(p, "rb").read()).hexdigest()


HISTORY = [(f"v1:s1:k{i}", dt.date(2010 + i % 10, 12, 31), float(i)) for i in range(50)]
# 100 series x 3 tail dates, DATE-MAJOR: OLD_TAIL[:k] for k <= 100 withdraws k pairs from k different
# series without emptying any series, so the per-series rule stays out of the floor tests' way.
TAIL_DATES = (dt.date(2025, 3, 31), dt.date(2025, 6, 30), dt.date(2025, 12, 31))
OLD_TAIL = [(f"v1:s1:t{i}", d, float(i)) for d in TAIL_DATES for i in range(100)]


def _small_env(env, n_series, dates=TAIL_DATES[:2]):
    """Rewrite the fixture's final with a SMALL tail (n_series x len(dates) pairs) - the R1937 shape."""
    tail = [(f"v1:s1:u{i}", d, float(i)) for d in dates for i in range(n_series)]
    _write(env["final"], HISTORY + tail)
    return tail


@pytest.fixture
def env(tmp_path, monkeypatch):
    out = tmp_path / "gus_dbw"
    parts = out / "parts"
    monkeypatch.setattr(G, "OUT", str(out))
    monkeypatch.setattr(G, "REFRESH_PARTS", str(parts / "_refresh"))
    monkeypatch.setattr(G, "REFUSED_PARTS", str(parts / "_refresh_refused"))
    monkeypatch.setattr(G, "GUARD_SPILL", str(out / "_tmp" / "guard_spill"))
    final = _write(str(out / "area_1.parquet"), HISTORY + OLD_TAIL)
    return {"out": str(out), "final": final, "tail_dir": str(parts / "_refresh" / "area_1"),
            "refused": str(parts / "_refresh_refused" / "area_1")}


def _tail_part(env, rows):
    """One COMPLETE refresh sweep whose only key (v1, s1, 2025) returned `rows`: a new sweep identity,
    the part stamped with it, and the year recorded in the sweep manifest - what refresh_pass does."""
    sid = R.begin_sweep(env["tail_dir"], 1)
    name = R.part_name(1, 1, 2025)
    path = os.path.join(env["tail_dir"], name)
    if rows:
        G.write_part(path, rows, metadata=R.sweep_metadata(sid))
    R.record_sweep_year(env["tail_dir"], sid, 1, 1, 2025, len(rows), name if rows else None)
    return path


def _empty_sweep(env):
    """A sweep that "completed" (no exception) and brought back nothing: its key is a zero-row marker."""
    return _tail_part(env, [])


def _owed_lines(env):
    p = os.path.join(env["out"], R.OWED_FILE)
    return [json.loads(x) for x in open(p, encoding="utf-8")] if os.path.exists(p) else []


def _assert_refused(env, before_md5, state):
    assert _md5(env["final"]) == before_md5, "a refused rebuild must leave the final byte-identical"
    assert not os.path.exists(env["final"] + G.CANDIDATE_SUFFIX), "the candidate must be removed"
    assert _owed_lines(env) == [], "a refused rebuild must owe nothing for publish"
    assert "1" not in state, "a refused area must stay due"
    assert R.tail_parts_for_area(1, G.REFRESH_PARTS) == [], "refused tail parts must leave the rebuild's reach"
    stamps = os.listdir(env["refused"])
    assert len(stamps) == 1 and os.path.exists(os.path.join(env["refused"], stamps[0], "guard.json"))


# ------------------------------------------------------------------ pass
def test_a_normal_rebuild_passes_replaces_the_final_and_is_owed(env):
    # the publisher revised one value, withdrew 3 pairs (the area_43 shape) and added a new year
    new_tail = [(k, d, (v + 0.5 if k == "v1:s1:t0" else v)) for k, d, v in OLD_TAIL[3:]]
    new_tail += [("v1:s1:t0", dt.date(2026, 12, 31), 7.0)]
    _tail_part(env, new_tail)
    state = {}
    assert G.finish_area(1, env["final"], state, TAIL) is True
    t = pq.read_table(env["final"])
    assert t.num_rows == len(HISTORY) + len(new_tail)
    assert "1" in state
    owed = _owed_lines(env)
    assert len(owed) == 1
    rec = owed[0]
    assert rec["area"] == "1" and rec["md5"] == _md5(env["final"]) and rec["rows"] == t.num_rows
    assert rec["size"] == os.path.getsize(env["final"])
    assert rec["guard"]["tail_lost"] == 3 and rec["guard"]["pre_lost"] == 0
    assert not os.path.exists(env["final"] + G.CANDIDATE_SUFFIX)
    assert R.tail_parts_for_area(1, G.REFRESH_PARTS) == []


# ------------------------------------------------------------------ refusals
def test_a_lost_row_below_the_window_is_refused(env, monkeypatch):
    _tail_part(env, OLD_TAIL)
    real = R.rebuild_with_tail

    def buggy(final_path, tail_parts, tail_start, out_path=None, **kw):
        res = real(final_path, tail_parts, tail_start, out_path=out_path, **kw)
        t = pq.read_table(out_path)
        pq.write_table(t.slice(1), out_path)            # drops one pre-window row, silently
        return res

    monkeypatch.setattr(R, "rebuild_with_tail", buggy)
    before, state = _md5(env["final"]), {}
    assert G.finish_area(1, env["final"], state, TAIL) is False
    _assert_refused(env, before, state)
    g = json.load(open(os.path.join(env["refused"], os.listdir(env["refused"])[0], "guard.json")))
    assert g["pre_lost"] == 1 and g["ok"] is False


def test_a_changed_value_below_the_window_is_refused(env, monkeypatch):
    _tail_part(env, OLD_TAIL)
    real = R.rebuild_with_tail

    def buggy(final_path, tail_parts, tail_start, out_path=None, **kw):
        res = real(final_path, tail_parts, tail_start, out_path=out_path, **kw)
        t = pq.read_table(out_path).to_pydict()
        i = next(i for i, d in enumerate(t["obs_date"]) if d < dt.date(TAIL, 1, 1))
        t["value"][i] += 1.0                              # same row count, one history value moved
        pq.write_table(pa.table(t, schema=pq.read_schema(out_path)), out_path)
        return res

    monkeypatch.setattr(R, "rebuild_with_tail", buggy)
    before, state = _md5(env["final"]), {}
    assert G.finish_area(1, env["final"], state, TAIL) is False
    _assert_refused(env, before, state)


def test_a_silent_empty_tail_sweep_is_refused(env):
    # the sweep "completed" (no exception) but brought back nothing: 300 tail pairs would vanish
    _empty_sweep(env)
    before, state = _md5(env["final"]), {}
    assert G.finish_area(1, env["final"], state, TAIL) is False
    _assert_refused(env, before, state)


def test_tail_loss_just_above_the_floor_is_refused_and_at_the_floor_passes(env, monkeypatch):
    monkeypatch.setattr(R, "GUARD_TAIL_LOSS_BP", 400)    # 4% of 300 pairs = floor 12
    _tail_part(env, OLD_TAIL[13:])                        # 13 lost > floor 12
    before, state = _md5(env["final"]), {}
    assert G.finish_area(1, env["final"], state, TAIL) is False
    _assert_refused(env, before, state)
    _tail_part(env, OLD_TAIL[12:])                        # 12 lost == floor 12
    assert G.finish_area(1, env["final"], state, TAIL) is True
    assert len(_owed_lines(env)) == 1


def test_a_series_never_gets_a_second_kind_of_date(tmp_path):
    """Years only stays years only, months only stays months only. The guard compares with the old file: what was so before is no reason."""
    y, m = lambda k, n: (k, dt.date(n, 12, 31), 1.0), lambda k, n: (k, dt.date(2025, n, 1), 1.0)
    old = _write(str(tmp_path / "o.parquet"), [y("year", 2024), y("year", 2025), m("month", 1), y("both", 2024), m("both", 2)])
    def guard(more):
        return R.row_loss_guard(old, _write(str(tmp_path / "n.parquet"), pq.read_table(old).to_pandas().values.tolist() + more), TAIL)
    ok = guard([y("year", 2026), m("month", 3), m("both", 3), y("new", 2025)])
    assert ok["ok"] and ok["newly_mixed"] == 0
    for more, n in (([m("year", 3)], 1), ([y("month", 2025)], 1), ([m("year", 3), y("month", 2025), y("new", 2025), m("new", 2)], 3)):
        g = guard(more)
        assert not g["ok"] and g["newly_mixed"] == n and "would hold both" in g["reasons"][-1]


def test_the_floor_is_a_fraction_with_no_absolute_term(tmp_path):
    """R1937: the old max(100, 1%) floor was 100 on 165 of 194 areas. 1% of 300 is 3; of 40 it is 0."""
    a = _write(str(tmp_path / "a.parquet"), HISTORY + OLD_TAIL)
    assert R.row_loss_guard(a, a, TAIL)["tail_loss_floor"] == 3
    b = _write(str(tmp_path / "b.parquet"), HISTORY + OLD_TAIL[:40])
    assert R.row_loss_guard(b, b, TAIL)["tail_loss_floor"] == 0


# ------------------------------------------------------------------ R1937: small tails and series
def test_a_small_tail_that_goes_empty_is_refused(env):
    """A tail under 100 pairs that comes back EMPTY. The old floor of 100 passed this."""
    _small_env(env, 20)                                   # 40 tail pairs
    _empty_sweep(env)                                     # the sweep "completed" with nothing
    before, state = _md5(env["final"]), {}
    assert G.finish_area(1, env["final"], state, TAIL) is False
    _assert_refused(env, before, state)
    g = json.load(open(os.path.join(env["refused"], os.listdir(env["refused"])[0], "guard.json")))
    assert any(r.startswith("EMPTY sweep") for r in g["reasons"])


def test_the_empty_sweep_rule_refuses_on_its_own(env, monkeypatch):
    """With the floor at 100% and every series allow-listed, ONLY the empty-sweep rule can refuse."""
    tail = _small_env(env, 20)
    monkeypatch.setattr(R, "GUARD_TAIL_LOSS_BP", 10_000)
    monkeypatch.setattr(R, "GUARD_SERIES_DROP_ALLOW", frozenset(k for k, _d, _v in tail))
    _empty_sweep(env)
    before, state = _md5(env["final"]), {}
    assert G.finish_area(1, env["final"], state, TAIL) is False
    _assert_refused(env, before, state)


def test_one_lost_pair_in_a_small_tail_is_refused(env):
    """40 tail pairs, one withdrawn, every series still present: floor 0, so refused. Old floor: 100."""
    tail = _small_env(env, 20)
    _tail_part(env, tail[1:])
    before, state = _md5(env["final"]), {}
    assert G.finish_area(1, env["final"], state, TAIL) is False
    _assert_refused(env, before, state)


def test_a_small_area_whole_series_drop_is_refused(env):
    """One whole series (3 pairs) vanishes from a 300-pair tail: 3 lost == floor 3, so ONLY the
    per-series rule refuses it (R1936)."""
    _tail_part(env, [r for r in OLD_TAIL if r[0] != "v1:s1:t5"])
    before, state = _md5(env["final"]), {}
    assert G.finish_area(1, env["final"], state, TAIL) is False
    _assert_refused(env, before, state)
    g = json.load(open(os.path.join(env["refused"], os.listdir(env["refused"])[0], "guard.json")))
    assert g["series_dropped"] == 1 and g["series_dropped_eg"] == ["v1:s1:t5"] and g["tail_lost"] == 3


def test_an_allow_listed_series_drop_passes(env, monkeypatch):
    monkeypatch.setattr(R, "GUARD_SERIES_DROP_ALLOW", frozenset({"v1:s1:t5"}))
    _tail_part(env, [r for r in OLD_TAIL if r[0] != "v1:s1:t5"])
    state = {}
    assert G.finish_area(1, env["final"], state, TAIL) is True
    assert _owed_lines(env)[0]["guard"]["series_dropped"] == 0


def test_the_allow_list_is_empty_by_default():
    assert R.GUARD_SERIES_DROP_ALLOW == frozenset()


# ------------------------------------------------------------------ R1937: the refused folder is capped
def test_refused_parts_are_capped_to_the_newest_per_area(tmp_path):
    parts, refused = str(tmp_path / "_refresh"), str(tmp_path / "_refresh_refused")
    t0 = dt.datetime(2026, 11, 18, 0, 0, 0, tzinfo=dt.timezone.utc)
    for i in range(R.REFUSED_KEEP_PER_AREA + 2):
        _write(os.path.join(parts, "area_1", "v1_s1_y2025.parquet"), OLD_TAIL)
        R.quarantine_tail_parts(1, parts, refused, {"ok": False}, when=t0 + dt.timedelta(hours=i))
    kept = sorted(os.listdir(os.path.join(refused, "area_1")))
    want = [(t0 + dt.timedelta(hours=i)).strftime("%Y%m%dT%H%M%SZ")
            for i in range(2, R.REFUSED_KEEP_PER_AREA + 2)]
    assert kept == want, "the newest refusals must be kept and only those"


def test_refused_still_due_lists_only_refusals_after_the_last_refresh(tmp_path):
    out = str(tmp_path)
    root = os.path.join(out, R.REFUSED_SUBDIR)
    for a, stamp in (("1", "20261118T100000Z"), ("2", "20261110T100000Z"), ("3", "20261118T100000Z")):
        os.makedirs(os.path.join(root, "area_" + a, stamp))
    state = {}
    R.mark_refreshed("2", state, when=dt.datetime(2026, 11, 15, 0, 0, 0, tzinfo=dt.timezone.utc))
    R.mark_refreshed("3", state, when=dt.datetime(2026, 11, 1, 0, 0, 0, tzinfo=dt.timezone.utc))
    R.save_state(state, out)
    got = R.refused_still_due(out)
    assert set(got) == {"1", "3"}, "area 2 refreshed after its refusal; 1 never refreshed; 3 refused later"


def test_a_guard_that_cannot_run_refuses(env, monkeypatch):
    _tail_part(env, OLD_TAIL)

    def broken(*a, **k):
        raise OSError("disk full")

    monkeypatch.setattr(R, "row_loss_guard", broken)
    before, state = _md5(env["final"]), {}
    assert G.finish_area(1, env["final"], state, TAIL) is False
    _assert_refused(env, before, state)


def test_the_guard_counts_duplicate_pairs_as_a_multiset(tmp_path):
    k, d = "v1:s1:x", dt.date(2025, 6, 1)
    old = _write(str(tmp_path / "old.parquet"), [(k, d, 1.0), (k, d, 1.0), (k, d, 1.0)])
    new = _write(str(tmp_path / "new.parquet"), [(k, d, 1.0)])
    g = R.row_loss_guard(old, new, TAIL)
    assert g["tail_lost"] == 2 and g["tail_rows_old"] == 3 and g["tail_rows_new"] == 1


# ------------------------------------------------------------------ the owed record
def test_a_failed_owed_record_leaves_the_area_due_and_a_retry_records_it(env, monkeypatch):
    _tail_part(env, OLD_TAIL)
    real = R.note_publish_owed

    def fails(*a, **k):
        raise OSError("disk full")

    monkeypatch.setattr(R, "note_publish_owed", fails)
    state = {}
    assert G.finish_area(1, env["final"], state, TAIL) is False
    assert "1" not in state, "an area whose debt was not recorded must stay due"
    assert _owed_lines(env) == []
    monkeypatch.setattr(R, "note_publish_owed", real)
    _tail_part(env, OLD_TAIL)                             # the next run's sweep
    assert G.finish_area(1, env["final"], state, TAIL) is True
    assert "1" in state and len(_owed_lines(env)) == 1
    assert _owed_lines(env)[0]["md5"] == _md5(env["final"])


def test_owed_until_published_at_that_md5_and_owed_again_after_a_newer_rebuild(tmp_path):
    out = str(tmp_path)
    f = _write(str(tmp_path / "area_7.parquet"), HISTORY)
    g = {"ok": True, "tail_lost": 0}
    r1 = R.note_publish_owed(out, 7, f, g, {"rows_before": 50, "rows_after": 50})
    owed, bad = R.owed_areas(out)
    assert set(owed) == {"7"} and bad == 0
    with open(os.path.join(out, R.PUBLISHED_FILE), "a", encoding="utf-8") as fh:   # the publisher's file
        fh.write(json.dumps({"area": "7", "md5": r1["md5"]}) + "\n")
    assert R.owed_areas(out)[0] == {}
    _write(f, HISTORY + OLD_TAIL)                                                  # a later rebuild
    r2 = R.note_publish_owed(out, 7, f, g, {"rows_before": 50, "rows_after": 350})
    owed, _ = R.owed_areas(out)
    assert set(owed) == {"7"} and owed["7"]["md5"] == r2["md5"] != r1["md5"]


def test_a_torn_line_is_counted_not_hidden(tmp_path):
    out = str(tmp_path)
    f = _write(str(tmp_path / "area_7.parquet"), HISTORY)
    R.note_publish_owed(out, 7, f, {"ok": True}, {})
    with open(os.path.join(out, R.OWED_FILE), "a", encoding="utf-8") as fh:
        fh.write('{"area": "8", "md5": "ab')                                       # crash mid-append
    owed, bad = R.owed_areas(out)
    assert set(owed) == {"7"} and bad == 1


# ------------------------------------------------------------------ what the crawler must not do
def test_the_crawler_holds_no_store_client_and_publishes_nothing():
    """R1936: no upload, no derive, no R2 or store client in the crawler. The publisher is separate."""
    banned = ("r2_util", "boto3", "botocore", "csv_store", "upload_r2", "derive_csv", "updater.blob",
              "from updater import blob", "put_object", "upload_file", "state.db", "StateStore")
    for p in (os.path.join(ROOT, "jobs", "ingest_gus_dbw.py"), os.path.join(ROOT, "jobs", "gus_dbw_refresh.py")):
        code = "\n".join(ln.split("#", 1)[0] for ln in open(p, encoding="utf-8"))   # comments may name them
        hits = [b for b in banned if b in code]
        assert not hits, f"{os.path.basename(p)} reaches a store or publisher: {hits}"


def test_the_candidate_is_never_a_parquet_name_and_startup_sweeps_it():
    assert not G.CANDIDATE_SUFFIX.endswith(".parquet")
    import inspect
    assert "CANDIDATE_SUFFIX" in inspect.getsource(G._run)


# ------------------------------------------------------------------ R1938: NULL series_key
def test_a_vanished_null_key_series_is_refused(tmp_path):
    """`NOT list_contains(list, NULL)` is NULL and an ANTI JOIN USING never matches NULL, so a series
    whose key is NULL used to vanish from the tail uncounted (review R1938)."""
    nulls = [(None, d, 1.0) for d in TAIL_DATES]
    old = _write(str(tmp_path / "old.parquet"), HISTORY + OLD_TAIL + nulls)
    new = _write(str(tmp_path / "new.parquet"), HISTORY + OLD_TAIL)
    g = R.row_loss_guard(old, new, TAIL)
    assert not g["ok"] and g["series_dropped"] == 1 and g["series_dropped_eg"] == ["<NULL series_key>"]
    assert g["tail_lost"] == 3


def test_a_null_key_series_present_on_both_sides_is_neither_dropped_nor_lost(tmp_path):
    """Negative control: NULL keys match as keys, so identical NULL-key rows are no loss."""
    nulls = [(None, d, 1.0) for d in TAIL_DATES]
    old = _write(str(tmp_path / "old.parquet"), HISTORY + [(None, dt.date(2011, 1, 1), 2.0)] + OLD_TAIL + nulls)
    g = R.row_loss_guard(old, old, TAIL)
    assert g["ok"] and g["series_dropped"] == 0 and g["tail_lost"] == 0 and g["pre_lost"] == 0


def test_a_lost_null_date_row_is_refused(tmp_path):
    """A row with a NULL obs_date is in neither `< cut` nor `>= cut`; the rebuild drops it (pc.less is
    NULL there), so it is counted with the rows below the window."""
    old = _write(str(tmp_path / "old.parquet"), HISTORY + [("v1:s1:k1", None, 9.0)] + OLD_TAIL)
    new = _write(str(tmp_path / "new.parquet"), HISTORY + OLD_TAIL)
    g = R.row_loss_guard(old, new, TAIL)
    assert not g["ok"] and g["pre_lost"] == 1


# ------------------------------------------------------------------ R1938: clearing a refusal by count
def _newest_refusal(env, area="1"):
    d = os.path.join(env["out"], R.REFUSED_SUBDIR, f"area_{area}")
    stamp = sorted(os.listdir(d))[-1]
    return stamp, json.load(open(os.path.join(d, stamp, "guard.json"), encoding="utf-8"))


def _clear(env, now=None, **over):
    """Append a clearance tied to the area's newest kept refusal (counts default to what it measured)."""
    stamp, seen = _newest_refusal(env, str(over.get("area", "1")))
    rec = {"area": "1", "max_series_dropped": seen["series_dropped"], "max_tail_lost": seen["tail_lost"],
           "reviewed_refusal": stamp, "by": "reviewer",
           "utc": (now or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds")}
    rec.update(over)
    with open(os.path.join(env["out"], R.CLEARANCE_FILE), "a", encoding="utf-8") as f:
        f.write(json.dumps(rec) + "\n")
    return rec


def _drop_t5(env, extra=()):
    """Drop the whole series t5 (3 pairs) plus the pairs `extra` (OLD_TAIL indices, no whole series)."""
    gone = {OLD_TAIL[i] for i in extra}
    _tail_part(env, [r for r in OLD_TAIL if r[0] != "v1:s1:t5" and r not in gone])


def _refuse(env, extra=()):
    _drop_t5(env, extra)
    before, state = _md5(env["final"]), {}
    assert G.finish_area(1, env["final"], state, TAIL) is False          # refused without a clearance
    return before, state


def _still_refused(env, before, state):
    assert G.finish_area(1, env["final"], state, TAIL) is False
    assert _md5(env["final"]) == before and _owed_lines(env) == [] and "1" not in state


# 10 pairs of series t10..t19 on the first tail date: each series keeps its other two dates
TEN_PAIRS = tuple(range(10, 20))


def test_a_reviewed_count_clearance_passes_the_next_rebuild_once(env):
    before, state = _refuse(env)
    _assert_refused(env, before, state)
    _clear(env)
    _drop_t5(env)
    assert G.finish_area(1, env["final"], state, TAIL) is True
    g = _owed_lines(env)[0]["guard"]
    assert g["series_dropped"] == 1 and g["clearance"]["by"] == "reviewer"
    assert R.guard_clearance(env["out"], 1, state=state) is None, "a used clearance must be spent"


def test_a_clearance_below_the_measured_drop_still_refuses(env):
    before, state = _refuse(env)
    _clear(env, max_series_dropped=0)
    _drop_t5(env)
    _still_refused(env, before, state)


def test_tail_loss_above_max_tail_lost_refuses_with_the_series_drop_cleared(env):
    """series_dropped (1) is within the clearance, the tail loss (13) is not (max_tail_lost 4 > floor 3):
    max_tail_lost alone decides it."""
    before, state = _refuse(env, TEN_PAIRS)
    assert _newest_refusal(env)[1]["tail_lost"] == 13
    _clear(env, max_series_dropped=1, max_tail_lost=4)
    assert R.guard_clearance(env["out"], 1, state=state) is not None
    _drop_t5(env, TEN_PAIRS)
    _still_refused(env, before, state)


def test_tail_loss_within_max_tail_lost_passes(env):
    """Negative control of the test above: the same rebuild with max_tail_lost 13 passes."""
    before, state = _refuse(env, TEN_PAIRS)
    _clear(env, max_series_dropped=1, max_tail_lost=13)
    _drop_t5(env, TEN_PAIRS)
    assert G.finish_area(1, env["final"], state, TAIL) is True
    assert _owed_lines(env)[0]["guard"]["tail_lost"] == 13


def test_a_clearance_never_clears_an_empty_sweep(env):
    _empty_sweep(env)
    before, state = _md5(env["final"]), {}
    assert G.finish_area(1, env["final"], state, TAIL) is False
    _clear(env)                                     # the full measured drop: 100 series, 300 pairs
    assert R.guard_clearance(env["out"], 1, state=state)["max_tail_lost"] == 300
    _empty_sweep(env)
    _still_refused(env, before, state)


def test_expired_other_area_and_malformed_clearances_are_ignored(env):
    before, state = _refuse(env)
    now = dt.datetime.now(dt.timezone.utc)
    _clear(env, now=now - dt.timedelta(days=R.GUARD_CLEARANCE_DAYS + 1))   # expired
    _clear(env, by="")                                                     # nobody reviewed it
    _clear(env, max_series_dropped="1")                                    # not an integer
    _clear(env, max_tail_lost=True)                                        # a bool is not a count
    _clear(env, max_series_dropped=-1)                                     # negative
    with open(os.path.join(env["out"], R.CLEARANCE_FILE), "a", encoding="utf-8") as f:
        f.write('{"area": "1", "max_ser')                                  # torn
    assert R.guard_clearance(env["out"], 1, state=state) is None
    _drop_t5(env)
    _still_refused(env, before, state)


# ---- the tie to the reviewed refusal (round 4): each rejection beside a positive control
def _plant_refusal(d, area, stamp, series_dropped=4, tail_lost=9):
    p = os.path.join(d, R.REFUSED_SUBDIR, f"area_{area}", stamp)
    os.makedirs(p)
    with open(os.path.join(p, "guard.json"), "w", encoding="utf-8") as f:
        json.dump({"ok": False, "series_dropped": series_dropped, "tail_lost": tail_lost}, f)


def _one(d, **over):
    rec = {"area": "1", "max_series_dropped": 4, "max_tail_lost": 9, "reviewed_refusal": "20261118T100000Z",
           "by": "r", "utc": "2026-11-18T11:00:00+00:00"}
    rec.update(over)
    with open(os.path.join(d, R.CLEARANCE_FILE), "w", encoding="utf-8") as f:
        f.write(json.dumps(rec) + "\n")
    return R.guard_clearance(d, 1, now=dt.datetime(2026, 11, 18, 13, tzinfo=dt.timezone.utc), state={})


def test_the_clearance_must_name_a_kept_refusal_of_this_area_within_its_counts(tmp_path):
    d = str(tmp_path)
    _plant_refusal(d, "1", "20261118T100000Z")
    _plant_refusal(d, "2", "20261118T090000Z")
    assert _one(d)["max_series_dropped"] == 4                               # positive control
    assert _one(d, max_series_dropped=3, max_tail_lost=0) is not None       # below measured is fine
    assert _one(d, reviewed_refusal="20261118T080000Z") is None             # no such refusal
    assert _one(d, reviewed_refusal="20261118T090000Z") is None             # another area's refusal
    assert _one(d, area="2") is None                     # a line for area 2, even naming area 1's stamp
    assert _one(d, reviewed_refusal="../area_2/20261118T090000Z") is None   # not a stamp
    assert _one(d, max_series_dropped=5) is None                            # above measured series
    assert _one(d, max_tail_lost=10) is None                                # above measured tail loss
    assert _one(d, utc="2026-11-18T11:00:00") is None                       # naive time
    assert _one(d, utc="2026-11-18T06:00:00-05:00") is not None             # explicit non-UTC offset


def test_a_refusal_whose_guard_could_not_run_cannot_be_cleared(tmp_path):
    d = str(tmp_path)
    p = os.path.join(d, R.REFUSED_SUBDIR, "area_1", "20261118T100000Z")
    os.makedirs(p)
    with open(os.path.join(p, "guard.json"), "w", encoding="utf-8") as f:
        json.dump({"ok": False, "reasons": ["the guard could not run: OSError"]}, f)
    assert _one(d) is None


def test_a_clearance_written_before_the_last_refresh_is_spent(tmp_path):
    d = str(tmp_path)
    _plant_refusal(d, "1", "20261118T100000Z")
    _one(d)
    now = dt.datetime(2026, 11, 18, 13, tzinfo=dt.timezone.utc)
    assert R.guard_clearance(d, 1, now=now, state={"1": {"last_refresh": "2026-11-18T12:00:00+00:00"}}) is None
    assert R.guard_clearance(d, 1, now=now, state={})["max_series_dropped"] == 4


# ------------------------------------------------------------------ round 4: save_state vs a reader
def test_save_state_retries_a_transient_permission_error(tmp_path, monkeypatch):
    real, calls = os.replace, []

    def flaky(a, b):
        calls.append(1)
        if len(calls) <= 2:
            raise PermissionError(5, "Access is denied")
        return real(a, b)
    monkeypatch.setattr(R.os, "replace", flaky)
    monkeypatch.setattr(R, "SAVE_STATE_WAIT_S", 0.0)
    R.save_state({"1": {"last_refresh": "x"}}, str(tmp_path))
    assert len(calls) == 3 and R.load_state(str(tmp_path)) == {"1": {"last_refresh": "x"}}


def test_save_state_gives_up_after_its_bound(tmp_path, monkeypatch):
    calls = []

    def never(a, b):
        calls.append(1)
        raise PermissionError(5, "Access is denied")
    monkeypatch.setattr(R.os, "replace", never)
    monkeypatch.setattr(R, "SAVE_STATE_WAIT_S", 0.0)
    with pytest.raises(PermissionError):
        R.save_state({}, str(tmp_path))
    assert len(calls) == R.SAVE_STATE_TRIES == 5
