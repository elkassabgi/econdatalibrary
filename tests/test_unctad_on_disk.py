"""The assembly on disk of the three unctad giants (2026-12-24): parts, one sorted merge under a memory limit, one replace.
The real module (unctad_tradefoodcatbyproc), the real job, a fake API (tests/_unctad_fake.py), small sets. Planted: a cut
before the replace, a cut between two parts, a doubled part, a lost part, a changed part, a key that is there twice.

Child mode (a planted cut is a hard stop, _die): python tests/test_unctad_on_disk.py ROOT UP KILL"""
import datetime as dt
import glob
import json
import os
import signal
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "tests")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import _unctad_fake as F  # noqa: E402
import jobs.ingest_unctad_ds as j  # noqa: E402
from updater import merge  # noqa: E402
from updater.errors import DefinitiveError  # noqa: E402
from updater.strategies.fetchers import _unctad as U  # noqa: E402

SID, DS = "unctad_tradefoodcatbyproc", "US.TradeFoodCatByProc"
UPDATE = U.make(DS, SID, disk=True)[1]
PART_BYTES = 6000                            # a handful of the fake's chunks: about ten parts a release


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", str(tmp_path / "duck"))
    monkeypatch.setenv("AQUEDUCT_UNCTAD_PARSE_WORKERS", "1")
    clock = F.FakeClock()
    api = F.FakeApi(clock)
    F.install(j, U, str(tmp_path), api, clock, setattr_=monkeypatch.setattr)
    monkeypatch.setattr(j, "PART_TEXT_BYTES", PART_BYTES)
    monkeypatch.setattr(j, "CUT_ROWS", 300)
    monkeypatch.setattr(j, "KEY_STEP", 20)
    orch = type(sys)("updater.orchestrate")
    orch._RUN_DEADLINE_TS = None
    monkeypatch.setitem(sys.modules, "updater.orchestrate", orch)
    store = os.path.join(str(tmp_path), "clean_full", SID, f"{SID}.parquet")
    return type("Env", (), {"api": api, "clock": clock, "orch": orch, "root": str(tmp_path), "store": store})


def _run(env, up):
    env.api.up = up
    env.api.log.clear()
    return UPDATE(None, None)


def _rows(path):
    t = pq.read_table(path)
    return list(zip(t.column("series_key").to_pylist(), [d.isoformat() for d in t.column("obs_date").to_pylist()],
                    t.column("value").to_pylist()))


def _truth(up):
    return sorted((k, d, v) for k, dv in F.truth(up).items() for d, v in dv)


def _tables(up):
    return {j.table_of(k) for k in F.truth(up)}


def _child(root, up, kill):
    return subprocess.run([sys.executable, "-B", os.path.abspath(__file__), root, up, kill], capture_output=True,
                          text=True, timeout=120, cwd=ROOT, env={**os.environ, "ECONDL_DUCKDB_TMP": os.path.join(root, "duck")})


def test_the_store_is_the_release_sorted_and_the_names_are_tables(env, capsys):
    res = _run(env, "base")
    out = capsys.readouterr().out
    assert res.status == "ok", res.error
    assert _rows(env.store) == _truth("base"), "equal rows, sorted by key and date, none twice"
    assert set(res.changed_keys) == set(res.series_cursors) == _tables("base") and len(_tables("base")) == 12
    assert set(res.series_cursors.values()) == {"2009-12-31"} and res.last_obs_date == "2009-12-31"
    assert "key range(s)" in out and " 1 key range(s)" not in out, "the cuts were used"
    assert not os.path.isdir(j.parts_dir(DS)), "the parts go after the merge"
    assert glob.glob(os.path.join(j._spill_dir(DS), "*.csv")), "the chunks stay"


@pytest.mark.parametrize("up", ["rev", "add"])
def test_a_new_release_gives_what_the_plain_update_gives(env, up):
    _run(env, "base")
    assert _run(env, "base").status == "no_change"                 # settles the hand-over mark
    res = _run(env, up)
    assert res.status == "ok" and res.new_vintage.startswith("10010|")
    assert set(res.changed_keys) == _tables(up)
    plain = U.make(DS, "unctad_plain")[1]
    env.api.up = "base"
    assert plain(None, None).status == "ok"
    env.api.up = up
    plain(None, None)
    assert _rows(env.store) == sorted(_rows(env.store.replace(SID, "unctad_plain"))) == _truth(up)


def test_only_the_tables_that_changed_are_named(env, monkeypatch):
    _run(env, "base")
    _run(env, "base")
    real = F.value
    monkeypatch.setattr(F, "value", lambda combo, y, m, rel: real(combo, y, m, {**rel, "rev": False}) + (
        5.0 if tuple(combo[:2]) == ("C2", "E3") and rel["rev"] and y == 2007 else 0.0))
    res = _run(env, "rev")
    assert res.changed_keys == {"C2.E3": "2007-12-31"} and res.status == "ok"


def test_a_cut_before_the_replace_leaves_the_old_store_and_its_parts(env):
    r = _child(env.root, "base", "none")
    assert json.loads(r.stdout.splitlines()[-1])["status"] == "ok", r.stdout + r.stderr
    before = open(env.store, "rb").read()
    r = _child(env.root, "rev", "publish")
    assert r.returncode and r.stdout.splitlines()[-1].startswith("PLANTED"), r.stdout + r.stderr
    assert open(env.store, "rb").read() == before, "the old store, byte for byte"
    assert U._proved_release(env.store)["token"].startswith("10009|")
    n = len(glob.glob(os.path.join(j.parts_dir(DS), "*.parquet")))
    r = _child(env.root, "rev", "none")
    assert f"{n} part(s) of this release, {n} there from an earlier pass" in r.stdout and n > 3, r.stdout
    assert json.loads(r.stdout.splitlines()[-1])["status"] == "ok" and _rows(env.store) == _truth("rev")
    assert not [f for f in os.listdir(os.path.dirname(env.store)) if f.endswith(".tmp")]


def test_parts_that_a_cut_left_after_the_record_are_removed(env):
    assert _run(env, "base").status == "ok"
    os.makedirs(j.parts_dir(DS))
    open(os.path.join(j.parts_dir(DS), "M0100_00000.parquet"), "wb").close()
    assert _run(env, "base").status == "no_change" and not os.path.exists(j.parts_dir(DS))


def test_a_cut_between_two_parts_keeps_the_parts_that_are_made(env):
    r = _child(env.root, "base", "part:3")
    assert r.returncode and r.stdout.splitlines()[-1].startswith("PLANTED"), r.stdout + r.stderr
    assert not os.path.exists(env.store)
    r = _child(env.root, "base", "none")
    assert "3 there from an earlier pass" in r.stdout and _rows(env.store) == _truth("base"), r.stdout + r.stderr


@pytest.mark.parametrize("fault, says", [("doubled", "is not a part of this release"), ("lost", "is lost"),
                                         ("changed", "is not the file that was written"),
                                         ("swapped", "is not the file that was written")])
def test_a_wrong_part_stops_the_pass_before_the_merge(env, monkeypatch, fault, says):
    _run(env, "base")
    before = open(env.store, "rb").read()
    real = j._make_parts

    def then_break(folder, *a):
        real(folder, *a)
        p = sorted(glob.glob(os.path.join(folder, "*.parquet")))
        if fault == "doubled":
            open(p[0].replace("_00000", "_90000"), "wb").write(open(p[0], "rb").read())
        elif fault == "lost":
            os.remove(p[1])
        elif fault == "changed":
            t = pq.read_table(p[1])
            pq.write_table(t.slice(1), p[1], compression="zstd")
        else:                                                       # one part in the place of another: a doubled part
            open(p[1], "wb").write(open(p[0], "rb").read())
    monkeypatch.setattr(j, "_make_parts", then_break)
    monkeypatch.setattr(merge, "merge_and_write_bounded", lambda *a, **k: pytest.fail("the merge was reached"))
    with pytest.raises(Exception) as e:
        res = _run(env, "rev")
        raise RuntimeError(res.error)
    assert says in str(e.value), e.value
    assert open(env.store, "rb").read() == before and U._proved_release(env.store)["token"].startswith("10009|")
    monkeypatch.undo()


def test_the_next_pass_repairs_a_lost_part(env, monkeypatch):
    real, n = j.check_parts, [0]

    def lose_once(folder, specs):
        n[0] += 1
        if n[0] == 1:
            os.remove(os.path.join(folder, specs[2]["name"] + ".parquet"))
        return real(folder, specs)
    monkeypatch.setattr(j, "check_parts", lose_once)
    try:
        assert _run(env, "base").status not in ("ok", "no_change")
    except Exception as e:                                         # noqa: BLE001 - finalize may raise it
        assert "is lost" in str(e)
    assert not os.path.exists(env.store)
    assert _run(env, "base").status == "ok" and _rows(env.store) == _truth("base") and env.api.leaves() == []


def test_the_parse_stops_between_two_parts_and_later_passes_finish(env):
    env.api.up = "base"
    real = j.write_part

    def slow(folder, spec):
        env.clock.t += 600.0
        return real(folder, spec)
    j.write_part = slow
    try:
        seen = []
        for _ in range(12):
            env.orch._RUN_DEADLINE_TS = env.clock.time() + 95 * 60            # 60 min are kept for the merge
            res = UPDATE(None, None)
            seen.append(res.status)
            if res.status == "ok":
                break
            assert res.window_stop == "progress" and not os.path.exists(env.store)
    finally:
        j.write_part = real
    assert seen[-1] == "ok" and 2 <= len(seen) <= 6, seen
    assert _rows(env.store) == _truth("base")


def test_children_write_the_same_parts(env, monkeypatch):
    monkeypatch.setenv("AQUEDUCT_UNCTAD_PARSE_WORKERS", "2")
    assert _run(env, "base").status == "ok" and _rows(env.store) == _truth("base")


# ------------------------------------------------------------------------------------------------- the merge itself

def _part(path, rows):
    pq.write_table(pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                             "obs_date": pa.array([dt.date(r[1], 12, 31) for r in rows], pa.date32()),
                             "value": pa.array([float(r[2]) for r in rows], pa.float64())}), path)
    return str(path)


def _merge(store, files, **kw):
    return merge.merge_and_write_bounded(str(store), new_path=files, dedup_keys=["series_key", "obs_date"], **kw)


def test_many_files_and_cuts_give_the_file_of_one_sort(tmp_path, monkeypatch):
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", str(tmp_path / "d"))
    old = [(f"{a}.{b}.M1", y, 1) for a in "CABD" for b in "yx" for y in (2002, 2001)]
    new = [(f"{a}.{b}.M1", y, 1 if a != "B" else 2) for a in "DBEA" for b in "xy" for y in (2003, 2002)]
    out = []
    for i, cuts in enumerate((None, ["B"], ["A.y", "B.x.M1", "C", "Z"])):
        store = tmp_path / f"s{i}.parquet"
        _part(store, old)
        parts = [_part(tmp_path / f"p{i}_{k}.parquet", new[k::3]) for k in range(3)]
        n, last, changed = _merge(store, parts, key_cuts=cuts, report_changed_keys=True, fold_key=j.table_of, batch_rows=3)
        out.append(_rows(store))
        assert n == len(out[-1]) and last == "2003-12-31"
        assert set(changed) == {f"{a}.{b}" for a in "ABDE" for b in "xy"} and set(changed.values()) == {"2003-12-31"}
    want = {(k, y): v for k, y, v in old} | {(k, y): v for k, y, v in new}
    assert out[0] == out[1] == out[2] == sorted((k, f"{y}-12-31", float(v)) for (k, y), v in want.items())


def test_rows_with_an_empty_key_or_date_stay_with_cuts(tmp_path, monkeypatch):
    """An empty key belongs to the last key range. It must come out once, stored or new, as without cuts."""
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", str(tmp_path / "d"))

    def day(y):
        return dt.date(y, 12, 31) if y else None

    def put(path, rows):
        pq.write_table(pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                                 "obs_date": pa.array([day(r[1]) for r in rows], pa.date32()),
                                 "value": pa.array([float(r[2]) for r in rows], pa.float64())}), path)
        return str(path)
    out = []
    for i, cuts in enumerate((None, ["B"], ["A", "B", "Z"])):
        store = put(tmp_path / f"s{i}.parquet", [("A", 2001, 1), ("B", None, 1), (None, 2001, 1), (None, None, 1)])
        new = [put(tmp_path / f"p{i}.parquet", [("A", None, 2), (None, 2001, 2), (None, 2002, 2)]),
               put(tmp_path / f"q{i}.parquet", [("C", 2002, 2), (None, None, 2)])]
        _merge(store, new, key_cuts=cuts)
        out.append([(r["series_key"], r["obs_date"], r["value"]) for r in pq.read_table(store).to_pylist()])
    assert out[0] == out[1] == out[2] == [
        ("A", day(2001), 1.0), ("A", None, 2.0), ("B", None, 1.0), ("C", day(2002), 2.0),
        (None, day(2001), 2.0), (None, day(2002), 2.0), (None, None, 2.0)]


def test_a_key_twice_in_the_new_files_is_refused(tmp_path, monkeypatch):
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", str(tmp_path / "d"))
    store = _part(tmp_path / "s.parquet", [("A.x", 2001, 1), ("B.x", 2001, 1)])
    before = open(store, "rb").read()
    p1 = _part(tmp_path / "p1.parquet", [("A.x", 2001, 5), ("A.x", 2002, 5)])
    p2 = _part(tmp_path / "p2.parquet", [("A.x", 2002, 5)])
    with pytest.raises(DefinitiveError, match="1 new row.s. repeat a key .*A.x"):
        _merge(store, [p1, p2])
    with pytest.raises(ValueError, match="names a file twice"):
        _merge(store, [p2, p2])
    with pytest.raises(ValueError, match="sorted"):
        _merge(store, [p2], key_cuts=["B", "A"])
    assert open(store, "rb").read() == before
    assert not [f for f in os.listdir(tmp_path) if f.endswith(".tmp")]


def test_rows_that_are_not_read_back_are_refused(tmp_path, monkeypatch):
    """A planted hole between two key ranges (the lower bound is moved): the count of the rows read finds it."""
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", str(tmp_path / "d"))
    store = _part(tmp_path / "s.parquet", [(f"{c}.x", 2001, 1) for c in "ABCDEFGH"] * 1)
    before = open(store, "rb").read()
    new = _part(tmp_path / "p.parquet", [("A.x", 2002, 1)])
    import duckdb
    real = duckdb.connect

    class Con:
        def __init__(self):
            self.c = real()

        def execute(self, q, *a):
            return self.c.execute(q.replace(">= 'C'", ">= 'C.y'"), *a)

        def __getattr__(self, n):
            return getattr(self.c, n)
    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: Con())
    with pytest.raises(DefinitiveError, match="8 rows were read, 8 stored . 1 new"):
        _merge(store, [new], key_cuts=["C"])
    assert open(store, "rb").read() == before


def test_the_giants_merge_is_called_with_a_memory_limit(env, monkeypatch):
    seen, real = {}, merge.merge_and_write_bounded

    def spy(*a, **k):
        seen.update(k)
        return real(*a, **k)
    monkeypatch.setattr(merge, "merge_and_write_bounded", spy)
    monkeypatch.setattr(j, "pull_rows", lambda *a, **k: pytest.fail("all rows in memory"))
    assert _run(env, "base").status == "ok"
    assert seen["memory_limit"] == U.DISK_MEMORY == "8GB" and len(seen["key_cuts"]) >= 2


def test_out_of_memory_in_a_later_range_leaves_the_old_store_and_the_next_pass_goes_on(env, monkeypatch):
    import duckdb
    assert _run(env, "base").status == "ok"
    before, home = open(env.store, "rb").read(), os.path.dirname(env.store)
    real, asked = duckdb.connect, []

    class Con:
        def __init__(self):
            self.c = real()

        def execute(self, q, *a):
            if "ORDER BY" in q:
                asked.append(q)
                if len(asked) == 3:
                    raise duckdb.OutOfMemoryException("PLANTED could not allocate block")
            return self.c.execute(q, *a)

        def __getattr__(self, n):
            return getattr(self.c, n)
    with monkeypatch.context() as m:
        m.setattr(duckdb, "connect", lambda *a, **k: Con())
        try:
            said = _run(env, "rev").error
        except DefinitiveError as e:
            said = str(e)
    assert "PLANTED" in said and len(asked) == 3, said
    assert open(env.store, "rb").read() == before, "the old store, byte for byte"
    assert U._proved_release(env.store)["token"].startswith("10009|")
    assert not [f for f in os.listdir(home) if f.endswith(".tmp")]
    assert not [f for _d, _s, fs in os.walk(os.path.join(env.root, "duck")) for f in fs], "the spill is removed"
    assert U._load_owed(home, DS, SID).get("form") != U._MERGING
    made = {f: os.stat(f).st_mtime_ns for f in glob.glob(os.path.join(j.parts_dir(DS), "*.parquet"))}
    assert len(made) > 3
    write, again = j.write_part, []
    monkeypatch.setattr(j, "write_part", lambda *a: again.append(a) or write(*a))
    assert _run(env, "rev").status == "ok" and not again, "the next pass takes the parts that are there"
    assert _rows(env.store) == _truth("rev")


def test_the_cuts_count_stored_rows_and_cut_a_large_table(monkeypatch):
    monkeypatch.setattr(j, "CUT_ROWS", 100)
    new = [(f"A.x.{i:03d}", 10) for i in range(40)]                      # 400 rows of ONE table
    assert j.key_cuts(new) == ["A.x.010", "A.x.020", "A.x.030"]
    assert j.key_cuts(new + new) == [f"A.x.{i:03d}" for i in range(5, 40, 5)], "as many stored rows: half as many keys"
    # parts with the same keys: a key is one place, never cut in two and never a cut twice
    assert j.key_cuts(sorted(new * 3) + [("A.x.000", 500)]) == [f"A.x.{i:03d}" for i in (1, *range(4, 40, 3))]
    assert j.key_cuts([]) == []


def test_no_range_can_reach_the_size_that_ran_out_of_memory():
    """MEASURED 2026-12-24: 100 million rows in one sort fail at 8 GB, 50 million pass with 4.4 GB of memory. The size of the
    largest release: 2.3 billion rows stored and new, in 1,530 parts. Rows are placed at random keys, a third of them in
    one table; the real rows of each range are counted, not the estimate."""
    import bisect
    import random
    rng, parts, rows, per = random.Random(5), 1530, 1_500_000, 20        # one key stands for 20 KEY_STEPs of a part
    here, points = [], []
    for _ in range(parts):
        keys = sorted((0.0 if rng.random() < 0.33 else 1.0) + rng.random() * 0.9 for _ in range(rows // j.KEY_STEP // per))
        here += keys
        points += [(f"{k:.12f}", j.KEY_STEP * per) for k in keys]
    here.sort()
    stored = rng.sample(here, len(here) // 4)                            # fewer than the program draws: more error
    cuts = [float(c) for c in j.key_cuts(points + [(f"{k:.12f}", j.KEY_STEP * per * 4) for k in stored])]
    at = [0, *(bisect.bisect_left(here, c) for c in cuts), len(here)]
    most = max(b - a for a, b in zip(at, at[1:])) * j.KEY_STEP * per * 2
    slack = parts * j.KEY_STEP                                           # the rows between two noted keys of each part
    assert len(cuts) > 100 and most + slack < 55_000_000 and j.CUT_ROWS == 40_000_000, (len(cuts), most, slack)
    assert U.DISK_MEMORY == "8GB"


@pytest.mark.parametrize("order", ["by year", "by key"])
def test_the_ranges_count_the_rows_of_a_store_in_any_order(tmp_path, monkeypatch, order):
    """Review U5: the real stores are in the order of the download. Taken at the first keys of the row groups, all stored
    rows would lie in the first ranges. Here most stored rows are of keys that the new release has few of."""
    monkeypatch.setattr(j, "CUT_ROWS", 4000)
    monkeypatch.setattr(j, "KEY_STEP", 8)
    keys = [f"A.x.{i:03d}" for i in range(400)]
    rows = [(k, y) for y in range(1980, 2010) for i, k in enumerate(keys) if i >= 300 or y > 2007]
    rows = rows if order == "by year" else sorted(rows)
    store = tmp_path / "s.parquet"
    pq.write_table(pa.table({"series_key": [k for k, _y in rows], "obs_date": [dt.date(y, 12, 31) for _k, y in rows],
                             "value": [1.0] * len(rows)}), store, row_group_size=50)
    pts = U._store_points(str(store), j.KEY_STEP)
    assert abs(sum(n for _k, n in pts) - len(rows)) < 0.25 * len(rows)
    new = [(k, 8) for k in keys]
    cuts = j.key_cuts(new + pts)
    at = ["", *cuts, "~"]
    most = max(sum(8 for k in keys if a <= k < b) + sum(1 for k, _y in rows if a <= k < b) for a, b in zip(at, at[1:]))
    assert cuts and most < 1.35 * 4000, (cuts, most)
    assert cuts[0] >= "A.x.300", "the ranges are small where the stored rows are"


def test_a_store_that_cannot_be_counted_is_not_merged(env, monkeypatch):
    assert _run(env, "base").status == "ok"
    before = open(env.store, "rb").read()
    monkeypatch.setattr(U, "_store_points", lambda *a: 1 / 0)
    res = _run(env, "rev")
    assert "could not be counted" in (res.error or "") and res.status != "ok", res
    assert open(env.store, "rb").read() == before and glob.glob(os.path.join(j.parts_dir(DS), "*.parquet"))

    def alarm(*a):
        raise RuntimeError("Query interrupted")
    monkeypatch.setattr(U, "_store_points", alarm)
    with pytest.raises(RuntimeError, match="interrupted"):               # the alarm ends the unit, it is no fault of the store
        _run(env, "rev")
    assert open(env.store, "rb").read() == before


def _die():
    """A hard stop. Not os._exit: on Windows it can end with an access violation while DuckDB's threads live."""
    os.kill(os.getpid(), getattr(signal, "SIGKILL", signal.SIGTERM))


if __name__ == "__main__":
    root, up, kill = sys.argv[1:4]
    os.environ.pop("AQUEDUCT_BACKEND", None)
    os.environ["AQUEDUCT_UNCTAD_PARSE_WORKERS"] = "1"
    clk = F.FakeClock()
    F.install(j, U, root, F.FakeApi(clk, up=up), clk)
    j.PART_TEXT_BYTES, j.CUT_ROWS, j.KEY_STEP = PART_BYTES, 300, 20
    if kill == "publish":
        replace = os.replace

        def _r(src, dst, *a, **k):
            if str(dst).endswith(f"{SID}.parquet"):
                print("PLANTED cut before the replace of the store", flush=True)
                _die()
            return replace(src, dst, *a, **k)
        os.replace = _r
    elif kill.startswith("part:"):
        write, n = j.write_part, [0]

        def _w(*a):
            if n[0] == int(kill.split(":")[1]):
                print("PLANTED cut between two parts", flush=True)
                _die()
            n[0] += 1
            return write(*a)
        j.write_part = _w
    got = UPDATE(None, None)
    print(json.dumps({"status": got.status, "error": got.error}))
