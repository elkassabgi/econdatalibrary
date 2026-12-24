"""eia, fed_board, ilostat, noaa and efw: a part whose pass died, or lost its CSV step, still gets its CSVs.

The passes are real run_once passes over a store in tmp_path. Replaced are the publisher, the catalogue lookup and the
CSV upload. A new cloud runner is one where no store file is the stored one (test_csv_pending.py tests that check)."""
import datetime as dt
import json
import os
import sqlite3
import sys
import types
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from updater import config, derive, health, orchestrate, writer_lock  # noqa: E402
from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.state import StateStore  # noqa: E402
from updater.strategies.fetchers import _csv_pending  # noqa: E402


class _Rig:
    source = None

    def __init__(self, tmp_path, monkeypatch):
        self.mp, self.tmp = monkeypatch, tmp_path
        self.dir = str(tmp_path / "data" / "clean_full" / self.source)
        self.state = StateStore(str(tmp_path / "data" / "_aqueduct" / "state.db"))
        self.published, self.down, self.made, self.csv_fails = {}, [], [], None

        def put(ids, _blob, **_k):
            if self.csv_fails:
                raise self.csv_fails
            self.made += ids
            return {"put": len(ids), "put_ids": list(ids), "failed": []}
        monkeypatch.setattr(derive, "derive_and_put", put)
        monkeypatch.setattr(orchestrate, "_map_changed", lambda s, ks, merge_measured: ([f"{s}:{k}" for k in ks], []))
        self.wire()

    def path(self, part):
        return os.path.join(self.dir, f"{part}.parquet")

    def run(self):
        """One pass: (status, downloads, CSV ids made)."""
        self.down, self.made = [], []
        [(_key, status)] = orchestrate.run_once(sources=[self.source], force=True, store=self.state, blob=object())
        return status, self.down, sorted(self.made)

    def dies(self):
        """A pass that stores its parts and is killed before its CSV step. Returns its downloads."""
        self.down = []
        self.mod.update(None, None)
        return self.down

    def another_runner(self):
        self.mp.setattr(_csv_pending, "not_the_stored_file", lambda p: "planted: not here")

    def file(self, name):
        p = os.path.join(self.dir, name)
        if not os.path.exists(p):
            return {}
        with open(p, encoding="utf-8") as f:
            return json.load(f)

    def pending(self):
        return sorted((self.file(_csv_pending.FILE) or {"datasets": {}})["datasets"])


def _rig(cls, tmp_path, monkeypatch):
    for k in [k for k in os.environ if k.startswith(("AQUEDUCT_", "ECONDL_", "GITHUB_ACTIONS"))]:
        monkeypatch.delenv(k)
    monkeypatch.setattr(orchestrate, "_RUN_DEADLINE_TS", orchestrate._RUN_DEADLINE_TS)       # run_once sets it
    state = tmp_path / "data" / "_aqueduct"
    os.makedirs(state)
    os.makedirs(tmp_path / "data" / "clean_full" / cls.source)
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path / "data" / "clean_full"))
    monkeypatch.setattr(config, "STATE_DIR", str(state))
    monkeypatch.setattr(config, "STATE_DB", str(state / "state.db"))
    r = cls(tmp_path, monkeypatch)
    yield r
    r.state.close()


def _write(path, col, keys):
    """The series `keys`, each with two yearly points."""
    pq.write_table(pa.table({col: [k for k in keys for _ in range(2)],
                             "obs_date": pa.array([dt.date(2020 + i, 1, 1) for _ in keys for i in range(2)]),
                             "value": [1.0] * (2 * len(keys))}), path)


# ---- eia ---------------------------------------------------------------------------------------------------------
class _Eia(_Rig):
    """published: {dataset: (stamp, series; none: the zip holds no row)}. The series are {id: value or [(year, value)]},
    or a list of ids, whose value is then the stamp: a new stamp revises them all and adds no date."""
    source = "eia"

    def wire(self):
        from updater.strategies.fetchers import eia
        self.mod, ig = eia, eia.ig
        self.mp.setattr(writer_lock, "LOCK_DIR", str(self.tmp / "logs"))
        self.mp.setattr(ig, "RAW", str(self.tmp / "raw"))
        self.mp.setattr(ig, "META", os.path.join(self.dir, "_meta"))
        self.mp.setattr(ig, "OUT", self.dir)
        self.mp.setattr(ig, "fetch_manifest", lambda: {
            k: {"last_updated": s, "accessURL": k} for k, (s, _v) in self.published.items()})
        self.mp.setattr(ig, "download", lambda url, dest: self.down.append(url) or True)

        self.real_write = ig.write_dataset

        def write_dataset(key, _zip, probe=False, before_replace=None):
            stamp, series = self.published[key]
            series = series if isinstance(series, dict) else dict.fromkeys(series, float(stamp))
            rows = [(k, y, v) for k, vs in series.items()
                    for y, v in (vs if isinstance(vs, list) else [(2020, vs), (2021, vs)])]
            if rows:
                new = self.path(key) + ".new"
                self.write(new, rows)
                if before_replace:
                    before_replace(new)
                os.replace(new, self.path(key))
            return {"n_obs": len(rows), "n_series": len(series), "n_categories": 0, "start": None, "end": None,
                    "bad_date": 0, "bad_val": 0, "freqs": {}}
        self.mp.setattr(ig, "write_dataset", write_dataset)
        self.mp.setattr(orchestrate, "_catalogue_ro", self.catalogue)
        self.published = {"A": ("1", ["A.x", "A.y"]), "B": ("1", ["B.x"])}
        self.ids = ["A.x", "A.y", "B.x"]

    @staticmethod
    def write(path, rows):
        """rows: (series, year, value)"""
        pq.write_table(pa.table({
            "series_id": [k for k, _y, _v in rows], "obs_date": pa.array([dt.date(y, 1, 1) for _k, y, _v in rows]),
            "value": [float(v) for _k, _y, v in rows], "period": [str(y) for _k, y, _v in rows],
            "freq": pa.array([None] * len(rows), pa.string())}), path)

    def stamps(self):
        """The finished stamps; each one that the code itself noted has its CSV_DONE entry."""
        s = self.file("_manifest_updated.json")
        assert s.pop(self.mod.CSV_DONE, {}) == s
        return s

    def catalogue(self):
        con = sqlite3.connect(":memory:")
        con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT)")
        con.executemany("INSERT INTO series VALUES (?, 'eia')", [(f"eia:{i}",) for i in self.ids])
        con.execute("INSERT INTO series VALUES ('eia_other:A', 'eia_other')")
        return con

    def debts(self):
        return [r["source_id"] for r in self.state.full_rederives_owed()]


@pytest.fixture
def eia(tmp_path, monkeypatch):
    yield from _rig(_Eia, tmp_path, monkeypatch)


def test_eia_a_quiet_pass_settles_the_stamps(eia):
    assert eia.run() == ("ok", ["A", "B"], ["eia:A.x", "eia:A.y", "eia:B.x"])
    assert eia.stamps() == {}
    assert eia.run() == ("no_change", [], [])
    assert eia.stamps() == {"A": "1", "B": "1"} and eia.pending() == []
    assert eia.run() == ("no_change", [], [])


def test_eia_a_killed_pass_is_reported_from_the_file(eia):
    eia.run()
    eia.published["A"] = ("2", ["A.x", "A.y"])
    assert eia.dies() == ["A"]
    assert eia.mod.current_vintage(None) is None
    assert eia.run() == ("ok", [], ["eia:A.x", "eia:A.y"])
    assert eia.mod.current_vintage(None)
    assert eia.run() == ("no_change", [], [])
    assert eia.stamps()["A"] == "2"


def test_eia_a_pass_killed_in_the_middle_does_not_download_its_first_part_again(eia, monkeypatch):
    def download(url, dest):
        if url == "B":
            raise KeyboardInterrupt
        return True
    with monkeypatch.context() as m:
        m.setattr(eia.mod.ig, "download", download)
        with pytest.raises(KeyboardInterrupt):
            eia.mod.update(None, None)
    assert eia.run() == ("ok", ["B"], ["eia:A.x", "eia:A.y", "eia:B.x"])


def test_eia_a_file_that_is_not_the_stored_one_is_downloaded_again(eia):
    eia.dies()
    eia.another_runner()
    assert eia.run() == ("ok", ["A", "B"], ["eia:A.x", "eia:A.y", "eia:B.x"])


def test_eia_a_broken_replacement_of_an_owed_part_leaves_its_report(eia, monkeypatch):
    """The stored file is untouched after a break, and its CSVs are still owed."""
    eia.dies()
    eia.published["A"] = ("2", ["A.x", "A.y"])

    def broken(_key, _zip, before_replace=None):
        raise OSError("planted")
    with monkeypatch.context() as m:
        m.setattr(eia.mod.ig, "write_dataset", broken)
        assert eia.run() == ("partial", ["A"], ["eia:A.x", "eia:A.y", "eia:B.x"])
    assert eia.run() == ("ok", ["A"], ["eia:A.x", "eia:A.y"])


def test_eia_a_list_cut_at_the_cap_stays_a_debt(eia, monkeypatch):
    monkeypatch.setattr(eia.mod, "CURSOR_CAP", 3)
    assert eia.run()[0] == "ok" and eia.debts() == [], "a list as long as the cap is complete"
    eia.published["A"] = ("2", ["A.x", "A.y"])
    monkeypatch.setattr(eia.mod, "CURSOR_CAP", 1)
    eia.dies()
    assert eia.run()[2] == ["eia:A.x"] and eia.debts() == ["eia"]


def test_eia_an_id_that_has_no_row_any_more_is_not_derived(eia, capsys):
    """There is nothing to make its CSV from, so it would only fail again in each pass."""
    eia.run()
    eia.run()
    eia.published["A"] = ("2", {"A.x": [(2020, 1.0), (2021, 5.0)]})                       # A.y is gone
    assert eia.run() == ("ok", ["A"], ["eia:A.x"])
    assert "1 catalogue ids have no row any more" in capsys.readouterr().out


def test_eia_the_series_are_matched_with_the_catalogue_before_the_cut(eia, monkeypatch):
    """Seven series, three ids: a cut of the series would lose B.t. A.x.D is an id of its own and is also in table A.x."""
    monkeypatch.setattr(eia.mod, "CURSOR_CAP", 3)
    eia.ids = ["A.x", "A.x.D", "B.t", "B.never"]
    eia.published = {"A": ("1", ["A.x.D", "A.x.M", "A.x.W", "A.xx.D", "A.z.M"]), "B": ("1", ["B.t.1.M", "B.t.2.M"])}
    res = eia.mod.update(None, None)
    assert sorted(res.series_cursors) == ["A.x", "A.x.D", "B.t"] and res.changed_keys == res.series_cursors
    assert not res.cursor_cap_hit and "2 changed series have no catalogue id" in res.error
    assert eia.run() == ("ok", [], ["eia:A.x", "eia:A.x.D", "eia:B.t"]) and eia.debts() == []


def test_eia_a_deferral_with_series_outside_the_catalogue_is_still_a_clean_deferral(eia, monkeypatch):
    """health reads such a pass as ROTATING only when every other segment of its note is a known non-failure."""
    class OnePart:
        def __init__(self, **_k):
            self.asked = 0

        def spent(self):
            self.asked += 1
            return self.asked > 1
    monkeypatch.setattr(eia.mod, "Deadline", OnePart)
    eia.ids = ["A.x"]
    res = eia.mod.update(None, None)
    assert res.status == "partial" and "1 changed series have no catalogue id" in res.error
    assert health._is_clean_deferral_note(res.error), res.error


def test_eia_a_dataset_without_a_catalogue_id_is_no_debt(eia):
    eia.ids = ["B.x"]
    eia.published = {"A": ("1", ["A.x", "A.y"])}
    assert eia.run() == ("ok", ["A"], []) and eia.debts() == []
    assert eia.run() == ("no_change", [], []) and eia.stamps() == {"A": "1"}


@pytest.mark.parametrize("fault", ["no series read", "no eia id"])
def test_eia_an_unknown_list_is_a_debt(eia, monkeypatch, fault):
    if fault == "no eia id":
        eia.ids = []
    else:
        monkeypatch.setattr(eia.mod, "cursors_from_parquet", lambda p, **k: {})
    eia.run()
    assert eia.debts() == ["eia"]


def test_eia_without_a_readable_catalogue_the_datasets_stay_pending(eia, monkeypatch):
    def locked():
        raise sqlite3.OperationalError("planted")
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_catalogue_ro", locked)
        assert eia.run()[2] == [] and eia.pending() == ["A", "B"]
    assert eia.run() == ("ok", [], ["eia:A.x", "eia:A.y", "eia:B.x"])


def test_eia_a_broken_dataset_does_not_take_the_csvs_of_the_others(eia):
    eia.published["B"] = ("1", [])
    assert eia.run() == ("partial", ["A", "B"], ["eia:A.x", "eia:A.y"])
    with pytest.raises(DefinitiveError, match="0 rows"):                 # nothing pending any more: it is raised
        eia.mod.update(None, None)


def _eia_settled(eia, series, ids=None):
    """Dataset A is stored with these series, and its CSV step is finished."""
    eia.published = {"A": ("1", series)}
    eia.ids = ids or list(series)
    eia.run()
    assert eia.run() == ("no_change", [], []) and eia.stamps() == {"A": "1"}


def test_eia_only_the_series_with_a_changed_value_are_reported(eia):
    """The dates stay the same. The value of A.y at its FIRST date is revised."""
    _eia_settled(eia, {"A.x": 1, "A.y": [(2020, 1), (2021, 1)]})
    eia.published["A"] = ("2", {"A.x": 1, "A.y": [(2020, 7), (2021, 1)]})
    assert eia.run() == ("ok", ["A"], ["eia:A.y"]) and eia.debts() == []
    assert eia.run() == ("no_change", [], []) and eia.stamps() == {"A": "2"}
    eia.published["A"] = ("3", eia.published["A"][1])
    assert eia.run() == ("ok", ["A"], []) and eia.debts() == [], "a new stamp on the same values owes no CSV"
    assert sorted(os.listdir(eia.dir)) == ["A.parquet", "_csv_pending.json", "_manifest_updated.json", "_meta"]


def test_eia_a_large_dataset_with_few_changes_is_no_debt(eia, monkeypatch):
    monkeypatch.setattr(eia.mod, "CURSOR_CAP", 1)
    eia.published = {"A": ("1", {"A.x": 1, "A.y": 1})}
    eia.ids = ["A.x", "A.y"]
    eia.run()
    assert eia.debts() == ["eia"], "the first pass does not know which CSVs are old"
    eia.state.clear_full_rederive_owed("eia")
    eia.published["A"] = ("2", {"A.x": 1, "A.y": 2})
    assert eia.run() == ("ok", ["A"], ["eia:A.y"]) and eia.debts() == []


def test_eia_a_removed_series_changes_the_table_that_held_it(eia, capsys):
    """A.t loses a member; A.gone has no row left, so no CSV can be made for it. The date is the newest of the table."""
    _eia_settled(eia, {"A.t.1": 1, "A.t.2": [(2010, 1)], "A.gone": 1, "A.x": 1}, ["A.t", "A.gone", "A.x"])
    eia.published["A"] = ("2", {"A.t.1": 1, "A.x": 1})
    res = eia.mod.update(None, None)
    assert res.changed_keys == {"A.t": "2021-01-01"} and "catalogue id" not in (res.error or "")
    assert "1 catalogue ids have no row any more" in capsys.readouterr().out


def test_eia_an_owed_id_that_has_no_row_in_the_next_file_is_still_reported(eia):
    """A pass changed A.y and was killed before its CSV step; the next file has no A.y. Its CSV is still owed, with the old
    date: the derive then fails by name. Nobody would know if the id were left out."""
    _eia_settled(eia, {"A.x": 1, "A.y": 1}, ["A.x", "A.y"])
    eia.published["A"] = ("2", {"A.x": 1, "A.y": 2})
    assert eia.mod.update(None, None).changed_keys == {"A.y": "2021-01-01"}
    eia.published["A"] = ("3", {"A.x": 1})
    assert eia.mod.update(None, None).changed_keys == {"A.y": "2021-01-01"}


def test_eia_the_date_of_a_table_is_that_of_its_newest_series(eia):
    _eia_settled(eia, {"A.t.1": 1, "A.t.2": [(2010, 1)]}, ["A.t"])
    eia.published["A"] = ("2", {"A.t.1": 1, "A.t.2": [(2010, 5)]})
    assert eia.mod.update(None, None).changed_keys == {"A.t": "2021-01-01"}


def test_eia_a_stamp_of_before_the_comparison_does_not_count_as_finished(eia):
    """Its CSVs can be older than its file: the stamp was noted when the file was published."""
    _eia_settled(eia, {"A.x": 1, "A.y": 1})
    with open(os.path.join(eia.dir, "_manifest_updated.json"), "w", encoding="utf-8") as f:
        json.dump({"A": "1"}, f)
    eia.published["A"] = ("2", {"A.x": 1, "A.y": 2})
    assert eia.run() == ("ok", ["A"], ["eia:A.x", "eia:A.y"])


def test_eia_a_pass_killed_after_the_publish_is_not_called_unchanged(eia, monkeypatch):
    """The stored file is the new one and nothing says so. Compared with itself it would show no change."""
    _eia_settled(eia, {"A.x": 1, "A.y": 1})
    eia.published["A"] = ("2", {"A.x": 1, "A.y": 2})
    with monkeypatch.context() as m:
        m.setattr(eia.mod.blob, "publish_file", lambda p: (_ for _ in ()).throw(KeyboardInterrupt()))
        with pytest.raises(KeyboardInterrupt):
            eia.mod.update(None, None)
    assert eia.run() == ("ok", ["A"], ["eia:A.x", "eia:A.y"])


def test_eia_a_dataset_replaced_twice_reports_both_changes(eia):
    _eia_settled(eia, {"A.x": 1, "A.y": 1, "A.z": 1})
    eia.published["A"] = ("2", {"A.x": 1, "A.y": 2, "A.z": 1})
    eia.dies()
    eia.published["A"] = ("3", {"A.x": 3, "A.y": 2, "A.z": 1})
    eia.dies()
    assert eia.run() == ("ok", [], ["eia:A.x", "eia:A.y"])


@pytest.mark.parametrize("before", ["settled", "owed"])
def test_eia_a_run_by_hand_is_not_the_base_of_a_comparison(eia, monkeypatch, before):
    """jobs/ingest_eia.py replaces the file and makes no CSV. The value of A.x that it stored is never reported if the
    next file is compared with it."""
    _eia_settled(eia, {"A.x": 1, "A.y": 1, "A.z": 1})
    if before == "owed":
        eia.published["A"] = ("2", {"A.x": 1, "A.y": 2, "A.z": 1})
        eia.dies()
    eia.published["A"] = ("3", {"A.x": 3, "A.y": 2, "A.z": 1})
    monkeypatch.setattr(sys, "argv", ["ingest_eia.py", "--only", "A"])
    eia.mod.ig.main()
    eia.published["A"] = ("4", eia.published["A"][1])
    assert eia.run() == ("ok", ["A"], ["eia:A.x", "eia:A.y", "eia:A.z"])


def test_eia_nothing_is_replaced_while_another_process_writes_the_csvs(eia, monkeypatch):
    """The lock names a process that lives: the one that started this test. It stops the pass, the run by hand and the
    retry queue."""
    os.makedirs(eia.tmp / "logs")
    with open(eia.tmp / "logs" / "eia_writer.lock", "w", encoding="utf-8") as f:
        json.dump({"pid": os.getppid(), "started": writer_lock._start_time(os.getppid())}, f)
    with pytest.raises(TransientError, match="eia_writer.lock"):
        eia.mod.update(None, None)
    monkeypatch.setattr(sys, "argv", ["ingest_eia.py", "--only", "A"])
    with pytest.raises(SystemExit, match="REFUSING jobs/ingest_eia.py"):
        eia.mod.ig.main()
    assert eia.down == [] and not os.path.exists(eia.path("A"))
    eia.state.enqueue_csv_retry("eia", ["eia:A.x"], "planted")
    left = orchestrate._drain_csv_retry_queue(types.SimpleNamespace(source_id="eia"), object(), eia.state)
    assert left["region_locked"]["pid"] == os.getppid() and eia.made == []


def test_eia_the_retry_queue_takes_the_lock(eia):
    """A look is not enough: the tool could start while the queue makes CSVs."""
    left = orchestrate._drain_csv_retry_queue(types.SimpleNamespace(source_id="eia"), object(), eia.state)
    assert "region_locked" not in left and writer_lock.owner("eia_writer")["pid"] == os.getpid()


@pytest.mark.parametrize("error", [SystemExit, PermissionError])
def test_eia_the_retry_queue_that_does_not_get_the_lock_leaves_the_ids(eia, monkeypatch, error):
    def lost(name, what):
        raise error("planted")
    monkeypatch.setattr(writer_lock, "hold", lost)
    eia.state.enqueue_csv_retry("eia", ["eia:A.x"], "planted")
    left = orchestrate._drain_csv_retry_queue(types.SimpleNamespace(source_id="eia"), object(), eia.state)
    assert left["region_locked"]["what"] == "planted" and eia.made == []
    assert [r["series_id"] for r in eia.state.csv_retries("eia")] == ["eia:A.x"]


@pytest.mark.parametrize("fault", ["breaks", "0 rows"])
def test_eia_a_replacement_that_fails_leaves_the_old_file(eia, monkeypatch, fault):
    _eia_settled(eia, {"A.x": 1, "A.y": 1})
    with open(eia.path("A"), "rb") as f:
        old = f.read()
    eia.published["A"] = ("2", {})
    with monkeypatch.context() as m:
        if fault == "breaks":
            def broken(key, _zip, before_replace=None):
                raise OSError("planted")
            m.setattr(eia.mod.ig, "write_dataset", broken)
            assert eia.run()[0] == "partial"
        else:
            with pytest.raises(DefinitiveError, match="0 rows"):
                eia.mod.update(None, None)
    with open(eia.path("A"), "rb") as f:
        assert f.read() == old
    eia.published["A"] = ("2", {"A.x": 1, "A.y": 2})
    assert eia.run() == ("ok", ["A"], ["eia:A.y"]), "the marks of the stored file are still right"


@pytest.mark.parametrize("where, whole, reported", [
    ("in the parse", "old", ["eia:A.y"]),
    ("before the comparison", "old", ["eia:A.y"]),
    ("between the marks and the replace", "old", ["eia:A.x", "eia:A.y"]),
    ("after the replace", "new", ["eia:A.x", "eia:A.y"])])
def test_eia_a_cut_at_any_step_leaves_a_whole_file_under_the_final_name(eia, monkeypatch, where, whole, reported):
    """With the real write_dataset. The next pass reports every change, and never too little."""
    from core import atomic
    ig = eia.mod.ig

    def download(url, dest):
        eia.down.append(url)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        with zipfile.ZipFile(dest, "w") as z:
            z.writestr("A.txt", "\n".join(json.dumps(
                {"series_id": k, "name": k, "units": "u", "f": "A", "data": [["2020", v], ["2021", v]]})
                for k, v in eia.published[url][1].items()))
        return True
    monkeypatch.setattr(ig, "write_dataset", eia.real_write)
    monkeypatch.setattr(ig, "download", download)
    _eia_settled(eia, {"A.x": 1, "A.y": 1})
    eia.published["A"] = ("2", {"A.x": 1, "A.y": 2})

    def values():
        t = pq.read_table(eia.path("A")).to_pydict()
        return sorted(zip(t["series_id"], t["value"]))
    seen = []

    def stop(*_a, **_k):
        seen.append(values())                                              # the old file is served until the replace
        raise KeyboardInterrupt
    real = atomic.atomic_replace

    def replace(tmp, dest, *a, **k):
        if dest != eia.path("A"):
            return real(tmp, dest, *a, **k)
        if whole == "new":
            real(tmp, dest, *a, **k)
        stop()
    with monkeypatch.context() as m:
        if where == "in the parse":
            m.setattr(ig, "parse_obs_date", stop)
        elif where == "before the comparison":
            m.setattr(eia.mod, "_compared", stop)
        else:
            m.setattr(atomic, "atomic_replace", replace)
        with pytest.raises(KeyboardInterrupt):
            eia.mod.update(None, None)
    want = [("A.x", 1.0)] * 2 + [("A.y", 1.0 if whole == "old" else 2.0)] * 2
    assert seen == [want] and values() == want
    assert eia.run() == ("ok", ["A"], reported)
    assert values() == [("A.x", 1.0)] * 2 + [("A.y", 2.0)] * 2


def test_eia_a_new_file_with_missing_rows_does_not_replace_the_stored_one(eia, monkeypatch, tmp_path):
    ig = eia.mod.ig
    os.makedirs(ig.META, exist_ok=True)
    eia.write(eia.path("A"), [("A.x", 2020, 1)])
    with open(eia.path("A"), "rb") as f:
        old = f.read()
    monkeypatch.setattr(ig, "_parse_dataset", lambda _z, writer, _m: {"n_obs": 5})         # and nothing was written
    with pytest.raises(OSError, match="0 rows in the new file, 5 were parsed"):
        eia.real_write("A", str(tmp_path / "x.zip"))
    with open(eia.path("A"), "rb") as f:
        assert f.read() == old


@pytest.mark.parametrize("fault", ["comparison", "old file"])
def test_eia_without_a_comparison_every_series_is_reported(eia, monkeypatch, fault):
    _eia_settled(eia, {"A.x": 1, "A.y": 1})
    eia.published["A"] = ("2", {"A.x": 1, "A.y": 2})
    if fault == "comparison":
        monkeypatch.setattr(eia.mod, "_differs", lambda o, n: (_ for _ in ()).throw(OSError("planted")))
    else:
        eia.another_runner()
    assert eia.run() == ("ok", ["A"], ["eia:A.x", "eia:A.y"])


@pytest.mark.parametrize("old, new, differs", [
    ([("s", 2020, 1), ("s", 2021, 2)], [("s", 2021, 2), ("s", 2020, 1)], False),         # only the order
    ([("s", 2020, 1), ("s", 2020, 1)], [("s", 2020, 1)], True),                          # a row that was there twice
    ([("s", 2020, 1), ("s", 2020, 1)], [("s", 2020, 2), ("s", 2020, 2)], True),          # twins, both revised
    ([("s", 2020, 1), ("s", 2021, 2)], [("s", 2020, 2), ("s", 2021, 1)], True),          # two values exchanged
    ([("t", 2020, 1)], [("s", 2020, 1), ("t", 2020, 1)], True),                          # new
    ([("s", 2020, 1), ("t", 2020, 1)], [("t", 2020, 1)], True),                          # removed
])
def test_eia_the_comparison_counts_rows(eia, old, new, differs):
    paths = [str(eia.tmp / n) for n in ("old.parquet", "new.parquet")]
    for p, rows in zip(paths, (old, new)):
        eia.write(p, rows)
    assert eia.mod._differs(*paths) == ({"s"} if differs else set())


# ---- fed_board ---------------------------------------------------------------------------------------------------
class _Fed(_Rig):
    """published: {release: (content hash, series; none: it parses to nothing)}. `down`: the releases ingested."""
    source = "fed_board"

    def wire(self):
        from updater.strategies.fetchers import fed_board
        self.mod, ig = fed_board, fed_board.ig

        def fetch_hash(rel):
            p = self.tmp / f"{rel}.zip"
            p.write_bytes(b"zip")
            return str(p), self.published[rel][0]

        def ingest(rel, _zip):
            self.down.append(rel)
            keys = self.published[rel][1]
            if keys:
                _write(self.path(rel), "series_key", keys)
            return {"n_obs": 2 * len(keys)}
        self.mp.setattr(ig, "OUT", self.dir)
        self.mp.setattr(ig, "ingest_release", ingest)
        self.mp.setattr(fed_board, "_releases", lambda: sorted(self.published))
        self.mp.setattr(fed_board, "_fetch_hash", fetch_hash)
        self.published = {"A": ("h1", ["x", "y"]), "B": ("h1", ["x"])}


@pytest.fixture
def fed(tmp_path, monkeypatch):
    yield from _rig(_Fed, tmp_path, monkeypatch)


def test_fed_board_a_quiet_pass_settles_the_hashes(fed):
    assert fed.run() == ("ok", ["A", "B"], ["fed_board:A:x", "fed_board:A:y", "fed_board:B:x"])
    assert fed.file("_release_hashes.json") == {}
    assert fed.run() == ("no_change", [], [])
    assert fed.file("_release_hashes.json") == {"A": "h1", "B": "h1"} and fed.mod.current_vintage(None)


@pytest.mark.parametrize("new_runner,ingested", [(True, ["A"]), (False, [])])
def test_fed_board_a_killed_pass_gets_its_csvs(fed, new_runner, ingested):
    fed.run()
    fed.published["A"] = ("h2", ["x", "y"])
    assert fed.dies() == ["A"] and fed.mod.current_vintage(None) is None
    if new_runner:
        fed.another_runner()
    assert fed.run() == ("ok", ingested, ["fed_board:A:x", "fed_board:A:y"])
    assert fed.run() == ("no_change", [], [])
    assert fed.file("_release_hashes.json") == {"A": "h2", "B": "h1"}


@pytest.mark.parametrize("held", [True, False])
def test_fed_board_a_failed_csv_step_in_the_cloud(fed, monkeypatch, held):
    """While csv_misses_from holds the routing, failed ids go to csv_retry_queue, which a later runner cannot pay: the
    release is ingested again. Without the hold each id is a desktop debt, and that is its home."""
    monkeypatch.setenv("AQUEDUCT_RUN_LOCATION", "cloud")
    if held:
        fed.state.enqueue_csv_retry("fed_board", ["fed_board:A:old"], "legacy")
        fed.state.db.execute("UPDATE csv_retry_queue SET enqueued_utc='2026-01-01T00:00:00+00:00'")
        fed.state.db.commit()
    fed.csv_fails = RuntimeError("planted")
    # partial, not an error: the data is stored, only its CSVs are not made. The retry drain meets the same fault, and
    # must not take away the reason or the ids of this pass.
    assert fed.run()[:2] == ("partial", ["A", "B"])
    assert "csv_derive crashed" in fed.state.get_unit("fed_board", "_all")["last_error"]
    queued = {r["series_id"] for r in fed.state.csv_retries("fed_board")}
    assert queued == ({"fed_board:A:old", "fed_board:A:x", "fed_board:A:y", "fed_board:B:x"} if held else set())
    assert bool(fed.state.csv_desktop_owed("fed_board")) is not held
    fed.csv_fails = None
    fed.another_runner()
    assert fed.run()[1] == (["A", "B"] if held else [])


def test_a_crash_of_the_retry_drain_alone_does_not_demote_the_pass(fed, monkeypatch):
    """Its ids are old: they stay queued, the note says it, and the CSVs of this pass are made and settled."""
    fed.state.enqueue_csv_retry("fed_board", ["fed_board:A:old"], "legacy")

    def crash(*_a, **_k):
        raise RuntimeError("planted; in the drain")
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_drain_derive_and_book", crash)
        assert fed.run() == ("ok", ["A", "B"], ["fed_board:A:x", "fed_board:A:y", "fed_board:B:x"])
    note = fed.state.get_unit("fed_board", "_all")["last_error"]
    assert "csv coverage note: the csv retry drain crashed (RuntimeError: planted, in the drain)" in note
    assert [r["series_id"] for r in fed.state.csv_retries("fed_board")] == ["fed_board:A:old"]
    assert _csv_pending.csvs_wait(fed.dir, "fed_board") is False


def test_the_note_of_a_drain_crash_shows_no_request_query(fed, monkeypatch, capsys):
    """The log of a cloud run is public. The query goes before the text is cut, so the words after it are kept."""
    fed.state.enqueue_csv_retry("fed_board", ["fed_board:A:old"], "legacy")
    value = "Planted0" * 6                      # made up; longer than the cut leaves room for

    def crash(*_a, **_k):
        raise RuntimeError(f"GET https://api.example.org/x?key={value} ; no answer")
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_drain_derive_and_book", crash)
        assert fed.run()[0] == "ok"
    said = "(RuntimeError: GET https://api.example.org/x?[query removed] , no answer)"
    out = capsys.readouterr().out
    note = fed.state.get_unit("fed_board", "_all")["last_error"]
    assert said in out and said in note
    assert "Planted0" not in out and "Planted0" not in note


def _drain_line(fed):
    [row] = [r for r in health.assess(store=fed.state)["sources"] if r["source"] == "fed_board"]
    return [a for a in row["attention"] if a.startswith("CSV RETRY DRAIN: last crash")]


def test_a_crash_of_the_retry_drain_is_shown_until_a_drain_ran_to_its_end(fed, monkeypatch):
    fed.state.enqueue_csv_retry("fed_board", ["fed_board:A:old"], "legacy")

    def change(n):                                               # a new release, so that the csv phase runs
        fed.published["A"] = (f"h{n}", ["x", "y"])
        return fed.run()[0]
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_drain_derive_and_book", lambda *a, **k: 1 / 0)
        assert change(1) == "ok"
        [line] = _drain_line(fed)                                # crash today
        assert "ZeroDivisionError: division by zero; since then 0 drains" in line and "1 ids still wait" in line
        assert change(2) == "ok"
        [line] = _drain_line(fed)                                # crash two days in a row
        assert "(2 crashes, the first " in line
    with monkeypatch.context() as m:                             # the drain does not run at all
        m.setenv("AQUEDUCT_RUN_LOCATION", "cloud")
        assert fed.run()[0] == "no_change"
        assert _drain_line(fed) == [line]
    assert change(3) == "ok"                                     # recovery
    assert _drain_line(fed) == [] and fed.state.csv_retries("fed_board") == []


def test_each_pass_counts_a_drain_that_its_budget_stopped(fed, monkeypatch):
    fed.state.enqueue_csv_retry("fed_board", ["fed_board:A:old"], "legacy")
    fed.state.note_csv_drain_crash("fed_board", "planted")
    monkeypatch.setattr(orchestrate, "_drain_derive_and_book", lambda u, b, s, ids, _m: ([], set(ids), True, list(ids)))
    seen = []
    for n in (1, 2, 3):
        fed.published["A"] = (f"h{n}", ["x", "y"])
        assert fed.run()[0] == "ok"
        seen.append([r["quiet"] for r in fed.state.csv_drain_crashes()])
    assert seen == [[1], [2], []]


def test_a_crash_of_the_drain_after_the_unit_loop_is_shown(fed, monkeypatch):
    from updater.state import CSV_DRAIN_ALL
    assert fed.run()[0] == "ok"
    fed.state.enqueue_csv_retry("fed_board", ["fed_board:A:old"], "legacy")
    monkeypatch.setattr(orchestrate, "_r2_mirror_gate", lambda *a, **k: None)

    def not_due():                               # the source did nothing in this pass, so the drain after the loop takes it
        fed.made = []
        assert orchestrate.run_once(sources=["fed_board"], store=fed.state, blob=object()) == []
        return [r["source_id"] for r in fed.state.csv_drain_crashes()], fed.made
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_drain_derive_and_book", lambda *a, **k: 1 / 0)
        assert not_due() == (["fed_board"], [])                  # inside the turn of a source
    assert len(_drain_line(fed)) == 1
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_drain_rotation_day", lambda: 1 / 0)
        assert not_due() == ([CSV_DRAIN_ALL, "fed_board"], [])   # outside any turn
    assert not_due() == ([], ["fed_board:A:old"])
    assert fed.state.csv_retries("fed_board") == []


@pytest.mark.parametrize("fault, t0", [("once", True), ("always", True), ("always", False)])
def test_a_crash_that_the_state_does_not_take_is_recorded_at_the_end_or_ends_the_pass_with_an_error(
        fed, monkeypatch, capsys, fault, t0):
    from core import coverage_dates
    from updater.state import StateStore
    assert fed.run()[0] == "ok"
    monkeypatch.setattr(orchestrate, "_r2_mirror_gate", lambda *a, **k: None)
    monkeypatch.setattr(orchestrate, "_catalogue_file", lambda: 1 / 0)       # no date is owed here, so nobody asks for it
    monkeypatch.setattr(coverage_dates, "active", lambda: t0)
    monkeypatch.setattr(orchestrate, "_drain_derive_and_book", lambda *a, **k: 1 / 0)
    fed.state.enqueue_csv_retry("fed_board", ["fed_board:A:old"], "legacy")

    def no(*a):
        raise OSError("planted: the state is locked")
    monkeypatch.setattr(*((fed.state, "note_csv_drain_crash", no) if fault == "once" else
                          (StateStore, "note_csv_drain_crash", no)))
    capsys.readouterr()

    def go():
        return orchestrate.run_once(sources=["fed_board"], store=fed.state, blob=object())
    if fault == "always" and t0:
        real = orchestrate._record_drain_crashes_again
        # a unit that this pass did: its line must be in the log all the same
        monkeypatch.setattr(orchestrate, "_record_drain_crashes_again", lambda st: (
            sys._getframe(1).f_locals["results"].append(("fed_board/planted", "ok")), real(st))[1])
        with pytest.raises(SystemExit, match="RUN FAILURE: the csv retry drain crashed for 1 source"):
            go()
    else:
        assert go() == []
    out = capsys.readouterr().out
    assert "could NOT be recorded" in out and ("NOT ON RECORD" in out) is (fault == "always")
    assert ("  ok               fed_board/planted" in out) is (fault == "always" and t0)
    assert [r["source_id"] for r in fed.state.csv_drain_crashes()] == (["fed_board"] if fault == "once" else [])
    assert orchestrate._DRAIN_UNRECORDED == {}


@pytest.mark.parametrize("where, line", [("_drain_derive_and_book", "csv retry drain FAILED for fed_board - "),
                                         ("_drain_rotation_day", "csv retry drain after the unit loop FAILED - ")])
def test_the_leftover_drain_shows_no_request_query(fed, monkeypatch, capsys, where, line):
    """Both lines go to the public log; the record of the crash goes to health and to the mail."""
    assert fed.run()[0] == "ok"
    monkeypatch.setattr(orchestrate, "_r2_mirror_gate", lambda *a, **k: None)
    fed.state.enqueue_csv_retry("fed_board", ["fed_board:A:old"], "legacy")
    value = "Planted0" * 40                     # longer than each cut, so the rule must come before the cut

    def crash(*_a, **_k):
        raise RuntimeError(f"GET https://api.example.org/x?key={value} no answer")
    with monkeypatch.context() as m:
        m.setattr(orchestrate, where, crash)
        capsys.readouterr()
        assert orchestrate.run_once(sources=["fed_board"], store=fed.state, blob=object()) == []      # it is not due
    out = capsys.readouterr().out
    assert f"{line}RuntimeError('GET https://api.example.org/x?[query removed] no answer')" in out
    [row] = fed.state.csv_drain_crashes()
    assert row["reason"] == ("RuntimeError" if where == "_drain_rotation_day" else
                             "RuntimeError: GET https://api.example.org/x?[query removed] no answer")
    assert "Planted0" not in out


def test_fed_board_a_broken_release_does_not_take_the_csvs_of_the_others(fed):
    fed.published["B"] = ("h1", [])
    assert fed.run() == ("partial", ["A", "B"], ["fed_board:A:x", "fed_board:A:y"])
    with pytest.raises(DefinitiveError, match="0 observations"):
        fed.mod.update(None, None)


def test_fed_board_a_broken_replacement_of_an_owed_release_is_not_reported(fed, monkeypatch):
    """ingest_release writes in place: after a break the file is not the stored one, so nothing is read from it."""
    fed.dies()
    fed.published["A"] = ("h2", ["x", "y"])
    real = fed.mod.ig.ingest_release

    def broken(rel, z):
        real(rel, z)
        raise OSError("planted")
    with monkeypatch.context() as m:
        m.setattr(fed.mod.ig, "ingest_release", broken)
        assert fed.run() == ("partial", ["A"], ["fed_board:B:x"])
    assert fed.run() == ("ok", ["A"], ["fed_board:A:x", "fed_board:A:y"])


# ---- ilostat -----------------------------------------------------------------------------------------------------
class _Ilo(_Rig):
    """published: {indicator: last.update}. `budget`: how many indicators one pass may start."""
    source, budget = "ilostat", 99

    def wire(self):
        from updater.strategies.fetchers import ilostat
        self.mod, ig, rig = ilostat, ilostat.ig, self

        class Budget:
            def __init__(self, minutes):
                self.left = rig.budget

            def spent(self):
                self.left -= 1
                return self.left < 0

        def process_one(ds):
            iid = ds["id"]
            self.down.append(iid)
            _write(self.path(iid), "series_key", [f"{iid}|x"])
            return iid, 2, 1, 2, "ok", "2020-01-01", "2021-01-01", 10, 0.1
        self.mp.setattr(ilostat, "Deadline", Budget)
        self.mp.setattr(ig, "download_toc", lambda: None)
        self.mp.setattr(ig, "read_toc", lambda: [
            {"id": k, "last.update": v, "n.records": 2} for k, v in self.published.items()])
        self.mp.setattr(ig, "process_one", process_one)
        self.published = {k: "1" for k in "ABCDE"}

    def bookmark(self):
        return self.file("_rotation.json")["after"]


@pytest.fixture
def ilo(tmp_path, monkeypatch):
    yield from _rig(_Ilo, tmp_path, monkeypatch)


def _ilo_ids(names):
    return [f"ilostat:{k}" for k in names]


def test_ilostat_a_quiet_pass_settles_the_stamps(ilo):
    assert ilo.run() == ("ok", list("ABCDE"), _ilo_ids("ABCDE"))
    assert ilo.file("_toc_vintages.json") == {}
    assert ilo.run() == ("no_change", [], [])
    assert ilo.file("_toc_vintages.json") == {k: "1 n=2" for k in "ABCDE"} and ilo.mod.current_vintage(None)


def test_ilostat_a_new_runner_downloads_the_owed_indicators_first(ilo):
    ilo.run()
    ilo.published.update(B="2", C="2")
    assert ilo.dies() == ["B", "C"] and ilo.bookmark() == "C" and ilo.mod.current_vintage(None) is None
    ilo.another_runner()
    ilo.published.update(A="2", D="2")
    ilo.budget = 3
    assert ilo.run() == ("partial", ["B", "C", "D"], _ilo_ids("BCD"))
    assert ilo.bookmark() == "D", "D is the next one in turn; B and C were out of turn"
    assert ilo.run() == ("ok", ["A"], ["ilostat:A"])


def test_ilostat_an_owed_indicator_moves_no_bookmark_and_waits_its_turn_after_the_budget(ilo):
    ilo.run()
    ilo.published.update(B="2", C="2")
    ilo.dies()
    ilo.another_runner()
    ilo.budget = 1
    assert ilo.run() == ("partial", ["B"], ["ilostat:B"]) and ilo.bookmark() == "C"
    assert "C" not in ilo.file("_toc_vintages.json") and ilo.pending() == ["B"]
    assert ilo.run() == ("ok", ["C"], ["ilostat:C"])


def test_ilostat_on_the_same_machine_the_owed_ones_are_reported_from_the_files(ilo):
    ilo.dies()
    assert ilo.run() == ("ok", [], _ilo_ids("ABCDE"))
    assert ilo.state.get_unit("ilostat", "_all")["last_obs_date"] == "2021-01-01"


def test_ilostat_a_pass_killed_in_the_middle_leaves_the_names_of_what_it_published(ilo, monkeypatch):
    ilo.run()
    ilo.run()
    ilo.published = {k: "2" for k in "ABCDE"}
    real = ilo.mod.blob.publish_file

    def publish(path):
        if path.endswith("C.parquet"):
            raise KeyboardInterrupt
        return real(path)
    with monkeypatch.context() as m:
        m.setattr(ilo.mod.blob, "publish_file", publish)
        with pytest.raises(KeyboardInterrupt):
            ilo.mod.update(None, None)
    assert ilo.pending() == ["A", "B"] and ilo.bookmark() == "C"
    ilo.another_runner()
    assert ilo.run() == ("ok", list("ABDEC"), _ilo_ids("ABCDE"))


def test_ilostat_a_broken_replacement_of_an_owed_indicator_is_not_reported(ilo, monkeypatch):
    ilo.dies()
    ilo.published["A"] = "2"
    real = ilo.mod.ig.process_one

    def broken(ds):
        real(ds)
        raise OSError("planted")
    with monkeypatch.context() as m:
        m.setattr(ilo.mod.ig, "process_one", broken)
        assert ilo.run() == ("partial", ["A"], _ilo_ids("BCDE"))
    assert ilo.run() == ("ok", ["A"], ["ilostat:A"])


def _ilo_empties(ilo, *ids):
    """ILO's list says 0 rows for `ids`, with a new stamp, and its file has none."""
    real = ilo.mod.ig.process_one
    ilo.mp.setattr(ilo.mod.ig, "read_toc", lambda: [
        {"id": k, "last.update": v, "n.records": 0 if k in ids else 2} for k, v in ilo.published.items()])

    def process_one(ds):
        if ds["id"] not in ids:
            return real(ds)
        ilo.down.append(ds["id"])
        return ds["id"], 0, 0, 0, "empty", None, None, 0, 0.1
    ilo.mp.setattr(ilo.mod.ig, "process_one", process_one)
    for k in ids:
        ilo.published[k] = "9"


def _bytes(path):
    with open(path, "rb") as f:
        return f.read()


def test_ilostat_an_owed_indicator_that_falls_to_no_rows_gets_its_csvs_from_the_stored_file(ilo, capsys):
    ilo.dies()
    before = _bytes(ilo.path("A"))
    _ilo_empties(ilo, "A")
    assert ilo.run() == ("ok", ["A"], _ilo_ids("ABCDE"))
    assert _bytes(ilo.path("A")) == before, "the stored file stays"
    assert "A: ILO's list says 0 rows, and its CSVs are owed - they are made from the stored file" in capsys.readouterr().out
    assert ilo.run() == ("no_change", [], []) and ilo.file("_toc_vintages.json")["A"] == "9 n=0"


def test_ilostat_that_debt_stays_when_the_csv_step_is_lost(ilo):
    ilo.dies()
    _ilo_empties(ilo, "A")
    ilo.dies()
    assert "A" in ilo.pending() and "A" not in ilo.file("_toc_vintages.json") and ilo.mod.current_vintage(None) is None
    assert ilo.run() == ("ok", [], _ilo_ids("ABCDE"))


@pytest.mark.parametrize("how", ["no rows", "not in the list"])
def test_ilostat_a_debt_whose_file_is_not_here_is_named_until_it_is(ilo, monkeypatch, how):
    ilo.run()
    ilo.published["A"] = "2"
    ilo.dies()                                                           # A is owed
    ilo.another_runner()
    if how == "no rows":
        _ilo_empties(ilo, "A")
    else:
        del ilo.published["A"]
    for _ in range(2):
        status, _down, made = ilo.run()
        assert (status, made) == ("partial", []) and "A" in ilo.state.get_unit("ilostat", "_all")["last_error"]
        assert list(ilo.file(_csv_pending.FILE)["unmade"]) == ["A"] and ilo.mod.current_vintage(None) is None
    monkeypatch.setattr(_csv_pending, "not_the_stored_file", lambda p: "")
    assert ilo.run()[::2] == ("ok", ["ilostat:A"])
    assert ilo.run()[::2] == ("no_change", []) and "unmade" not in ilo.file(_csv_pending.FILE)


def test_ilostat_a_debt_that_left_the_list_gets_its_turn_when_every_pass_spends_its_budget(ilo, monkeypatch):
    ilo.run()
    ilo.published["A"] = "2"
    ilo.dies()                                                           # A is owed
    ilo.another_runner()
    del ilo.published["A"]
    monkeypatch.setattr(_csv_pending, "_bring_here", lambda p: "")
    ilo.budget, made = 1, []
    for v in ("3", "4", "5"):
        ilo.published = {k: v for k in "BCDE"}                           # more work than a pass can do
        made += ilo.run()[2]
    assert "ilostat:A" in made and "unmade" not in ilo.file(_csv_pending.FILE)
    assert len(made) > 1, "the others get their turn too"


def test_ilostat_a_failed_download_does_not_lose_the_debt_of_a_later_empty_table(ilo, monkeypatch):
    ilo.dies()
    ilo.published["A"] = "2"
    with monkeypatch.context() as m:
        m.setattr(ilo.mod.ig, "process_one", lambda ds: (_ for _ in ()).throw(OSError("planted")))
        assert ilo.run() == ("partial", [], _ilo_ids("BCDE"))
    _ilo_empties(ilo, "A")
    assert ilo.run() == ("ok", ["A"], ["ilostat:A"])


def test_ilostat_an_empty_table_without_a_debt_makes_no_csv(ilo):
    ilo.run()
    ilo.run()
    _ilo_empties(ilo, "A")
    assert ilo.run()[1:] == (["A"], []) and ilo.file("_toc_vintages.json")["A"] == "9 n=0"


# ---- noaa --------------------------------------------------------------------------------------------------------
class _Noaa(_Rig):
    """published: {dataset: (validator, observations; 0: the archive melts to nothing)}"""
    source = "noaa"

    def wire(self):
        from updater.strategies.fetchers import noaa
        self.mod = noaa
        self.mp.setattr(noaa.J, "OUT", self.dir)
        self.mp.setattr(noaa.J, "DATASETS", {k: {"archive": k} for k in ("gsom", "gsoy")})
        self.mp.setattr(noaa.J, "load_station_meta", lambda: {"s": 1})
        self.mp.setattr(noaa, "_validator", lambda _sess, url: self.published[url][0])

        def stream(ds, _sess, _meta, tally):
            self.down.append(ds)
            n = self.published[ds][1]
            if n:
                _write(self.path(f"{ds}__US"), "series_key", ["k"])
                tally.added_unit(n, ds)
            else:
                tally.structural_unit(f"{ds}: archive downloaded but melted 0 observations")
            return n, 1
        self.mp.setattr(noaa, "_stream_dataset", stream)
        self.mp.setattr(orchestrate, "_catalog_series_count", lambda s: 5)
        self.published = {"gsom": ("v1", 7), "gsoy": ("v1", 3)}

    def debts(self):
        return [r["source_id"] for r in self.state.full_rederives_owed()]


@pytest.fixture
def noaa(tmp_path, monkeypatch):
    yield from _rig(_Noaa, tmp_path, monkeypatch)


def test_noaa_a_quiet_pass_notes_the_validator_after_the_debt_is_booked(noaa):
    assert noaa.run() == ("partial", ["gsom", "gsoy"], []) and noaa.debts() == ["noaa"]
    assert noaa.file("_archive_vintage.json") == {}
    assert noaa.run() == ("no_change", [], [])
    noted = noaa.file("_archive_vintage.json")
    assert noted["validator"] == noaa.mod.current_vintage(None) and (noted["rows"], noted["objects"]) == (10, 2)


@pytest.mark.parametrize("probe_fails", [False, True])
def test_noaa_a_killed_pass_books_its_debt_without_a_second_download(noaa, probe_fails):
    noaa.dies()
    assert noaa.debts() == [] and noaa.mod.current_vintage(None) is None
    if probe_fails:
        noaa.published["gsoy"] = (None, 3)
    assert noaa.run() == ("partial", [], []) and noaa.debts() == ["noaa"]


def test_noaa_the_repeated_result_says_that_rows_were_stored(noaa):
    """Without it, _no_store_write_proven can read "nothing written since the last turn" and book no debt."""
    noaa.dies()
    res = noaa.mod.update(None, None)
    assert (res.obs, res.merged_rows, res.series_cursors) == (10, 10, None)


def test_noaa_a_newer_archive_is_downloaded_although_the_older_one_is_owed(noaa):
    noaa.dies()
    noaa.published["gsom"] = ("v2", 8)
    assert noaa.run() == ("partial", ["gsom", "gsoy"], [])


@pytest.mark.parametrize("second", [("v2", 8), ("v2", 0)])
def test_noaa_an_older_validator_again_does_not_hide_the_stored_archives(noaa, second):
    """A noted, B stored and the pass dies, A again: the store holds B, the CSVs are of A. With no observation in one
    archive of B the mark has no validator."""
    noaa.run()
    noaa.run()
    noaa.state.clear_full_rederive_owed("noaa")
    noaa.published["gsom"] = ("v2", 8)
    noaa.published["gsoy"] = second
    noaa.dies()
    noaa.published = {"gsom": ("v1", 7), "gsoy": ("v1", 3)}
    assert noaa.run() == ("partial", ["gsom", "gsoy"], []) and noaa.debts() == ["noaa"]
    assert noaa.run() == ("no_change", [], [])


def test_noaa_a_broken_archive_is_downloaded_again_and_the_other_one_is_a_debt(noaa):
    noaa.published["gsoy"] = ("v1", 0)
    assert noaa.run() == ("partial", ["gsom", "gsoy"], []) and noaa.debts() == ["noaa"]
    assert "melted 0" in noaa.state.get_unit("noaa", "_all")["last_error"]
    assert noaa.run()[1] == ["gsom", "gsoy"] and noaa.file("_archive_vintage.json") == {}


# ---- efw ---------------------------------------------------------------------------------------------------------
class _Efw(_Rig):
    """`down`: the writes of the store file."""
    source = "efw"

    def wire(self):
        pytest.importorskip("openpyxl")
        from tests import test_efw_xlsx
        self.mod, self.site = test_efw_xlsx.efw, test_efw_xlsx
        self.mod._PROBED.clear()
        self.site.serve(self.mp)
        real = self.mod.blob.write_table_atomic

        def write(path, table, **kw):
            self.down.append(os.path.basename(path))
            return real(path, table, **kw)
        self.mp.setattr(self.mod.blob, "write_table_atomic", write)


@pytest.fixture
def efw(tmp_path, monkeypatch):
    yield from _rig(_Efw, tmp_path, monkeypatch)


WRITTEN = ["efw.parquet"]


def test_efw_a_finished_pass_is_settled(efw):
    status, writes, made = efw.run()
    assert (status, writes, len(made)) == ("ok", WRITTEN, 26)
    assert efw.run() == ("no_change", [], []) and efw.pending() == []
    assert efw.run() == ("no_change", [], [])


@pytest.mark.parametrize("dies", ["after the pass", "at the write", "right after the write"])
def test_efw_a_killed_pass_writes_the_file_again_and_reports_every_series(efw, monkeypatch, dies):
    if dies == "after the pass":
        efw.dies()
    else:
        real = efw.mod.blob.write_table_atomic

        def write(path, table, **kw):
            if dies == "right after the write":
                real(path, table, **kw)
            raise KeyboardInterrupt
        with monkeypatch.context() as m:
            m.setattr(efw.mod.blob, "write_table_atomic", write)
            with pytest.raises(KeyboardInterrupt):
                efw.mod.update(None, None)
    assert efw.pending() == ["efw"] and efw.mod.current_vintage(None) is None
    status, writes, made = efw.run()
    assert (status, writes, len(made)) == ("ok", WRITTEN, 26)
    assert efw.run() == ("no_change", [], [])


@pytest.mark.parametrize("where,writes", [("cloud", WRITTEN), ("local", [])])
def test_efw_a_failed_csv_step_is_repeated_in_the_cloud_and_queued_on_the_workstation(efw, monkeypatch, where, writes):
    monkeypatch.setenv("AQUEDUCT_RUN_LOCATION", where)
    efw.csv_fails = RuntimeError("planted")
    assert efw.run()[:2] == ("partial", WRITTEN) and len(efw.state.csv_retries("efw")) == 26
    efw.csv_fails = None
    assert efw.run()[1] == writes


def test_efw_an_outage_of_the_site_keeps_the_mark(efw):
    efw.dies()
    efw.site.serve(efw.mp, page_status=503)
    assert efw.run() == ("partial", [], []) and efw.pending() == ["efw"]
    efw.site.serve(efw.mp)
    assert efw.run()[1] == WRITTEN
