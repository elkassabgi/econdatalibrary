"""eia, fed_board, ilostat, noaa and efw: a part whose pass died, or lost its CSV step, still gets its CSVs.

The passes are real run_once passes over a store in tmp_path. Replaced are the publisher, the catalogue lookup and the
CSV upload. A new cloud runner is one where no store file is the stored one (test_csv_pending.py tests that check)."""
import datetime as dt
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from updater import config, derive, orchestrate  # noqa: E402
from updater.errors import DefinitiveError  # noqa: E402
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
    """published: {dataset: (stamp, series ids; none: the zip holds no row)}"""
    source = "eia"

    def wire(self):
        from updater.strategies.fetchers import eia
        self.mod, ig = eia, eia.ig
        self.mp.setattr(ig, "RAW", str(self.tmp / "raw"))
        self.mp.setattr(ig, "META", os.path.join(self.dir, "_meta"))
        self.mp.setattr(ig, "fetch_manifest", lambda: {
            k: {"last_updated": s, "accessURL": k} for k, (s, _v) in self.published.items()})
        self.mp.setattr(ig, "download", lambda url, dest: self.down.append(url) or True)

        def write_dataset(key, _zip):
            keys = self.published[key][1]
            if keys:
                _write(self.path(key), "series_id", keys)
            elif os.path.exists(self.path(key)):
                os.remove(self.path(key))
            return {"n_obs": 2 * len(keys)}
        self.mp.setattr(ig, "write_dataset", write_dataset)
        self.published = {"A": ("1", ["A.x", "A.y"]), "B": ("1", ["B.x"])}


@pytest.fixture
def eia(tmp_path, monkeypatch):
    yield from _rig(_Eia, tmp_path, monkeypatch)


def test_eia_a_quiet_pass_settles_the_stamps(eia):
    assert eia.run() == ("ok", ["A", "B"], ["eia:A.x", "eia:A.y", "eia:B.x"])
    assert eia.file("_manifest_updated.json") == {}
    assert eia.run() == ("no_change", [], [])
    assert eia.file("_manifest_updated.json") == {"A": "1", "B": "1"} and eia.pending() == []
    assert eia.run() == ("no_change", [], [])


def test_eia_a_killed_pass_is_reported_from_the_file(eia):
    eia.run()
    eia.published["A"] = ("2", ["A.x", "A.y"])
    assert eia.dies() == ["A"]
    assert eia.mod.current_vintage(None) is None
    assert eia.run() == ("ok", [], ["eia:A.x", "eia:A.y"])
    assert eia.mod.current_vintage(None)
    assert eia.run() == ("no_change", [], [])
    assert eia.file("_manifest_updated.json")["A"] == "2"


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


def test_eia_a_broken_replacement_of_an_owed_part_is_not_reported(eia, monkeypatch):
    """write_dataset writes in place: after a break the file is not the stored one, so nothing is read from it."""
    eia.dies()
    eia.published["A"] = ("2", ["A.x", "A.y"])

    def broken(_key, _zip):
        raise OSError("planted")
    with monkeypatch.context() as m:
        m.setattr(eia.mod.ig, "write_dataset", broken)
        assert eia.run() == ("partial", ["A"], ["eia:B.x"])
    assert eia.run() == ("ok", ["A"], ["eia:A.x", "eia:A.y"])


def test_eia_a_list_cut_at_the_cap_stays_a_debt(eia, monkeypatch):
    assert eia.run()[0] == "ok" and eia.state.full_rederives_owed() == []
    eia.published["A"] = ("2", ["A.x", "A.y"])
    monkeypatch.setattr(eia.mod, "CURSOR_CAP", 2)
    eia.dies()
    eia.run()
    assert [r["source_id"] for r in eia.state.full_rederives_owed()] == ["eia"]


def test_eia_a_broken_dataset_does_not_take_the_csvs_of_the_others(eia):
    eia.published["B"] = ("1", [])
    assert eia.run() == ("partial", ["A", "B"], ["eia:A.x", "eia:A.y"])
    with pytest.raises(DefinitiveError, match="0 rows"):                 # nothing pending any more: it is raised
        eia.mod.update(None, None)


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
    assert fed.run()[:2] == ("partial", ["A", "B"])
    assert bool(fed.state.csv_desktop_owed("fed_board")) is not held
    fed.csv_fails = None
    fed.another_runner()
    assert fed.run()[1] == (["A", "B"] if held else [])


def test_fed_board_a_broken_release_does_not_take_the_csvs_of_the_others(fed):
    fed.published["B"] = ("h1", [])
    assert fed.run() == ("partial", ["A", "B"], ["fed_board:A:x", "fed_board:A:y"])
    with pytest.raises(DefinitiveError, match="0 observations"):
        fed.mod.update(None, None)
