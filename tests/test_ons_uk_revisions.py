"""ons_uk: a new version with other values and no new row makes its CSV, and a version is done only after that.

ONS publishes such versions: regional-gdp-by-year 2 -> 3 has the same 4,416 keys and 937 other values (2026-12-23).
The passes here are real run_once passes over a store in tmp_path; only the download, the catalogue lookup and the CSV
upload are replaced."""
import datetime as dt
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from updater import config, derive, orchestrate  # noqa: E402
from updater.errors import TransientError  # noqa: E402
from updater.state import StateStore  # noqa: E402
from updater.strategies.fetchers import _csv_pending, ons_uk  # noqa: E402


class _Rig:
    def __init__(self, tmp_path, monkeypatch):
        self.dir = str(tmp_path / "data" / "clean_full" / "ons_uk")
        self.state = StateStore(str(tmp_path / "data" / "_aqueduct" / "state.db"))
        self.published, self.down, self.made = {}, [], []    # {dataset: (version, values)}, downloads, CSV ids
        self.catalogue_down = self.derive_crashes = False

        def catalogue():
            if self.catalogue_down:
                raise OSError("planted: catalogue not reachable")
            return [{"id": k, "last_updated": "t", "links": {"latest_version": {"id": v, "href": "h"}}}
                    for k, (v, _vals) in self.published.items()]

        def fetch(ds, _href=None):
            self.down.append(ds)
            vals = self.published[ds][1]
            return ds, ["k"] * len(vals), [dt.date(2020 + i, 1, 1) for i in range(len(vals))], vals, None

        def put(ids, _blob, **_k):
            if self.derive_crashes:
                raise RuntimeError("planted: the CSV step crashed")
            self.made += ids
            return {"put": len(ids), "put_ids": list(ids), "failed": []}

        monkeypatch.setattr(ons_uk.ig, "get_all_datasets", catalogue)
        monkeypatch.setattr(ons_uk, "_fetch_one", fetch)
        monkeypatch.setattr(derive, "derive_and_put", put)
        monkeypatch.setattr(orchestrate, "_catalog_ids_for", lambda s, ks: ([f"{s}:{k}" for k in ks], []))

    def run(self):
        """One pass: (status, downloads, CSV ids made)."""
        self.down, self.made = [], []
        [(_key, status)] = orchestrate.run_once(sources=["ons_uk"], force=True, store=self.state, blob=object())
        return status, sorted(self.down), sorted(self.made)

    def reported(self):
        return sorted(ons_uk.update(None, None).series_cursors or {})

    def done(self):
        p = os.path.join(self.dir, ons_uk.SIDECAR)
        if not os.path.exists(p):
            return {}
        with open(p, encoding="utf-8") as f:
            return {k: v.split("|")[0] for k, v in json.load(f).items()}


@pytest.fixture
def rig(tmp_path, monkeypatch):
    for k in [k for k in os.environ if k.startswith(("AQUEDUCT_", "ECONDL_", "GITHUB_ACTIONS"))]:
        monkeypatch.delenv(k)
    monkeypatch.setattr(orchestrate, "_RUN_DEADLINE_TS", orchestrate._RUN_DEADLINE_TS)       # run_once sets it
    state = tmp_path / "data" / "_aqueduct"
    os.makedirs(state)
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path / "data" / "clean_full"))
    monkeypatch.setattr(config, "STATE_DIR", str(state))
    monkeypatch.setattr(config, "STATE_DB", str(state / "state.db"))
    r = _Rig(tmp_path, monkeypatch)
    r.published = {"a": ("1", [1.0, 2.0]), "b": ("1", [5.0])}
    assert r.run() == ("ok", ["a", "b"], ["ons_uk:a", "ons_uk:b"])                           # both are new
    yield r
    r.state.close()


def test_new_values_without_a_new_row_make_the_csv(rig):
    rig.published["a"] = ("2", [1.0, 2.5])
    assert rig.run() == ("ok", ["a"], ["ons_uk:a"])


def test_twelve_revised_files_are_not_a_structural_break(rig):
    rig.published = {f"d{i:02d}": ("1", [1.0]) for i in range(12)}
    rig.run()
    rig.published = {k: ("2", [9.0]) for k in rig.published}
    status, _down, made = rig.run()
    assert (status, len(made)) == ("ok", 12)


def test_a_quiet_pass_settles_the_versions_and_makes_nothing(rig):
    """The control: after a finished CSV step nothing is reported, downloaded or made again."""
    assert rig.run() == ("no_change", [], [])
    assert rig.done() == {"a": "1", "b": "1"}
    assert rig.run() == ("no_change", [], [])


def test_a_pass_that_dies_before_its_csv_step_owes_the_csv(rig):
    rig.run()
    rig.published["a"] = ("2", [1.0, 2.5])
    ons_uk.update(None, None)                                # the store is replaced, then the process dies
    assert rig.done()["a"] == "1"                            # version 2 is not noted as done
    assert ons_uk.current_vintage(None) is None              # so the unit is not skipped as unchanged
    assert rig.run() == ("ok", [], ["ons_uk:a"])             # made from the store, without a second download
    assert ons_uk.current_vintage(None)
    assert rig.run() == ("no_change", [], [])
    assert rig.done()["a"] == "2"


def test_a_csv_step_that_queued_nothing_does_not_settle_the_version(rig, monkeypatch):
    """The step dies before it knows the catalogue ids, so csv_retry_queue holds nothing."""
    rig.run()
    rig.published["a"] = ("2", [1.0, 2.5])
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_catalog_ids_for", lambda s, ks: (_ for _ in ()).throw(OSError("planted")))
        assert rig.run()[0] == "partial"
    assert ons_uk.current_vintage(None) is None
    # A pass that cannot read the ONS catalogue overwrites the note of the crash. The debt must survive that too.
    rig.catalogue_down = True
    assert rig.run()[0] == "transient_fail"
    rig.catalogue_down = False
    assert rig.done()["a"] == "1"
    assert rig.reported() == ["a"]


def test_a_crash_that_queued_its_ids_settles_the_version(rig):
    """The workstation keeps the file, so csv_retry_queue pays: no second report."""
    rig.run()
    rig.published["a"], rig.derive_crashes = ("2", [1.0, 2.5]), True
    assert rig.run()[0] == "partial"
    assert [r["series_id"] for r in rig.state.csv_retries("ons_uk")] == ["ons_uk:a"]
    assert ons_uk.current_vintage(None)


def test_a_damaged_pending_file_is_not_read_as_nothing_pending(rig):
    with open(os.path.join(rig.dir, _csv_pending.FILE), "w", encoding="utf-8") as f:
        f.write("{not json")
    assert ons_uk.current_vintage(None) is None
    with pytest.raises(TransientError, match="not readable"):
        ons_uk.update(None, None)
