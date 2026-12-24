"""tools/derive_eia_tables.py --rewrite: an eia debt is cleared only by CSVs that this run wrote.

Without the option the tool skips every CSV that exists, however old. Real: the dataset files, the DuckDB stream, the
state store and derive_csv_bulk._durable_clear. Replaced: the CSV store, the comparison with R2, the writer guards."""
import datetime as dt
import json
import os
import subprocess
import sys
import types

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from core import csv_proof, derive_csv  # noqa: E402
from tools import derive_csv_bulk, derive_eia_tables as tool  # noqa: E402
from updater import blob, config, health, writer_lock  # noqa: E402
from updater import state as state_mod  # noqa: E402
from updater.state import StateStore  # noqa: E402

REAL_STORED_VERSIONS = tool._stored_versions
IDS = {"eia:PET.A", "eia:PET.B", "eia:NG.C", "eia:PET.A.x.D"}            # the last one: a legacy series id
EARLY, START, LATE = "2026-01-01T00:00:00+00:00", "2026-01-02T00:00:00+00:00", "2026-01-03T00:00:00+00:00"


class Rig:
    def __init__(self, tmp, mp):
        self.tmp, self.mp, self.put, self.fails, self.calls = tmp, mp, {}, set(), []
        store = tmp / "data" / "clean_full" / "eia"
        os.makedirs(store)
        os.makedirs(tmp / "logs")
        self.files = {}
        for name, keys in {"PET": ["PET.A.x.D", "PET.A.y.D", "PET.B.x.D", "PET.Z.x.D"], "NG": ["NG.C.x.M"]}.items():
            self.files[name] = str(store / f"{name}.parquet")
            pq.write_table(pa.table({"series_id": keys, "obs_date": pa.array([dt.date(2024, 1, 1)] * len(keys)),
                                     "value": [1.0] * len(keys)}), self.files[name])
        self.version = {n: "v1" for n in self.files}
        self.ids = set(IDS)
        mp.setattr(tool, "ROOT", str(tmp))
        mp.setattr(writer_lock, "LOCK_DIR", str(tmp / "logs"))
        mp.setattr(csv_proof, "PROOF_DIR", str(tmp / "logs"))
        mp.setattr(tool, "STORE", str(store))
        mp.setenv("ECONDL_DATA", str(store.parent))
        mp.setattr(tool, "_catalogued", lambda: set(self.ids))
        self.not_stored = []
        mp.setattr(tool, "_stored_versions", lambda paths, bucket: (
            {p: self.version[os.path.basename(p)[:-8]] for p in paths}, list(self.not_stored)))
        self.only_on_r2 = []
        mp.setattr(csv_proof, "unseen", lambda paths, bucket, root: list(self.only_on_r2))
        mp.setattr(csv_proof, "refuse_missing", self.refuse)
        self.arrived = []
        mp.setattr(csv_proof, "stock", lambda names, bucket, root: None)
        mp.setattr(csv_proof, "arrived", lambda before, bucket: list(self.arrived))
        self.on_put = lambda key: None

        def put(_store, key, body):
            self.on_put(key)
            if key in self.fails:
                raise derive_csv._PutFailed("planted")
            self.put[key] = body
        mp.setattr(derive_csv, "_put_with_backoff", put)
        # every object exists already: an existing file is no proof
        mp.setattr(blob, "csv_store", lambda bucket=None, **k: types.SimpleNamespace(
            list_keys=lambda prefix: [self.key(i) for i in self.ids]))
        mp.setattr(derive_csv_bulk, "ROOT", str(tmp))
        mp.setattr(derive_csv_bulk, "_writers_quiet", lambda manual, window_min=30: True)
        mp.setattr(subprocess, "run", lambda args, **k: self.calls.append(args[-1]) or types.SimpleNamespace(
            stdout="", returncode=0))
        mp.setattr(config, "STATE_DIR", str(tmp / "st"))
        mp.setattr(config, "STATE_DB", str(tmp / "st" / "state.db"))
        self.now(EARLY)
        st = StateStore()
        st.note_full_rederive_owed("eia", note="planted")
        st.db.close()
        self.now(START)

    def now(self, t):
        self.mp.setattr(state_mod, "now_utc", lambda: t)

    def refuse(self, names, bucket, root):
        if self.only_on_r2:
            raise SystemExit(2)

    @staticmethod
    def key(cid):
        return "series/" + cid.replace(":", "%3A") + ".csv"

    def run(self, *args):
        self.put = {}
        self.mp.setattr(sys, "argv", ["derive_eia_tables.py", "--bucket", "econ-data", "--verify", "0", *args])
        return tool.main()

    def owed(self):
        st = StateStore()
        try:
            return bool(st.full_rederives_owed())
        finally:
            st.db.close()


@pytest.fixture
def rig(tmp_path, monkeypatch):
    for k in ("AQUEDUCT_BACKEND", "ECONDL_ROOT"):
        monkeypatch.delenv(k, raising=False)
    return Rig(tmp_path, monkeypatch)


def test_without_the_option_nothing_is_written_and_the_debt_stands(rig, capsys):
    assert rig.run() == 0 and rig.put == {} and rig.owed()
    assert "pays no debt" in capsys.readouterr().out


def test_a_rewrite_writes_every_catalogue_id_and_clears_the_debt(rig, capsys):
    assert rig.run("--rewrite") == 0
    assert set(rig.put) == {rig.key(i) for i in IDS}, "PET.Z has no catalogue id"
    assert rig.put[rig.key("eia:PET.A")] == (b"series_id,obs_date,value\nPET.A.x.D,2024-01-01,1.0\n"
                                             b"PET.A.y.D,2024-01-01,1.0\n")
    assert b"PET.A.y.D" not in rig.put[rig.key("eia:PET.A.x.D")]
    assert not rig.owed() and rig.calls == ["--pull-state", "--push-state"]
    assert "owed 4, written 4, not written 0" in capsys.readouterr().out


def test_one_failed_put_keeps_the_debt_and_names_the_id(rig):
    rig.fails = {rig.key("eia:PET.B")}
    assert rig.run("--rewrite") == 1 and rig.owed() and rig.calls == []
    left = rig.tmp / "logs" / "eia_csv_not_written.txt"
    assert left.read_text(encoding="utf-8") == "eia:PET.B\n"
    assert rig.run("--clear-only") == 2 and rig.owed(), "an incomplete run leaves no receipt"
    rig.fails = set()
    assert rig.run("--ids-file", str(left)) == 0 and list(rig.put) == [rig.key("eia:PET.B")]
    assert rig.owed(), "the row owes the whole source, and this run wrote one id of it"


def test_a_catalogue_id_without_any_row_keeps_the_debt(rig, capsys):
    rig.ids.add("eia:PET.GONE")
    assert rig.run("--rewrite") == 1 and rig.owed()
    assert "NO ROW eia:PET.GONE" in capsys.readouterr().out
    assert rig.run("--rewrite", "--dry-run") == 0 and rig.put == {}
    out = capsys.readouterr().out
    assert "5 ids owed; 1 of them have no row" in out and out.count("NO ROW") == 1


def test_a_failed_run_takes_the_receipt_of_the_run_before_it(rig):
    assert rig.run("--rewrite", "--no-clear") == 0 and rig.owed() and rig.calls == []
    rig.fails = {rig.key("eia:PET.B")}
    assert rig.run("--rewrite") == 1
    assert rig.run("--clear-only") == 2 and rig.owed()


@pytest.mark.parametrize("later", ["--ids-file", "without an option"])
def test_a_later_run_that_writes_csvs_takes_the_receipt(rig, later):
    """Its file changed during the run, so a CSV can be older than the store: the older receipt does not speak for it."""
    assert rig.run("--rewrite", "--no-clear") == 0 and os.path.exists(tool._receipt_path())
    ids = rig.tmp / "ids.txt"
    ids.write_text("eia:PET.A\n", encoding="utf-8")
    rig.on_put = lambda key: rig.version.update(PET="v2")
    if later == "--ids-file":
        assert rig.run("--ids-file", str(ids)) == 1 and rig.put
    else:
        rig.mp.setattr(blob, "csv_store", lambda bucket=None, **k: types.SimpleNamespace(list_keys=lambda prefix: []))
        assert rig.run() == 0 and rig.put
    assert rig.run("--clear-only") == 2 and rig.owed() and rig.calls == []


def test_the_clear_can_be_repeated_from_the_receipt(rig, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(derive_csv_bulk, "_writers_quiet", lambda manual, window_min=30: False)
        assert rig.run("--rewrite") == 1 and rig.owed()
    assert rig.run("--clear-only") == 0 and rig.put == {} and not rig.owed()


@pytest.mark.parametrize("booked", [START, LATE])
def test_a_debt_booked_after_the_start_is_not_cleared(rig, booked):
    assert rig.run("--rewrite", "--no-clear") == 0
    rig.now(booked)
    st = StateStore()
    st.note_full_rederive_owed("eia", note="a later pass")
    st.db.close()
    assert rig.run("--clear-only") == 1 and rig.owed() and "--push-state" not in rig.calls


def test_a_receipt_that_does_not_show_a_complete_run_clears_nothing(rig):
    with open(tool._receipt_path(), "w", encoding="utf-8") as f:
        json.dump({"started": START, "owed": 4, "written": 3}, f)
    assert rig.run("--clear-only") == 2 and rig.owed()


def test_a_file_that_is_not_the_stored_one_is_refused(rig):
    rig.not_stored = ["differs: planted"]
    assert rig.run("--rewrite") == 2 and rig.put == {} and rig.owed()


def test_a_store_file_that_comes_during_the_run_keeps_the_debt(rig, capsys):
    rig.arrived = ["clean_full/eia/NEW.parquet"]
    assert rig.run("--rewrite") == 1 and rig.owed() and rig.calls == []
    assert "NEW.parquet" in capsys.readouterr().out


def test_a_store_file_that_is_only_on_r2_is_refused(rig, capsys):
    rig.only_on_r2 = ["only on R2: clean_full/eia/NEW.parquet"]
    assert rig.run("--rewrite") == 2 and rig.put == {} and rig.owed()
    assert "clean_full/eia/NEW.parquet" in capsys.readouterr().out
    rig.mp.setattr(blob, "csv_store", lambda bucket=None, **k: types.SimpleNamespace(list_keys=lambda prefix: []))
    with pytest.raises(SystemExit):
        rig.run()
    assert rig.put == {}


@pytest.mark.parametrize("verdict", ["equal", "differs", "unproven"])
def test_only_a_file_equal_to_the_stored_object_has_a_version(monkeypatch, verdict):
    from core import cutover, r2_util
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: None)
    monkeypatch.setattr(derive_csv, "_compare_one", lambda s3, bucket, p, root: {
        "verdict": verdict, "local": p, "r2": "r", "rec": ("k", 1, 2, "etag", "md5")})
    got, bad = REAL_STORED_VERSIONS(["PET.parquet"], "econ-data")
    assert (got, len(bad)) == (({"PET.parquet": "etag"}, 0) if verdict == "equal" else ({}, 1))


@pytest.mark.parametrize("how", ["--rewrite", "--ids-file"])
def test_a_file_that_changes_during_the_run_is_named(rig, capsys, how):
    """No debt row speaks for the CSVs that were written from the older file, so the run itself must."""
    ids = rig.tmp / "ids.txt"
    ids.write_text("eia:PET.A\n", encoding="utf-8")
    rig.on_put = lambda key: rig.version.update(PET="v2")
    assert rig.run(*([how] if how == "--rewrite" else [how, str(ids)])) == 1 and rig.owed()
    assert "PET.parquet changed during the run" in capsys.readouterr().out


@pytest.mark.parametrize("how", ["--rewrite", "--ids-file"])
def test_the_run_stops_when_a_heavy_pass_starts(rig, capsys, how):
    """The pass can replace a dataset and make its CSVs; an older row must not go over them."""
    ids = rig.tmp / "ids.txt"
    ids.write_text("eia:NG.C\neia:PET.A\neia:PET.B\n", encoding="utf-8")
    rig.on_put = lambda key: (rig.tmp / "logs" / "local_heavy.lock").write_text("1", encoding="utf-8")
    assert rig.run("--workers", "1", *([how] if how == "--rewrite" else [how, str(ids)])) == 1
    assert len(rig.put) == 1 and rig.owed() and "STOPPED" in capsys.readouterr().out


def test_a_run_beside_another_writer_is_refused(rig):
    """The lock names a process that lives: the one that started this test."""
    (rig.tmp / "logs" / "eia_writer.lock").write_text(json.dumps(
        {"pid": os.getppid(), "started": writer_lock._start_time(os.getppid())}), encoding="utf-8")
    with pytest.raises(SystemExit, match="REFUSING tools/derive_eia_tables.py"):
        rig.run("--rewrite")
    assert rig.put == {} and rig.owed()


def test_the_check_before_the_write_counts_only_what_it_compared(rig, capsys):
    """An id without a row was counted as byte-identical, and an id of no dataset file stopped the tool."""
    rig.mp.setattr(derive_csv, "_series_csv_bytes", lambda sid: tool._csv_bytes([("PET.B.x.D", dt.date(2024, 1, 1), 1.0)]))
    rig.ids = {"eia:PET.B", "eia:PET.GONE", "eia:NONE.X"}
    assert rig.run("--rewrite", "--dry-run", "--verify", "9") == 0
    assert "verify: 1/1 byte-identical to the resolver; 2 of the sample" in capsys.readouterr().out
    rig.ids = {"eia:PET.GONE"}
    assert rig.run("--rewrite", "--verify", "9") == 1 and rig.put == {}
    assert "REFUSING to write" in capsys.readouterr().out, "nothing compared is not a pass; the 1 above comes also from the row"


def test_it_stops_when_the_store_does_not_answer(rig, capsys):
    rig.mp.setattr(tool, "MAX_FAILED_IN_A_ROW", 2)
    tried = []
    rig.on_put = tried.append
    rig.fails = {rig.key(i) for i in IDS}
    assert rig.run("--rewrite", "--workers", "1") == 1 and len(tried) == 2 and rig.owed()
    assert "STOPPED: 2 uploads in a row failed" in capsys.readouterr().out
    tried.clear()
    rig.fails = {rig.key("eia:NG.C"), rig.key("eia:PET.B")}              # a success between two failures
    rig.ids = {"eia:NG.C", "eia:PET.A", "eia:PET.B"}
    assert rig.run("--rewrite", "--workers", "1") == 1 and len(tried) == 3
    assert "STOPPED" not in capsys.readouterr().out


def test_a_complete_rewrite_removes_the_list_of_the_missing_ids(rig):
    left = rig.tmp / "logs" / "eia_csv_not_written.txt"
    rig.fails.add(rig.key("eia:PET.A"))
    assert rig.run("--rewrite") == 1 and left.exists()
    rig.fails.clear()
    ids = rig.tmp / "ids.txt"
    ids.write_text("eia:PET.B\n", encoding="utf-8")
    assert rig.run("--ids-file", str(ids)) == 0 and left.exists(), "a list does not speak for the whole source"
    assert rig.run("--rewrite") == 0 and not left.exists()


def test_another_prefix_is_refused(rig):
    assert rig.run("--rewrite", "--prefix", "series/x") == 2 and rig.put == {} and rig.owed()


def test_a_heavy_pass_an_unknown_id_and_an_empty_list_are_refused(rig):
    ids = rig.tmp / "ids.txt"
    ids.write_text("eia:PET.A\neia:NOT.IN.CATALOGUE\n", encoding="utf-8")
    assert rig.run("--ids-file", str(ids)) == 2 and rig.put == {}
    ids.write_text("# none\n", encoding="utf-8")
    assert rig.run("--ids-file", str(ids)) == 2
    (rig.tmp / "logs" / "local_heavy.lock").write_text("1", encoding="utf-8")
    assert rig.run("--rewrite") == 2 and rig.put == {} and rig.owed()


def test_the_other_clear_tool_refuses_eia_and_health_names_this_one(rig, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["derive_csv_bulk.py", "--source", "eia", "--clear-owed-only"])
    assert derive_csv_bulk.main() == 2 and rig.owed()
    assert "by tools/derive_eia_tables.py --rewrite" in capsys.readouterr().out, "not a refusal for another reason"
    st = StateStore()
    try:
        row = next(r for r in health.assess(store=st)["sources"] if r["source"] == "eia")
    finally:
        st.db.close()
    assert "derive_eia_tables.py --bucket econ-data --rewrite" in row["attention"][0]
