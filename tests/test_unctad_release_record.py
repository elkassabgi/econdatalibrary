"""The release record of the three unctad stores that were built by hand (2026-12-24): the same release is "no change"
without a walk, a store without a record is never guessed at, and the first record is proved by
tools/prove_unctad_release.py. The real module, the real job, a fake API (tests/_unctad_fake.py)."""
import glob
import json
import os
import re
import sys

import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import _unctad_fake as F  # noqa: E402
import jobs.ingest_unctad_ds as j  # noqa: E402
import prove_unctad_release as P  # noqa: E402
from updater.strategies.bulk_snapshot_if_changed import BulkSnapshotIfChanged  # noqa: E402
from updater.strategies.fetchers import _unctad as U  # noqa: E402
from updater.strategies.fetchers import unctad_tradefoodcatbyproc as T  # noqa: E402

SID, DS = "unctad_tradefoodcatbyproc", "US.TradeFoodCatByProc"
TRIO = ["unctad_biotrademerch", "unctad_tradefoodcatbyproc", "unctad_tradefoodprocbycat"]
BASE = "10009|2026-08-05T13:55:36"


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setenv("AQUEDUCT_UNCTAD_PARSE_WORKERS", "1")          # no child process for each part
    clock = F.FakeClock()
    api = F.FakeApi(clock)
    F.install(j, U, str(tmp_path), api, clock, setattr_=monkeypatch.setattr)
    orch = type(sys)("updater.orchestrate")
    orch._RUN_DEADLINE_TS = None
    monkeypatch.setitem(sys.modules, "updater.orchestrate", orch)
    store = os.path.join(str(tmp_path), "clean_full", SID, f"{SID}.parquet")
    return type("Env", (), {"api": api, "store": store, "record": store + ".release.json", "root": str(tmp_path)})


def _built_by_hand(env):
    """The store and the chunks as the build of August left them: no record, no state."""
    env.api.up = "base"
    assert T.update(None, None).status == "ok"
    for p in glob.glob(env.store + ".*") + glob.glob(os.path.join(os.path.dirname(env.store), "_*.json")):
        os.remove(p)
    with open(os.path.join(j._spill_dir(DS), "_token.txt"), "w", encoding="utf-8") as fh:
        fh.write("10009")                                 # the old form: the bare version
    env.api.log.clear()


def _asked(env):
    return sorted({k for k, _d in env.api.log})


def _prove(*extra, token=BASE, expect=("M0100=720", "M2200=720")):
    return P.main([DS, "--token", token, *[x for e in expect for x in ("--expect", e)], *extra])


def test_only_the_three_are_assembled_on_disk_with_a_record_of_their_file():
    got = [os.path.basename(p)[:-3] for p in sorted(glob.glob(os.path.join(ROOT, "updater", "strategies", "fetchers",
                                                                            "unctad_*.py")))
           if re.search(r"make\([^)]*disk=True", open(p, encoding="utf-8").read())]
    assert got == TRIO


def test_the_same_release_is_no_change_after_one_get_and_the_token_reaches_the_state(env):
    env.api.up = "base"
    first = T.update(None, None)
    assert first.status == "ok" and first.new_vintage == BASE
    size = os.stat(env.store).st_mtime_ns
    env.api.log.clear()
    s = BulkSnapshotIfChanged()
    unit = type("Unit", (), {"source_id": SID, "unit_id": "_all", "config": {}})
    # the state has no token, as for the three today: the check says "changed", the record answers
    assert s.detect_change(unit, {"upstream_vintage": None, "status": "transient_fail"}) == BASE
    res = s.run(unit, None)
    assert (res.status, res.new_vintage, res.merged_rows, res.changed_keys) == ("no_change", BASE, 0, {})
    assert res.obs == 1440 and res.last_obs_date == "2009-12-31"
    assert _asked(env) == ["meta"] and os.stat(env.store).st_mtime_ns == size
    # and with that token in the state the next check does not even start the update
    assert s.detect_change(unit, {"upstream_vintage": BASE, "status": "no_change"}) is None


def test_a_new_release_walks_and_is_recorded(env):
    env.api.up = "base"
    T.update(None, None)
    env.api.log.clear()
    env.api.up = "rev"
    res = T.update(None, None)
    assert "leaf" in _asked(env) and res.new_vintage.startswith("10010|")
    assert U._proved_release(env.store)["token"] == res.new_vintage


def test_a_store_without_a_record_is_not_guessed_at(env):
    _built_by_hand(env)
    U_token_only = {"ds": DS, "token": BASE, "utc": "2026-12-24T00:00:00Z"}      # the form without a print
    for text in (None, b"not json", b"[]", json.dumps(U_token_only).encode(),
                 json.dumps({**U_token_only, "store": ""}).encode()):
        if text is not None:
            with open(env.record, "wb") as fh:
                fh.write(text)
        assert U._proved_release(env.store) is None, text


def test_a_record_of_another_file_is_not_used(env, capsys):
    env.api.up = "base"
    T.update(None, None)
    t = pq.read_table(env.store)
    pq.write_table(t.slice(0, t.num_rows - 1), env.store)          # an older copy came back: one row fewer
    assert U._proved_release(env.store) is None and "ANOTHER file" in capsys.readouterr().out
    env.api.log.clear()
    res = T.update(None, None)
    assert res.status == "ok"                                      # it walked (over the chunks on disk) and merged
    assert pq.read_metadata(env.store).num_rows == 1440


def test_the_first_record_is_proved_and_then_the_pass_does_not_walk(env, capsys):
    _built_by_hand(env)
    assert _prove() == 0 and not os.path.exists(env.record), "without --apply nothing is written"
    assert _prove("--apply") == 0
    rec = json.load(open(env.record, encoding="utf-8"))
    assert rec["token"] == BASE and rec["rows"] == 1440 and rec["last_obs"] == "2009-12-31" and rec["proof"]
    env.api.log.clear()
    res = T.update(None, None)
    assert res.status == "no_change" and res.new_vintage == BASE and _asked(env) == ["meta"]
    capsys.readouterr()
    assert _prove("--apply") == 0 and "already" in capsys.readouterr().out


@pytest.mark.parametrize("case, says", [
    ("count", "M0100: the store has 720 rows, 719 were written down"),
    ("measure", "the release has the measures"),
    ("publisher moved", "the publisher's release is"),
    ("old chunks", "not shown to be of this release"),
    ("no chunks", "not shown to be of this release"),
    ("other version", "not shown to be of this release"),
])
def test_what_is_not_proved_writes_nothing(env, capsys, case, says):
    _built_by_hand(env)
    spill, kw = j._spill_dir(DS), {}
    if case == "count":
        kw["expect"] = ("M0100=719", "M2200=720")
    elif case == "measure":
        kw["expect"] = ("M0100=720",)
    elif case == "publisher moved":
        env.api.up = "rev"
    elif case == "old chunks":                              # one chunk from before the release was issued
        os.utime(sorted(glob.glob(os.path.join(spill, "*.csv")))[0], (1_785_000_000, 1_785_000_000))
    elif case == "no chunks":
        for p in glob.glob(os.path.join(spill, "*.csv")):
            os.remove(p)
    else:
        with open(os.path.join(spill, "_token.txt"), "w", encoding="utf-8") as fh:
            fh.write("10008")
    assert _prove("--apply", **kw) == 1
    out = capsys.readouterr().out
    assert says in out and "nothing written" in out and not os.path.exists(env.record), out


def test_a_store_that_changes_before_the_write_gets_no_valid_record(env, monkeypatch, capsys):
    """Review U1: the record names the file that was proved, not the one that is there at the write."""
    _built_by_hand(env)
    real = U._save_release

    def replaced_first(path, *a, **k):
        t = pq.read_table(path)
        pq.write_table(t.slice(0, t.num_rows - 1), path)
        return real(path, *a, **k)
    monkeypatch.setattr(U, "_save_release", replaced_first)
    assert _prove("--apply") == 1 and "NOT WRITTEN" in capsys.readouterr().out
    assert U._proved_release(env.store) is None, "a later pass must walk"


def test_the_tool_does_not_run_before_the_switch(env, monkeypatch):
    monkeypatch.setattr(P.blob, "_r2_routed", lambda: object())
    with pytest.raises(SystemExit, match="after T0"):
        _prove("--apply")
    for bad in ("M0100", "0100=5", "M0100=x"):
        with pytest.raises(SystemExit, match="--expect"):
            P.expected([bad])
