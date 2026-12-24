"""tools/derive_csv_bulk.py writes through the blob store (plan step 1): R2 before T0, the self-hosted store
after it. Run END TO END (in process) on a one-parquet store with a recording store in place of the R2 store blob.csv_store() builds."""
import datetime as dt
import gzip
import hashlib
import json
import os
import sqlite3
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import csv_proof  # noqa: E402
from tools import derive_csv_bulk as dcb  # noqa: E402
from updater import blob  # noqa: E402

UTC = dt.timezone.utc


class R2:
    """head_object answers with the local file, until a test plants something else."""

    def __init__(self, root):
        self.root, self.planted, self.extra = root, None, []

    def get_paginator(self, _name):
        return self

    def paginate(self, Bucket, Prefix):                              # noqa: N803 - boto3's names
        data = self.root / "data"
        keys = [str(p.relative_to(data)).replace(os.sep, "/") for p in data.rglob("*.parquet")] + self.extra
        return [{"Contents": [{"Key": k} for k in keys if k.startswith(Prefix)]}]

    def head_object(self, Bucket, Key):                              # noqa: N803 - boto3's names
        body = (self.root / "data" / Key).read_bytes()
        return {"ContentLength": len(body), "ETag": f'"{self.planted or hashlib.md5(body).hexdigest()}"'}


class Store:
    bucket = "econ-data"

    def __init__(self, listed=()):
        self.put, self.listed = {}, list(listed)

    def list_modified(self, prefix):
        return [(k, t) for k, t in self.listed if k.startswith(prefix)]

    def put_atomic(self, key, data):
        self.put[key] = data


@pytest.fixture
def run(tmp_path, monkeypatch):
    root = tmp_path / "root"
    d = root / "data" / "clean_full" / "zzsrc"
    d.mkdir(parents=True)
    pq.write_table(pa.table({"series_key": pa.array(["A", "B"], pa.string()),
                             "obs_date": pa.array([dt.date(2020, 12, 31)] * 2, pa.date32()),
                             "value": pa.array([1.0, 2.0], pa.float64())}), str(d / "t.parquet"))
    monkeypatch.setattr(dcb, "ROOT", str(root))
    con = sqlite3.connect(str(root / "data" / "catalog.db"))
    con.execute("create table series (series_id text primary key, source_id text)")
    con.executemany("insert into series values (?, 'zzsrc')", [("zzsrc:A",), ("zzsrc:B",)])
    con.commit()
    con.close()
    from core import r2_util
    r2 = R2(root)
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: r2)
    import core.derive_csv as cdc
    monkeypatch.setattr(cdc, "_mirror_behind_store", lambda sources, sample=0: [])
    reg = tmp_path / "registry.yaml"
    reg.write_text("- source_id: zzsrc\n", encoding="utf-8")
    from updater import config as ucfg
    monkeypatch.setattr(ucfg, "REGISTRY", str(reg))
    # main() records its campaign in state.db (StateStore() -> config.STATE_DB). Unpatched, the first
    # version of this test wrote the CHECKOUT's data/_aqueduct/state.db, and the swap tests then built
    # their freshness projection from that empty file (26 failures in the whole-suite run).
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    monkeypatch.setattr(ucfg, "STATE_DIR", str(state_dir))
    monkeypatch.setattr(ucfg, "STATE_DB", str(state_dir / "state.db"))
    # R1204: after a clean put main() calls _durable_clear, which starts `updater.run --pull-state` as a CHILD
    # process in the real checkout, where none of these patches reach. Recorded, never run (and
    # tests/conftest.py fails any test that starts a state sync).
    cleared = []
    booked = []
    monkeypatch.setattr(dcb, "_durable_clear",
                        lambda source, booked_before: booked.append(booked_before) or cleared.append(source) or True)

    def go(store, *extra):
        monkeypatch.setenv("AQUEDUCT_BACKEND", "x")                       # then DELETED: the default route (R1200)
        monkeypatch.delenv("AQUEDUCT_BACKEND")
        from core import cutover
        monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no_flag" / "CUTOVER"))
        monkeypatch.setattr(blob, "R2Blob", lambda *a, **k: store)          # what csv_store() builds before T0
        monkeypatch.setattr(sys, "argv", ["derive_csv_bulk.py", "--source", "zzsrc", "--bucket", "econ-data",
                                          "--verify", "0", "--failed-keys-file", str(tmp_path / "failed.tsv"),
                                          *extra])
        return dcb.main()
    go.cleared, go.booked, go.catalogue = cleared, booked, root / "data" / "catalog.db"
    go.r2, go.registry, go.file = r2, reg, d / "t.parquet"
    return go


def test_plain_csvs_reach_put_atomic(run):
    store = Store()
    rc = run(store)
    assert rc in (0, None), rc
    assert len(store.put) == 2, list(store.put)
    body = next(iter(store.put.values()))
    assert body[:2] != b"\x1f\x8b", "the PLAIN csv: put_atomic gzips it and records its md5 (series_csv_put_args)"
    assert body.decode().startswith("series_id,obs_date,value")


def test_skip_newer_than_uses_the_store_listing_times(run):
    store0 = Store()
    run(store0)
    written = sorted(store0.put)
    old = dt.datetime(2026, 1, 1, tzinfo=UTC)
    new = dt.datetime(2026, 9, 24, 12, tzinfo=UTC)
    store = Store(listed=[(written[0], new), (written[1], old)])
    run(store, "--skip-newer-than", "2026-09-24T00:00:00Z")
    assert sorted(store.put) == [written[1]], "only what this campaign did NOT already write is re-put"
    # R1200 W14: an object written AT the cutoff is this campaign's (>=, not >)
    at = dt.datetime(2026, 9, 24, 0, 0, tzinfo=UTC)
    store = Store(listed=[(written[0], at), (written[1], old)])
    run(store, "--skip-newer-than", "2026-09-24T00:00:00Z")
    assert sorted(store.put) == [written[1]]


def test_the_copy_under_a_retired_key_form_gets_no_csv(run, monkeypatch):
    """imf_gfssoo_direct keeps wrong 7-slot keys as a copy (R1725). A CSV for one is a file no id reaches."""
    from jobs import ingest_imf_direct as ing
    from updater import key_form
    monkeypatch.setattr(ing, "key_forms", lambda s: (["X"], ["X", "Y"]))
    monkeypatch.setattr(key_form, "public_form", lambda k, pins, old: "A" if k == "B" and old == ["X", "Y"] else None)
    store = Store()
    run(store)
    assert len(store.put) == 1 and next(iter(store.put)).endswith("A.csv"), list(store.put)


def test_a_dry_run_says_why_a_catalogued_id_of_a_retired_key_form_keeps_a_debt(run, monkeypatch, capsys):
    """The store has the rows of zzsrc:B; "no row in the store" would send a person to look for lost data."""
    from jobs import ingest_imf_direct as ing
    from updater import key_form
    con = sqlite3.connect(str(run.catalogue))
    con.execute("insert into series values ('zzsrc:C', 'zzsrc')")
    con.commit()
    con.close()
    assert run(Store(), "--dry-run") == 0
    assert "RETIRED FORM" not in capsys.readouterr().out
    monkeypatch.setattr(ing, "key_forms", lambda s: (["X"], ["X", "Y"]))
    monkeypatch.setattr(key_form, "public_form", lambda k, pins, old: "A" if k == "B" and old == ["X", "Y"] else None)
    store = Store()
    assert run(store, "--dry-run") == 0 and store.put == {}
    out = capsys.readouterr().out
    assert "1 catalogued id(s) have no row" in out and "NO ROW zzsrc:C" in out and "NO ROW zzsrc:B" not in out
    assert "1 catalogued id(s) name a retired key form" in out
    assert "RETIRED FORM zzsrc:B, the public series is zzsrc:A" in out


def test_a_bucket_other_than_the_stores_is_refused(run):
    with pytest.raises(SystemExit, match="not the CSV store's bucket"):
        run(Store(), "--bucket", "other")


def test_a_clean_campaign_clears_its_debt(run):
    """R1213: go.cleared was recorded and never asserted - a tool that stopped clearing survived."""
    run(Store())
    assert run.cleared == ["zzsrc"]


@pytest.mark.parametrize("cutoff", [(), ("--skip-newer-than", "2026-09-24T00:00:00Z")], ids=["plain", "with-cutoff"])
def test_no_clear_writes_every_csv_and_never_touches_the_debt(run, capsys, cutoff):
    """The local state holds no debt row here. That is the case the cutoff check cannot see: a cloud pass booked the
    debt, the tool finds nothing locally, and the clear then pulls the authoritative row and removes it."""
    store = Store()
    assert run(store, "--no-clear", *cutoff) in (0, None)
    assert len(store.put) == 2 and run.cleared == []
    out = capsys.readouterr().out
    assert "NOT cleared (--no-clear" in out and "--source zzsrc --clear-owed-only" in out


def test_no_clear_with_clear_owed_only_is_refused(run):
    with pytest.raises(SystemExit):
        run(Store(), "--no-clear", "--clear-owed-only")
    assert run.cleared == []


def test_a_failed_upload_fails_the_run_and_clears_nothing(run, monkeypatch):
    """R1213: csv_bulk exiting 0 on errors, or counting a failed PUT as put, survived every test."""
    class Refusing(Store):
        def put_atomic(self, key, data, **kw):
            raise OSError("the store refused")
    monkeypatch.setattr(dcb, "_retry", lambda fn, what, tries=8: fn())      # one try, no waits
    assert run(Refusing()) == 1
    assert run.cleared == [], "a campaign with failed puts must not clear its debt"


def test_one_failed_put_among_good_ones_keeps_the_debt(run, monkeypatch):
    """R1218: with EVERY put failing, put == 0 blocked the clear on its own, so a mutant that ignored the error
    count survived. One good put and one failed one: put > 0, and the debt must still stand."""
    class Partial(Store):
        def put_atomic(self, key, data, **kw):
            if self.put:
                raise OSError("the store refused the second")
            self.put[key] = data
    monkeypatch.setattr(dcb, "_retry", lambda fn, what, tries=8: fn())
    store = Partial()
    assert run(store) == 1
    assert len(store.put) == 1 and run.cleared == [], "one put, one error: the debt stands"


@pytest.mark.parametrize("kind", ["ValueError", "CutoverRefused"])
def test_a_refusal_is_not_retried(monkeypatch, kind):
    """R1220 finding 4: _retry slept 7 times (~2 min) per key on a refusal that answers the same every time."""
    from core import cutover
    import time as _t
    monkeypatch.setattr(_t, "sleep", lambda s: pytest.fail("a refusal is not retried"))
    calls = []

    def refuse():
        calls.append(1)
        raise (ValueError("not gzip") if kind == "ValueError" else cutover.CutoverRefused("another writer"))
    with pytest.raises((ValueError, cutover.CutoverRefused)):
        dcb._retry(refuse, "PUT")
    assert calls == [1]


NOW = "2026-10-05T00:00:00+00:00"


@pytest.fixture
def clock(monkeypatch):
    from updater import state
    monkeypatch.setattr(state, "now_utc", lambda: NOW)


def _catalogue(run, sql):
    con = sqlite3.connect(str(run.catalogue))
    con.execute(sql)
    con.commit()
    con.close()


def test_the_clear_gets_the_start_of_the_run(run, clock):
    """A row that is booked during the run owes changes that the run did not read."""
    assert run(Store()) == 0
    assert run.booked == [NOW] and csv_proof.started_of("zzsrc") == NOW


def test_a_catalogued_id_that_is_not_written_keeps_the_debt(run):
    """No error, and every store series is written: the campaign cleared the debt of an id that it never saw."""
    _catalogue(run, "insert into series values ('zzsrc:C', 'zzsrc')")
    store = Store()
    assert run(store) == 1 and len(store.put) == 2
    assert run.cleared == [] and csv_proof.started_of("zzsrc") is None
    with open(csv_proof.missing_path("zzsrc"), encoding="utf-8") as f:
        assert f.read() == "zzsrc:C\n"


def test_a_source_without_catalogued_ids_is_written_and_proves_nothing(run):
    _catalogue(run, "delete from series")
    store = Store()
    assert run(store) == 0 and len(store.put) == 2
    assert run.cleared == [] and csv_proof.started_of("zzsrc") is None


def test_an_unreadable_catalogue_is_refused(run):
    _catalogue(run, "drop table series")
    store = Store()
    assert run(store) == 2 and store.put == {} and run.cleared == []


def test_what_a_skip_option_leaves_alone(run, clock):
    held = [("series/zzsrc%3AA.csv", dt.datetime(2026, 10, 1, tzinfo=UTC))]
    assert run(Store(listed=held), "--skip-existing") == 0, "as told"
    assert run.cleared == [] and csv_proof.started_of("zzsrc") is None
    assert run(Store(listed=held), "--skip-newer-than", "2026-09-30T02:00:00+02:00") == 0
    assert run.booked == [], "the file came after the cutoff: the CSV of A can be from an older one"
    old = dt.datetime(2026, 9, 1, tzinfo=UTC).timestamp()
    os.utime(run.file, (old, old))
    assert run(Store(listed=held), "--skip-newer-than", "2026-09-30T02:00:00+02:00") == 0
    assert run.booked == ["2026-09-30T00:00:00+00:00"], "the campaign began at the cutoff"


def test_the_clear_alone_asks_for_the_proof(run, clock, tmp_path, monkeypatch, capsys):
    def clear(*extra):
        monkeypatch.setattr(sys, "argv", ["x", "--source", "zzsrc", "--clear-owed-only", *extra])
        return dcb.main()
    assert clear() == 2 and run.cleared == [] and "REFUSING to clear zzsrc" in capsys.readouterr().out
    for bad in ({"source": "other"}, {"written": 1}, {"owed": 0, "written": 0}, {"started": ""}):
        p = tmp_path / "proof.json"
        p.write_text(json.dumps({"source": "zzsrc", "started": NOW, "owed": 2, "written": 2, **bad}), encoding="utf-8")
        assert clear("--proof", str(p)) == 2 and run.cleared == [], bad
    p.write_text(json.dumps({"source": "zzsrc", "started": NOW, "owed": 2, "written": 2}), encoding="utf-8")
    assert clear("--proof", str(p)) == 0 and run.booked == [NOW]
    run(Store())
    assert clear() == 0 and run.booked == [NOW] * 3


def test_a_cutoff_in_the_future_is_refused(run, clock):
    store = Store()
    with pytest.raises(SystemExit, match="later than now"):
        run(store, "--skip-newer-than", "2026-10-05T00:00:01Z")
    assert store.put == {} and run.cleared == []


def test_the_run_starts_before_it_looks_at_the_store(run, monkeypatch):
    import core.derive_csv as cdc
    seen = []
    monkeypatch.setattr(csv_proof, "begin", lambda: seen.append("begin") or NOW)
    monkeypatch.setattr(cdc, "_mirror_behind_store", lambda sources, sample=0: seen.append("check") or [])
    run(Store())
    assert seen == ["begin", "check"]


def test_a_file_that_is_not_the_stored_one_makes_no_proof(run, capsys):
    """The preflight looks at a sample; the proof needs every file."""
    run.r2.planted = "0" * 32
    store = Store()
    assert run(store) == 0 and len(store.put) == 2 and run.cleared == []
    assert "NO PROOF WILL BE MADE" in capsys.readouterr().out


LIVE_HALF = "clean_full/zzsrc/_live/t.parquet"


@pytest.mark.parametrize("option", [(), ("--allow-stale-mirror",), (csv_proof.MISSING_OK, "clean_full/zzsrc")])
def test_a_store_file_that_is_only_on_r2_refuses_the_campaign(run, capsys, option):
    """The CSVs would lack its rows. Only its full name permits it."""
    run.registry.write_text("- source_id: zzsrc\n  run_location: local\n", encoding="utf-8")
    run.r2.extra = [LIVE_HALF]
    store = Store()
    with pytest.raises(SystemExit) as e:
        run(store, *option)
    assert e.value.code == 2 and store.put == {} and LIVE_HALF in capsys.readouterr().out


@pytest.mark.parametrize("where,option,written", [
    ("local", "--allow-stale-mirror", 2), ("cloud", "--allow-stale-mirror", 0), ("local", None, 0)])
def test_a_source_that_was_never_on_r2_is_written_only_where_its_store_is_here(run, monkeypatch, where, option, written):
    run.registry.write_text(f"- source_id: zzsrc\n  run_location: {where}\n", encoding="utf-8")
    monkeypatch.setattr(run.r2, "paginate", lambda Bucket, Prefix: [{}])
    store = Store()
    if written:
        assert run(store, option) == 0
    else:
        with pytest.raises(SystemExit) as e:
            run(store, *([option] if option else []))
        assert e.value.code == 2
    assert len(store.put) == written


def test_a_store_file_that_lands_on_r2_during_the_campaign_makes_no_proof(run):
    class Late(Store):
        def put_atomic(self, key, data):
            super().put_atomic(key, data)
            run.r2.extra = [LIVE_HALF]
    store = Late()
    assert run(store) == 1 and len(store.put) == 2 and run.cleared == []


@pytest.mark.parametrize("option", [(), ("--allow-stale-mirror",)])
def test_a_named_file_is_permitted_and_makes_no_proof(run, capsys, option):
    run.registry.write_text("- source_id: zzsrc\n  run_location: local\n", encoding="utf-8")
    run.r2.extra = [LIVE_HALF]
    store = Store()
    assert run(store, csv_proof.MISSING_OK, LIVE_HALF, *option) == 0
    assert len(store.put) == 2 and run.cleared == []
    assert f"PERMITTED by {csv_proof.MISSING_OK} {LIVE_HALF}" in capsys.readouterr().out


def test_a_run_that_is_killed_leaves_no_older_proof(run, monkeypatch):
    """It wrote CSVs, perhaps from an older file, and never reached the count."""
    csv_proof.finish("zzsrc", "an earlier run", "2026-01-01T00:00:00+00:00", {"x"}, {"x"}, whole=True)
    assert csv_proof.started_of("zzsrc")

    def killed(*a):
        raise KeyboardInterrupt
    monkeypatch.setattr(csv_proof, "moved", killed)                  # the first call after the uploads
    store = Store()
    with pytest.raises(KeyboardInterrupt):
        run(store)
    assert len(store.put) == 2 and csv_proof.started_of("zzsrc") is None


@pytest.mark.parametrize("each_id_written", [False, True])
def test_a_file_that_a_pass_replaces_during_the_run_makes_no_proof(run, capsys, each_id_written):
    if not each_id_written:
        _catalogue(run, "insert into series values ('zzsrc:C', 'zzsrc')")
    csv_proof.finish("zzsrc", "an earlier run", "2026-01-01T00:00:00+00:00", {"x"}, {"x"}, whole=True)
    assert csv_proof.started_of("zzsrc")

    class Late(Store):
        def put_atomic(self, key, data):
            run.r2.planted = "0" * 32
            super().put_atomic(key, data)
    assert run(Late()) == 1 and run.cleared == [] and csv_proof.started_of("zzsrc") is None
    assert os.path.exists(csv_proof.missing_path("zzsrc")) != each_id_written, "the count runs also when a file changed"
    assert "t.parquet changed during the run" in capsys.readouterr().out


@pytest.mark.parametrize("local", [False, True])
def test_allow_stale_mirror_proves_only_a_source_whose_store_is_local(run, local):
    run.r2.planted = "0" * 32
    if local:
        run.registry.write_text("- source_id: zzsrc\n  run_location: local\n", encoding="utf-8")
    assert run(Store(), "--allow-stale-mirror") == 0
    assert run.cleared == (["zzsrc"] if local else [])


def test_a_dry_run_names_the_ids_without_a_store_row(run, capsys):
    """They keep the debt. The operator learned it only after the campaign."""
    _catalogue(run, "insert into series values ('zzsrc:C', 'zzsrc')")
    assert run(Store(), "--dry-run") == 0
    out = capsys.readouterr().out
    assert "1 catalogued id(s) have no row" in out and "NO ROW zzsrc:C" in out and "zzsrc:A\n" not in out
    _catalogue(run, "drop table series")
    assert run(Store(), "--dry-run") == 0 and "NOT KNOWN" in capsys.readouterr().out


def test_a_complete_campaign_removes_the_list_of_the_missing_ids(run):
    _catalogue(run, "insert into series values ('zzsrc:C', 'zzsrc')")
    assert run(Store()) == 1 and os.path.exists(csv_proof.missing_path("zzsrc"))
    csv_proof.finish("zzsrc", "a list", NOW, {"zzsrc:A"}, {"zzsrc:A"})
    assert os.path.exists(csv_proof.missing_path("zzsrc")), "a list does not speak for the whole source"
    _catalogue(run, "delete from series where series_id = 'zzsrc:C'")
    assert run(Store()) == 0 and not os.path.exists(csv_proof.missing_path("zzsrc"))
