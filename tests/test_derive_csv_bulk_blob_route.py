"""tools/derive_csv_bulk.py writes through the blob store (plan step 1): R2 before T0, the self-hosted store
after it. Run END TO END (in process) on a one-parquet store with a recording store in place of the R2 store blob.csv_store() builds."""
import datetime as dt
import gzip
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from tools import derive_csv_bulk as dcb  # noqa: E402
from updater import blob  # noqa: E402

UTC = dt.timezone.utc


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
    monkeypatch.setattr(dcb, "_durable_clear", lambda source: cleared.append(source) or True)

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
    go.cleared = cleared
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
