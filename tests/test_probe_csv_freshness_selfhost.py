"""tools/probe_csv_freshness.py after T0 (plan: LOCAL + a scheduler): the served CSVs are the self-hosted store's,
the store they are judged against is the live checkout's (so it refuses to run from anywhere else), the mirror
gate has nothing to compare (one store), and the rotation bookmark is the local file only - nothing reaches R2.
The ids come from the catalogue copy that users see; the live catalogue is never opened (review round 7, W5).
Before T0 unchanged."""
import gzip
import json
import os
import sqlite3
import sys

import pytest

from core import catalog_path, cutover, r2_util
from updater import blob
from updater import config as updater_config

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
from tools import probe_csv_freshness as P  # noqa: E402
import served_generation as sg  # noqa: E402
from blobstore import BlobStore  # noqa: E402
from updater.state import StateStore  # noqa: E402

CSV = b"series_id,obs_date,value\nk,2024-01-01,1\n"


def _served_copy(gen, homes=((("zz:a", "zz:b"), {"zz": 2}), (("clim:a",), {"clim": 1}))):
    """A generation as the origin holds it: the primary and the climate database, and miniflare's own file."""
    d = gen / os.path.join(*sg.SLOT_DIR)
    d.mkdir(parents=True)
    for i, (rows, counts) in enumerate(homes):
        c = sqlite3.connect(str(d / f"db{i}.sqlite"))
        c.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, metadata TEXT)")
        c.execute("CREATE TABLE source (source_id TEXT)")
        c.execute("CREATE TABLE source_counts (source_id TEXT, n INTEGER)")
        c.executemany("INSERT INTO series VALUES (?, ?, ?)",
                      [(r, r.split(":")[0], json.dumps({"product_id": r})) for r in rows])
        c.executemany("INSERT INTO source VALUES (?)", [(s,) for s in counts])
        c.executemany("INSERT INTO source_counts VALUES (?, ?)", list(counts.items()))
        c.commit()
        c.close()
    c = sqlite3.connect(str(d / "metadata.sqlite"))
    c.execute("CREATE TABLE other (x)")
    c.commit()
    c.close()


def _state(tmp_path):
    return StateStore(str(tmp_path / "state.db"))


@pytest.fixture
def t0(tmp_path, monkeypatch):
    from econdl import _catalog
    live = tmp_path / "live"
    (live / "data").mkdir(parents=True)
    build = live / "data" / "catalog.db"
    with sqlite3.connect(build) as c:                        # the live catalogue, with a source that users do not see yet
        c.execute("CREATE TABLE series (series_id TEXT, source_id TEXT)")
        c.execute("INSERT INTO series VALUES ('live_only:a', 'live_only')")
    c.close()
    _served_copy(tmp_path / "gen-1", homes=((("zz:a", "zz:b"), {"zz": 2}), ((), {})))
    monkeypatch.setattr(sg, "active", lambda *a, **k: {"gen": str(tmp_path / "gen-1")})
    monkeypatch.setattr(catalog_path, "connect", lambda *a, **k: pytest.fail("the live catalogue was opened after T0"))
    monkeypatch.setattr(_catalog, "get_series", _catalog.get_series)      # main() replaces both: put them back
    monkeypatch.setattr(_catalog, "connect", _catalog.connect)
    monkeypatch.setattr(updater_config, "STATE_DB", str(tmp_path / "state.db"))
    _state(tmp_path).close()
    BlobStore(str(tmp_path / "blobs"), create=True)
    monkeypatch.setattr(blob, "SELFHOST_BLOB_ROOT", str(tmp_path / "blobs"))
    sb = blob.SelfhostBlob()
    sb.put_atomic("series/zz%3Aa.csv", CSV)                  # before T0: gzip at rest, as served
    sb.put_atomic("series/zz%3Ab.csv", CSV.replace(b",1\n", b",2\n"))
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    monkeypatch.setattr(catalog_path, "LIVE_STORE_ROOT", str(live))
    monkeypatch.setattr(catalog_path, "BUILD_PATH", str(build))
    monkeypatch.setattr(catalog_path, "LOCK_PATH", str(tmp_path / "lock" / "writer.lock"))
    monkeypatch.setattr(blob, "_code_root", lambda: str(live))
    monkeypatch.setattr(updater_config, "ROOT", str(live))
    monkeypatch.setattr(updater_config, "DATA_ROOT", str(live / "data" / "clean_full"))
    monkeypatch.delenv("ECONDL_DATA", raising=False)
    monkeypatch.delenv("ECONDL_CATALOG", raising=False)
    monkeypatch.setattr(P, "_cursor_local", lambda: str(tmp_path / "state" / "csv_freshness_cursor.json"))
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: pytest.fail("R2 reached after T0"))
    import core.derive_csv as dc
    monkeypatch.setattr(dc, "_series_csv_bytes", lambda sid: CSV)     # what the store derives now
    (tmp_path / "CUTOVER").write_text("")
    return tmp_path


def test_after_t0_served_bytes_come_from_the_self_hosted_store(t0, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["probe_csv_freshness.py", "--source", "zz", "--sample", "5"])
    assert P.main() == 1, "zz:b is served with a different value: stale"
    out = capsys.readouterr().out
    assert "STALE  zz" in out and "1/2 differ" in out
    assert "Repair: python tools/make_servable.py" in out, "after T0 the repair is make_servable, not the R2 tool"


def test_after_t0_a_matching_store_is_clean_and_the_bookmark_is_local(t0, monkeypatch):
    sb = blob.SelfhostBlob()
    with catalog_path.writer_lock():
        sb.put_atomic("series/zz%3Ab.csv", CSV)
    monkeypatch.setattr(sys, "argv", ["probe_csv_freshness.py", "--sources", "5", "--sample", "5"])
    assert P.main() == 0
    assert P._load_cursor(None) == "zz", "the rotation bookmark is the local file"


def test_after_t0_a_killed_probe_does_not_start_at_the_same_source_again(t0, monkeypatch):
    """run_daily_gate.ps1 kills it at its limit. The bookmark must already stand at the source that took the time."""
    class Killed(BaseException):
        pass

    def slow(sid):
        raise Killed
    import core.derive_csv as dc
    monkeypatch.setattr(dc, "_series_csv_bytes", slow)
    monkeypatch.setattr(sys, "argv", ["probe_csv_freshness.py", "--sources", "5", "--sample", "5"])
    assert P._load_cursor(None) == "", "precondition: no bookmark"
    with pytest.raises(Killed):
        P.main()
    assert P._load_cursor(None) == "zz"


def test_after_t0_the_ids_and_rows_come_from_both_databases_of_the_served_copy(t0, monkeypatch):
    _served_copy(t0 / "gen-2")
    monkeypatch.setattr(sg, "active", lambda *a, **k: {"gen": str(t0 / "gen-2")})
    copy = P._Served()
    assert copy.sources() == {"zz", "clim"}
    assert copy.ids("zz") == ["zz:a", "zz:b"] and copy.ids("clim") == ["clim:a"] and copy.ids("z") == []
    assert copy.row("clim:a")["source_id"] == "clim" and copy.row("zz:none") is None


def test_after_t0_a_resolver_that_asks_the_catalogue_gets_the_copys_row(t0, monkeypatch):
    """econdl finds the file of one kind of id through the row's metadata, and it opened the live catalogue for it."""
    from econdl import _catalog
    seen = []

    def derive(sid):
        seen.append(json.loads(_catalog.get_series(sid)["metadata"])["product_id"])
        with pytest.raises(RuntimeError, match="does not open the live catalogue"):
            _catalog.connect()
        return CSV
    import core.derive_csv as dc
    monkeypatch.setattr(dc, "_series_csv_bytes", derive)
    monkeypatch.setattr(sys, "argv", ["probe_csv_freshness.py", "--source", "zz", "--sample", "5"])
    P.main()
    assert sorted(seen) == ["zz:a", "zz:b"]


@pytest.mark.parametrize("plant", ["router", "copy"])
def test_after_t0_a_copy_that_cannot_be_read_is_2_and_not_a_pass(t0, monkeypatch, capsys, plant):
    def down(*a, **k):
        raise ConnectionRefusedError("planted")
    monkeypatch.setattr(sg, "active", down if plant == "router" else lambda *a, **k: {"gen": str(t0 / "absent")})
    monkeypatch.setattr(sys, "argv", ["probe_csv_freshness.py", "--source", "zz"])
    assert P.main() == 2 and "COULD NOT LOOK" in capsys.readouterr().out


def _probe_zz(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["probe_csv_freshness.py", "--source", "zz", "--sample", "5"])
    return P.main()


def test_after_t0_a_source_that_a_pass_has_open_is_in_work_and_not_stale(t0, monkeypatch, capsys):
    st = _state(t0)
    assert st.claim_lease("zz/_all", owner="pass", ttl_s=3600)
    assert _probe_zz(monkeypatch) == 0, "zz:a was compared and is identical"
    out = capsys.readouterr().out
    assert "IN WORK zz" in out and "1/2 differ" in out and "STALE" not in out and "superseded" not in out
    st.release_lease("zz/_all", owner="pass")
    assert st.claim_lease("zzz/_all", owner="pass", ttl_s=3600), "another source with the same first letters"
    st.close()
    assert _probe_zz(monkeypatch) == 1


def test_after_t0_a_csv_that_waits_in_the_queue_is_in_work_until_its_third_try(t0, monkeypatch, capsys):
    st = _state(t0)
    st.enqueue_csv_retry("zz", ["zz:a"], error="planted")
    assert _probe_zz(monkeypatch) == 1, "the stale one is zz:b, and it does not wait"
    st.enqueue_csv_retry("zz", ["zz:b"], error="planted")
    assert _probe_zz(monkeypatch) == 0 and "IN WORK zz" in capsys.readouterr().out
    for _ in range(P.IN_WORK_TRIES - 1):
        st.enqueue_csv_retry("zz", ["zz:b"], error="planted")
    st.close()
    assert _probe_zz(monkeypatch) == 1


def test_after_t0_an_unreadable_state_hides_nothing(t0, monkeypatch, capsys):
    monkeypatch.setattr(updater_config, "STATE_DB", str(t0 / "absent.db"))
    assert _probe_zz(monkeypatch) == 1 and "cannot be read" in capsys.readouterr().out


def test_after_t0_the_probe_refuses_another_checkout(t0, monkeypatch):
    monkeypatch.setattr(blob, "_code_root", lambda: str(t0 / "a_worktree"))
    monkeypatch.setattr(sys, "argv", ["probe_csv_freshness.py", "--source", "zz"])
    with pytest.raises(cutover.CutoverRefused, match="R1203"):
        P.main()


def test_after_t0_the_mirror_gate_has_nothing_to_compare(t0):
    assert P._mirror_matches_store("zz") is True


def test_gzip_at_rest_is_inflated_before_the_comparison(t0, monkeypatch, capsys):
    """R1230: this test once checked only its own fixture. It runs the probe: both objects are stored gzipped,
    both inflate to what the store derives, so both are identical - compared as bytes they would all differ."""
    sb = blob.SelfhostBlob()
    with catalog_path.writer_lock():
        sb.put_atomic("series/zz%3Ab.csv", CSV)
    for key in ("series/zz%3Aa.csv", "series/zz%3Ab.csv"):
        stored = sb.get(key)
        assert stored[:2] == b"\x1f\x8b" and stored != CSV and gzip.decompress(stored) == CSV, \
            "precondition: served gzipped"
    monkeypatch.setattr(sys, "argv", ["probe_csv_freshness.py", "--source", "zz", "--sample", "5"])
    assert P.main() == 0
    out = capsys.readouterr().out
    assert "ok     zz" in out and "2 identical" in out and "compared 2 object(s)" in out


def test_after_t0_an_absent_served_object_is_skipped_not_a_crash(t0, monkeypatch, capsys):
    """R1230: the self-hosted store answers None for a missing key (R2 raised). The probe turns it into the
    MISSING class - skipped, not compared - instead of indexing None."""
    real_get = blob.SelfhostBlob.get
    monkeypatch.setattr(blob.SelfhostBlob, "get",
                        lambda self, key: None if key == "series/zz%3Ab.csv" else real_get(self, key))
    monkeypatch.setattr(sys, "argv", ["probe_csv_freshness.py", "--source", "zz", "--sample", "5"])
    assert P.main() == 0, "zz:b (the stale one) is absent, so only zz:a is compared - and it matches"
    out = capsys.readouterr().out
    assert "ok     zz" in out and "1 identical" in out and "compared 1 object(s)" in out
