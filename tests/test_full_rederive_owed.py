"""The §5.7 no-cursors debt must PERSIST until a completed campaign clears it.

Before 2026-08-31 the debt evaporated: the no-cursors branch demoted the run and returned a
note, nothing was queued (ids unknown), the fetcher's vintage sidecar was already written, so
the next run skipped as unchanged and reported clean — which is how noaa served 3,138,159
CSVs one restatement behind with every instrument green.

Both directions per R414: the marker must be written by the branch's caller-side hook and
survive; and ONLY the campaign stamp clears it — an unrelated source's stamp must not.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from updater import orchestrate  # noqa: E402
from updater.state import StateStore  # noqa: E402


def test_marker_persists_and_only_the_right_stamp_clears(tmp_path):
    st = StateStore(path=str(tmp_path / "state.db"))

    st.note_full_rederive_owed("noaa", vintage="noaa:abc123", note="csv coherence unmet…")
    owed = st.full_rederives_owed()
    assert [r["source_id"] for r in owed] == ["noaa"]
    assert owed[0]["vintage"] == "noaa:abc123"

    # Re-noting updates in place (one row per source, never a growing pile).
    st.note_full_rederive_owed("noaa", vintage="noaa:def456", note="again")
    owed = st.full_rederives_owed()
    assert len(owed) == 1 and owed[0]["vintage"] == "noaa:def456"

    # An unrelated clear must not touch it.
    st.clear_full_rederive_owed("norgesbank")
    assert len(st.full_rederives_owed()) == 1

    st.clear_full_rederive_owed("noaa")
    assert st.full_rederives_owed() == []


def test_the_note_constant_is_shared_not_retyped():
    """The branch returns the note built from _NO_CURSORS_NOTE and the caller matches on the
    SAME constant — R142's marker rule. If either side re-types the string, this fails."""
    src = open(os.path.join(os.path.dirname(orchestrate.__file__), "orchestrate.py"),
               encoding="utf-8").read()
    assert src.count("_NO_CURSORS_NOTE") >= 3, (
        "expected the shared constant at: definition, the branch's return, and the "
        "caller's startswith match"
    )
    # And the literal must appear exactly once — in the constant's definition.
    assert src.count('"csv coherence unmet: fetcher reported no series_cursors"') == 1


def test_health_holds_an_owed_source_at_attention_until_cleared():
    """The debt must be VISIBLE where verdicts are read: an otherwise-green source
    with an owed row reads ATTENTION with the owed note, and ONLY the clear (the
    campaign stamp's call) releases it back to OK. This is the signal that was
    missing while noaa served a stale corpus with every instrument green."""
    from datetime import datetime, timezone
    from updater import health

    st = StateStore(path=":memory:")
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    # Fabricate a healthy 'noaa' (a real registry id, so assess() emits its row):
    # succeeded just now, newest observation today -> OK on every existing signal.
    st.upsert_source("noaa", status="ok", last_success_utc=now.isoformat(),
                     last_attempt_utc=now.isoformat())
    st.upsert_unit("noaa", "_all", status="ok", last_obs_date=today,
                   last_attempt_utc=now.isoformat())

    row = next(r for r in health.assess(store=st)["sources"] if r["source"] == "noaa")
    assert row["health"] == "OK", f"precondition: fabricated-healthy noaa reads {row['health']}"

    st.note_full_rederive_owed("noaa", vintage="noaa:abc", note="csv coherence unmet…")
    row = next(r for r in health.assess(store=st)["sources"] if r["source"] == "noaa")
    assert row["health"] == "ATTENTION"
    assert any("full re-derive OWED" in a for a in row["attention"]), row["attention"]

    st.clear_full_rederive_owed("noaa")
    row = next(r for r in health.assess(store=st)["sources"] if r["source"] == "noaa")
    assert row["health"] == "OK"


def test_owed_note_survives_the_attention_truncation():
    """R529 latent #3: attention is displayed as [:10], and a note that CHANGES THE
    VERDICT must survive that cut. Appended, a >=10-unit rotator flipped ATTENTION
    with its reason invisible; the note is prepended now — prove it on a source
    with 12 attention-status units."""
    from datetime import datetime, timezone
    from updater import health

    st = StateStore(path=":memory:")
    now = datetime.now(timezone.utc).isoformat()
    for i in range(12):
        st.upsert_unit("noaa", f"u{i:02d}", status="partial",
                       last_error=f"boom {i}", last_attempt_utc=now)
    st.note_full_rederive_owed("noaa", vintage="v", note="n")

    row = next(r for r in health.assess(store=st)["sources"] if r["source"] == "noaa")
    assert row["health"] == "ATTENTION"
    assert len(row["attention"]) == 10          # the truncation is real in this shape
    assert row["attention"][0].startswith("full re-derive OWED"), row["attention"][0]


def test_orphan_owed_row_survives_deregistration():
    """R529 latent #4: assess() iterates registry entries, so an owed row whose
    source leaves registry.yaml surfaced NOWHERE. It must appear as its own
    ATTENTION row (live=False keeps the CI gate out of it)."""
    from updater import health

    st = StateStore(path=":memory:")
    st.note_full_rederive_owed("zz_not_a_registered_source", vintage="v", note="n")
    rows = [r for r in health.assess(store=st)["sources"]
            if r["source"] == "zz_not_a_registered_source"]
    assert len(rows) == 1
    assert rows[0]["health"] == "ATTENTION" and rows[0]["live"] is False
    assert any("NOT in registry.yaml" in a for a in rows[0]["attention"])


def test_durable_clear_refuses_lock_and_failed_pull(tmp_path, monkeypatch):
    """R529's core: the clear must move through pull->push, and must REFUSE both
    when a heavy pass holds the lock (a pull would clobber its in-progress state)
    and when the pull itself fails (clearing a stale copy dies at the next pull).
    Neither branch may reach the store."""
    import subprocess
    import types
    from tools import derive_csv_bulk as dcb

    monkeypatch.setattr(dcb, "ROOT", str(tmp_path))
    calls = []
    monkeypatch.setattr(subprocess, "run",
                        lambda *a, **k: calls.append(a) or
                        types.SimpleNamespace(stdout="", returncode=1))

    # Live lock -> refuse WITHOUT even pulling.
    lockdir = tmp_path / "logs"
    lockdir.mkdir()
    (lockdir / "local_heavy.lock").write_text("1234,000")
    assert dcb._durable_clear("noaa") is False
    assert calls == [], "a pull was attempted under a live heavy-pass lock"

    # Lock gone, other writers quiet, pull fails (rc=1) -> refuse after exactly the pull attempt.
    (lockdir / "local_heavy.lock").unlink()
    monkeypatch.setattr(dcb, "_writers_quiet", lambda manual, window_min=0: True)
    assert dcb._durable_clear("noaa") is False
    assert len(calls) == 1 and "--pull-state" in calls[0][0], "expected one pull-state attempt and no push"


def _clear_rig(tmp_path, monkeypatch, gate_rc=0, gate_out="720", stamp_hours_ago=1.0, gate_seq=None):
    """A fake subprocess: the CI writer gate answers `gate_out`/`gate_rc` (or the next item of
    `gate_seq`), updater.run pull/push succeed; the state store holds an owed row for noaa."""
    import datetime as _dt
    import subprocess
    import types
    from tools import derive_csv_bulk as dcb
    from updater import state as _state

    monkeypatch.setattr(dcb, "ROOT", str(tmp_path))
    (tmp_path / "logs").mkdir(exist_ok=True)
    if stamp_hours_ago is not None:
        t = _dt.datetime.now(_dt.timezone.utc) - _dt.timedelta(hours=stamp_hours_ago)
        (tmp_path / "logs" / "local_heavy.last_success").write_text(
            t.strftime("%Y-%m-%dT%H:%M:%S.%f") + "0Z", encoding="ascii")    # PowerShell 'o', 7 digits
    calls = []
    seq = list(gate_seq or [])

    def _run(args, **k):
        if any("ci_writer_gate" in str(x) for x in args):
            calls.append("gate")
            rc, out = seq.pop(0) if seq else (gate_rc, gate_out)
            return types.SimpleNamespace(stdout=out, returncode=rc)
        calls.append(args[-1])                                   # --pull-state / --push-state
        return types.SimpleNamespace(stdout="", returncode=0)
    monkeypatch.setattr(subprocess, "run", _run)

    class _St:
        def full_rederives_owed(self):
            return [{"source_id": "noaa"}]

        def csv_no_numbers(self, source):
            return []

        def clear_full_rederive_owed(self, source):
            calls.append("clear")
    monkeypatch.setattr(_state, "StateStore", _St)
    return dcb, calls


def test_durable_clear_refuses_while_a_cloud_writer_is_busy_or_unreadable(tmp_path, monkeypatch):
    """R1102: the tool checked only the local lock, while a queued updater-heavy run read BLOCKED."""
    for rc, out in ((3, "BLOCKED: updater-heavy.yml queued"), (2, "UNKNOWN: could not read CI runs"),
                    (0, "12")):                                   # clear, but only 12 free minutes
        dcb, calls = _clear_rig(tmp_path, monkeypatch, gate_rc=rc, gate_out=out)
        assert dcb._durable_clear("noaa") is False
        assert calls == ["gate"], f"gate rc={rc} out={out!r}: must refuse before any pull, got {calls}"


def test_durable_clear_refuses_when_a_desktop_pass_comes_due_inside_the_envelope(tmp_path, monkeypatch):
    """R1102 rule 2: the guard starts a pass the moment one is due and CI is clear."""
    for hours_ago in (None, 19.8, 40.0):                          # no stamp, due in 12 min, overdue
        if (tmp_path / "logs" / "local_heavy.last_success").exists():
            (tmp_path / "logs" / "local_heavy.last_success").unlink()
        dcb, calls = _clear_rig(tmp_path, monkeypatch, stamp_hours_ago=hours_ago)
        assert dcb._durable_clear("noaa") is False
        assert "--pull-state" not in calls, f"stamp {hours_ago} h ago: pulled anyway {calls}"


def test_durable_clear_rechecks_the_writers_before_the_push(tmp_path, monkeypatch):
    dcb, calls = _clear_rig(tmp_path, monkeypatch, gate_seq=[(0, "720"), (3, "BLOCKED: queued")])
    assert dcb._durable_clear("noaa") is False
    assert calls == ["gate", "--pull-state", "clear", "gate"], calls


def test_negative_control_durable_clear_goes_through_when_every_writer_is_quiet(tmp_path, monkeypatch):
    dcb, calls = _clear_rig(tmp_path, monkeypatch)
    assert dcb._durable_clear("noaa") is True
    assert calls == ["gate", "--pull-state", "clear", "gate", "--push-state"], calls


def test_the_desktop_cadence_matches_the_runner(tmp_path):
    import re
    from tools import derive_csv_bulk as dcb
    ps1 = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                            "tools", "run_local_heavy.ps1"), encoding="utf-8", errors="replace").read()
    m = re.search(r"\[int\]\s*\$MinHours\s*=\s*(\d+)", ps1)
    assert m and int(m.group(1)) == dcb.LOCAL_MIN_HOURS, "run_local_heavy.ps1's $MinHours default moved"


def test_no_cursors_branch_returns_the_shared_note():
    """Drive the actual branch: obs merged, no cursors, catalogued > 0."""
    class _Unit:
        source_id = "testsrc"
        unit_id = "_all"
        key = "testsrc/_all"

    class _Res:
        obs = 42
        series_cursors = None
        new_vintage = "v1"

    import unittest.mock as mock
    with mock.patch.object(orchestrate, "_catalog_series_count", return_value=10,
                           create=True):
        failed, note, deferred, reasons = orchestrate._derive_changed_csvs(
            _Unit(), _Res(), blob=None)
    assert failed == [] and deferred == [] and reasons == {}
    assert note is not None and note.startswith(orchestrate._NO_CURSORS_NOTE)


def _fixture_catalogue(tmp_path, series_ids):
    """A real catalogue file, because the ARGUMENT passed to _catalog_series_count is the
    whole thing under test — mocking that function out would assert nothing."""
    import sqlite3
    cat = tmp_path / "catalog.db"
    con = sqlite3.connect(str(cat))
    con.execute("CREATE TABLE series(series_id TEXT PRIMARY KEY, source_id TEXT)")
    con.executemany("INSERT INTO series(series_id, source_id) VALUES(?,?)",
                    [(s, s.split(":")[0]) for s in series_ids])
    con.commit()
    con.close()
    return str(cat)


class _NoCursorsRes:
    obs = 42
    series_cursors = None
    new_vintage = "v1"


def _unit(source_id, out_paths=None):
    ns = type("_Unit", (), {"source_id": source_id, "unit_id": "_all",
                            "key": f"{source_id}/_all"})
    if out_paths is not None:
        ns.out_paths = out_paths
    return ns()


def test_vacuous_coherence_is_judged_on_the_store_this_unit_wrote(tmp_path, monkeypatch):
    """R275's collision, both directions, against a REAL catalogue.

    `sec_edgar` (the registry entry) writes clean_full/edgar_13f — relational 13F/insider
    tables with nothing catalogued — while the catalogue's 17,467 `sec_edgar:*` series are
    derived from the OTHER product's store. Keyed on the source id the §5.7 check booked a
    coherence debt against a corpus this unit does not write, on every merging tick, for ever
    (the marker upserts on source_id, so clearing it is whack-a-mole).

    The mirror case is the control that decides the design: `sec_edgar_xbrl` has NOTHING
    catalogued under its own id while its store backs every one of those served CSVs — so the
    id-keyed predicate EXEMPTED the one product users actually download. A fix that only adds
    a second, additive branch leaves that hole open; this pair fails unless the predicate's
    argument is replaced.
    """
    cat = _fixture_catalogue(tmp_path, ["sec_edgar:AAPL", "sec_edgar:MSFT", "gleif:X"])
    monkeypatch.setenv("ECONDL_CATALOG", cat)

    # POSITIVE: the store this unit wrote backs nothing catalogued -> no debt.
    _f, note, _d, _r = orchestrate._derive_changed_csvs(
        _unit("sec_edgar", [str(tmp_path / "edgar_13f")]), _NoCursorsRes(), blob=None)
    assert note is None, f"a store with no catalogued corpus must not book a debt; got {note!r}"

    # NEGATIVE CONTROL: this unit's store DOES back catalogued series -> the debt must stand.
    _f, note, _d, _r = orchestrate._derive_changed_csvs(
        _unit("sec_edgar_xbrl", [str(tmp_path / "sec_edgar")]), _NoCursorsRes(), blob=None)
    assert note is not None and note.startswith(orchestrate._NO_CURSORS_NOTE), (
        "the served corpus's own unit must stay under the strict §5.7 path, not be exempted "
        f"because nothing is catalogued under its source id; got {note!r}")


def test_store_dir_probe_survives_a_unit_without_out_paths(tmp_path, monkeypatch):
    """The derive path is driven by duck-typed stand-ins, and a bare `unit.out_paths` would
    raise inside the orchestrator's outer `except` — which books transient_fail AFTER a
    successful publish with every state write skipped. Absent attribute must simply mean
    "fall back to the source id"."""
    cat = _fixture_catalogue(tmp_path, ["testsrc:A"])
    monkeypatch.setenv("ECONDL_CATALOG", cat)

    assert orchestrate._store_dir_name(_unit("testsrc")) is None
    _f, note, _d, _r = orchestrate._derive_changed_csvs(
        _unit("testsrc"), _NoCursorsRes(), blob=None)
    assert note is not None and note.startswith(orchestrate._NO_CURSORS_NOTE)

    # A file-grain out_paths (registry.flow_unit's shape) must NOT be read as a store dir:
    # its basename can never equal a source id, so it would hand out a blanket exemption.
    assert orchestrate._store_dir_name(
        _unit("testsrc", [str(tmp_path / "testsrc" / "FLOW.parquet")])) is None


def _bulk_fixture(tmp_path, store_dir_name):
    """A fixture root with one uniform-long parquet under data/clean_grouped/<name>."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    root = tmp_path / "fixture_root"
    d = root / "data" / "clean_grouped" / store_dir_name
    d.mkdir(parents=True)
    pq.write_table(pa.table({"series_key": pa.array(["a"], pa.string()),
                             "obs_date": pa.array(["2024-01-01"], pa.string()),
                             "value": pa.array([1.0], pa.float64())}),
                   str(d / "zz.parquet"))
    return root


def _fixture_registry(tmp_path, entries):
    import yaml
    p = tmp_path / "registry.yaml"
    p.write_text(yaml.safe_dump(entries), encoding="utf-8")
    return str(p)


def test_bulk_derive_refuses_when_the_registry_names_a_DIFFERENT_store(tmp_path, monkeypatch,
                                                                      capsys):
    """R1050: the tool resolves its store by SOURCE ID, so for the two entries whose
    `out_dir` differs it lands on the other product's store.

    `--source sec_edgar` resolves clean_grouped/sec_edgar — which belongs to the
    `sec_edgar_xbrl` entry — while the `sec_edgar` entry writes clean_full/edgar_13f. A health
    gate printed exactly that command for exactly that source; what stopped it being run was a
    review, not the tool. The refusal must also come BEFORE the mirror preflight, whose
    "MIRROR BEHIND R2" message reads as "sync the mirror" and leads to --allow-stale-mirror.
    """
    from tools import derive_csv_bulk as dcb
    from updater import config as ucfg

    # Neutral ids since 2026-09-24: sec_edgar's 13F entry is sec_edgar_13f now and `--source sec_edgar` has
    # its own explicit refusal (next test); this pins the GENERIC out_dir guard, for any such pair.
    root = _bulk_fixture(tmp_path, "pair_a")
    monkeypatch.setattr(dcb, "ROOT", str(root))
    monkeypatch.setattr(ucfg, "REGISTRY", _fixture_registry(tmp_path, [
        {"source_id": "pair_a", "out_dir": "pair_a_other_store"},
        {"source_id": "pair_b", "out_dir": "pair_a"},
    ]))
    # If the guard were absent this would reach the mirror preflight; make that branch LOUD
    # so a regression cannot pass by refusing for the wrong reason.
    import core.derive_csv as cdc
    monkeypatch.setattr(cdc, "_mirror_behind_store",
                        lambda sources, sample=0: [("pair_a", "zz.parquet: local 1 vs R2 2")])
    monkeypatch.setattr(sys, "argv",
                        ["derive_csv_bulk.py", "--source", "pair_a", "--bucket", "econ-data"])

    assert dcb.main() == 2
    out = capsys.readouterr().out
    assert "REFUSING: --source pair_a resolved the store" in out, out
    assert "pair_a_other_store" in out, "the refusal must NAME the store the registry entry owns"
    assert "MIRROR BEHIND R2" not in out, (
        "the id/out_dir mismatch must be reported BEFORE the mirror preflight — a mirror "
        "message here sends the operator to --allow-stale-mirror instead")


def test_bulk_derive_refuses_the_xbrl_source_by_name(tmp_path, monkeypatch, capsys):
    """After the 13F entry became sec_edgar_13f (2026-09-24) no registry entry is named `sec_edgar`, so the
    out_dir guard above finds nothing to compare; `--source sec_edgar` (the XBRL product, written by
    tools/refresh_sec_edgar.py) is refused by name, before the mirror preflight."""
    from tools import derive_csv_bulk as dcb
    from updater import config as ucfg

    root = _bulk_fixture(tmp_path, "sec_edgar")
    monkeypatch.setattr(dcb, "ROOT", str(root))
    monkeypatch.setattr(ucfg, "REGISTRY", _fixture_registry(tmp_path, [
        {"source_id": "sec_edgar_13f", "out_dir": "edgar_13f"},
        {"source_id": "sec_edgar_xbrl", "out_dir": "sec_edgar"},
    ]))
    import core.derive_csv as cdc
    monkeypatch.setattr(cdc, "_mirror_behind_store",
                        lambda sources, sample=0: [("sec_edgar", "zz.parquet: local 1 vs R2 2")])
    monkeypatch.setattr(sys, "argv",
                        ["derive_csv_bulk.py", "--source", "sec_edgar", "--bucket", "econ-data"])
    assert dcb.main() == 2
    out = capsys.readouterr().out
    assert "REFUSING: --source sec_edgar is the XBRL company-facts product" in out, out
    assert "MIRROR BEHIND R2" not in out


def test_bulk_derive_does_not_refuse_the_ordinary_case(tmp_path, monkeypatch, capsys):
    """The control that keeps the guard honest: 276 of 278 entries have out_dir == source_id
    and must be untouched by it. Proven by reaching the NEXT gate (the mirror preflight)."""
    from tools import derive_csv_bulk as dcb
    from updater import config as ucfg
    import core.derive_csv as cdc

    root = _bulk_fixture(tmp_path, "zz_ordinary")
    monkeypatch.setattr(dcb, "ROOT", str(root))
    monkeypatch.setattr(ucfg, "REGISTRY", _fixture_registry(tmp_path, [
        {"source_id": "zz_ordinary", "out_dir": "zz_ordinary"},
    ]))
    monkeypatch.setattr(cdc, "_mirror_behind_store",
                        lambda sources, sample=0: [("zz_ordinary", "zz.parquet: local 1 vs R2 2")])
    monkeypatch.setattr(sys, "argv",
                        ["derive_csv_bulk.py", "--source", "zz_ordinary", "--bucket", "econ-data"])

    assert dcb.main() == 2
    out = capsys.readouterr().out
    assert "MIRROR BEHIND R2" in out, out
    assert "REFUSING: --source zz_ordinary resolved the store" not in out, (
        "the ordinary case must pass straight through the id/out_dir guard")


def test_bulk_derive_refuses_a_behind_mirror(tmp_path, monkeypatch):
    """R530: the campaign tool must refuse when the local mirror is behind the
    authoritative store — the guard core/derive_csv.py gained after R383 and this
    tool lacked while it rewrote 35,135 norgesbank CSVs to a stale vintage."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    import core.derive_csv as cdc
    from tools import derive_csv_bulk as dcb

    root = tmp_path / "fixture_root"
    d = root / "data" / "clean_full" / "zz_mirror_test"
    d.mkdir(parents=True)
    pq.write_table(pa.table({"series_key": pa.array(["a"], pa.string()),
                             "obs_date": pa.array(["2024-01-01"], pa.string()),
                             "value": pa.array([1.0], pa.float64())}),
                   str(d / "zz.parquet"))
    monkeypatch.setattr(dcb, "ROOT", str(root))
    monkeypatch.setattr(cdc, "_mirror_behind_store",
                        lambda sources, sample=0: [("zz_mirror_test",
                                                    "zz.parquet: local 1 vs R2 2")])
    monkeypatch.setattr(sys, "argv",
                        ["derive_csv_bulk.py", "--source", "zz_mirror_test",
                         "--bucket", "econ-data"])
    assert dcb.main() == 2, "a behind mirror must refuse the campaign"
    # ...and --allow-stale-mirror plus a clean mirror both proceed past the guard
    # (they will then fail later on licence import or R2 -- not asserted here).
