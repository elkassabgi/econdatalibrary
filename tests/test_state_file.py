"""fetchers/_state_file.py: a state file that is there and cannot be read stops the pass before the first request, and
stays byte for byte. Read as {} it was written over, and the marks of all other parts were lost (review of ksh_stadat,
2026-12-24). The real update() of each fetcher runs; every request is refused and counted."""
import importlib
import json
import os
import types

import pytest
import requests

from updater import blob, config
from updater.errors import TransientError
from updater.strategies.fetchers._state_file import load_state

DAMAGED = [b"{cut", b"", b"null", b"\xff\xfe{}"]


class Asked(Exception):
    """A request went out."""


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path))
    monkeypatch.setattr(config, "STATE_DB", str(tmp_path / "no_state.db"))
    return tmp_path


# ------------------------------------------------------------------------------------------------------------ the reader
@pytest.mark.parametrize("shape, good, other", [(dict, {"a": 1}, b"[]"), (list, ["a"], b"{}")])
def test_the_reader(store, shape, good, other):
    f = store / "s.json"
    assert load_state(str(store), "s.json", "src", shape=shape) == shape()
    for empty_or_full in (shape(), good):
        f.write_text(json.dumps(empty_or_full))
        assert load_state(str(store), "s.json", "src", shape=shape) == empty_or_full
    for raw in [*DAMAGED, other]:
        f.write_bytes(raw)
        with pytest.raises(TransientError, match=r"src: s\.json cannot be read .*what to do"):
            load_state(str(store), "s.json", "src", "what to do", shape)
        assert f.read_bytes() == raw


def test_an_error_of_the_store_is_not_an_absent_file(store, monkeypatch):
    monkeypatch.setattr(blob, "read_bytes", lambda p: (_ for _ in ()).throw(OSError("R2 down")))
    with pytest.raises(OSError, match="R2 down"):
        load_state(str(store), "s.json", "src")


# -------------------------------------------------------------------------------------------------------- each fetcher
def _bls(m, mp):
    mp.setattr(m, "_existing_surveys", lambda d: ["xx"])
    mp.setattr(m, "public_keys", lambda s: set())


def _bea(m, mp):
    mp.setattr(m, "api_key", lambda name: "x")
    mp.setenv("BEA_API_KEY", "x")                            # the job reads it when it is imported
    from jobs import ingest_bea_full as ig
    mp.setattr(ig, "load_manifest", lambda: {})
    mp.setattr(m, "_group_units", lambda d: ["NIPA/T1.parquet"])


def _hagstofa(m, mp):
    mp.setattr(m, "_load_catalog", lambda: [])


def _snb(m, mp):
    mp.setattr(m, "_cubes", lambda d: ["cube"])


FILES = [("bea", "GROUP_STATE", _bea), ("bis", "SIDECAR", None), ("bis", "SDMX_SIDECAR", None), ("bls", "VINTAGE_SIDECAR", _bls),
         ("bls", "COVERAGE_SIDECAR", _bls), ("cso", "_collupd.json", None), ("cso", "_held.json", None), ("dst", "MANIFEST_NAME", None),
         ("eia", "SIDECAR", None), ("ember", "SIDECAR", None), ("faostat", "VINTAGE_SIDECAR", None), ("fed_board", "SIDECAR", None),
         ("fhfa", "SIDECAR", None), ("hagstofa", "LABELS_FILE", _hagstofa), ("idb", "SIDECAR", None), ("ilostat", "SIDECAR", None),
         ("ons_uk", "SIDECAR", None), ("rba", "SIDECAR", None), ("sec_edgar_13f", "_sec_edgar_incr_state.json", None),
         ("snb", "SIDECAR", _snb), ("stats_nz", "SIDECAR", None), ("un_wpp", "SIDECAR", None)]


@pytest.mark.parametrize("source, const, prepare", FILES, ids=[f"{s}-{c}" for s, c, _ in FILES])
def test_a_damaged_file_stops_the_pass_before_a_request_and_stays(store, monkeypatch, source, const, prepare):
    m = importlib.import_module(f"updater.strategies.fetchers.{source}")
    name = getattr(m, const, const)
    asked = []

    def refuse(*a, **k):
        asked.append(a[1:3])
        raise Asked()
    monkeypatch.setattr(requests.Session, "request", refuse)
    monkeypatch.setattr("time.sleep", lambda s: None)
    monkeypatch.setattr("urllib.request.urlopen", refuse)
    if source == "eia":
        monkeypatch.setattr(m.writer_lock, "hold", lambda *a, **k: None)
    if prepare:
        prepare(m, monkeypatch)
    unit = types.SimpleNamespace(config={}, key=f"{source}/_all")
    for raw in DAMAGED:
        (store / name).write_bytes(raw)
        with pytest.raises(TransientError, match=f"{source}: {name} cannot be read"):
            m.update(unit, None)
        assert asked == [] and (store / name).read_bytes() == raw
    os.remove(store / name)                                  # no file: a first pass goes on, and it asks
    try:
        m.update(unit, None)
    except Exception as e:                                   # noqa: BLE001 - what a pass without a network does is not the point
        assert "cannot be read" not in str(e)
    assert asked or source in ("hagstofa", "bea"), "the counter of requests sees none: the test proves nothing"


# ------------------------------------------------------------------------------------------------- what is not a loader
def test_bls_keeps_the_notes_of_the_other_surveys(store, capsys):
    from updater.strategies.fetchers import bls
    f = store / "_dataops_needed.json"
    f.write_bytes(b"{cut")
    bls._record_dataop(str(store), "ce", 3, "why")
    assert f.read_bytes() == b"{cut" and "ce: 3 duplicate rows are not noted" in capsys.readouterr().out
    f.write_text('{"sm": {"exact_dups": 1}}')
    bls._record_dataop(str(store), "ce", 3, "why")
    assert set(json.loads(f.read_text())) == {"sm", "ce"}


@pytest.mark.parametrize("text, asked", [('{"tables": {"-": ""}}', ["AA1", "AA2"]), ("{}", [])])
def test_what_the_stop_of_dst_tells_the_person_is_right(store, monkeypatch, text, asked):
    """{} is a cold start: the present dates count as done and nothing is asked. The other form asks for every table."""
    from updater.strategies.fetchers import dst
    monkeypatch.setattr(dst, "_fetch_catalog", lambda: [{"id": t, "updated": "2026-12-01"} for t in ("AA1", "AA2")])
    monkeypatch.setattr(dst, "_existing_subjects", lambda: {dst._subj("AA1")})
    monkeypatch.setattr(dst, "_total_rows", lambda: 1)
    monkeypatch.setattr(dst, "_global_max_date", lambda: "2026-11-01")
    got = []
    monkeypatch.setattr(dst, "_fetch_table_rows", lambda tid: got.append(tid) or ([], True))
    (store / dst.MANIFEST_NAME).write_text(text)
    dst.update(types.SimpleNamespace(config={}, key="dst/_all"), None)
    assert got == asked
