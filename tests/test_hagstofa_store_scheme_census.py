"""tools/hagstofa_store_scheme_census.py - the step-1c store-side scheme census (VERDICT 2 K1): the fetcher's own
_second_key_scheme over EVERY table prefix of local parquet copies, catalogued or not; S1/S2 cross-check; a
db-relative path's presence. Local files only."""
from __future__ import annotations

import datetime as dt
import hashlib
import importlib.util
import json
import os
import sys

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

_spec = importlib.util.spec_from_file_location("hagstofa_store_scheme_census",
                                               os.path.join(ROOT, "tools", "hagstofa_store_scheme_census.py"))
C = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(C)

D = dt.date(2024, 12, 31)


def _write(d, db, rows):
    pq.write_table(pa.table({"series_key": [r[0] for r in rows], "obs_date": pa.array([r[1] for r in rows]),
                             "value": [1.0] * len(rows)}), str(d / f"{db}.parquet"))


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    d = tmp_path / "hagstofa"
    d.mkdir()
    for db in C.DBS:
        _write(d, db, [(f"ICE:{db}:f:ONE.px:Kyn=0", D)])
    _write(d, "Samfelag", [("ICE:Samfelag:f:ONE.px:Kyn=0", D),
                           ("ICE:Samfelag:a:MIX.px:Kyn=0", D), ("ICE:Samfelag:a:MIX.px:Sex=0", D),   # uncatalogued
                           ("ICE:Samfelag:b:CAT.px:Kyn=0", D), ("ICE:Samfelag:b:CAT.px:Aldur=0", D),  # catalogued
                           ("ICE:Samfelag:c:LIF01126.px:Kyn=0", D)])
    ids = tmp_path / "ids.txt"
    ids.write_text("\n".join([f"hagstofa:ICE:{db}:f:ONE.px" for db in C.DBS] + ["hagstofa:ICE:Samfelag:b:CAT.px"]))
    return tmp_path, d, ids


def _inst(path, flagged):
    path.write_text(json.dumps({"controls_pass": True, "per_id": {
        "hagstofa:ICE:Samfelag:b:CAT.px": {"derived": "x" if "CAT" in flagged else None},
        "hagstofa:ICE:Samfelag:f:ONE.px": {"derived": None}}}))
    return str(path)


def test_flags_catalogued_and_uncatalogued_and_finds_a_store_only_path(store, capsys):
    tmp, d, ids = store
    rc = C.main(["--store-dir", str(d), "--catalog-ids", str(ids), "--s1", _inst(tmp / "s1.json", {"CAT"}),
                 "--path", "c/LIF01126.px", "--path", "c/LIF03214.px", "--out-dir", str(tmp / "out")])
    out = capsys.readouterr().out
    assert rc == 0, out
    assert "2 table(s): catalogued 1, UNCATALOGUED 1" in out and "UNCATALOGUED ICE:Samfelag:a:MIX.px" in out
    assert "cross-check S1: 1 flagged by S1, 1 by this census: EQUAL" in out
    assert "PATH c/LIF01126.px: stored as ICE:Samfelag:c:LIF01126.px" in out
    assert "PATH c/LIF03214.px: NO stored row" in out
    s = json.loads((tmp / "out" / "scheme_census_1c.json").read_text())
    assert s["flagged_uncatalogued"] == ["ICE:Samfelag:a:MIX.px"]


def test_a_cross_check_disagreement_exits_1(store, capsys):
    tmp, d, ids = store
    rc = C.main(["--store-dir", str(d), "--catalog-ids", str(ids), "--s2", _inst(tmp / "s2.json", set()),
                 "--out-dir", str(tmp / "out")])
    assert rc == 1 and "DIFFER" in capsys.readouterr().out


def test_a_pinned_md5_mismatch_exits_1(store, capsys):
    tmp, d, ids = store
    pin = tmp / "pin.txt"
    lines = []
    for db in C.DBS:
        md5 = hashlib.md5((d / f"{db}.parquet").read_bytes()).hexdigest()
        lines.append(f"{db} {md5 if db != 'Ibuar' else '0' * 32} 1 x OK")
    pin.write_text("\n".join(lines))
    rc = C.main(["--store-dir", str(d), "--catalog-ids", str(ids), "--pin-txt", str(pin), "--out-dir", str(tmp / "o")])
    assert rc == 1 and "md5" in capsys.readouterr().out


def test_refuses_any_backend_but_local(store, monkeypatch):
    tmp, d, ids = store
    monkeypatch.setenv("AQUEDUCT_BACKEND", "r2")
    assert C.main(["--store-dir", str(d), "--catalog-ids", str(ids), "--out-dir", str(tmp / "o")]) == 2
