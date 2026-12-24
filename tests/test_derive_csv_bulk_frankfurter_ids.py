"""The bulk campaign writes frankfurter's CSVs under its catalogue ids, so it can pay frankfurter's debt.

The health gate names `tools/derive_csv_bulk.py --source frankfurter` as the payer of the row booked on
2026-12-07. The tool built the id 'frankfurter:EURUSD' from the store key; the catalogue id is
'frankfurter:EUR:USD'. The resolver refuses the first form, so --verify raised and nothing could be paid.

End to end in process: the real tool, the real resolver for --verify, a small store, a recording blob store.
"""
from __future__ import annotations

import datetime as dt
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from tools import derive_csv_bulk as dcb  # noqa: E402
from updater import blob  # noqa: E402


class Store:
    bucket = "econ-data"

    def __init__(self):
        self.put = {}

    def list_modified(self, prefix):
        return []

    def put_atomic(self, key, data):
        self.put[key] = data


@pytest.fixture
def campaign(tmp_path, monkeypatch):
    root = tmp_path / "root"
    clean = root / "data" / "clean_full"
    (clean / "frankfurter").mkdir(parents=True)
    pq.write_table(pa.table({
        "series_key": pa.array(["EURGBP", "EURUSD", "EURUSD"], pa.string()),
        "obs_date": pa.array([dt.date(2026, 12, 1), dt.date(2026, 12, 1), dt.date(2026, 12, 2)], pa.date32()),
        "value": pa.array([0.85, 1.1, 1.2], pa.float64()),
    }), str(clean / "frankfurter" / "frankfurter_fx_eur.parquet"))
    monkeypatch.setattr(dcb, "ROOT", str(root))
    import core.derive_csv as cdc
    from econdl import _resolve
    monkeypatch.setattr(cdc, "_mirror_behind_store", lambda sources, sample=0: [])
    real = _resolve.resolve
    monkeypatch.setattr(_resolve, "resolve", lambda sid, root=None: real(sid, root=str(clean)))
    from updater import config as ucfg
    reg = tmp_path / "registry.yaml"
    reg.write_text("- source_id: frankfurter\n", encoding="utf-8")
    monkeypatch.setattr(ucfg, "REGISTRY", str(reg))
    state = tmp_path / "state"
    state.mkdir()
    monkeypatch.setattr(ucfg, "STATE_DIR", str(state))
    monkeypatch.setattr(ucfg, "STATE_DB", str(state / "state.db"))
    cleared = []
    monkeypatch.setattr(dcb, "_durable_clear", lambda source, **k: cleared.append(source) or True)
    from core import cutover
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no_flag" / "CUTOVER"))
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    store = Store()
    monkeypatch.setattr(blob, "R2Blob", lambda *a, **k: store)
    monkeypatch.setattr(sys, "argv", ["derive_csv_bulk.py", "--source", "frankfurter", "--bucket", "econ-data",
                                      "--verify", "2", "--failed-keys-file", str(tmp_path / "failed.tsv")])
    return store, cleared


def test_the_campaign_verifies_writes_the_catalogue_ids_and_pays_the_debt(campaign, capsys):
    store, cleared = campaign
    assert dcb.main() in (0, None)
    assert "verify: 2/2 byte-identical" in capsys.readouterr().out
    assert sorted(store.put) == ["series/frankfurter%3AEUR%3AGBP.csv", "series/frankfurter%3AEUR%3AUSD.csv"]
    assert cleared == ["frankfurter"]


def test_a_key_that_is_not_two_currency_codes_is_refused():
    with pytest.raises(SystemExit, match="REFUSING"):
        dcb.target_ids("frankfurter", "EURUSDX", None)


def test_other_sources_keep_the_plain_id():
    assert dcb.target_ids("pip", "PIP:headcount:AAA:215", None) == ["pip:PIP:headcount:AAA:215"]
