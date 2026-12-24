"""bcrp: every September was lost, and a correction of an old day never came (2026-12-24).

The bank writes September as "Set". The month list had only "sep", and a row with a date that we cannot read was dropped in
silence: 644 days of USDPEN_mid from 1997 on were in no file. Now "Set" is read, a month that is not known makes the pass
partial, and each pass asks the whole series (one request, whatever the period). Nothing goes to the network."""
import datetime as dt
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from jobs import ingest_bcrp  # noqa: E402
from updater import config, merge  # noqa: E402
from updater.strategies.fetchers import bcrp  # noqa: E402

KEY = "BCRP:USDPEN_mid"


@pytest.fixture
def bank(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(bcrp.time, "sleep", lambda *_a: None)
    monkeypatch.setattr(bcrp, "SERIES", [("PD04638PD", "USDPEN_mid")])
    pq.write_table(pa.table({"series_key": [KEY] * 2, "obs_date": pa.array([dt.date(1997, 8, 29), dt.date(2026, 12, 21)]),
                             "value": [2.65, 3.4]}), tmp_path / bcrp.FILE)

    class Bank:
        days = [("29.Ago.97", "2.65"), ("01.Set.97", "2.66"), ("30.Set.2026", "3.432"), ("21.Dic.26", "3.4")]
        asked = []

        def values(self):
            return {str(r["obs_date"]): r["value"] for r in pq.read_table(tmp_path / bcrp.FILE).to_pylist()}
    b = Bank()

    def get(session, code, start, end, tries=5):
        b.asked = [start]
        return {"periods": [{"name": n, "values": [v]} for n, v in b.days]}
    monkeypatch.setattr(bcrp, "_get", get)
    return b


def test_the_whole_series_is_asked_and_each_september_arrives(bank):
    merge.begin_change_report()
    res = bcrp.update(None, None)
    assert bank.asked == ["1996-01-02"] and res.status == "ok" and "+2 new rows" in res.error, res.error
    assert bank.values() == {"1997-08-29": 2.65, "1997-09-01": 2.66, "2026-09-30": 3.432, "2026-12-21": 3.4}
    assert merge.change_report()["added"] == {KEY}, "the CSV step must hear of the series"


def test_a_correction_of_an_old_day_arrives(bank):
    bank.days = [("29.Ago.97", "2.60"), ("21.Dic.26", "3.4")]
    merge.begin_change_report()
    bcrp.update(None, None)
    assert bank.values()["1997-08-29"] == 2.60 and merge.change_report()["revised"] == {KEY}


def test_a_month_that_is_not_known_makes_the_pass_partial_and_is_named(bank):
    bank.days.append(("02.Xyz.26", "9.9"))
    res = bcrp.update(None, None)
    assert res.status == "partial" and "02.Xyz.26" in res.error, res.error
    assert "1997-09-01" in bank.values(), "the other rows are merged"


def test_a_day_without_a_value_is_no_fault(bank):
    bank.days.append(("02.Xyz.26", "n.d."))
    assert bcrp.update(None, None).status != "partial"


@pytest.mark.parametrize("parse", [bcrp._parse_period, ingest_bcrp.parse_bcrp_period])
def test_all_months_of_the_bank(parse):
    names = "Ene Feb Mar Abr May Jun Jul Ago Set Oct Nov Dic".split()          # seen in the answer of 2026-12-24
    assert [parse(f"05.{n}.26") for n in names] == [dt.date(2026, m, 5) for m in range(1, 13)]
