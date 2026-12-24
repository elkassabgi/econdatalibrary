"""eurostat: a ticket ("your request is queued") is not a broken table (2026-12-24).

WHAT WAS WRONG. Eurostat answers some requests with HTTP 200 and a SOAP envelope that says SUBMITTED. The fetcher booked
the table as structural and waited up to 16 days. 509 public tables stood as structural that day (how many by a ticket: not recorded).

Nothing goes to the network: the publisher is a function."""
import datetime as dt

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from updater import config
from updater.strategies.fetchers import _giant, eurostat

# the real answer for sts_intv_m, 2026-12-24T19:38:11Z
TICKET = (b'<?xml version="1.0" encoding="UTF-8" ?>\n<env:Envelope xmlns:env="http://schemas.xmlsoap.org/soap/envelope/">'
          b'<env:Header/><env:Body><ns0:syncResponse xmlns:ns0="http://estat.ec.europa.eu/disschain/soap/extraction">'
          b'<processingTime>77</processingTime><queued><id>127c1931-1f54-4c72-af38-5f74ff4685d0</id>'
          b'<status>SUBMITTED</status></queued></ns0:syncResponse></env:Body></env:Envelope>')
CSV = b"DATAFLOW,LAST UPDATE,freq,geo,TIME_PERIOD,OBS_VALUE,OBS_FLAG\nESTAT:AA(1.0),20/12/26 23:00:00,A,FR,2026,3.0,\n"


@pytest.fixture
def eu(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    waits = []
    monkeypatch.setattr(_giant.time, "sleep", waits.append)
    size = eurostat.WHOLE_MAX_VALUES + 1                               # large: only the newest year is asked
    monkeypatch.setattr(eurostat, "fetch_catalog", lambda: {
        f: {"vintage": "20.12.2026", "filename": f.upper() + ".parquet", "end": "2026", "values": size} for f in run.flows})

    class Unit:
        source_id, unit_id, config, out_paths = "eurostat", "_all", {}, [str(tmp_path)]

    def run(*answers, flows=("aa",)):
        run.flows, run.asked, left = flows, [], list(answers)

        def get(url, accept, timeout, seen=None, **kw):
            run.asked.append(url)
            seen["status"] = 200
            return left.pop(0) if len(left) > 1 else left[0]
        monkeypatch.setattr(eurostat, "http_get", get)
        for f in flows:
            pq.write_table(pa.table({"series_key": ["freq=A:geo=FR"], "obs_date": pa.array([dt.date(2025, 12, 31)], pa.date32()),
                                     "value": [2.0]}), tmp_path / f"{f.upper()}.parquet")
        _giant.save_state(str(tmp_path), {f: {"status": "ok", "vintage": "01.12.2026", "last_obs_date": "2025-12-31"} for f in flows})
        res = eurostat._run(Unit())
        return res, _giant.load_state(str(tmp_path))
    run.waits, run.dir = waits, tmp_path
    return run


def test_the_data_that_comes_after_a_ticket_is_merged(eu, capsys):
    res, state = eu(TICKET, TICKET, CSV)
    assert res.status == "ok" and state["aa"]["status"] == "ok" and state["aa"]["vintage"] == "20.12.2026"
    assert [r["value"] for r in pq.read_table(eu.dir / "AA.parquet").to_pylist()] == [2.0, 3.0]
    assert len(eu.asked) == 3 and len(set(eu.asked)) == 1              # the same request each time
    assert [w for w in eu.waits if w >= 5] == [5, 10]
    assert "queued by Eurostat, asked again: 1 tables, 15 s of pauses" in capsys.readouterr().out


def test_a_ticket_that_stays_is_a_passing_failure_with_its_name(eu):
    res, state = eu(TICKET)
    assert res.status == "partial" and "aa" in res.error and "queued" in res.error
    assert state["aa"]["status"] == "transient_fail" and state["aa"]["vintage"] == "01.12.2026"
    assert len(eu.asked) == 1 + len(eurostat.QUEUE_PAUSES)


def test_many_tickets_cannot_use_up_the_pass(eu):
    flows = tuple(f"t{i:02d}" for i in range(20))
    eu(TICKET, flows=flows)
    assert 0 < sum(w for w in eu.waits if w >= 5) <= eurostat.QUEUE_SECONDS_PER_PASS
    assert len(eu.asked) >= len(flows)                                 # each table is still asked


def test_another_xml_answer_is_still_a_break():
    error = b"<?xml version='1.0'?><Error>Dataset not found</Error>"
    assert eurostat._table("aa", error) == (None, "structural")
    assert not any(eurostat._is_queued(x) for x in (error, CSV, None, b""))
