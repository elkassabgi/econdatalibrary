"""eurostat: a ticket ("your request is queued") is not a broken table (2026-12-24).

WHAT WAS WRONG. Eurostat answers some requests with HTTP 200 and a SOAP envelope that says SUBMITTED. The fetcher booked
the table as structural and it waited up to 16 days. 521 tables stood as structural that day, 509 of them public, and no
row said why.

NOW. run_giant goes on and asks such a table again at the end of the pass; still queued, it waits 12 hours, never longer.
Each failure keeps its reason, and the failures without one are forgotten once.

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
FAULT = b"<?xml version='1.0'?><S:Fault><faultcode>150</faultcode><faultstring>Dataset not found</faultstring></S:Fault>"
LARGE = eurostat.WHOLE_MAX_VALUES + 1                                  # large: only the newest year is asked


class Clock:
    """time.time and time.sleep of _giant: a sleep moves the clock."""
    def __init__(self):
        self.now, self.sleeps = 1000.0, []

    def __call__(self):
        return self.now

    def sleep(self, s):
        self.now += s
        self.sleeps.append(s)


@pytest.fixture
def eu(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    clock = Clock()
    monkeypatch.setattr(_giant, "_clock", clock)
    monkeypatch.setattr(_giant.time, "sleep", clock.sleep)
    monkeypatch.setattr(eurostat, "fetch_catalog", lambda: {
        f: {"vintage": "20.12.2026", "filename": f.upper() + ".parquet", "end": "2026", "values": run.size} for f in run.answers})

    def get(url, accept, timeout, seen=None, **kw):
        f = url.split("/data/")[1].split("/")[0].split("?")[0].lower()
        run.asked.append((f, "tail" if "startPeriod=" in url else "whole", clock.now))
        seen["status"] = 200
        left = run.answers[f]
        return left.pop(0) if len(left) > 1 else left[0]
    monkeypatch.setattr(eurostat, "http_get", get)

    class Unit:
        source_id, unit_id, config, out_paths = "eurostat", "_all", {}, [str(tmp_path)]

    def run(size=LARGE, rows=None, **answers):
        run.answers, run.asked, run.size = {f: list(a) for f, a in answers.items()}, [], size
        for f in answers:
            pq.write_table(pa.table({"series_key": ["freq=A:geo=FR"], "obs_date": pa.array([dt.date(2025, 12, 31)], pa.date32()),
                                     "value": [2.0]}), tmp_path / f"{f.upper()}.parquet")
        old = {"status": "ok", "vintage": "01.12.2026", "last_obs_date": "2025-12-31"}
        _giant.save_state(str(tmp_path), {f: (rows or {}).get(f, old) for f in answers})
        res = eurostat._run(Unit())
        return res, _giant.load_state(str(tmp_path))
    run.clock, run.unit, run.dir = clock, Unit, tmp_path
    run.values = lambda f: [r["value"] for r in pq.read_table(tmp_path / f"{f.upper()}.parquet").to_pylist()]
    return run


def test_a_queued_table_comes_at_the_end_of_the_pass(eu, capsys):
    res, state = eu(aa=[TICKET, CSV], bb=[CSV])
    assert [f for f, _w, _t in eu.asked] == ["aa", "bb", "aa"]
    assert eu.asked[2][2] - eu.asked[0][2] >= _giant.QUEUED_WAITS[0]
    assert res.status == "ok" and eu.values("aa") == [2.0, 3.0]
    assert state["aa"]["status"] == "ok" and state["aa"]["vintage"] == "20.12.2026"
    assert not set(state["aa"]) & set(_giant._FAILURE_KEYS)
    assert sorted(res.changed_keys) == ["aa", "bb"]
    assert "asked again at the end of the pass: 1 flow(s); 0 still without data" in capsys.readouterr().out


def test_a_table_that_stays_queued_waits_12_hours_each_time(eu):
    old = {"status": "transient_fail", "vintage": "01.12.2026", "fail_kind": "queued", "fails": 1, "error": "x",
           "failed_at": "2026-12-01T00:00:00+00:00"}
    res, state = eu(rows={"aa": old}, aa=[TICKET], bb=[CSV])
    assert res.status == "partial" and "aa" in res.error and "queued" in res.error
    row = state["aa"]
    assert (row["status"], row["fail_kind"], row["fails"], row["vintage"]) == ("transient_fail", "queued", 1, "01.12.2026")
    assert "queued" in row["error"] and _giant._backoff(row) == dt.timedelta(hours=12)
    assert len([a for a in eu.asked if a[0] == "aa"]) == 1 + len(_giant.QUEUED_WAITS)


def test_many_queued_tables_do_not_add_their_waits(eu):
    eu(**{f"t{i:02d}": [TICKET, CSV] for i in range(30)})
    assert len(eu.asked) == 60
    assert sum(s for s in eu.clock.sleeps if s > eurostat.RATE) <= sum(_giant.QUEUED_WAITS)


def test_a_queued_whole_dataset_is_asked_whole_again_and_then_the_newest_year(eu):
    eu(size=2, aa=[TICKET, CSV])
    assert [w for _f, w, _t in eu.asked] == ["whole", "whole"]
    _res, state = eu(size=2, aa=[TICKET, TICKET, CSV])
    assert [w for _f, w, _t in eu.asked] == ["whole", "whole", "tail"] and state["aa"]["status"] == "ok"


def test_a_real_break_stays_a_break_and_keeps_its_reason(eu):
    _res, state = eu(aa=[FAULT], bb=[CSV])
    assert state["aa"]["status"] == "definitive_fail" and state["aa"]["error"] == "HTTP 200, no table: Dataset not found"
    assert not any(eurostat._is_queued(x) for x in (FAULT, CSV, None, b""))


def test_failures_without_a_reason_are_forgotten_once(eu, capsys):
    bad = {"status": "definitive_fail", "vintage": "01.12.2026", "fail_kind": "structural", "fails": 4, "failed_at": "2099-01-01T00:00:00+00:00"}
    tables = {f"t{i:02d}": [CSV] for i in range(30)}                    # more than one retry slice, and all of them backed off
    rows = {**{f: bad for f in tables}, "known": {**bad, "error": "HTTP 404"}}
    _res, state = eu(rows=rows, known=[CSV], **tables)
    assert "ONCE: 30 flow(s) had failed with no reason on record" in capsys.readouterr().out
    assert {state[f]["status"] for f in tables} == {"ok"}
    assert state["known"]["error"] == "HTTP 404" and state["known"]["fails"] == 4
    eurostat._run(eu.unit())
    assert "ONCE:" not in capsys.readouterr().out


def test_a_forgotten_failure_that_fails_again_counts_as_the_first(eu):
    bad = {"status": "definitive_fail", "vintage": "20.12.2026", "fail_kind": "structural", "fails": 4, "failed_at": "2099-01-01T00:00:00+00:00"}
    _res, state = eu(rows={"aa": bad}, aa=[FAULT], bb=[CSV])
    assert state["aa"]["fails"] == 1 and state["aa"]["status"] == "definitive_fail" and state["aa"]["error"]


def test_a_pass_that_ends_before_the_second_ask_leaves_no_failure(eu, monkeypatch):
    """The hard limit comes after the first round of 30 tickets: the next pass asks all 30, not 20 of them."""
    class UnitTimeout(Exception):
        pass
    real, calls = eu.clock.sleep, []

    def sleep(s):
        calls.append(s)
        if len(calls) > 30:                                            # 30 flows with one pause each, then the second round
            raise UnitTimeout("hard limit")
        real(s)
    names = [f"t{i:02d}" for i in range(30)]
    monkeypatch.setattr(_giant.time, "sleep", sleep)
    monkeypatch.setattr(_giant, "_is_unit_timeout", lambda e: isinstance(e, UnitTimeout))
    with pytest.raises(UnitTimeout):
        eu(**{f: [TICKET, CSV] for f in names})
    state = _giant.load_state(str(eu.dir))
    assert {state[f]["status"] for f in names} == {_giant.ASK_AGAIN}
    assert not any(set(state[f]) & set(_giant._FAILURE_KEYS) for f in names)
    monkeypatch.setattr(_giant.time, "sleep", real)
    eu.asked.clear()
    assert eurostat._run(eu.unit()).status == "ok"
    assert sorted(f for f, _w, _t in eu.asked) == names


def test_after_minute_30_a_queued_whole_dataset_is_not_asked_whole_again(eu, monkeypatch):
    clock = iter([0.0, 10.0] + [60.0 * 31] * 10)
    monkeypatch.setattr(eurostat.time, "monotonic", lambda: next(clock))
    eu(size=2, aa=[TICKET, CSV])
    assert [w for _f, w, _t in eu.asked] == ["whole", "tail"]


# ---- a table that we hold and that comes without a row ----------------------------------------------------------------

HEADER = CSV.splitlines(keepends=True)[0]


def test_a_held_table_without_a_row_is_asked_in_the_next_pass_and_then_named(eu, capsys):
    res, state = eu(aa=[HEADER], bb=[CSV])
    row = state["aa"]
    assert res.status == "ok" and row["status"] == _giant.ASK_AGAIN and row["vintage"] == "01.12.2026"
    assert "aa: an answer without a row, stored rows kept; the next pass asks again" in capsys.readouterr().out
    res, state = eu(rows={"aa": row}, aa=[HEADER], bb=[CSV])
    row = state["aa"]
    assert res.status == "partial" and "aa: an answer without a row, stored rows kept" in res.error
    assert row["status"] == "transient_fail" and row["vintage"] == "01.12.2026" and row["fails"] == 1
    assert eu.values("aa") == [2.0]
    res, state = eu(rows={"aa": {**row, "failed_at": "2026-12-01T00:00:00+00:00"}}, aa=[HEADER], bb=[CSV])
    assert res.status == "partial" and state["aa"]["fails"] == 2, "it stays named, with a longer wait"
    res, state = eu(rows={"aa": {**row, "failed_at": "2026-12-01T00:00:00+00:00"}}, aa=[CSV])
    assert res.status == "ok" and state["aa"]["status"] == "ok" and "no_rows" not in state["aa"]


def test_a_held_table_that_a_person_closed_is_no_failure(eu, monkeypatch):
    from updater.strategies.fetchers import _ended_tables
    monkeypatch.setattr(_ended_tables, "state", lambda source, name: "ended" if name == "aa" else None)
    res, state = eu(rows={"aa": {"status": _giant.ASK_AGAIN, "vintage": "01.12.2026", "no_rows": 1}}, aa=[HEADER], bb=[CSV])
    assert res.status == "ok" and state["aa"]["status"] == "empty" and state["aa"]["vintage"] == "20.12.2026"


def test_a_table_that_never_had_a_row_keeps_the_stamp(eu, monkeypatch):
    monkeypatch.setattr(_giant, "_max_obs_date", lambda p: None)
    res, state = eu(size=2, aa=[HEADER], bb=[CSV])
    assert state["aa"]["status"] == "empty" and state["aa"]["vintage"] == "20.12.2026"
