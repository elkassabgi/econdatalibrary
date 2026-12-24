"""eurostat: a revision of an old year arrives (2026-12-24).

WHAT WAS WRONG. A due flow was asked from its newest stored year on. In namq_10_gdp 3,990,484 of 8,303,320 stored values were
not Eurostat's, 3,685,171 of them before 2025.

NOW. A due flow of a moderate size is asked in whole; a larger one is named for the desktop lane; what the lane has read is
not read again. Nothing goes to the network; every path is under tmp_path."""
import datetime as dt
import gzip
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import config  # noqa: E402
from updater.errors import TransientError  # noqa: E402
from updater.strategies.fetchers import _giant, eurostat  # noqa: E402

HEAD = "DATAFLOW,LAST UPDATE,freq,geo,TIME_PERIOD,OBS_VALUE,OBS_FLAG\n"


class Eu:
    def __init__(self, d):
        self.dir, self.asked, self.dead = d, [], set()
        self.rows = {"aa": {2019: 1.0, 2025: 2.0}, "bb": {2019: 1.0, 2025: 2.0}}
        self.day = {"aa": "01.12.2026", "bb": "01.12.2026"}
        self.size, self.stamp, self.slow = {}, {}, set()      # stamp: LAST UPDATE in the answer, when not the day of the list

    def catalog(self):
        return {f: {"vintage": self.day[f], "filename": f.upper() + ".parquet", "end": "2026", "values": self.size.get(f, len(r))} for f, r in self.rows.items()}

    def get(self, url, accept, timeout, seen=None, **kw):
        code = url.split("/data/")[1].split("/")[0].lower()
        start = int(url.split("startPeriod=")[1][:4]) if "startPeriod=" in url else 0
        self.asked.append((code, "tail" if start else "whole"))
        if (code, self.asked[-1][1]) in self.dead:
            seen["status"] = 413
            return None
        if self.asked[-1] in self.slow:
            assert start or kw["retries"] == 1 and timeout == eurostat.WHOLE_TIMEOUT
            raise TransientError("timed out")
        seen["status"] = 200
        d, m, y4 = self.stamp.get(code, self.day[code]).split(".")
        body = (HEAD + "".join(f"ESTAT:X(1.0),{d}/{m}/{y4[2:]} 23:00:00,A,FR,{y},{v},\n" for y, v in self.rows[code].items() if y >= start)).encode()
        return body if start else gzip.compress(body)

    def values(self, code):
        return {r["obs_date"].year: r["value"] for r in pq.read_table(self.dir / f"{code.upper()}.parquet").to_pylist()}

    def file(self, name):
        p = self.dir / name
        return json.loads(p.read_text()) if p.exists() else {}


class Unit:
    source_id, unit_id, config = "eurostat", "_all", {}


@pytest.fixture
def eu(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(_giant.time, "sleep", lambda *_a, **_k: None)
    e = Eu(tmp_path)
    monkeypatch.setattr(eurostat, "fetch_catalog", e.catalog)
    monkeypatch.setattr(eurostat, "http_get", e.get)
    u = Unit()
    u.out_paths = [str(tmp_path)]
    for f, r in e.rows.items():
        pq.write_table(pa.table({"series_key": ["freq=A:geo=FR"] * len(r), "obs_date": pa.array([dt.date(y, 12, 31) for y in r], pa.date32()), "value": list(r.values())}),
                       tmp_path / f"{f.upper()}.parquet")
    _giant.save_state(str(tmp_path), {f: {"status": "ok", "vintage": e.day[f], "last_obs_date": "2025-12-31"} for f in e.rows})
    e.run = lambda: (e.asked.clear(), eurostat._run(u))[1]
    return e


def test_a_revision_of_an_old_year_arrives_and_is_reported(eu):
    eu.rows["aa"][2019], eu.day["aa"] = 1.5, "20.12.2026"
    res = eu.run()
    assert eu.asked == [("aa", "whole")]
    assert eu.values("aa") == {2019: 1.5, 2025: 2.0}
    assert list(res.changed_keys) == ["aa"]                          # its CSV is made again
    assert eu.file("_whole.json")["aa"]["vintage"] == "20.12.2026"
    eu.run()
    assert eu.asked == []


def test_a_large_flow_gets_its_newest_year_and_is_named(eu, capsys):
    eu.rows["aa"].update({2019: 1.5, 2026: 3.0})
    eu.day["aa"], eu.size["aa"] = "20.12.2026", eurostat.WHOLE_MAX_VALUES + 1
    eu.run()
    assert eu.asked == [("aa", "tail")] and eu.values("aa") == {2019: 1.0, 2025: 2.0, 2026: 3.0}
    assert eu.file("_whole.json") == {}
    assert "wait for the desktop lane: 1 ['aa']" in capsys.readouterr().out


def test_the_pass_asks_for_no_more_values_than_it_can_carry(eu, monkeypatch):
    monkeypatch.setattr(eurostat, "WHOLE_VALUES_PER_PASS", 3)
    eu.day = dict.fromkeys(eu.day, "20.12.2026")
    eu.run()
    assert sorted(w for _f, w in eu.asked) == ["tail", "whole"]


def test_after_the_time_for_whole_requests_the_newest_year_is_asked(eu, monkeypatch):
    monkeypatch.setattr(eurostat, "WHOLE_MINUTES", 0)
    eu.day["aa"] = "20.12.2026"
    eu.run()
    assert eu.asked == [("aa", "tail")] and eu.file("_whole.json") == {}


def test_when_the_whole_does_not_come_the_newest_year_is_asked_and_no_record_is_kept(eu, capsys):
    eu.rows["aa"].update({2019: 1.5, 2026: 3.0})
    eu.day["aa"], eu.dead = "20.12.2026", {("aa", "whole")}
    eu.run()
    assert eu.asked == [("aa", "whole"), ("aa", "tail")] and eu.values("aa")[2026] == 3.0
    assert eu.file("_whole.json") == {} and "1 ['aa']" in capsys.readouterr().out


def test_when_the_whole_times_out_the_newest_year_is_asked(eu, capsys):
    eu.rows["aa"].update({2019: 1.5, 2026: 3.0})
    eu.day["aa"], eu.slow = "20.12.2026", {("aa", "whole")}
    res = eu.run()
    assert eu.asked == [("aa", "whole"), ("aa", "tail")] and eu.values("aa") == {2019: 1.0, 2025: 2.0, 2026: 3.0}
    assert res.status == "ok" and eu.file("_whole.json") == {} and "1 ['aa']" in capsys.readouterr().out


@pytest.mark.parametrize("size, stamp, word", [(3, None, "the list says 3 values"), (None, "19.12.2026", "the release of 2026-12-19"), (None, None, "our file has 3 rows")])
def test_a_short_or_an_older_answer_is_merged_but_not_booked_as_whole(eu, capsys, size, stamp, word):
    eu.rows["aa"][2019], eu.day["aa"] = 1.5, "20.12.2026"
    if size:
        eu.size["aa"] = size
    elif stamp:
        eu.stamp["aa"] = stamp
    else:
        pq.write_table(pa.table({"series_key": ["freq=A:geo=FR"] * 3, "obs_date": pa.array([dt.date(y, 12, 31) for y in (2018, 2019, 2025)], pa.date32()), "value": [9.0, 1.0, 2.0]}), eu.dir / "AA.parquet")
    eu.run()
    out = capsys.readouterr().out
    assert eu.values("aa")[2019] == 1.5 and eu.file("_whole.json") == {}
    assert word in out and "1 ['aa']" in out


def test_a_dataset_that_lost_its_newest_years_is_refused_as_before(eu):
    eu.rows["aa"], eu.day["aa"] = {2018: 4.0, 2019: 1.5}, "20.12.2026"
    with pytest.raises(Exception, match="ends 2019-12-31, our store holds data to 2025"):
        eu.run()
    assert eu.values("aa") == {2019: 1.0, 2025: 2.0} and eu.file("_whole.json") == {}


@pytest.mark.parametrize("lane_day, asked", [("20.12.2026", []), ("19.12.2026", [("aa", "whole")])])
def test_the_release_that_the_lane_has_read_is_not_asked_again(eu, lane_day, asked):
    eu.day["aa"] = "20.12.2026"
    state = _giant.load_state(str(eu.dir))
    state["aa"].update(status="definitive_fail", fail_kind="structural", fails=1, failed_at="2026-10-30T14:24:24+00:00", failed_vintage="30.10.2026")
    _giant.save_state(str(eu.dir), state)
    (eu.dir / "_lane_whole.json").write_text(json.dumps({"aa": {"vintage": lane_day, "utc": "2026-12-24T18:00:00Z", "last_obs_date": "2025-12-31", "obs_count": 2}}))
    eu.run()
    assert eu.asked == asked
    row = eu.file("_giant_state.json")["aa"]
    assert row["status"] == "ok" and row["vintage"] == "20.12.2026" and "fail_kind" not in row


def test_a_damaged_list_of_the_lane_stops_nothing(eu):
    (eu.dir / "_lane_whole.json").write_text("not json")
    eu.day["aa"] = "20.12.2026"
    eu.run()
    assert eu.asked == [("aa", "whole")]


def test_a_damaged_record_of_this_fetcher_is_not_replaced_by_a_short_one(eu, capsys):
    (eu.dir / "_whole.json").write_text("not json")
    eu.rows["aa"][2019], eu.day["aa"] = 1.5, "20.12.2026"
    eu.run()
    assert eu.values("aa")[2019] == 1.5 and (eu.dir / "_whole.json").read_text() == "not json"
    assert "_whole.json not stored" in capsys.readouterr().out
