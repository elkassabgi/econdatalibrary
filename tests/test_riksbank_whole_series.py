"""riksbank: the days with the value 0 were lost, and nothing brought them back (2026-12-24).

The first load read 0 as "no value": 660 days of the policy rate (2014 to 2022) are missing. The daily pass reads 0 correctly
but asks only the newest days. Now each series is asked in whole once in WHOLE_DAYS, some series in each pass. No network."""
import datetime as dt
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from jobs import ingest_riksbank  # noqa: E402
from updater import config, merge  # noqa: E402
from updater.errors import TransientError  # noqa: E402
from updater.strategies.fetchers import _whole, riksbank  # noqa: E402


@pytest.fixture
def bank(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(riksbank.time, "sleep", lambda *_a: None)
    pq.write_table(pa.table({"series_key": ["RIKSBANK:A"] * 2 + ["RIKSBANK:B"],
                             "obs_date": pa.array([dt.date(2014, 10, 28), dt.date(2026, 12, 23), dt.date(2026, 12, 23)]),
                             "value": [0.25, 1.75, 5.0]}), tmp_path / riksbank.PARQUET)

    class Bank:
        obs = {"A": {"2014-10-28": 0.25, "2014-10-29": 0.0, "2026-12-23": 1.75}, "B": {"2026-12-22": 4.0, "2026-12-23": 5.0}}
        asked, dead = [], set()

        def get(self, sess, url, tries=6):
            if url.endswith("/Series"):
                return [{"seriesId": s, "observationMinDate": min(o), "observationMaxDate": max(o)} for s, o in self.obs.items()]
            sid, frm, to = url.split("/")[-3:]
            self.asked.append((sid, frm))
            if sid in self.dead:
                raise TransientError("pretend")
            return [{"date": d, "value": v} for d, v in self.obs[sid].items() if frm <= d <= to]

        def values(self, sid):
            return {str(r["obs_date"]): r["value"] for r in pq.read_table(tmp_path / riksbank.PARQUET).to_pylist()
                    if r["series_key"] == "RIKSBANK:" + sid}

        def run(self):
            self.asked = []
            merge.begin_change_report()
            return riksbank.update(None, None)
    b = Bank()
    b.record = tmp_path / _whole.FILE
    monkeypatch.setattr(riksbank, "_get_json", b.get)
    return b


def test_the_zero_of_an_old_day_arrives_once_and_the_csv_step_hears_of_it(bank):
    res = bank.run()
    assert res.status in ("ok", "no_change"), res.error
    assert bank.asked == [("A", "2014-10-28"), ("B", "2026-12-22")]
    assert bank.values("A")["2014-10-29"] == 0.0 and merge.change_report()["added"] == {"RIKSBANK:A", "RIKSBANK:B"}
    assert bank.run().status == "no_change" and bank.asked == [], "asked in whole; the list says that nothing is new"


def test_after_the_rhythm_it_is_asked_again(bank):
    bank.run()
    rec = json.loads(bank.record.read_text())
    rec["A"]["utc"] = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=riksbank.WHOLE_DAYS + 1)).isoformat()
    bank.record.write_text(json.dumps(rec))
    bank.obs["A"]["2014-10-28"] = 0.30
    bank.run()
    assert bank.asked == [("A", "2014-10-28")] and bank.values("A")["2014-10-28"] == 0.30


def test_only_some_series_in_one_pass_and_the_newest_days_of_all(bank, monkeypatch):
    monkeypatch.setattr(riksbank, "WHOLE_PER_PASS", 1)
    for o in bank.obs.values():
        o["2026-12-24"] = 9.0
    bank.run()
    assert bank.asked == [("A", "2014-10-28"), ("B", "2026-11-23")] and bank.values("B")["2026-12-24"] == 9.0
    bank.run()
    assert bank.asked == [("B", "2026-12-22")]


def test_a_series_that_did_not_come_whole_stays_owed(bank):
    bank.dead = {"A"}
    assert bank.run().status == "partial"
    bank.dead = set()
    assert bank.run().status == "no_change" and bank.asked == [], "the next turn is in 7 days"
    rec = json.loads(bank.record.read_text())
    rec["A"]["tried"] = "2026-01-01T00:00:00Z"
    bank.record.write_text(json.dumps(rec))
    bank.run()
    assert bank.asked == [("A", "2014-10-28")]
    bank.record.unlink()
    bank.obs["A"].pop("2026-12-23")                                      # an answer that ends before our newest day
    bank.run()
    assert "utc" not in json.loads(bank.record.read_text())["A"]


def test_a_damaged_record_is_a_fault_and_is_not_replaced(bank):
    bank.record.write_text("{ damaged")
    bank.obs["A"]["2026-12-24"] = 9.0
    res = bank.run()
    assert res.status == "partial" and _whole.FILE in res.error, res.error
    assert bank.record.read_text() == "{ damaged" and bank.values("A")["2026-12-24"] == 9.0, "the newest days still come"


def test_a_refused_merge_leaves_the_series_owed(bank, monkeypatch):
    def refuse(*a, **k):
        raise RuntimeError("pretend")
    with monkeypatch.context() as mp, pytest.raises(RuntimeError):
        mp.setattr(riksbank.merge, "merge_and_write", refuse)
        bank.run()
    assert not json.loads(bank.record.read_text())["A"].get("utc"), "tried, not booked"


def test_series_that_never_come_whole_do_not_keep_the_places(bank, monkeypatch):
    """A does not come, B is empty, C ends before our last day. D and E still come round."""
    monkeypatch.setattr(riksbank, "WHOLE_PER_PASS", 3)
    path = bank.record.parent / riksbank.PARQUET
    names = "ABCDE"
    pq.write_table(pa.table({"series_key": ["RIKSBANK:" + i for i in names], "obs_date": pa.array([dt.date(2026, 12, 23)] * 5),
                             "value": [1.0] * 5}), path)
    bank.obs = {i: {"2014-10-29": 0.0, "2026-12-23": 1.0} for i in names}
    bank.obs["C"].pop("2026-12-23")
    bank.dead = {"A"}
    get = bank.get
    monkeypatch.setattr(riksbank, "_get_json", lambda sess, url, tries=6: [] if "/B/" in url else get(sess, url))
    res = bank.run()
    assert res.status == "partial" and all(x in res.error for x in ("[A", "B: the whole", "C: the whole series ends on")), res.error
    bank.run()
    assert bank.asked == [("D", "2014-10-29"), ("E", "2014-10-29")]
    assert bank.run().status == "no_change" and bank.asked == [], "A, B and C wait for their next turn"
    assert {i for i, r in json.loads(bank.record.read_text()).items() if r.get("utc")} == {"D", "E"}
    assert bank.values("D")["2014-10-29"] == bank.values("E")["2014-10-29"] == 0.0


def test_the_first_load_keeps_a_zero(monkeypatch):
    monkeypatch.setattr(ingest_riksbank.time, "sleep", lambda *_a: None)
    monkeypatch.setattr(ingest_riksbank, "get_json", lambda url: [{"date": "2014-10-29", "value": 0.0}, {"date": "2014-10-30", "value": None}])
    assert ingest_riksbank.fetch_series("A", "2014-01-01", "2015-01-01") == [("RIKSBANK:A", dt.date(2014, 10, 29), 0.0)]


def test_the_record():
    r = _whole.WholeRecord.__new__(_whole.WholeRecord)
    now = dt.datetime.now(dt.timezone.utc)
    r.fault, r.days, r.items = None, 10, {"new": {"utc": now.isoformat(), "mark": "x"}, "old": {"utc": (now - dt.timedelta(days=10)).isoformat()},
                                          "future": {"utc": (now + dt.timedelta(days=2)).isoformat()}, "odd": {"utc": 5}}
    assert [k for k in ("new", "old", "future", "odd", "absent") if r.due(k)] == ["old", "future", "odd", "absent"]
    assert r.due("new", "y") and not r.due("new", "x") and not r.due("new", None)


def test_a_record_that_cannot_be_read_is_never_written_over(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    (tmp_path / _whole.FILE).write_text("[1]")
    r = _whole.WholeRecord(str(tmp_path), 10)
    r.book(["a"], "x")
    assert r.fault and not r.due("a") and (tmp_path / _whole.FILE).read_text() == "[1]"
