"""ecb: a revision of an old year arrives (2026-12-24).

WHAT WAS WRONG. Each file was asked from its newest period on, so a revised older value never came. Measured on one table (MNA,
quarterly, three countries): 2,232 of 4,741 values were not the ECB's, 2,114 of them before 2025.

NOW. A file is asked in whole once, and after that for all values changed since that answer (updatedAfter, with an overlap).
Nothing goes to the network; every path is under tmp_path."""
import datetime as dt
import io
import json
import os
import sys
import urllib.error
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import config  # noqa: E402
from updater.strategies.fetchers import ecb  # noqa: E402

STEMS = ["ECB__AAA__A", "ECB__BBB__A", "ECB__CSEC__A__DE__2021"]


class Ecb:
    """{flow: {(key, year): (value, day of its last change)}}; a value None is taken back."""

    def __init__(self):
        self.data = {"AAA": {("A.X", 2019): (1.0, "2026-01-01"), ("A.X", 2025): (2.0, "2026-01-01")},
                     "BBB": {("A.X", 2025): (5.0, "2026-01-01")},
                     "CSEC": {("A.DE", 2020): (8.0, "2026-01-01"), ("A.DE", 2021): (7.0, "2026-01-01"), ("A.DE", 2022): (9.0, "2026-01-01")}}
        self.asked, self.dead = [], set()        # dead: {(flow, way)}
        self.body = {}                           # {(flow, way): bytes given with HTTP 200 in place of the answer}
        self.control, self.key = b"KEY,FREQ,TIME_PERIOD,OBS_VALUE\nEXR.D,D,2026-12-23,1.1\n", "A."

    def get(self, url, accept=None, timeout=0, stop=None, tries=4):
        if url == ecb.CONTROL_URL:
            self.asked.append(("control", "control"))
            return self.control
        flow = url.split("/data/ECB,")[1].split(",")[0]
        q = {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}
        after, start, end = q.get("updatedAfter"), int(q.get("startPeriod", "0")[:4]), int(q.get("endPeriod", "9999")[:4])
        way = "changes" if after else "newest" if start and "endPeriod" not in q else "whole"
        self.asked.append((flow, way))
        if (flow, way) in self.dead:
            raise ecb.TransientError("ecb GET: timed out")
        if (flow, way) in self.body:
            return self.body[flow, way]
        rows = [(k, y, v) for (k, y), (v, day) in self.data[flow].items()
                if start <= y <= end and (day >= after[:10] if after else v is not None)]
        if not rows:
            raise urllib.error.HTTPError(url, 404, "No Series", {}, io.BytesIO(b""))
        out = "KEY,FREQ,TIME_PERIOD,OBS_VALUE" + (",ACTION" if after else "") + "\n"
        for k, y, v in rows:
            out += f"{flow}.{k},A,{y},{'' if v is None else v}" + (("," + ("Delete" if v is None else "Replace")) if after else "") + "\n"
        return out.encode()


class Unit:
    source_id, unit_id = "ecb", "_all"


@pytest.fixture
def pub(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    p = Ecb()
    monkeypatch.setattr(ecb, "_http_get", p.get)
    monkeypatch.setattr(ecb, "_build_path_key", lambda flow, d, keys: p.key)
    monkeypatch.setattr(ecb, "_load_catalog", lambda d: {("ECB", f): {"agency": "ECB", "id": f, "version": "1.0"} for f in p.data})
    p.path = lambda stem: str(tmp_path / f"{stem}.parquet")
    for stem in STEMS:
        flow = stem.split("__")[1]
        rows = [(k, y, v) for (k, y), (v, _d) in p.data[flow].items() if flow != "CSEC" or y == 2021]
        pq.write_table(pa.table({"series_key": [f"{flow}.{k}" for k, _y, _v in rows], "obs_date": pa.array([dt.date(y, 12, 31) for _k, y, _v in rows], pa.date32()),
                                 "value": [v for *_x, v in rows], "freq": ["A"] * len(rows)}), p.path(stem))
    p.run = lambda: (p.asked.clear(), ecb.update(Unit(), None))[1]
    p.values = lambda stem: {r["obs_date"].year: r["value"] for r in pq.read_table(p.path(stem)).to_pylist()}
    p.days = lambda: {k: v["at"] for k, v in json.loads((tmp_path / "_asked_after.json").read_text()).items()}
    p.set_days = lambda d: (tmp_path / "_asked_after.json").write_text(json.dumps({k: {"at": v, "key": "A."} for k, v in d.items()}))
    return p


def ago(n):
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=n)).strftime("%Y-%m-%dT%H:%M:%SZ")


def test_an_old_error_goes_with_the_first_whole_answer_and_later_revisions_with_the_changes(pub):
    pub.data["AAA"]["A.X", 2019] = (1.5, "2026-03-01")               # revised long before this code runs
    pub.run()
    assert pub.asked == [("AAA", "whole"), ("BBB", "whole"), ("CSEC", "whole")]
    assert pub.values("ECB__AAA__A") == {2019: 1.5, 2025: 2.0} and sorted(pub.days()) == STEMS
    pub.data["AAA"]["A.X", 2019] = (1.7, ago(0)[:10])
    res = pub.run()
    assert {w for _f, w in pub.asked} == {"changes", "control"}
    assert pub.values("ECB__AAA__A") == {2019: 1.7, 2025: 2.0}
    assert res.status in ("ok", "no_change")


def test_the_overlap_catches_a_change_of_the_days_before_the_last_answer(pub):
    pub.run()
    pub.set_days({s: ago(5) for s in STEMS})
    pub.data["BBB"]["A.X", 2025] = (5.5, ago(6)[:10])
    pub.run()
    assert pub.values("ECB__BBB__A") == {2025: 5.5}


def test_a_year_file_never_takes_another_year(pub):
    pub.run()
    pub.data["CSEC"] = {k: (v + 1, ago(0)[:10]) for k, (v, _d) in pub.data["CSEC"].items()}
    pub.run()
    assert pub.values(STEMS[2]) == {2021: 8.0}


def test_no_answer_to_the_new_request_the_newest_period_comes_and_the_old_ones_stay_due(pub, capsys):
    pub.data["AAA"].update({("A.X", 2019): (1.5, "2026-03-01"), ("A.X", 2026): (3.0, "2026-03-01")})
    pub.dead = {("AAA", "whole")}
    pub.run()
    assert pub.asked[:2] == [("AAA", "whole"), ("AAA", "newest")]
    assert pub.values("ECB__AAA__A") == {2019: 1.0, 2025: 2.0, 2026: 3.0} and "ECB__AAA__A" not in pub.days()
    assert "not read in this pass: 1 ['ECB__AAA__A']" in capsys.readouterr().out
    pub.dead = set()
    pub.run()
    assert ("AAA", "whole") in pub.asked and pub.values("ECB__AAA__A")[2019] == 1.5


def test_a_failed_request_for_changes_does_not_move_the_day(pub):
    pub.run()
    day = ago(4)
    pub.set_days({s: day for s in STEMS})
    pub.dead = {("AAA", "changes")}
    pub.run()
    assert pub.days()["ECB__AAA__A"] == day and pub.days()["ECB__BBB__A"] > day


@pytest.mark.parametrize("name, value", [("WHOLE_BUDGET_MIN", 0), ("WHOLE_MAX_ROWS", 0)])
def test_without_time_or_room_for_whole_answers_the_pass_is_as_before(pub, monkeypatch, name, value):
    monkeypatch.setattr(ecb, name, value)
    pub.data["AAA"]["A.X", 2025] = (2.5, "2026-03-01")
    pub.run()
    assert {w for f, w in pub.asked if f != "CSEC"} == {"newest"} and pub.values("ECB__AAA__A") == {2019: 1.0, 2025: 2.5}


def test_a_value_that_is_taken_back_stays_and_a_damaged_list_of_days_asks_in_whole(pub, tmp_path):
    pub.run()
    pub.data["AAA"]["A.X", 2025] = (None, ago(0)[:10])
    pub.data["BBB"]["A.X", 2025] = (6.0, ago(0)[:10])               # a pass where nothing at all comes is a break for finalize
    pub.run()
    assert pub.values("ECB__AAA__A")[2025] == 2.0
    for bad in ('{"ECB__AAA__A": {"at": "2099-01-01T00:00:00Z", "key": "A."}, "ECB__BBB__A": "yesterday"}', "not json"):
        (tmp_path / "_asked_after.json").write_text(bad)
        pub.run()
        assert {w for _f, w in pub.asked} == {"whole"}


def test_a_pass_where_nothing_changed_is_quiet_and_not_a_break(pub):
    pub.run()
    pub.set_days({s: ago(1) for s in STEMS})
    res = pub.run()
    assert res.status == "no_change" and pub.asked.count(("control", "control")) == 1
    assert all(d > ago(1) for d in pub.days().values())


@pytest.mark.parametrize("control", [b"", b"KEY,FREQ,TIME_PERIOD,OBS_VALUE\n", b"<html>busy</html>"])
def test_a_404_proves_nothing_when_the_service_gives_no_rows(pub, control):
    pub.run()
    day = ago(1)
    pub.set_days({s: day for s in STEMS})
    pub.control = control
    pub.run()
    assert set(pub.days().values()) == {day} and ("AAA", "newest") in pub.asked


def test_another_path_key_asks_in_whole_again(pub):
    pub.run()
    pub.key = "A.."
    pub.run()
    assert {w for _f, w in pub.asked} == {"whole"}


HEAD = b"KEY,FREQ,TIME_PERIOD,OBS_VALUE,ACTION\n"


@pytest.mark.parametrize("way", ["changes", "whole"])
@pytest.mark.parametrize("body", [b"", b"<html>busy</html>", b"KEY,FREQ\nAAA.A.X,A\n", HEAD, HEAD + b"AAA.A.X,A,2019,n/a,Replace\n",
                                  HEAD + b"AAA.A.X,A,2025,2.5,Replace\nAAA.A.X,A,2019-X9,1.5,Replace\n"])
def test_an_answer_that_is_not_fully_read_does_not_move_the_day(pub, way, body):
    if way == "changes":
        pub.run()
        pub.set_days({s: ago(4) for s in STEMS})
    before = pub.days() if way == "changes" else {}
    pub.body["AAA", way] = body
    pub.run()
    assert ("AAA", way) in pub.asked and pub.days().get("ECB__AAA__A") == before.get("ECB__AAA__A")
    assert pub.days()["ECB__BBB__A"] > ago(1)


def test_periods_without_a_value_do_move_the_day(pub):
    pub.run()
    pub.set_days({s: ago(4) for s in STEMS})
    pub.body["AAA", "changes"] = HEAD + b"AAA.A.X,A,2026,,Replace\n"
    pub.run()
    assert pub.days()["ECB__AAA__A"] > ago(1)


def test_after_three_failures_only_the_newest_period_is_asked(pub, monkeypatch, capsys):
    monkeypatch.setattr(ecb, "OLD_FAILS", 1)
    pub.dead = {("AAA", "whole")}
    pub.run()
    assert [w for f, w in pub.asked if f != "CSEC"] == ["whole", "newest", "newest"]
    assert "files reached: 3 of 3" in capsys.readouterr().out and not os.path.exists(pub.path("x")[:-9] + "_asked_after.json")


def test_a_list_of_days_that_cannot_be_read_is_neither_used_nor_replaced(pub, monkeypatch):
    pub.run()
    day = ago(4)
    pub.set_days({s: day for s in STEMS})
    real = ecb.blob.read_bytes

    def broken(path):
        if path.endswith("_asked_after.json"):
            raise OSError("store")
        return real(path)
    monkeypatch.setattr(ecb.blob, "read_bytes", broken)
    pub.run()
    assert {w for f, w in pub.asked if f != "CSEC"} == {"newest"} and set(pub.days().values()) == {day}


def test_rows_that_only_we_hold_and_rows_taken_back_are_counted(pub, capsys):
    del pub.data["AAA"]["A.X", 2019]
    pub.run()
    assert "rows that only we hold: 1 in 1 files [('ECB__AAA__A', 1)]" in capsys.readouterr().out
    assert pub.values("ECB__AAA__A") == {2019: 1.0, 2025: 2.0}
    pub.data["AAA"]["A.X", 2025] = (None, ago(0)[:10])
    pub.run()
    assert "taken back by the ECB and kept here: 1;" in capsys.readouterr().out


def test_one_file_that_always_fails_does_not_stop_the_others(pub, monkeypatch):
    monkeypatch.setattr(ecb, "OLD_FAILS", 2)
    pub.dead = {("AAA", "whole"), ("CSEC", "whole")}                 # BBB between them comes
    pub.run()
    assert ("CSEC", "whole") in pub.asked and list(pub.days()) == ["ECB__BBB__A"]
    monkeypatch.setattr(ecb, "OLD_FAILS", 1)
    pub.dead, pub.data["AAA"] = set(), {}                            # 404 to `whole`, and the control gives rows
    pub.set_days({})
    pub.run()
    assert ("BBB", "whole") in pub.asked and sorted(pub.days()) == STEMS[1:]
