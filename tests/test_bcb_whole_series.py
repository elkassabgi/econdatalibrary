"""bcb reads every series whole: a revision of an old day comes, no row leaves, a missing series is an error, and only the changed
series are named. The bank is a small table in this file; nothing uses the network."""
import datetime as dt

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

from updater import config
from updater.errors import DefinitiveError
from updater.strategies.fetchers import bcb

MONTHLY, DAILY = (433, "IPCA_12m", ""), (1, "USDBRL_sell", "")


def D(s):
    return dt.date.fromisoformat(s)


class Answer:
    def __init__(self, code, body=None, text=None):
        self.status_code, self._body, self.text = code, body, text if text is not None else "[...]"

    def json(self):
        if self._body is None:
            raise ValueError("no JSON")
        return self._body


class Bank:
    """{sid: {date: value}}; a sid in `daily` needs dates and at most 10 years; `bad` = {sid: Answer or exception}."""

    def __init__(self):
        self.v, self.daily, self.bad, self.asked, self.empty = {}, set(), {}, [], set()      # empty: (sid, first day) with a 304

    def get(self, url, params=None, **_):
        sid = int(url.split("sgs.")[1].split("/")[0])
        p = params or {}
        self.asked.append((sid, p.get("dataInicial"), p.get("dataFinal")))
        bad = self.bad.get(sid)
        if bad is not None:
            if isinstance(bad, Exception):
                raise bad
            return bad
        if (sid, p.get("dataInicial")) in self.empty:
            return Answer(304, text="")
        rows = self.v.get(sid, {})
        if p.get("dataInicial"):
            a, b = (dt.datetime.strptime(p[k], "%d/%m/%Y").date() for k in ("dataInicial", "dataFinal"))
            if sid in self.daily and (b - a).days >= 3653:
                return Answer(406)
            rows = {d: v for d, v in rows.items() if a <= d <= b}
        elif sid in self.daily:
            return Answer(406)
        if not rows:
            return Answer(404)
        return Answer(200, [{"data": d.strftime("%d/%m/%Y"), "valor": str(v)} for d, v in sorted(rows.items())])


@pytest.fixture
def world(tmp_path, monkeypatch):
    bank = Bank()
    monkeypatch.setattr(config, "source_dir", lambda _s: str(tmp_path))
    monkeypatch.setattr(bcb, "SERIES", [MONTHLY, DAILY])
    monkeypatch.setattr(bcb.time, "sleep", lambda _s: None)
    monkeypatch.setattr(bcb.requests, "Session", lambda: bank)
    f = tmp_path / "bcb.parquet"

    def put(series):
        rows = [(k, D(d), float(v)) for k, s in series.items() for d, v in s.items()]
        pq.write_table(pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()), "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                                 "value": pa.array([r[2] for r in rows], pa.float64())}), f)

    def got():
        out = {}
        for r in pq.read_table(f).to_pylist():
            out.setdefault(r["series_key"], {})[r["obs_date"].isoformat()] = r["value"]
        return out
    bank.put, bank.got = put, got
    bank.give = lambda sid, s: bank.v.__setitem__(sid, {D(d): v for d, v in s.items()})
    return bank


def test_an_old_revision_and_the_days_before_ours_come(world):
    world.daily = {1}
    world.put({"IPCA_12m:433": {"2004-01-01": 0.76, "2004-02-01": 0.61}, "USDBRL_sell:1": {"1994-01-03": 1.0, "2026-12-01": 5.0}})
    world.give(433, {"2004-01-01": 0.75, "2004-02-01": 0.61})
    world.give(1, {"1984-11-28": 2828.0, "1994-01-03": 1.0, "2026-12-01": 5.0, "2026-12-02": 5.1})
    r = bcb.update(None, None)
    assert r.status == "ok" and r.obs == 6
    assert world.got() == {"IPCA_12m:433": {"2004-01-01": 0.75, "2004-02-01": 0.61},
                           "USDBRL_sell:1": {"1984-11-28": 2828.0, "1994-01-03": 1.0, "2026-12-01": 5.0, "2026-12-02": 5.1}}
    assert r.changed_keys == {"IPCA_12m:433": "2004-01-01", "USDBRL_sell:1": "2026-12-02"}
    assert r.series_cursors == {"IPCA_12m:433": "2004-02-01", "USDBRL_sell:1": "2026-12-02"}


def test_a_second_pass_changes_nothing_and_is_quiet(world):
    world.give(433, {"2004-01-01": 0.75})
    world.give(1, {"2026-12-01": 5.0})
    world.put({"IPCA_12m:433": {"2004-01-01": 0.75}, "USDBRL_sell:1": {"2026-12-01": 5.0}})
    r = bcb.update(None, None)
    assert r.status == "no_change" and r.changed_keys == {}


def test_the_windows_of_a_daily_series_leave_no_day_out(world):
    world.daily = {1}
    world.give(1, {"2026-12-01": 5.0})
    bcb._whole(1, D("2026-12-01"), D("2026-12-24"), world)
    spans = [(dt.datetime.strptime(a, "%d/%m/%Y").date(), dt.datetime.strptime(b, "%d/%m/%Y").date()) for _s, a, b in world.asked if a]
    assert spans[-1][0] == D("1980-01-01") and spans[0][1] == D("2026-12-24")
    assert all(b + dt.timedelta(days=1) == c for (_a, b), (c, _d) in zip(spans[1:], spans))
    assert (spans[0][1] - spans[0][0]).days == bcb.WINDOW.days          # the newest window is a whole one


@pytest.mark.parametrize("answer", [Answer(404), Answer(200, [])])
def test_a_newest_window_without_an_answer_is_named(world, answer):
    world.daily = {1}
    old = {f"{y}-0{m}-01": 1.0 for y in range(1984, 2017) for m in range(1, 10)}
    world.put({"USDBRL_sell:1": {**old, "2026-12-01": 5.0}})               # one of 298 days: fewer than 5 %
    world.give(1, {**old, "2026-12-01": 5.0})
    world.give(433, {"2004-01-01": 0.75})
    get, today = world.get, dt.date.today().strftime("%d/%m/%Y")
    world.get = lambda url, params=None, **k: answer if (params or {}).get("dataFinal") == today and "sgs.1/" in url else get(url, params, **k)
    r = bcb.update(None, None)
    assert r.status == "partial" and "USDBRL_sell:1: our newest day 2026-12-01 is not in the answer" in r.error
    assert world.got()["USDBRL_sell:1"]["2026-12-01"] == 5.0


def test_one_refused_number_is_asked_in_a_pass_and_only_once(world, monkeypatch):
    monkeypatch.setattr(bcb, "SERIES", [MONTHLY, *((n, f"R{n}", "") for n in bcb.REFUSED)])
    world.bad = {n: Answer(200, text="<html>Requisicao invalida</html>") for n in bcb.REFUSED}
    world.give(433, {"2004-01-01": 0.75})
    world.put({"IPCA_12m:433": {"2004-01-01": 0.75}})
    seen = set()
    for day in range(7):
        class Day(dt.date):
            @classmethod
            def today(cls):
                return cls(2026, 12, 1 + day)
        monkeypatch.setattr(bcb.dt, "date", Day)
        world.asked.clear()
        r = bcb.update(None, None)
        assert r.status == "no_change"
        assert len(world.asked) == 2
        seen |= {s for s, _a, _b in world.asked}
    assert seen == {433, *bcb.REFUSED}


def test_a_refused_number_that_fails_does_not_hold_the_other_series_back(world, monkeypatch):
    monkeypatch.setattr(bcb, "SERIES", [MONTHLY, *((n, f"R{n}", "") for n in bcb.REFUSED)])
    world.bad = {n: Answer(500) for n in bcb.REFUSED}
    world.put({"IPCA_12m:433": {"2004-01-01": 0.75}})
    for value in (1.0, 2.0, 3.0):
        world.give(433, {"2004-01-01": value})
        assert bcb.update(None, None).status == "ok"
        assert world.got()["IPCA_12m:433"]["2004-01-01"] == value


def test_the_names_of_a_stopped_pass_come_with_the_next_one(world, monkeypatch):
    world.put({"IPCA_12m:433": {"2004-01-01": 0.76}})
    world.give(433, {"2004-01-01": 0.75})
    world.give(1, {"2026-12-01": 5.0})
    fin = bcb.finalize

    def stop(*_a, **_k):
        raise KeyboardInterrupt
    monkeypatch.setattr(bcb, "finalize", stop)
    with pytest.raises(KeyboardInterrupt):
        bcb.update(None, None)
    assert world.got()["IPCA_12m:433"] == {"2004-01-01": 0.75}             # written, but nobody heard the names
    monkeypatch.setattr(bcb, "finalize", fin)
    r = bcb.update(None, None)
    assert r.status == "ok" and set(r.changed_keys) == {"IPCA_12m:433", "USDBRL_sell:1"}
    r = bcb.update(None, None)
    assert r.status == "no_change" and r.changed_keys == {}


@pytest.mark.parametrize("bad, words", [
    (Answer(404), "HTTP 404"), (Answer(400), "HTTP 400"), (Answer(200, text="<html>Requisicao invalida</html>"), "an error page with status 200"),
    (Answer(200, []), "no value in the answer")])
def test_a_series_that_the_bank_does_not_give_is_an_error_with_its_name(world, bad, words):
    before = {"IPCA_12m:433": {"2004-01-01": 0.76}, "USDBRL_sell:1": {"2026-12-01": 5.0}}
    world.put(before)
    world.bad = {433: bad}
    world.give(1, {"2026-12-01": 5.5})
    r = bcb.update(None, None)
    assert r.status == "partial" and "IPCA_12m:433" in r.error and words in r.error
    assert world.got() == {**before, "USDBRL_sell:1": {"2026-12-01": 5.5}} and set(r.changed_keys) == {"USDBRL_sell:1"}


@pytest.mark.parametrize("bad", [Answer(503), Answer(429), requests.ConnectionError("x"), Answer(200, text="")])
def test_a_bank_that_cannot_be_reached_is_a_partial_pass(world, bad):
    world.put({"IPCA_12m:433": {"2004-01-01": 0.76}})
    world.bad = {433: bad}
    world.give(1, {"2026-12-01": 5.5})
    r = bcb.update(None, None)
    assert r.status == "partial" and "IPCA_12m:433" in r.error and world.got()["IPCA_12m:433"] == {"2004-01-01": 0.76}


def test_an_error_in_one_window_gives_no_half_series(world):
    world.daily = {1}
    world.put({"USDBRL_sell:1": {"1994-01-03": 1.0}})
    world.give(1, {"1994-01-03": 2.0, "2026-12-01": 5.0})
    world.give(433, {"2004-01-01": 0.75})
    get = world.get
    world.get = lambda url, params=None, **k: (Answer(400) if "sgs.1/" in url and params.get("dataFinal", "")[-4:] >= "2025"
                                               else get(url, params, **k))
    r = bcb.update(None, None)
    assert r.status == "partial" and "USDBRL_sell:1" in r.error and world.got()["USDBRL_sell:1"] == {"1994-01-03": 1.0}


def test_no_row_leaves_and_a_short_answer_is_not_used(world):
    have = {f"20{y:02d}-01-01": float(y) for y in range(25)}
    world.put({"IPCA_12m:433": have, "USDBRL_sell:1": have})
    world.give(433, {d: v + 1 for d, v in have.items() if d != "2003-01-01"})       # one of 25 gone: the day stays
    world.give(1, {"2024-01-01": 99.0})                                             # nearly all gone: not used
    r = bcb.update(None, None)
    assert world.got()["IPCA_12m:433"] == {d: v + (d != "2003-01-01") for d, v in have.items()}
    assert world.got()["USDBRL_sell:1"] == have
    assert r.status == "partial" and "lacks 24 of 25 stored days - not used" in r.error


def test_a_merge_that_would_lose_a_row_is_refused_although_new_rows_come(world, monkeypatch):
    world.put({"IPCA_12m:433": {f"20{y:02d}-01-01": 1.0 for y in range(10)}})
    world.give(433, {f"20{y:02d}-01-01": 1.0 for y in range(15)})
    world.give(1, {"2026-12-01": 5.0})
    concat = bcb.merge._concat
    monkeypatch.setattr(bcb.merge, "_concat", lambda old, new: concat(old.slice(1), new))
    with pytest.raises(DefinitiveError, match="refusing shrink"):
        bcb.update(None, None)
    assert len(world.got()["IPCA_12m:433"]) == 10


def test_a_pass_without_time_goes_on_after_the_last_series(world, monkeypatch):
    world.give(433, {"2004-01-01": 0.75})
    world.give(1, {"2026-12-01": 5.0})
    left = iter([False, True])
    monkeypatch.setattr(bcb.Deadline, "spent", lambda _self: next(left, False))
    r = bcb.update(None, None)
    assert r.status == "partial" and "1 deferred by budget" in r.error and list(world.got()) == ["IPCA_12m:433"]
    world.asked.clear()
    r = bcb.update(None, None)
    assert world.asked[0][0] == 1 and set(world.got()) == {"IPCA_12m:433", "USDBRL_sell:1"}


def test_an_empty_304_of_the_banks_cache_is_asked_in_another_way(world):
    world.give(433, {"2004-01-01": 0.75, "2026-12-01": 1.0})
    world.give(1, {"2026-12-01": 5.0})
    world.daily = {1}
    bcb.update(None, None)
    window = next(a for s, a, _b in world.asked if s == 1 and a)
    world.give(433, {"2004-01-01": 0.5, "2026-12-01": 1.0})
    world.give(1, {"2026-12-01": 6.0})
    world.empty = {(433, None), (1, None), (1, window)}
    r = bcb.update(None, None)
    assert r.status == "ok" and world.got() == {"IPCA_12m:433": {"2004-01-01": 0.5, "2026-12-01": 1.0}, "USDBRL_sell:1": {"2026-12-01": 6.0}}


@pytest.mark.parametrize("code", [304, 403, 418])
def test_an_answer_that_nobody_knows_is_a_failure_of_one_series_only(world, code):
    world.put({"IPCA_12m:433": {"2004-01-01": 0.75}, "USDBRL_sell:1": {"2026-12-01": 5.0}})
    world.bad = {433: Answer(code)}
    world.give(1, {"2026-12-01": 6.0})
    r = bcb.update(None, None)
    assert r.status == "partial" and f"HTTP {code}" in r.error
    assert world.got() == {"IPCA_12m:433": {"2004-01-01": 0.75}, "USDBRL_sell:1": {"2026-12-01": 6.0}}


def test_all_series_gone_is_a_failure(world, monkeypatch):
    many = [(n, f"S{n}", "") for n in range(1, 13)]
    monkeypatch.setattr(bcb, "SERIES", many)
    world.put({f"S{n}:{n}": {"2026-12-01": 5.0} for n in range(1, 13)})
    with pytest.raises(DefinitiveError, match="all 12 attempted"):
        bcb.update(None, None)


def test_a_first_pass_without_a_file(world):
    world.give(433, {"2004-01-01": 0.75})
    world.give(1, {"2026-12-01": 5.0})
    r = bcb.update(None, None)
    assert r.status == "ok" and r.obs == 2 and r.last_obs_date == "2026-12-01"
