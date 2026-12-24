"""ISTAT opens for some hours and closes for about 31: the crawler and the updater know it, and the list is not begun
from the top each time (jobs/_istat_state.py, jobs/ingest_istat_sliced.py, updater/strategies/fetchers/istat.py).

A faked server that opens and closes, on a faked clock, under the REAL _main, _preflight, http_get and pull_flow. No
request leaves this machine. What it copies from our own log of 2026-11-25 to 2026-12-24 (jobs/_istat_state.py): a closed
time of 31.3 h; a connect that ends in a time-out; a silent time at the start of an open time; the same large flows at the
top of the catalogue that answer no request."""
from __future__ import annotations

import json
import os
import socket
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from jobs import _istat_pacer, _istat_state as state  # noqa: E402
from jobs import ingest_istat_sliced as m  # noqa: E402
from _istat_pacing_fakes import EPOCH, Clock, Recorder, Resp, sends_are_paced  # noqa: E402

ESPLORA = "https://esploradati.istat.it/SDMXWS/rest/"
SDMX = "https://sdmx.istat.it/SDMXWS/rest/"
ROW = b"DATAFLOW,FREQ,REF_AREA,TIME_PERIOD,OBS_VALUE\nIT1:X(1.0),A,IT,2026,1.5\n"
H = 3600.0
FOREVER = [(0.0, 1e9)]


class TheEnd(BaseException):
    """The process ends here (a kill, or the end of the test). No except clause of the crawler sees it."""


class Server:
    """esploradati, open in the given windows (hours). `silent` hours at the start of each it takes connections and
    answers nothing. Flows in `slow` never answer. sdmx.istat.it answers 302 to itself."""

    def __init__(self, clock, events, flows, windows=FOREVER, silent=0.0, slow=(), end_h=1e9):
        self.clock, self.events, self.flows, self.windows = clock, events, flows, windows
        self.silent, self.slow, self.end_h, self.sdmx = silent, set(slow), end_h, "302"
        self.own_line = False

    def now_h(self):
        return self.clock.t / H

    def window(self):
        if self.now_h() >= self.end_h:
            raise TheEnd()
        return next((w for w in self.windows if w[0] <= self.now_h() < w[1]), None)

    def connect(self, addr, timeout=None):
        self.events.append(("connect", addr[0], addr[1], timeout, self.clock.time()))
        w = self.window()
        if addr[0] == "sdmx.istat.it" and self.sdmx == "closed":
            raise ConnectionRefusedError("refused")
        if self.own_line:
            raise socket.gaierror(11001, "getaddrinfo failed")
        if addr[0] == "esploradati.istat.it" and not w:
            self.clock.t += timeout
            raise TimeoutError("timed out")

        class S:
            def close(self):
                pass
        return S()

    def get(self, url, headers=None, timeout=None, allow_redirects=True):
        host = _istat_pacer.host_of(url)
        self.events.append(("send", host, url, allow_redirects, self.clock.time(), timeout))
        w = self.window()
        if host == "sdmx.istat.it":
            return Resp(302, b"", {"Location": url}) if self.sdmx == "302" else Resp(200, b"<x/>")
        if not w:
            self.clock.t += 21.0
            raise m.requests.exceptions.ConnectTimeout("connect timed out")
        flow = url.split("IT1,")[1].split("/")[0] if "/data/" in url else None
        if self.now_h() < w[0] + self.silent or flow in self.slow:
            self.clock.t += timeout
            raise m.requests.exceptions.ReadTimeout("read timed out")
        self.clock.t += 3.6
        if flow:
            return Resp(200, ROW)
        if "references=" in url:
            return Resp(404, b"")
        return Resp(200, CATALOGUE % b"".join(b'<s:Dataflow id="%s" agencyID="IT1"/>' % f.encode() for f in self.flows))


CATALOGUE = (b'<m xmlns:s="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure"><s:Dataflows>%s</s:Dataflows></m>')


@pytest.fixture
def rig(tmp_path, monkeypatch):
    clock, events = Clock(), []
    out = tmp_path / "istat"
    out.mkdir()
    for k, v in (("time", clock), ("OUT_DIR", str(out)), ("DONE_PATH", str(out / "_sliced_done.json")),
                 ("UNREC_PATH", str(out / "_sliced_unrecoverable.json")), ("_FLOW_DEADLINE", None), ("_BUDGET_HIT", False),
                 ("_conn_streak", 0), ("_RESIDENT", False), ("_REQ_TIMEOUT", m.TIMEOUT)):
        monkeypatch.setattr(m, k, v)
    monkeypatch.setattr(_istat_pacer, "_TEST_OVERRIDE", Recorder(clock, events, 16.0))
    monkeypatch.setattr(m, "_GAPS", [])             # a test that replaces pull_flow must not see the gaps of another

    class Rig:
        pass
    r = Rig()
    r.clock, r.events, r.out, r.mp = clock, events, out, monkeypatch

    def server(flows, **kw):
        r.srv = Server(clock, events, flows, **kw)
        monkeypatch.setattr(socket, "create_connection", r.srv.connect)
        monkeypatch.setattr(m.requests, "get", r.srv.get)
        return r.srv

    def run(*args):
        """One process: it begins with nothing in memory. -> 'done', 'cut' or the exit code."""
        monkeypatch.setattr(m, "HOSTS", [("esplora", ESPLORA), ("sdmx", SDMX)])
        monkeypatch.setattr(sys, "argv", ["x", *args])
        m._DEAD_HOSTS.clear(), m._DIMS_CACHE.clear(), m._CL_CACHE.clear()
        m._conn_streak = 0
        try:
            m.main()
            return "done"
        except TheEnd:
            return "cut"
        except SystemExit as e:
            return e.code

    r.server, r.run = server, run
    r.net = lambda a=0.0, b=1e9: [e for e in events if e[0] in ("connect", "send") and a <= (e[4] - EPOCH) / H < b]
    r.asked = lambda *w: list(dict.fromkeys(e[2].split("IT1,")[1].split("/")[0] for e in r.net(*w) if "/data/" in e[-4]
                                            or e[0] == "send" and "/data/" in e[2]))
    r.tries = lambda: json.loads((out / "_sliced_tries.json").read_text())
    yield r
    m._DEAD_HOSTS.clear(), m._DIMS_CACHE.clear(), m._CL_CACHE.clear()


# ------------------------------------------------------------------ a file that is lost, and an empty answer

def _flow_file(rig, flow, n):
    m.pq.write_table(m.pa.table({"series_key": ["k"] * n, "obs_date": [m.dt.date(2000 + i, 12, 31) for i in range(n)],
                                 "value": [1.0] * n}), str(rig.out / f"{flow}.parquet"))


@pytest.mark.parametrize("file", ["none", "short", "not readable", "not readable, with gaps"])
def test_a_lost_file_and_an_empty_answer_are_settled_after_one_try(rig, capsys, file):
    """A record of 35 rows without its file is asked again. ISTAT has nothing now: that is an answer, not a loss for ever."""
    rig.server(["A"])
    (rig.out / "_sliced_rows.json").write_text('{"A": 35}')
    (rig.out / "_sliced_done.json").write_text('["A"]')
    if file == "short":
        _flow_file(rig, "A", 31)
    elif file != "none":
        if file.endswith("gaps"):
            (rig.out / "_sliced_done.json").write_text("[]")                # a flow with gaps has no done mark
            (rig.out / "_sliced_gaps.json").write_text('{"A": {"windows": ["x"], "tries": 1, "last": "2020-01-01T00:00:00"}}')
        (rig.out / "A.parquet").write_bytes(b"PAR1 cut")
    before = (rig.out / "A.parquet").read_bytes() if file != "none" else None
    pulls = []
    rig.mp.setattr(m, "pull_flow", lambda flow, max_size=0: (pulls.append(flow["id"]), m._GAPS.clear(), ({}, "all", "d"))[2])
    assert rig.run() == "done" and rig.run() == "done"
    assert pulls == ["A"], "asked once, not in each run"
    assert "there WAS a file (35 rows" in capsys.readouterr().out
    assert json.loads((rig.out / "_sliced_rows.json").read_text()) == {"A": 35}, "it keeps a short file out of the store"
    assert before is None or (rig.out / "A.parquet").read_bytes() == before
    rig.mp.setattr(m, "pull_flow", lambda flow, max_size=0: ({("k", m.dt.date(2020, 12, 31)): 1.0}, "all", "d"))
    rig.run("--only", "A")                                                  # a person asks, and it has data again
    assert json.loads((rig.out / "_sliced_empty.json").read_text()) == {}


def test_an_empty_answer_with_a_window_missing_settles_nothing_for_a_lost_file(rig):
    rig.server(["A"])
    (rig.out / "_sliced_rows.json").write_text('{"A": 35}')
    pulls = []

    def pull(flow, max_size=0):
        pulls.append(flow["id"])
        m._GAPS[:] = ["2003: refused"]
        return {}, "years", "d"
    rig.mp.setattr(m, "pull_flow", pull)
    assert rig.run() == "done" and rig.run() == "done"
    assert pulls == ["A", "A"] and rig.tries()["A"]["n"] == 2 and not (rig.out / "_sliced_empty.json").exists()


def test_a_file_with_gaps_that_gets_an_empty_answer_waits_for_its_next_turn(rig):
    rig.server(["A"])
    _flow_file(rig, "A", 3)
    (rig.out / "_sliced_gaps.json").write_text('{"A": {"windows": ["2003: timeout"], "tries": 1, "last": "2020-01-01T00:00:00"}}')
    pulls = []
    rig.mp.setattr(m, "pull_flow", lambda flow, max_size=0: (pulls.append(flow["id"]), m._GAPS.clear(), ({}, "all", "d"))[2])
    assert rig.run() == "done" and rig.run() == "done"
    assert pulls == ["A"] and json.loads((rig.out / "_sliced_gaps.json").read_text())["A"]["tries"] == 2


# ------------------------------------------------------------------ the closed time

def test_a_closed_time_is_waited_out_and_the_work_goes_on_behind_what_was_tried(rig, capsys):
    """Open 1 h, closed 31.3 h, open again. The first flows never answer; the next open time begins behind them."""
    flows = [f"{i}_1_DF" for i in range(200)]
    rig.server(flows, windows=[(0, 1), (32.3, 34)], slow=flows[:40], end_h=33.5)
    assert rig.run() == "cut"
    first, second = rig.asked(0, 1.1), rig.asked(32, 34)
    assert len(first) >= 10 and second and not set(first) & set(second[:20])
    # 4 connects end the open time, then looks after 0.5 h and 1 h, then nothing until 31.5 h after the last contact
    closed = rig.net(1.05, 32.3)
    assert len(closed) <= 8 and not [e for e in closed if 2.5 < (e[4] - EPOCH) / H < 32.3], closed
    assert max(rig.clock.slept) <= 1801, "a silent log of 3 h is a dead program for the guard"
    assert "I WAIT UNTIL 2027-01-" in capsys.readouterr().out
    assert sends_are_paced(rig.events) == []


def test_a_new_process_does_not_forget_a_closed_time(rig):
    rig.server(["1_1_A"], windows=[(0, 1), (40, 99)], end_h=5)
    rig.clock.t = 0.5 * H
    state.contact(clock=rig.clock)
    rig.clock.t = 2 * H
    assert rig.run() == "cut"                         # ends at its first request after hour 5: that is after 0.5 + 31.5
    assert abs(rig.clock.t / H - 32.0) < 0.1
    looks = [e for e in rig.net() if e[1] == "esploradati.istat.it"]
    until = state.load()["closed_until"]
    rig.srv.end_h = 1e9
    rig.clock.t = 6 * H
    for args, code in ((("--list",), 3), (("--only", "1_1_A"), 3)):
        assert rig.run(*args) == code
    assert [e for e in rig.net() if e[1] == "esploradati.istat.it"] == looks, "a request was sent before the time of the next look"
    assert (until - EPOCH) / H == pytest.approx(32.0, abs=0.01)


def test_the_closed_time_reaches_every_program_through_the_pacer_but_not_while_sdmx_may_serve(rig):
    state.contact(clock=rig.clock)
    state.closed("crawler", clock=rig.clock)
    assert not [e for e in rig.events if e[0] == "penalize"]
    state.sdmx_seen(False, clock=rig.clock)
    state.closed("crawler", clock=rig.clock)
    until = state.closed("crawler", clock=rig.clock)
    assert until == EPOCH + state.REOPEN_S
    assert [e[1] for e in rig.events if e[0] == "penalize"] == [state.LOOK_EVERY_S, state.REOPEN_S]


def test_when_the_31_hours_are_over_and_it_is_still_closed_it_looks_every_half_hour(rig):
    state.contact(clock=rig.clock)
    rig.clock.t = 40 * H
    for _ in range(5):
        assert state.closed("crawler", clock=rig.clock) == rig.clock.time() + state.LOOK_EVERY_S


@pytest.mark.parametrize("text", ["", "{", "[]", '{"closed_until": "x"}', '{"closed_until": NaN}', '{"closed_until": 9e99}'])
def test_a_broken_state_file_means_nothing_known(rig, text):
    os.makedirs(os.path.dirname(state._path()), exist_ok=True)
    with open(state._path(), "w", encoding="utf-8") as f:
        f.write(text)
    assert state.closed_until(clock=rig.clock) is None and state.sdmx_due(clock=rig.clock)
    state.closed("crawler", clock=rig.clock)
    assert state.closed_until(clock=rig.clock) == rig.clock.time() + state.LOOK_EVERY_S


def test_a_host_that_takes_connections_but_answers_nothing_gets_one_small_request_each_10_minutes(rig):
    rig.server(["1_1_A"], silent=1.0)
    assert rig.run() == "done"
    early = [e for e in rig.net(0, 1.0) if e[0] == "send" and e[1] == "esploradati.istat.it"]
    assert 3 <= len(early) <= 6 and all(m.SMALL_PATH in e[2] and e[5] == m.PROBE_TIMEOUT for e in early), early


def test_when_many_flows_get_no_answer_one_small_request_says_if_it_is_the_server(rig):
    """The server stops answering after 0.5 h but takes connections. Without the question each flow would be counted as
    tried, one after the other, for nothing. With slow flows only, the small request is answered and the work goes on."""
    flows = [f"{i}_1_DF" for i in range(400)]
    rig.server(flows, windows=[(0, 0.5), (0.5, 9)], silent=2.0, end_h=2.4)
    rig.srv.windows = [(-2.0, 0.5), (0.5, 9)]
    assert rig.run() == "cut"
    dead = rig.asked(0.55, 2.5)
    assert len(dead) <= m.DRY_FLOWS + 1, dead
    assert sum(e["n"] for e in rig.tries().values()) <= m.DRY_FLOWS + 1
    small = [e for e in rig.net(0.55, 2.5) if e[0] == "send" and m.SMALL_PATH in e[2]]
    assert 5 <= len(small) <= 9, "it looks each 10 minutes until the server answers"
    assert min(b[4] - a[4] for a, b in zip(small, small[1:])) >= m.NOT_SERVING_WAIT_S


def test_slow_flows_alone_do_not_stop_the_work(rig):
    flows = [f"{i}_1_DF" for i in range(10)]
    rig.server(flows, slow=flows)
    assert rig.run() == "done"
    assert {f: e["n"] for f, e in rig.tries().items()} == dict.fromkeys(flows, 1)
    assert max(rig.clock.slept) < 60 and len([e for e in rig.net() if m.SMALL_PATH in str(e[2])]) == 1 + 2


@pytest.mark.parametrize("fault", ["disk", "nothing"])
def test_a_state_that_cannot_be_written_is_kept_in_memory(rig, fault):
    rig.server(["1_1_A"], windows=[(40, 99)], end_h=6)
    if fault == "disk":
        real = os.replace

        def full(a, b):
            if str(b).endswith(state.NAME):
                raise OSError(28, "No space left on device")
            real(a, b)
        rig.mp.setattr(os, "replace", full)
    else:
        rig.mp.setattr(state, "_save", lambda d: None)
    assert rig.run() == "cut"
    n = [e for e in rig.net() if e[1] == "esploradati.istat.it"]
    assert 2 <= len(n) <= 14, "one look each 30 minutes"
    assert state.load()["looks"] >= len(n) - 1, "the last one is cut by the end of the test"


def test_the_memory_ends_when_the_file_can_be_written_again(rig):
    save = state._save
    rig.mp.setattr(state, "_save", lambda d: False)
    state.closed("x", clock=rig.clock)
    assert state.load()["looks"] == 1 and state._key() in state._UNSAVED
    rig.mp.setattr(state, "_save", save)
    state.closed("x", clock=rig.clock)
    assert state.load()["looks"] == 2 and state._key() not in state._UNSAVED


OWN_LINE = [socket.gaierror(11001, "getaddrinfo failed"), OSError(10051, "unreachable network"),
            OSError(101, "Network is unreachable"), OSError(113, "No route to host")]


@pytest.mark.parametrize("e", OWN_LINE, ids=str)
def test_one_rule_says_what_is_a_fault_of_our_own_line(e):
    assert state.own_line_is_down(e) and m._own_line_is_down is state.own_line_is_down
    for other in (TimeoutError("timed out"), ConnectionRefusedError("refused"), OSError(10060, "timed out")):
        assert not state.own_line_is_down(other)


@pytest.mark.parametrize("e", OWN_LINE, ids=str)
def test_the_updater_does_not_call_a_fault_of_our_line_a_closed_host(rig, updater, e):
    rig.server([], windows=[])

    def connect(addr, timeout=None):
        raise e
    rig.mp.setattr(socket, "create_connection", connect)
    updater.update(None, None)
    assert "closed_until" not in state.load()


def test_a_first_try_with_a_hanging_last_window_writes_no_file(rig):
    """The window ends inside the two minutes, so no later request sees the end of the time."""
    rig.server(["1_1_A"])
    tried = []

    def pull(flow, max_size=None):
        m._GAPS.clear()
        tried.append(flow["id"])
        if len(tried) == 1:
            rig.clock.t += 95
            m._GAPS.append("2023: timeout")
            assert not (rig.out / "1_1_A.parquet").exists()
        return {("k", m.dt.date(2019, 12, 31)): 1.0}, "year", ""
    rig.mp.setattr(m, "pull_flow", pull)
    assert rig.run() == "done"
    assert not (rig.out / "1_1_A.parquet").exists() and rig.tries()["1_1_A"]["n"] == 1
    assert rig.run() == "done"
    assert (rig.out / "1_1_A.parquet").exists() and len(tried) == 2


@pytest.mark.parametrize("status, written", [("timeout", False), ("http500", True)])
def test_the_open_window_before_1960_says_why_it_gave_nothing(rig, status, written):
    """It cannot be asked by year. Its gap had a text of its own, so the short first try did not see that it hung."""
    rig.server(["1_1_A"])

    def slices(fid, key_path="", start=None, end=None, max_size=0):
        if start is None:
            return [], [], [], status, "h"
        return ["K"], [m.dt.date(int(start), 12, 31)], [1.0], "ok", "h"
    rig.mp.setattr(m, "fetch_slice", slices)
    assert rig.run() == "done"
    assert (rig.out / "1_1_A.parquet").exists() is written
    if written:
        assert json.loads((rig.out / m.GAPS_FILE).read_text())["1_1_A"]["windows"] == ["pre-1959: http500"]


def test_a_first_try_with_a_refused_window_writes_its_file(rig):
    """A refusal is not the fault of the short time, so a longer try has no better chance."""
    rig.server(["1_1_A"])

    def pull(flow, max_size=None):
        m._GAPS[:] = ["2003: http403"]
        return {("k", m.dt.date(2019, 12, 31)): 1.0}, "year", ""
    rig.mp.setattr(m, "pull_flow", pull)
    assert rig.run() == "done"
    assert (rig.out / "1_1_A.parquet").exists() and "1_1_A" in json.loads((rig.out / m.GAPS_FILE).read_text())


def test_flows_that_answer_do_not_lead_to_the_question(rig):
    rig.server([f"{i}_1_DF" for i in range(10)])
    assert rig.run() == "done"
    assert len([e for e in rig.net() if m.SMALL_PATH in str(e[2])]) == 1


def test_a_fault_on_our_side_of_the_line_is_not_a_closed_host(rig):
    rig.server(["1_1_A"], end_h=0.5).own_line = True
    assert rig.run() == "cut"
    assert state.closed_until(clock=rig.clock) is None and "closed_since" not in state.load()


# ------------------------------------------------------------------ sdmx once a week

def test_sdmx_is_asked_once_a_week_until_it_serves(rig):
    rig.server(["1_1_A"])

    def sdmx_asked():
        before = len(rig.net())
        rig.out.joinpath("_sliced_done.json").unlink(missing_ok=True)
        assert rig.run("--list") == "done"
        return [e[0] for e in rig.net()[before:] if e[1] == "sdmx.istat.it"]
    assert sdmx_asked() == ["connect", "send"]
    rig.clock.t += 6.9 * 24 * H
    assert sdmx_asked() == []
    rig.clock.t += 0.2 * 24 * H
    rig.srv.sdmx = "200"
    assert sdmx_asked()[:2] == ["connect", "send"] and "sdmx_useless" not in state.load()
    assert sdmx_asked()[:2] == ["connect", "send"], "a host that serves is asked in each run"


def test_sdmx_is_asked_again_by_a_program_that_runs_longer_than_a_week(rig):
    rig.server(["1_1_A"], windows=[(0, 0.01), (170, 999)], end_h=171)
    rig.mp.setattr(m, "_work", lambda *a: rig.srv.now_h() > 170 or m.http_get(ESPLORA + "data/IT1,1_1_A/", "x") and False)
    assert rig.run() == "done"
    asked = [(e[4] - EPOCH) / H for e in rig.net() if e[1] == "sdmx.istat.it" and e[0] == "connect"]
    assert len(asked) == 2 and asked[1] > 168


# ------------------------------------------------------------------ the order

def _file(rig, name, size):
    (rig.out / f"{name}.parquet").write_bytes(b"x" * size)


def test_small_families_first_and_a_family_that_fails_goes_back(rig):
    _file(rig, "5_1_held", 10), _file(rig, "9_1_held", 100), _file(rig, "7_1_held", 9000)
    sizes = m.held_sizes()
    flows = [{"id": f} for f in ("7_1_A", "8_1_A", "9_1_A", "5_1_A", "5_1_B")]

    def order(tries, gaps=()):
        left, got = list(flows), []
        while left:
            got.append(left.pop(m.pick_next(left, tries, dict.fromkeys(gaps, {}), sizes))["id"])
        return got
    assert order({}) == ["5_1_A", "5_1_B", "8_1_A", "9_1_A", "7_1_A"]        # 8_1 is not held = the middle, 100
    assert order({"5_1_A": {"n": 1}}) == ["8_1_A", "9_1_A", "7_1_A", "5_1_B", "5_1_A"]
    assert order({"5_1_A": {"n": 2}, "7_1_A": {"n": 1}}, gaps=["8_1_A"])[-3:] == ["8_1_A", "7_1_A", "5_1_A"]


def test_the_try_is_on_disk_before_the_first_request_and_goes_away_with_an_answer(rig):
    rig.server(["1_1_A", "2_1_B"], slow=["1_1_A"])
    seen = []
    get = rig.srv.get

    def spy(url, **kw):
        if "/data/" in url:
            seen.append(rig.tries())
        return get(url, **kw)
    rig.mp.setattr(m.requests, "get", spy)
    assert rig.run() == "done"
    assert seen[0]["1_1_A"]["n"] == 1
    assert list(rig.tries()) == ["1_1_A"] and rig.tries()["1_1_A"]["n"] == 1
    assert (rig.out / "2_1_B.parquet").exists()


def test_the_first_try_is_short_the_second_longer_the_third_the_longest(rig):
    rig.server(["1_1_A"], slow=["1_1_A"])
    spent, waits = [], []
    for _ in range(4):
        n = len(rig.net())
        rig.run()
        d = [e for e in rig.net()[n:] if "/data/" in str(e[2])]
        spent.append((d[-1][4] + d[-1][5] - d[0][4]) / 60)
        waits.append(d[0][5])
    assert waits == [90, 300, 300, 300]
    assert spent[0] < 5 and 15 <= spent[1] < 25 and 45 <= spent[2] < 55 and 45 <= spent[3] < 55, spent
    assert rig.tries()["1_1_A"]["n"] == 4


def test_a_short_first_try_writes_no_file_with_gaps(rig):
    """Part of it came and then the 2 minutes were over. A file with gaps would wait a week for its next turn."""
    rig.server(["1_1_A"])

    def pull(flow, max_size=None):
        m._GAPS.append("2020: timeout")
        m._BUDGET_HIT = True
        return {("k", m.dt.date(2019, 12, 31)): 1.0}, "year", ""
    rig.mp.setattr(m, "pull_flow", pull)
    rig.run()
    assert not (rig.out / "1_1_A.parquet").exists() and rig.tries()["1_1_A"]["n"] == 1
    rig.run()
    assert (rig.out / "1_1_A.parquet").exists() and rig.tries() == {}
    assert "1_1_A" in json.loads((rig.out / "_sliced_gaps.json").read_text())


def test_a_data_request_that_hangs_is_not_sent_again_unchanged(rig):
    rig.server(["1_1_A"], slow=["1_1_A"])
    assert m.http_get(ESPLORA + "data/IT1,1_1_A/", m.CSV_ACCEPT).kind == "timeout"
    assert len(rig.net()) == 1


def test_a_structure_that_did_not_come_in_a_cut_try_is_asked_again(rig):
    rig.server(["1_1_A"])
    rig.run("--list")
    m._DIMS_CACHE["1_1_A"], m._CL_CACHE[("IT1", "CL_X")] = None, []
    rig.mp.setattr(m, "pull_flow", lambda flow, max_size=None: ({}, "none", str((dict(m._DIMS_CACHE), dict(m._CL_CACHE)))))
    m._RESIDENT = True
    m._work(set(), False, m.MAX_SIZE)
    assert json.loads((rig.out / "_sliced_unrecoverable.json").read_text())["1_1_A"]["reason"] == "({}, {})"


def test_when_the_host_closes_the_flow_in_work_gets_no_verdict(rig):
    rig.server(["1_1_A", "2_1_B"], windows=[(0, 0.02)], end_h=0.5)
    assert rig.run() == "cut"
    assert not (rig.out / "_sliced_unrecoverable.json").exists()
    assert not [f for f in ("1_1_A", "2_1_B") if (rig.out / f"{f}.parquet").exists() and f in rig.tries()]


# ------------------------------------------------------------------ the updater uses the same state

@pytest.fixture
def updater(rig):
    from updater import config, orchestrate
    from updater.strategies.fetchers import istat
    import pyarrow as pa
    import pyarrow.parquet as pq
    d = rig.out / "store"
    d.mkdir()
    for f in (f"1_1_{x}" for x in "ABCDEFGH"):
        pq.write_table(pa.table({"series_key": ["FREQ=A:REF_AREA=IT"], "obs_date": [m.dt.date(2025, 12, 31)],
                                 "value": [1.0]}), d / f"{f}.parquet")
    rig.mp.setattr(istat, "time", rig.clock)
    rig.mp.setattr(config, "source_dir", lambda s: str(d))
    rig.mp.setattr(orchestrate, "_RUN_DEADLINE_TS", None, raising=False)

    class Session:
        def get(self, url, headers=None, timeout=None, allow_redirects=True, **kw):
            return rig.srv.get(url, headers=headers, timeout=timeout, allow_redirects=allow_redirects)
    rig.mp.setattr(istat.requests, "Session", Session)
    return istat


def test_the_updater_sends_nothing_in_a_closed_time_and_does_not_wait_for_its_end(rig, updater):
    rig.server([], windows=[])
    state.sdmx_seen(False, clock=rig.clock)
    state.closed("crawler", clock=rig.clock)
    rig.clock.t = 60.0
    r = updater.update(None, None)
    assert rig.net() == [] and r.status == "partial" and rig.clock.t < 120


@pytest.mark.parametrize("sdmx", ["302", "closed"])
def test_the_updater_writes_down_what_it_finds(rig, updater, sdmx):
    rig.server([], windows=[]).sdmx = sdmx
    assert updater.update(None, None).status == "partial"
    assert sorted({e[1] for e in rig.net()}) == ["esploradati.istat.it", "sdmx.istat.it"]
    assert state.closed_until(clock=rig.clock) and not state.sdmx_due(clock=rig.clock)
    n = len(rig.net())
    rig.clock.t += state.LOOK_EVERY_S + 1
    rig.srv.windows = FOREVER
    updater.update(None, None)
    assert {e[1] for e in rig.net()[n:]} == {"esploradati.istat.it"}
    opened = next(e[4] for e in rig.net()[n:] if e[0] == "connect")
    assert "closed_since" not in state.load() and state.load()["last_contact"] > opened + 60
