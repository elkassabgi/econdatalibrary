"""updater/answers.py: a pass that got no good answer from the publisher is an error (2026-12-24).

A dead address answers 404 to everything, and thirteen loaders booked that as "no new data". The tests use a server on this computer
and the real run_once. Nothing goes to a publisher, and nothing outside tmp_path is written."""
from __future__ import annotations

import ast
import http.server
import os
import pathlib
import threading
import types
import urllib.error
import urllib.request

import pytest
import requests

from updater import answers, config, health, orchestrate
from updater.errors import DefinitiveError, TransientError
from updater.state import StateStore
from updater.strategies import bulk_snapshot_if_changed as S5
from updater.strategies.base import DATE_TAIL, Result
from updater.strategies.fetchers import _common

ROOT = pathlib.Path(__file__).resolve().parents[1]
OLD = "2020-01-01T00:00:00+00:00"
QUIET = Result(status="no_change", obs=0, new_vintage=DATE_TAIL, error="no new rows")
DEFERRED = Result(status="partial", obs=0, new_vintage=DATE_TAIL, error="2 sub-unit(s) attempted, none failed; 9 deferred by budget, not reached "
                                                                       "in this pass")


@pytest.fixture(scope="module")
def server():
    """GET /<code>/anything answers <code>; /301/x sends to the host name localhost."""
    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            code = int(self.path.split("/")[1])
            self.send_response(code)
            if code in (301, 302):
                self.send_header("Location", f"http://localhost:{self.server.server_port}/200/new")
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"[]")
        do_POST = do_GET

        def log_message(self, *a):
            pass
    s = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{s.server_port}"
    s.shutdown()


def ask(url, method="GET"):
    requests.request(method, url, timeout=10)


def ask_urllib(url):
    try:
        urllib.request.urlopen(url, timeout=10).read()
    except urllib.error.URLError:
        pass


def judge(server, paths, res=QUIET, source="x", wrote=False, get=ask):
    with answers.watch(source) as seen:
        for p in paths:
            get(server + p)
    seen.judge(types.SimpleNamespace(key=f"{source}/_all"), res, wrote)
    return seen


# ---- rule A ---------------------------------------------------------------------------------------

@pytest.mark.parametrize("get", [ask, ask_urllib])
@pytest.mark.parametrize("res", [QUIET, DEFERRED])
def test_only_refused_answers_are_an_error(server, res, get):
    with pytest.raises(DefinitiveError, match=r"2/2 sub-unit\(s\) REFUSED - no good answer in this pass \(3 x 404\)") as e:
        judge(server, ["/404/a", "/404/b?key=SECRET", "/404/b"], res, get=get)
    assert "dead or moved" in str(e.value) and "SECRET" not in str(e.value)
    assert health._stuck_class("partial", str(e.value)) == "fail"


def test_one_good_answer_is_enough(server):
    judge(server, ["/404/a", "/200/b", "/404/c"])


def test_the_text_says_refused_when_it_is_no_dead_address(server):
    with pytest.raises(DefinitiveError, match="the publisher refuses our requests"):
        judge(server, ["/403/a", "/403/b"])


def test_a_publisher_in_trouble_is_not_a_dead_address(server):
    with pytest.raises(TransientError, match="5 x 503, 1 x 404"):
        judge(server, ["/404/a"] + ["/503/b"] * 5)
    judge(server, ["/503/b"] * 5)                                       # nobody refused: as before


@pytest.mark.parametrize("res,wrote", [(Result(status="ok", obs=1, new_vintage="v"), False), (QUIET, True)])
def test_a_pass_that_wrote_something_is_left_alone(server, res, wrote):
    judge(server, ["/404/a"], res, wrote=wrote)


@pytest.mark.parametrize("res", [
    Result(status="partial", obs=9, new_vintage="v", error="1/3 sub-unit(s) transient-failed; will retry [a]", series_cursors={"k": "2026-01-01"}),
    Result(status="no_change", obs=9, new_vintage="v", changed_keys={"k": None}),
    Result(status="partial", obs=9, new_vintage="v", csv_batch={"written": ["x"], "owed": {}}),
    Result(status="no_change", obs=9, new_vintage="v", build_receipt="b"),
    Result(status="no_change", obs=9, new_vintage="v", cursor_cap_hit=True)])
def test_a_result_that_hands_over_owed_work_is_kept_and_named(server, res):
    before = (res.series_cursors, res.changed_keys, res.csv_batch, res.build_receipt, res.cursor_cap_hit)
    judge(server, ["/400/a", "/400/b"], res)
    assert before == (res.series_cursors, res.changed_keys, res.csv_batch, res.build_receipt, res.cursor_cap_hit)
    assert res.status == "partial" and "2/2 sub-unit(s) REFUSED" in res.error
    assert health._stuck_class("partial", res.error) == "fail", "the sentence stands after the text of the pass and is still read"


def test_cursors_of_a_quiet_pass_are_no_debt(server):
    with pytest.raises(DefinitiveError, match="the pass itself said: no new rows, 3 kept"):
        judge(server, ["/404/a"], Result(status="no_change", obs=9, new_vintage="v", error="no new rows; 3 kept", series_cursors={"k": "2026-01-01"}))


def test_rule_b_is_printed_when_the_pass_wrote(server, capsys):
    judge(server, ["/200/series"] + [f"/404/obs/{i}" for i in range(3)], Result(status="ok", obs=1, new_vintage="v"), wrote=True)
    assert "rule B" in capsys.readouterr().out


def test_a_pass_without_a_request_is_left_alone(server):
    judge(server, [])


def test_a_probe_with_head_is_no_answer(server):
    seen = judge(server, ["/200/a"], get=lambda u: requests.head(u, timeout=10))
    assert not seen.codes


@pytest.mark.parametrize("source", sorted(answers.REFUSED_IS_NORMAL))
def test_sources_that_live_with_404_need_five_addresses(server, source):
    judge(server, [f"/404/{i}" for i in range(4)], source=source)
    with pytest.raises(DefinitiveError):
        judge(server, [f"/404/{i}" for i in range(5)], source=source)


def test_bfs_403_for_a_query_that_is_too_large(server):
    judge(server, ["/403/a"] * 3, source="bfs", get=lambda u: ask(u, "POST"))
    with pytest.raises(DefinitiveError):
        judge(server, ["/404/a"] * 3, source="bfs", get=lambda u: ask(u, "POST"))


# ---- rule B: only a line --------------------------------------------------------------------------

@pytest.mark.parametrize("paths,hit", [
    (["/200/series"] + [f"/404/obs/{i}" for i in range(3)], "3 different addresses below 127.0.0.1/404,"),
    (["/200/series"] + [f"/404/obs/{i}" for i in range(2)], None),
    (["/200/series"] + ["/404/obs/1"] * 9, None),                       # one dead series in nine windows is one address (bcb)
])
def test_a_dead_part_of_the_address_is_printed(server, capsys, paths, hit):
    judge(server, paths)
    out = capsys.readouterr().out
    assert (hit in out and "print only" in out) if hit else "rule B" not in out


def test_fsi_with_twelve_dead_years_is_quiet(server, capsys):
    judge(server, ["/200/list"] + [f"/404/uploads/{i}" for i in range(12)], source="fsi_fundforpeace")
    assert "rule B" not in capsys.readouterr().out


# ---- the counter ----------------------------------------------------------------------------------

@pytest.mark.parametrize("get", [ask, ask_urllib])
def test_a_move_to_another_host_is_printed_and_the_answer_there_counts(server, capsys, get):
    seen = judge(server, ["/301/a"], get=get)
    assert "127.0.0.1 sends us to localhost" in capsys.readouterr().out and seen.n("good") == 1


def test_both_functions_come_back_after_an_exception(server):
    before = requests.adapters.HTTPAdapter.send, urllib.request.OpenerDirector.open
    with pytest.raises(ZeroDivisionError):
        with answers.watch("x"):
            assert requests.adapters.HTTPAdapter.send is not before[0]
            1 / 0
    assert (requests.adapters.HTTPAdapter.send, urllib.request.OpenerDirector.open) == before


def test_no_answer_is_counted_and_the_exception_goes_through():
    with answers.watch("x") as seen:
        for get in (requests.get, urllib.request.urlopen):
            with pytest.raises(OSError):
                get("http://127.0.0.1:9/x", timeout=5)
    assert seen.codes == {("busy", None): 2}


def test_threads_of_this_pass_count_and_a_thread_of_the_pass_before_does_not(server):
    go = threading.Event()
    late = threading.Thread(target=lambda: (go.wait(20), ask(server + "/200/late")))
    late.start()
    with answers.watch("x") as seen:
        ts = [threading.Thread(target=ask, args=(f"{server}/404/{i}",)) for i in range(20)]
        [t.start() for t in ts]
        go.set()
        [t.join() for t in [*ts, late]]
    assert seen.codes == {("refused", 404): 20} and len(seen.paths) == 20


def test_a_fault_of_the_counter_never_reaches_the_fetcher(server, monkeypatch, capsys):
    monkeypatch.setattr(answers, "_kind", lambda *_a: 1 / 0)
    judge(server, ["/200/a"])
    assert "was not counted (ZeroDivisionError)" in capsys.readouterr().out


def test_our_own_hosts_and_the_helpers_are_not_the_publisher():
    seen = answers.Watch("x")
    for h in ("api.github.com", "x.r2.cloudflarestorage.com", "api.cloudflare.com", "api.econdatalibrary.com"):
        seen.add("GET", f"https://{h}/a", 200)
    assert not seen.codes
    seen.add("GET", "https://notapi.github.com.example.org/a", 200)
    assert seen.n("good") == 1


def test_the_list_of_exceptions_is_the_reviewed_one():
    assert set(answers.REFUSED_IS_NORMAL) == {"ecb", "istat", "fsi_fundforpeace"} and answers.NOT_A_REFUSAL == {("bfs", "POST", 403)}


def test_the_fetchers_use_no_other_client():
    """A new HTTP client would pass by the counter. http.client and urllib3 are imported for exceptions and Retry only."""
    known = {"httpx", "aiohttp", "curl_cffi", "pycurl", "httplib2", "playwright", "ftplib", "selenium", "subprocess", "websocket"}
    bad = []
    for p in [*(ROOT / "updater" / "strategies").rglob("*.py")]:
        for n in ast.walk(ast.parse(p.read_text(encoding="utf-8"))):
            names = [a.name for a in n.names] if isinstance(n, ast.Import) else [n.module or ""] if isinstance(n, ast.ImportFrom) else []
            bad += [f"{p.name}: {m}" for m in names if m.split(".")[0] in known]
            if isinstance(n, ast.Attribute) and n.attr in ("HTTPSConnection", "HTTPConnection", "PoolManager"):
                bad.append(f"{p.name}: {n.attr}")
    assert not bad, bad


# ---- through the real run_once --------------------------------------------------------------------

@pytest.fixture
def run(tmp_path, monkeypatch):
    for k in ("AQUEDUCT_BACKEND", "AQUEDUCT_LIVE_ONLY", "GITHUB_ACTIONS", "AQUEDUCT_RUN_LOCATION", "AQUEDUCT_RUN_BUDGET_MIN",
              "AQUEDUCT_UNIT_TIMEOUT_MIN", "AQUEDUCT_DERIVE_BUDGET_MIN", "ECONDL_DATA"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(orchestrate, "_RUN_DEADLINE_TS", orchestrate._RUN_DEADLINE_TS)
    data = tmp_path / "data"
    monkeypatch.setattr(config, "DATA_ROOT", str(data / "clean_full"))
    monkeypatch.setattr(config, "STATE_DIR", str(data / "_aqueduct"))
    monkeypatch.setattr(config, "STATE_DB", str(data / "_aqueduct" / "state.db"))
    os.makedirs(data / "_aqueduct", exist_ok=True)

    def go(update, source="who_hwf"):
        st = StateStore(config.STATE_DB)
        st.upsert_unit(source, "_all", strategy="bulk_snapshot_if_changed", status="no_change", upstream_vintage="v1", last_success_utc=OLD,
                       last_attempt_utc=OLD)
        f = types.SimpleNamespace(current_vintage=lambda unit: None, update=update)
        monkeypatch.setattr(S5, "get_fetcher", lambda sid: f)
        out = orchestrate.run_once(sources=[source], store=st, blob=None, dry=False)
        try:
            return dict(out).get(f"{source}/_all"), dict(st.get_unit(source, "_all")), st.db.execute("SELECT note FROM runs ORDER BY id").fetchall()[-1][0]
        finally:
            st.close()
    return go


def test_a_dead_address_ends_as_partial_and_keeps_the_old_stamp(run, server):
    def update(unit, since):
        t = _common.Tally()
        for i in range(3):                                              # the fetcher loses the fact, as thirteen did
            if requests.get(f"{server}/404/{i}", timeout=10).status_code == 404:
                t.empty_unit(str(i))
        return _common.finalize(t, 100, "2026-01-01", source="who_hwf")
    status, row, note = run(update)
    assert status == "partial" and "3/3 sub-unit(s) REFUSED" in note
    assert row["upstream_vintage"] == "v1" and row["last_success_utc"] == OLD


def test_a_quiet_day_stays_no_change(run, server):
    def update(unit, since):
        ask(f"{server}/200/a")
        return Result(status="no_change", obs=100, new_vintage=DATE_TAIL, error="no new rows")
    assert run(update)[0] == "no_change"


def test_an_owed_csv_of_an_earlier_pass_reaches_the_csv_step(run, server, monkeypatch):
    """census: the Result names a table that an earlier pass changed, while every flow of today is refused."""
    seen = []
    monkeypatch.setattr(orchestrate, "_derive_changed_csvs", lambda unit, res, blob, store: (seen.append(dict(res.series_cursors)), ([], None, [], {}))[1])

    def update(unit, since):
        t = _common.Tally()
        for i in range(3):
            ask(f"{server}/400/{i}")
            t.transient_unit(f"flow{i}: HTTP 400")
        return _common.finalize(t, 100, "2026-01-01", source="who_hwf", series_cursors={"owed_table": "2026-01-01"})
    status, _row, note = run(update)
    assert status == "partial" and "3/3 sub-unit(s) REFUSED" in note and seen == [{"owed_table": "2026-01-01"}]


# ---- the other sentence of a pass without a row -----------------------------------------------------

def test_the_all_empty_sentence_of_finalize_is_a_failed_day():
    t = _common.Tally()
    for i in range(12):
        t.empty_unit(str(i))
    with pytest.raises(DefinitiveError) as e:
        _common.finalize(t, 100, "2026-01-01", source="x")
    assert health._stuck_class("partial", str(e.value)) == "fail"
    assert health._stuck_class("partial", DEFERRED.error) == "success"
