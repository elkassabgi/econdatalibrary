"""A crawler that ends at each start with FATAL (or REFUSING) makes the daily check red and stands in the daily mail by
name. Before, the beat said only "not running: finished or dead", and the check stayed green (review of the crawler
checkpoints, 2026-12-24). Local files only, no network."""
import datetime as dt
import json
import os
import sys
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "tools")]
import guard_heartbeat as gh  # noqa: E402
from updater import send_digest  # noqa: E402

FATAL = "[12:00:01] FATAL: E:/s/_checkpoint.json cannot be read (JSONDecodeError) - no request is sent"
REFUSING = "REFUSING: E:/s/_state.json is damaged - nothing is crawled until a person repairs it or puts a copy back"


@pytest.fixture
def start(tmp_path):
    """start(job, minutes ago, output, errors): the two logs of one start, as the guard names them."""
    def write(job, ago, out="", err=""):
        stamp = (dt.datetime(2026, 12, 24, 12) - dt.timedelta(minutes=ago)).strftime("%m%d_%H%M")
        for end, text in ((".log", out), (".err.log", err)):
            p = tmp_path / f"guard_{job}_{stamp}{end}"
            p.write_text(text, encoding="utf-8")
            os.utime(p, (time.time() - 60 * ago,) * 2)
    write.logs = str(tmp_path)
    return write


def stopped(start):
    return {s["job"]: s for s in gh._crawler_stops(start.logs)}


@pytest.mark.parametrize("job, out, err, line", [
    ("istat_sliced", f"[istat-pacer] state x\n{FATAL}\n\n", "", FATAL[11:]),
    ("cbs_nl", "[12:00:00] CBS crawl\n", REFUSING + "\n", REFUSING)])
def test_three_starts_that_end_so_are_a_stopped_crawler(start, job, out, err, line):
    for ago in (5, 10, 15):
        start(job, ago, out, err)
    start(job, 400, "[05:00:00] page 7 done\n")
    got = stopped(start)
    assert set(got) == {job}
    assert got[job]["line"] == line and got[job]["starts"] == 3 and got[job]["log"] == f"logs/guard_{job}_1224_1155.log"


def test_the_real_line_of_the_web_crawler_is_seen(start, tmp_path, monkeypatch, capsys):
    from jobs import ingest_gus_dbw as G
    monkeypatch.setattr(G, "CKPT", str(tmp_path / "ck.json"))
    (tmp_path / "ck.json").write_text("{cut", encoding="utf-8")
    with pytest.raises(SystemExit):
        G.load_ckpt()
    job = G.__name__.split("ingest_")[1]
    start(job, 5, capsys.readouterr().out)
    assert stopped(start)[job]["starts"] == 1, "one start is all there is"


def test_the_real_line_of_the_istat_crawler_is_seen(start, tmp_path, capsys):
    from jobs import ingest_istat_sliced as I
    (tmp_path / "done.json").write_text("{cut", encoding="utf-8")
    with pytest.raises(SystemExit):
        I._load_json(str(tmp_path / "done.json"), [])
    start("istat_sliced", 5, capsys.readouterr().out)
    assert "done.json" in stopped(start)["istat_sliced"]["line"]


def test_what_is_not_a_stopped_crawler(start):
    good = "[12:00:00] page 7 done\n"
    for ago, out in ((5, FATAL), (10, good), (15, FATAL)):   # one bad answer of the publisher
        start("cbs_nl", ago, out)
    assert stopped(start) == {}
    for ago, out in ((5, good), (10, FATAL), (15, FATAL), (20, FATAL)):    # repaired
        start("istat_sliced", ago, out)
    for ago in (5, 10, 15):                                  # the word stands in the line, or is not the last line
        start("cbs_nl", ago, f"{FATAL}\n[12:00:02] no FATAL here\n")
    assert stopped(start) == {}


def test_a_start_of_this_moment_does_not_hide_the_stop(start):
    start("cbs_nl", 0, "")
    for ago in (5, 10, 15):
        start("cbs_nl", ago, FATAL)
    assert stopped(start)["cbs_nl"]["log"].endswith("_1155.log")


@pytest.mark.parametrize("ago", [0, 0.5, 30])
def test_a_repaired_crawler_that_works_is_not_called_stopped(start, ago):
    """It writes all the time, so its log is always some seconds old (review of 3748fd14c)."""
    for old in (45, 50, 55):
        start("cbs_nl", old, err=REFUSING)
    assert "cbs_nl" in stopped(start)
    start("cbs_nl", ago, "[12:00:00] page 1 done\n")
    assert stopped(start) == {}


@pytest.mark.parametrize("lasted, seen", [(1, True), (8, True), (70, False)])
def test_a_crash_soon_after_each_start_is_a_stop_too(tmp_path, lasted, seen):
    """The name says when the start was; the last write says when it ended. After an hour of work it is no stop."""
    now = dt.datetime.now()
    for i in (1, 2, 3):
        end = now - dt.timedelta(minutes=90 * i)
        name = f"guard_cbs_nl_{end - dt.timedelta(minutes=lasted):%m%d_%H%M}"
        for ext, text in ((".log", "[12:00:00] page 1\n"), (".err.log", 'Traceback (most recent call last):\n  File "x"\nKeyError: 5\n')):
            (tmp_path / (name + ext)).write_text(text, encoding="utf-8")
            os.utime(tmp_path / (name + ext), (end.timestamp(),) * 2)
    got = gh._crawler_stops(str(tmp_path))
    assert [s["line"] for s in got] == (["crash: KeyError: 5"] if seen else [])


def test_a_start_in_december_that_ends_in_january(tmp_path):
    p = tmp_path / "guard_cbs_nl_1231_2359.log"
    p.write_text("x", encoding="utf-8")
    os.utime(p, (dt.datetime(2027, 1, 1, 0, 4).timestamp(),) * 2)
    assert gh._lasted_s(str(p)) == 300


def test_a_retired_job_is_not_judged(start, tmp_path):
    start("istat_sliced", 5, FATAL)
    (tmp_path / "istat_sliced.DONE").write_text("")
    assert stopped(start) == {}


def test_logs_that_cannot_be_read_are_not_a_clean_answer(monkeypatch, tmp_path):
    monkeypatch.setattr(gh, "LOGS_LOCAL", str(tmp_path / "absent"))
    b = {"crawler_stops": gh._crawler_stops_beat()}
    assert "unreadable" in b["crawler_stops"] and "could not read" in gh.crawler_stop_lines(b)[0]


# ------------------------------------------------------------------------------------------------ the check and the mail
def _check(monkeypatch, **extra):
    beat = {"utc": dt.datetime.now(dt.timezone.utc).isoformat(), "jobs_alive": [], "tracked": ["ingest_cbs_nl.py"], **extra}

    class Store:
        def get_object(self, Bucket=None, Key=None):         # noqa: N803
            import io
            return {"Body": io.BytesIO(json.dumps(beat).encode())}
    monkeypatch.setattr(gh.r2_util, "client", lambda *a, **k: Store())
    return gh.check(45)


STOP = {"stopped": [{"job": "cbs_nl", "line": REFUSING, "starts": 3, "log": "logs/guard_cbs_nl_1224_1155.log"}]}


def test_the_daily_check_is_red_and_names_the_job(monkeypatch, capsys):
    assert _check(monkeypatch, crawler_stops=STOP) == 1
    out = capsys.readouterr().out
    assert "the crawler cbs_nl has STOPPED and loads nothing" in out and REFUSING in out and "heartbeat OK" not in out
    assert _check(monkeypatch, crawler_stops={"unreadable": "OSError"}) == 1
    capsys.readouterr()
    assert _check(monkeypatch, crawler_stops={"stopped": []}) == 0
    assert "crawler_stops" not in capsys.readouterr().out
    assert _check(monkeypatch) == 0                          # an older publisher: a note, no failure
    assert "no `crawler_stops` field" in capsys.readouterr().out


def test_the_beat_carries_it(monkeypatch):
    put = {}

    class Store:
        def put_object(self, **k):
            put.update(json.loads(k["Body"]))
    monkeypatch.setattr(gh.r2_util, "client", lambda *a, **k: Store())
    monkeypatch.setattr(gh, "_alive_jobs_detail", lambda: [])
    monkeypatch.setattr(gh, "_emptiness_verdict", lambda: {"ran": True, "fetch_without_write": 0, "unreadable": 0})
    monkeypatch.setattr(gh, "_crawler_stops", lambda: STOP["stopped"])
    assert gh.publish() == 0 and put["crawler_stops"] == STOP


def test_the_daily_mail_names_the_job(tmp_path, monkeypatch):
    from tests.test_launcher_watchdog_beat import _send_digest
    beat = {"utc": dt.datetime.now(dt.timezone.utc).isoformat(), "crawler_stops": STOP}
    sent = _send_digest(tmp_path, monkeypatch, beat)
    assert json.dumps(sent, default=str).count("the crawler cbs_nl has STOPPED") == 2, "the text body and the HTML body"
    assert send_digest.crawler_stops_mail_lines({"crawler_stops": {"stopped": []}}) == []


@pytest.mark.parametrize("value, rc, word", [(False, 1, "CRAWLER STOPPED"), (True, 0, "OK"), (None, 0, "NOTE")])
def test_the_check_from_outside(monkeypatch, capsys, value, rc, word):
    import io
    import urllib.request
    body = {"utc": dt.datetime.now(dt.timezone.utc).isoformat(), "table_ok": True, "jobs_alive": 1, "jobs_tracked": 1,
            "emptiness_ran": True, "fetch_without_write": 0, "sec_edgar_local_ok": True, "statcan_lane_ok": True, "crawlers_ok": value}
    monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout=60: io.BytesIO(json.dumps(body).encode()))
    assert gh.check_url("https://e.example/v1/guard-heartbeat", 45) == rc
    assert word in capsys.readouterr().out
