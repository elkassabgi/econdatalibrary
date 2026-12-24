"""updater/release_calendar.py: a unit is due when its publisher's calendar has a release that the unit has not read.
No network: _get is replaced in every test (the fixture refuses a real request)."""
import datetime as dt
import json
import sqlite3
import urllib.error

import pytest

from updater import health, orchestrate, registry, release_calendar as RC, state as S
from updater.strategies.base import Unit

UTC = dt.timezone.utc
PIO, SVC = "Personal Income and Outlays", "Services Supplied Through Affiliates"
BLOCK = {"publisher": "bea", "releases": {PIO: "monthly", SVC: "yearly"}}
ENTRY = {"source_id": "bea", "cadence": "monthly", "release_calendar": BLOCK}
MONTHS = ["2026-10-29T12:30:00+00:00", "2026-11-25T13:30:00+00:00", "2026-12-23T13:30:00+00:00", "2027-01-28T13:30:00+00:00"]
GOOD = {PIO: {"release_dates": MONTHS}, SVC: {"release_dates": ["2026-10-06T14:00:00+00:00"]},
        "file_last_updated": "2026-12-10T11:53:17.821027"}
OUT = dt.datetime(2026, 12, 23, 13, 30, tzinfo=UTC)          # the newest release
NOW = dt.datetime(2026, 12, 24, 3, 0, tzinfo=UTC)
READ_BEFORE = "2026-12-03T22:00:00+00:00"                    # the last success before the release: due again on 12-29


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    def refuse(url):
        raise AssertionError("a test asked the network")
    monkeypatch.setattr(RC, "_get", refuse)
    monkeypatch.setattr(RC, "_read", {})


def _serve(monkeypatch, body):
    asked = []

    def get(url):
        asked.append(url)
        if isinstance(body, BaseException):
            raise body
        return body if isinstance(body, bytes) else json.dumps(body).encode()
    monkeypatch.setattr(RC, "_get", get)
    monkeypatch.setattr(RC, "_read", {})
    return asked


def _us(success=READ_BEFORE, attempt=None, status="ok"):
    return {"last_success_utc": success, "last_attempt_utc": attempt or success, "status": status}


def test_a_release_after_the_last_success_makes_it_due(monkeypatch):
    _serve(monkeypatch, GOOD)
    v = RC.verdict(ENTRY, _us(), NOW)
    assert v == {"due": True, "problem": None, "release": PIO, "released": OUT}


@pytest.mark.parametrize("success, now, due", [
    ("2026-12-03T22:00:00+00:00", OUT - dt.timedelta(minutes=1), False),     # November is read, December is not out
    ("2026-12-03T22:00:00+00:00", OUT + dt.timedelta(minutes=119), False),   # out, but still in the grace
    ("2026-12-03T22:00:00+00:00", OUT + dt.timedelta(minutes=120), True),
    ("2026-12-23T14:00:00+00:00", NOW, True),                                # that pass began before the release: again
    ("2026-12-23T15:30:00+00:00", NOW, False),
])
def test_the_edges_of_the_rule(monkeypatch, success, now, due):
    _serve(monkeypatch, GOOD)
    assert RC.verdict(ENTRY, _us(success), now)["due"] is due


@pytest.mark.parametrize("attempt, now, due", [
    ("2026-12-24T01:00:00+00:00", "2026-12-24T12:00:00+00:00", False),   # tried after the release: not again on the same day
    ("2026-12-24T01:00:00+00:00", "2026-12-25T01:00:00+00:00", True),
    ("2026-12-29T01:00:00+00:00", "2026-12-30T15:00:00+00:00", True),
    ("2026-12-30T01:00:00+00:00", "2026-12-31T01:00:00+00:00", False),   # after 7 days only the regular rhythm decides
    ("2026-12-23T12:00:00+00:00", "2026-12-23T16:00:00+00:00", True),    # that attempt was before the release
    (READ_BEFORE, "2027-01-20T00:00:00+00:00", True),                    # nobody tried: due, however late
])
def test_a_pass_that_failed_after_the_release_is_repeated_once_a_day(monkeypatch, attempt, now, due):
    _serve(monkeypatch, GOOD)
    got = RC.verdict(ENTRY, _us(attempt=attempt, status="partial"), dt.datetime.fromisoformat(now))
    assert got["due"] is due


@pytest.mark.parametrize("body, words", [
    (urllib.error.URLError("planted"), "could not be read (URLError)"),              # missing
    (TimeoutError("planted"), "could not be read (TimeoutError)"),
    (RC.CalendarProblem("the file is too large"), "too large"),
    (b"", "could not be read"), (b"<html>moved</html>", "could not be read"), (b"[]", "could not be read"),
    ({}, "could not be read"),
    ({**GOOD, PIO: {"release_dates": [*MONTHS, "soon"]}}, "could not be read"),       # wrong: one date that is none
    ({**GOOD, PIO: {"release_dates": ["2026-12-23T13:30:00", *MONTHS]}}, "could not be read"),    # a time without a zone
])
def test_a_calendar_that_cannot_be_used_is_a_problem_and_never_makes_it_due(monkeypatch, body, words):
    _serve(monkeypatch, body)
    v = RC.verdict(ENTRY, _us(), NOW)
    assert v["due"] is False and words in v["problem"] and v["release"] is None


@pytest.mark.parametrize("change, words, release, due", [
    ({PIO: None}, f'no dates for "{PIO}"', SVC, False),                               # BEA gave the release another name
    ({PIO: []}, f'no dates for "{PIO}"', SVC, False),
    ({PIO: MONTHS[:3]}, "no date to come", PIO, True),                                # nobody wrote the next year; this one is out
    ({PIO: ["2026-09-30T12:30:00+00:00", MONTHS[3]]}, "in the last 80 days", SVC, False),
    ({PIO: MONTHS[3:]}, "in the last 80 days", SVC, False),
    ({SVC: None}, f'no dates for "{SVC}"', PIO, True),
    ({SVC: ["2024-01-01T00:00:00+00:00"]}, "in the last 800 days", PIO, True),
    ({PIO: None, SVC: None, "Other": MONTHS}, f'"{PIO}"; it has no dates for "{SVC}"', None, False),
])
def test_one_bad_name_is_said_and_the_others_still_count(monkeypatch, store, change, words, release, due):
    body = {**GOOD, **{k: {"release_dates": v} for k, v in change.items()}}
    _serve(monkeypatch, {k: v for k, v in body.items() if v != {"release_dates": None}})
    v = RC.verdict(ENTRY, _us(), NOW)
    assert (v["release"], v["due"]) == (release, due) and words in v["problem"]
    RC.note(store.db, "bea", v, NOW)
    line = RC.calendar_lines(store.db, NOW)[0]
    assert ("still count" in line) is (release is not None) and ("Only the regular" in line) is (release is None)


@pytest.mark.parametrize("status, now, due", [
    ("no_change", "2026-12-24T20:00:00+00:00", False),                                # not twice on one day
    ("no_change", "2026-12-25T02:00:00+00:00", True),
    ("no_change", "2026-12-31T00:00:00+00:00", False),                                # after 7 days the cadence decides
    ("ok", "2026-12-25T02:00:00+00:00", False),
])
def test_a_pass_that_found_nothing_new_has_not_read_the_release(monkeypatch, status, now, due):
    _serve(monkeypatch, GOOD)
    got = RC.verdict(ENTRY, _us("2026-12-24T03:40:00+00:00", status=status), dt.datetime.fromisoformat(now))
    assert got["due"] is due


def test_a_no_change_before_the_release_is_no_reason(monkeypatch):
    _serve(monkeypatch, {**GOOD, PIO: {"release_dates": [MONTHS[1], MONTHS[3]]}})
    assert not RC.verdict(ENTRY, _us("2026-12-20T00:00:00+00:00", status="no_change"), NOW)["due"]


def test_a_yearly_release_needs_no_date_to_come(monkeypatch):
    _serve(monkeypatch, GOOD)
    assert RC.newest_release({"publisher": "bea", "releases": {SVC: "yearly"}}, NOW)[0] == SVC


def test_one_request_for_a_run_also_when_it_fails(monkeypatch):
    for body in (GOOD, OSError("planted")):
        asked = _serve(monkeypatch, body)
        for _ in range(3):
            RC.verdict(ENTRY, _us(), NOW)
        assert asked == ["https://apps.bea.gov/API/signup/release_dates.json"]


def test_an_answer_without_end_is_stopped(monkeypatch):
    class Endless:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read1(self, n):
            return b"x" * n
    monkeypatch.undo()                                       # the real _get, with an answer that never ends
    monkeypatch.setattr(RC.urllib.request, "urlopen", lambda *a, **k: Endless())
    with pytest.raises(RC.CalendarProblem, match="too large"):
        RC._get("https://example.invalid/")
    ticks = iter([0.0, 61.0])
    monkeypatch.setattr(RC, "time", type("T", (), {"monotonic": staticmethod(lambda: next(ticks))}))
    with pytest.raises(RC.CalendarProblem, match="too long"):
        RC._get("https://example.invalid/")


def test_a_slow_drip_is_stopped_by_the_limit(monkeypatch):
    import http.server
    import threading
    import time
    monkeypatch.undo()                                       # the real _get
    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Length", "100000")
            self.end_headers()
            try:
                for _ in range(60):
                    self.wfile.write(b"x")
                    self.wfile.flush()
                    time.sleep(0.2)
            except OSError:
                pass

        def log_message(self, *a):
            pass
    srv = http.server.HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    monkeypatch.setattr(RC, "READ_LIMIT_S", 1)
    t = time.monotonic()
    try:
        RC._get(f"http://127.0.0.1:{srv.server_port}/")
    except Exception:  # noqa: BLE001
        pass
    took = time.monotonic() - t
    srv.shutdown()
    assert took < 4, f"the limit is 1 s and the call took {took:.1f} s"


# ---- the due check of the updater

class _Strat:
    def __init__(self, due=False):
        self.due = due

    def is_due(self, unit, us, now=None):
        return self.due


@pytest.fixture
def store(tmp_path):
    s = S.StateStore(str(tmp_path / "state.db"))
    yield s
    s.db.close()


def _unit(cadence="monthly"):
    return Unit(source_id="bea", unit_id="_all", strategy="extend_by_date", cadence=cadence, out_paths=["bea"], config={})


def _ask(store, entry=ENTRY, us=None, due=False, now=NOW, cadence="monthly", **kw):
    return bool(orchestrate._unit_due(_Strat(due), _unit(cadence), us or _us(), store, entry=entry, costs={}, now=now, **kw))


def _row(store):
    return [tuple(r) for r in store.db.execute("SELECT problem, release, released_utc, since FROM release_calendar_check")]


def test_the_updater_reads_the_release_when_the_regular_rule_says_no(monkeypatch, store, capsys):
    _serve(monkeypatch, GOOD)
    assert _ask(store, announce=True)
    assert "RELEASE bea" in capsys.readouterr().out
    assert _row(store) == [(None, PIO, OUT.isoformat(), None)]
    assert _ask(store, cadence="weekly"), "the calendar works for each rhythm"
    assert not _ask(store, us=_us("2026-12-23T20:00:00+00:00")), "read: not due"


def test_without_a_calendar_nothing_changes_and_nothing_is_asked(store, capsys):
    plain = {k: v for k, v in ENTRY.items() if k != "release_calendar"}
    assert not _ask(store, entry=plain, announce=True) and _row(store) == []
    assert _ask(store, due=True, announce=True) and _row(store) == [], "due by the regular rule: no request"
    assert "release calendar" not in capsys.readouterr().out


def test_a_broken_calendar_leaves_the_old_rule_and_a_line_in_the_mail(monkeypatch, store, capsys):
    _serve(monkeypatch, OSError("planted"))
    assert not _ask(store, announce=True)
    assert "cannot be used" in capsys.readouterr().out
    _serve(monkeypatch, OSError("planted"))
    later = NOW + dt.timedelta(days=1)
    assert not _ask(store, announce=True, now=later)
    line, = RC.calendar_lines(store.db, later)
    assert "bea" in line and "cannot be used since 2026-12-24" in line and "OSError" in line
    _serve(monkeypatch, GOOD)
    assert _ask(store, announce=True, now=later)
    assert RC.calendar_lines(store.db, later) == [], "the calendar works again: no line"


def test_a_dry_run_and_the_label_write_nothing(monkeypatch, store):
    _serve(monkeypatch, GOOD)
    assert _ask(store, announce=True, dry=True) and _ask(store) and _row(store) == []


def test_a_locked_state_does_not_make_a_due_release_not_due(monkeypatch, store, capsys):
    _serve(monkeypatch, GOOD)

    def locked(*a):
        raise sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(RC, "note", locked)
    assert _ask(store, announce=True)
    assert "the note for the mail was not kept (OperationalError)" in capsys.readouterr().out


def test_the_fetcher_is_told_the_time_whatever_made_the_unit_due(monkeypatch, store, capsys):
    _serve(monkeypatch, GOOD)
    unit = _unit()
    orchestrate._tell_release(unit, _us(), store, ENTRY, NOW, True)
    assert unit.config == {"release_ready_utc": (OUT + RC.GRACE).isoformat()} and _row(store) == []
    orchestrate._tell_release(unit, None, store, ENTRY, NOW, False)
    assert len(_row(store)) == 1, "so nobody says that the calendar was not looked at"
    for entry in ({"source_id": "x"}, DAILY, None):
        unit = _unit()
        orchestrate._tell_release(unit, _us(), store, entry, NOW, False)
        assert unit.config == {}
    monkeypatch.setattr(RC, "verdict", lambda *a: 1 / 0)
    orchestrate._tell_release(unit, _us(), store, ENTRY, NOW, False)
    assert "error ZeroDivisionError" in capsys.readouterr().out


def test_the_run_tells_the_fetcher_before_it_starts():
    with open(orchestrate.__file__, encoding="utf-8") as f:
        src = f.read()
    assert src.count("_tell_release(unit, us, store, _reg_by_id.get(unit.source_id)") == 1
    assert src.index("_tell_release(unit, us, store, _reg") < src.index("vintage = strat.detect_change(unit, us)")


def test_a_cycle_that_began_before_the_release_asks_every_group_again(tmp_path):
    """Pass 1 before the release: a is read, b fails. Pass 2 after it must ask a too, else its ok says what is not true."""
    from updater.strategies.fetchers import _common as C

    def one_pass(ready, fail=(), where=tmp_path):
        cycle, tally, asked = C.RotationCycle(str(where), ("a", "b", "c")), C.Tally(), []
        forgot = cycle.forget_if_started_before(ready)
        for u in ("a", "b", "c"):
            if not cycle.done(u):
                cycle.begin(u)
                asked.append(u)
                tally.transient_unit(u) if u in fail else tally.added_unit(1)
                cycle.visit(u, failed=u in fail)
        cycle.close_if_complete(tally)
        return forgot, asked
    past, to_come = dt.datetime.now(UTC) - dt.timedelta(hours=1), dt.datetime.now(UTC) + dt.timedelta(hours=1)
    assert one_pass(past, fail="b") == (False, ["a", "b", "c"])
    other = tmp_path / "other"
    other.mkdir()
    assert one_pass(past, fail="b", where=other) == (False, ["a", "b", "c"])
    assert one_pass(past, where=other) == (False, ["b"]), "no release since: only what is owed"
    assert one_pass(to_come, fail="c") == (True, ["a", "b", "c"]), "a release after the start of the cycle"
    path = tmp_path / "_cycle.json"
    old = json.loads(path.read_text())
    assert old.pop("started_utc") and old["visited"] == ["a", "b"]
    path.write_text(json.dumps(old))
    assert one_pass(past) == (True, ["a", "b", "c"]), "a cycle file of before this rule: nobody knows when it began"
    assert "started_utc" not in json.loads(path.read_text()), "the cycle is closed"
    assert one_pass(to_come) == (False, ["a", "b", "c"])


def test_bea_gives_the_time_to_its_cycle():
    from updater.strategies.fetchers import bea
    with open(bea.__file__, encoding="utf-8") as f:
        src = f.read()
    at = src.index('get("release_ready_utc")')
    assert src.index("cycle = RotationCycle(out_dir, units)") < at < src.index("for rel in order:")
    assert "cycle.forget_if_started_before(dt.datetime.fromisoformat(ready))" in src[at:at + 300]


def test_an_error_in_the_check_never_ends_the_run(monkeypatch, store, capsys):
    def boom(*a):
        raise RuntimeError("planted")
    monkeypatch.setattr(RC, "verdict", boom)
    assert not _ask(store, announce=True)
    assert "error RuntimeError" in capsys.readouterr().out


# ---- the lines of the report and of the mail

def test_a_release_that_is_not_read_and_a_calendar_nobody_looks_at_are_said(monkeypatch, store):
    _serve(monkeypatch, GOOD)
    RC.note(store.db, "bea", RC.verdict(ENTRY, _us(), NOW), NOW)
    store.db.execute("INSERT INTO unit_state(source_id, unit_id, last_success_utc) VALUES('bea','_all',?)", (READ_BEFORE,))
    assert RC.calendar_lines(store.db, NOW) == [], "two days are given"
    line, = RC.calendar_lines(store.db, OUT + dt.timedelta(days=2, minutes=1))
    assert f'"{PIO}" of 2026-12-23 is NOT READ YET' in line
    store.db.execute("UPDATE unit_state SET last_success_utc='2026-12-24T05:00:00+00:00', status='no_change'")
    line, = RC.calendar_lines(store.db, OUT + dt.timedelta(days=2, minutes=1))
    assert "nothing new was there" in line
    store.db.execute("UPDATE unit_state SET last_success_utc=?, status='ok'", (READ_BEFORE,))
    silent, unread = RC.calendar_lines(store.db, NOW + dt.timedelta(days=4, minutes=1))
    assert "nobody has looked" in silent and "NOT READ YET" in unread
    store.db.execute("UPDATE unit_state SET last_success_utc='2026-12-24T05:00:00+00:00'")
    assert RC.calendar_lines(store.db, NOW + dt.timedelta(days=3)) == []


def test_a_no_change_after_a_release_that_was_read_is_nothing(monkeypatch, store):
    """12-24: ok, the release was read. 12-27: a pass by hand finds nothing new. Not due, and no line in the mail."""
    _serve(monkeypatch, GOOD)
    later = "2026-12-27T03:00:00+00:00"
    us, now = _us(later, status="no_change"), dt.datetime(2026, 12, 28, 3, 0, tzinfo=UTC)
    store.db.execute("INSERT INTO unit_state(source_id, unit_id, last_success_utc, status) VALUES('bea','_all',?,'no_change')", (later,))

    def run(ts, status, sid="bea"):
        store.db.execute("INSERT INTO runs(ts_utc, source_id, unit_id, status) VALUES(?,?,'_all',?)", (ts, sid, status))
    run("2026-12-23T15:29:59+00:00", "ok")                       # before the release counts as out
    run("2026-12-24T05:00:00+00:00", "partial")
    run("2026-12-24T05:00:00+00:00", "ok", "eia")
    v = RC.verdict(ENTRY, us, now, store.db)
    RC.note(store.db, "bea", v, now)
    assert v["due"] and "nothing new was there" in RC.calendar_lines(store.db, now)[0]
    run("2026-12-24T05:00:00+00:00", "ok")
    assert not RC.verdict(ENTRY, us, now, store.db)["due"] and RC.calendar_lines(store.db, now) == []


@pytest.mark.parametrize("us", [None, {}, {"last_success_utc": None, "last_attempt_utc": READ_BEFORE, "status": "partial"}])
def test_a_unit_that_never_succeeded_tells_the_fetcher_too(monkeypatch, store, us):
    _serve(monkeypatch, GOOD)
    unit = Unit(source_id="bea", unit_id="_all", strategy="extend_by_date", cadence="monthly", out_paths=["bea"], config={})
    orchestrate._tell_release(unit, us, store, ENTRY, NOW, True)
    assert unit.config["release_ready_utc"] == (OUT + RC.GRACE).isoformat()


# ---- the registry

@pytest.mark.parametrize("mark", [False, True])
def test_the_releases_of_after_switch_count_only_with_the_mark(monkeypatch, tmp_path, mark):
    from core import cutover
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    if mark:
        (tmp_path / "CUTOVER").write_text("")
    entry = next(e for e in registry.load()["sources"] if e["source_id"] == "bea")["release_calendar"]
    state = "Gross Domestic Product by State and Personal Income by State"
    assert state not in entry["releases"] and entry["after_switch"][state] == "quarterly"
    now = dt.datetime(2027, 4, 1, 12, tzinfo=dt.timezone.utc)
    day = {n: [now - dt.timedelta(days=20), now + dt.timedelta(days=20)] for n in entry["releases"]}
    monkeypatch.setattr(RC, "calendar_of", lambda p: {**day, state: [now - dt.timedelta(days=1), now + dt.timedelta(days=80)]})
    name, at, problem = RC.newest_release(entry, now)
    if mark:
        assert name == state and at == now - dt.timedelta(days=1) and "GDP by County" in problem
    else:
        assert name in entry["releases"] and at == now - dt.timedelta(days=20) and problem is None
    assert set(RC.releases_of(entry)) == set(entry["releases"]) | (set(entry["after_switch"]) if mark else set())
    assert RC.problems({**entry, "after_switch": {"x": "daily"}}) and RC.problems({**entry, "after_switch": {}})


def test_a_release_with_an_old_and_a_new_name_is_one_release(monkeypatch):
    now, d = dt.datetime(2027, 12, 20, tzinfo=dt.timezone.utc), dt.timedelta
    cal = {"A": [now - d(days=375)], "B": [now + d(days=3)]}
    monkeypatch.setattr(RC, "calendar_of", lambda p: cal)
    block = {"publisher": "bea", "releases": {"A | B": "yearly"}}
    assert RC.newest_release(block, now) == ("A | B", now - d(days=375), None)
    assert RC.newest_release(block, now + d(days=4)) == ("A | B", now + d(days=3), None)
    cal.clear()
    assert 'no dates for "A | B"' in RC.newest_release(block, now)[2]


def test_the_registry_entry_of_bea_is_valid_and_names_the_releases():
    entry = next(e for e in registry.load()["sources"] if e["source_id"] == "bea")
    assert entry["cadence"] == "monthly", "the regular rhythm stays as the second way"
    assert RC.problems(entry["release_calendar"]) == []
    assert entry["release_calendar"]["releases"][PIO] == "monthly"


@pytest.mark.parametrize("block", [
    None, [], {}, {"publisher": "bea"}, {**BLOCK, "publisher": "bee"}, {**BLOCK, "publisher": ["bea"]}, {**BLOCK, "releases": {}},
    {**BLOCK, "releases": [PIO]}, {**BLOCK, "releases": {PIO: "daily"}}, {**BLOCK, "releases": {PIO: None}}, {**BLOCK, "more": 1}])
def test_a_wrong_entry_is_refused(block):
    assert RC.problems(block)
    reg = {"sources": [{"source_id": "x", "strategy": "extend_by_date", "cadence": "monthly", "release_calendar": block}]}
    assert any("release_calendar" in p for p in registry.validate(reg))


def test_the_health_report_prints_the_lines_and_the_mail_reads_them(monkeypatch, store):
    _serve(monkeypatch, OSError("planted"))
    RC.note(store.db, "bea", RC.verdict(ENTRY, _us(), NOW), dt.datetime.now(UTC))
    assert any("release calendar cannot be used" in x for x in health.assess(store)["value_lines"])
    store.db.execute("DROP TABLE release_calendar_check")
    assert any("release calendars: could not be read" in x for x in health.assess(store)["value_lines"])
    with open(registry.__file__.replace("registry.py", "send_digest.py"), encoding="utf8") as f:
        assert f.read().count("calendar_lines(_cc") == 1


# ---- a publisher with one fixed time on every business day (daily_at)

DAILY = {"source_id": "nyfed", "cadence": "daily", "business_calendar": "us_federal_reserve",
         "release_calendar": {"daily_at": "09:00", "timezone": "America/New_York"}}


def _at(text):
    return dt.datetime.fromisoformat(text).replace(tzinfo=UTC)


@pytest.mark.parametrize("now, released", [
    ("2026-12-23 14:14", "2026-12-22 14:00"),          # 09:14 in New York: still in the grace
    ("2026-12-23 14:15", "2026-12-23 14:00"),
    ("2026-07-07 13:14", "2026-07-06 13:00"),          # summer time: one hour earlier in UTC
    ("2026-07-07 13:15", "2026-07-07 13:00"),
    ("2026-12-26 20:00", "2026-12-24 14:00"),          # Friday is Christmas Day, then a weekend
    ("2026-12-28 14:15", "2026-12-28 14:00"),
])
def test_the_newest_daily_time(now, released):
    assert RC.newest_daily(DAILY["release_calendar"], "us_federal_reserve", _at(now)) == _at(released)


@pytest.mark.parametrize("day, hour_utc", [
    ("2027-03-12", 14), ("2027-03-15", 13),            # New York changes its clock on 2027-03-14
    ("2027-11-05", 13), ("2027-11-08", 14),            # and on 2027-11-07
])
def test_the_time_follows_new_york_on_both_sides_of_a_clock_change(day, hour_utc):
    out = _at(f"{day} {hour_utc}:00")
    read = _us((out - dt.timedelta(hours=7)).isoformat())
    just_before, ready = out + dt.timedelta(minutes=14, seconds=59), out + dt.timedelta(minutes=15)
    assert RC.verdict(DAILY, read, just_before)["due"] is False
    assert RC.verdict(DAILY, read, ready) == {"due": True, "problem": None, "release": "daily values", "released": out}


def test_the_extra_run_comes_after_the_release_on_every_publishing_day_of_a_year():
    """tools/econ_dispatch.py sends it at a fixed UTC time: 09:30 in New York in winter, 10:30 in summer."""
    import os
    import sys
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tools"))
    import econ_dispatch
    h, m = econ_dispatch.EXTRAS["nyfed"][2]
    closed, seen = RC.calendars.closed_test("us_federal_reserve"), set()
    for n in range(365):
        at = dt.datetime(2027, 1, 1, h, m, tzinfo=UTC) + dt.timedelta(days=n)
        if not closed(at.date()):
            released = RC.newest_daily(DAILY["release_calendar"], "us_federal_reserve", at)
            assert released.date() == at.date(), at
            seen.add(released.hour)
    assert seen == {13, 14}


@pytest.mark.parametrize("success, attempt, now, due", [
    ("2026-12-23 06:05", None, "2026-12-23 14:14", False),
    ("2026-12-23 06:05", None, "2026-12-23 14:30", True),                      # the extra run
    ("2026-12-23 14:01", None, "2026-12-23 14:30", True),                      # it read before the last value was out
    ("2026-12-23 14:31", None, "2026-12-23 18:00", False),
    ("2026-12-23 14:31", None, "2026-12-24 06:05", True),                      # the second look, for a late publisher
    ("2026-12-23 06:05", None, "2026-12-24 06:05", True),                      # the extra run was missed
    ("2026-12-23 06:05", "2026-12-23 14:31", "2026-12-23 20:30", False),       # it failed: not at once again
    ("2026-12-23 06:05", "2026-12-23 14:31", "2026-12-24 06:05", True),        # the next slot reads it
])
def test_a_daily_unit_is_due_when_the_values_are_out(success, attempt, now, due):
    us = _us(_at(success).isoformat(), _at(attempt or success).isoformat())
    assert RC.verdict(DAILY, us, _at(now))["due"] is due


def test_the_updater_reads_a_daily_unit_and_keeps_no_note(store, capsys):
    us = _us("2026-12-23T06:05:00+00:00")
    assert _ask(store, DAILY, us, now=_at("2026-12-23 14:30"), cadence="daily", announce=True)
    assert "RELEASE" in capsys.readouterr().out and _row(store) == []
    assert not _ask(store, DAILY, us, now=_at("2026-12-23 14:00"), cadence="daily", announce=True)
    assert _row(store) == [] and RC.calendar_lines(store.db, _at("2027-01-23 14:00")) == []


def test_the_registry_entry_of_nyfed():
    entry = next(e for e in registry.load()["sources"] if e["source_id"] == "nyfed")
    assert RC.is_daily(entry) and RC.problems(entry["release_calendar"]) == []
    assert (entry["cadence"], entry["business_calendar"]) == ("daily", "us_federal_reserve")


@pytest.mark.parametrize("change", [
    {"daily_at": "9:00"}, {"daily_at": "24:00"}, {"daily_at": 540}, {"timezone": "Mars/Base"}, {"timezone": None}, {"more": 1}])
def test_a_wrong_daily_entry_is_refused(change):
    assert RC.problems({**DAILY["release_calendar"], **change})
    assert RC.problems({"daily_at": "09:00"})


def test_a_daily_entry_needs_a_business_calendar():
    entry = {**DAILY, "strategy": "extend_by_date"}
    assert not [p for p in registry.validate({"sources": [entry]}) if "release_calendar" in p]
    del entry["business_calendar"]
    assert [p for p in registry.validate({"sources": [entry]}) if "needs business_calendar" in p]
