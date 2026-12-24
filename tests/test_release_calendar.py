"""updater/release_calendar.py: a unit is due when its publisher's calendar has a release that the unit has not read.
No network: _get is replaced in every test (the fixture refuses a real request)."""
import datetime as dt
import json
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
    ({SVC: GOOD[SVC]}, f'no dates for "{PIO}"'),                                      # wrong: the release has another name
    ({**GOOD, PIO: {"release_dates": []}}, f'no dates for "{PIO}"'),
    ({**GOOD, PIO: {"release_dates": MONTHS[:3]}}, "no date to come"),               # old: nobody wrote the next year
    ({**GOOD, PIO: {"release_dates": ["2026-09-30T12:30:00+00:00", MONTHS[3]]}}, "in the last 80 days"),
    ({**GOOD, PIO: {"release_dates": MONTHS[3:]}}, "in the last 80 days"),
    ({**GOOD, PIO: {"release_dates": [*MONTHS, "soon"]}}, "could not be read"),       # wrong: one date that is none
    ({**GOOD, PIO: {"release_dates": ["2026-12-23T13:30:00", *MONTHS]}}, "could not be read"),    # a time without a zone
    ({**GOOD, SVC: {"release_dates": ["2024-01-01T00:00:00+00:00"]}}, "in the last 800 days"),
])
def test_a_calendar_that_cannot_be_used_is_a_problem_and_never_makes_it_due(monkeypatch, body, words):
    _serve(monkeypatch, body)
    v = RC.verdict(ENTRY, _us(), NOW)
    assert v["due"] is False and words in v["problem"] and v["release"] is None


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

        def read(self, n):
            return b"x" * n
    monkeypatch.undo()                                       # the real _get, with an answer that never ends
    monkeypatch.setattr(RC.urllib.request, "urlopen", lambda *a, **k: Endless())
    with pytest.raises(RC.CalendarProblem, match="too large"):
        RC._get("https://example.invalid/")
    ticks = iter([0.0, 61.0])
    monkeypatch.setattr(RC, "time", type("T", (), {"monotonic": staticmethod(lambda: next(ticks))}))
    with pytest.raises(RC.CalendarProblem, match="too long"):
        RC._get("https://example.invalid/")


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
    silent, unread = RC.calendar_lines(store.db, NOW + dt.timedelta(days=4, minutes=1))
    assert "nobody has looked" in silent and "NOT READ YET" in unread
    store.db.execute("UPDATE unit_state SET last_success_utc='2026-12-24T05:00:00+00:00'")
    assert RC.calendar_lines(store.db, NOW + dt.timedelta(days=3)) == []


# ---- the registry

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
