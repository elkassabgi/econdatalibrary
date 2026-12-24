"""updater/list_renewal.py: which tables a publisher has that we do not. It names and counts, and takes in nothing."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from updater import list_renewal as L  # noqa: E402

NOW = dt.datetime(2027, 1, 20, 13, 0, tzinfo=dt.timezone.utc)


def days(n):
    return L._z(NOW - dt.timedelta(days=n))


class Answer:
    def __init__(self, body, status=200):
        self.status_code, self.text = status, body if isinstance(body, str) else json.dumps(body)
        self.content = self.text.encode("utf-8")


class Publisher:
    """A PxWeb tree {folder: [items]}. An int instead of the items is the HTTP status of that folder."""

    def __init__(self, tree):
        self.tree, self.asked = tree, []

    def get(self, url, headers=None, timeout=None):
        folder = url[len(L.SOURCES["scb"]["base"]):].strip("/")
        self.asked.append(folder)
        got = self.tree.get(folder, 404)
        return Answer([], got) if isinstance(got, int) else Answer(got)


def folder(*names):
    return [{"id": n, "type": "l", "text": n} for n in names]


def tables(*names, text="T"):
    return [{"id": n, "type": "t", "text": text} for n in names]


@pytest.fixture
def scb(tmp_path, monkeypatch):
    monkeypatch.setattr(L, "OUT", str(tmp_path / "out"))
    monkeypatch.setattr(L.time, "sleep", lambda s: None)
    monkeypatch.setattr(L, "ours", lambda source: [["AA/T1", "T"], ["BB/T2", "T"]])
    p = Publisher({"": folder("AA", "BB"), "AA": tables("T1"), "BB": tables("T2", "T3")})
    monkeypatch.setattr(L.requests, "get", p.get)
    return p


def names(source="scb"):
    return L._load(f"{source}.json")


# ---------------------------------------------------------------------------------------------- one try
def test_a_new_table_is_named_and_counted_with_the_day_it_was_first_seen(scb):
    row = L.renew("scb", NOW)
    assert (row["theirs"], row["ours"], row["new"], row["good"], row["error"]) == (3, 2, 1, L._z(NOW), "")
    assert names()["new"] == ["BB/T3"]
    L.renew("scb", NOW + dt.timedelta(days=12))
    assert names()["first_seen"] == {"BB/T3": L._z(NOW)}
    assert L.renew("scb", NOW + dt.timedelta(days=31))["new_30"] == 0 and row["new_30"] == 1


@pytest.mark.parametrize("status", [400, 404])
def test_a_folder_of_ours_that_does_not_answer_is_checked_and_then_only_its_tables_are_not_known(scb, status):
    L.renew("scb", NOW)
    before = names()
    scb.tree.update({"BB": status, "AA": tables("T1", "T7")})
    row = L.renew("scb", NOW + dt.timedelta(days=12))
    assert row["good"] == L._z(NOW) and "must check 1 folders or tables that are missing, as BB/" in row["error"]
    assert names() == before
    row = L.renew("scb", NOW + dt.timedelta(days=15))
    assert (row["error"], row["not_known"], row["new"], row["gone"]) == ("", 1, 1, 0) and names()["new"] == ["AA/T7"]
    row = L.renew("scb", NOW + dt.timedelta(days=27))           # it is not asked about again
    assert row["error"] == "" and row["good"] == L._z(NOW + dt.timedelta(days=27))
    scb.tree["BB"] = tables("T9")                               # it answers again, without the tables that it had
    assert "must check 2 folders or tables" in L.renew("scb", NOW + dt.timedelta(days=39))["error"]


def test_a_second_round_on_the_same_day_checks_nothing(scb):
    scb.tree["BB"] = 404
    L.renew("scb", NOW)
    assert "must check" in L.renew("scb", NOW + dt.timedelta(hours=1))["error"]


def test_a_folder_that_answers_with_no_table_and_a_folder_that_is_no_longer_named_are_checked(scb):
    scb.tree["BB"] = []
    assert "as BB/T2" in L.renew("scb", NOW)["error"]
    scb.tree.update({"": folder("AA")})
    row = L.renew("scb", NOW + dt.timedelta(days=3))
    assert row["error"] == "" and names()["gone"] == ["BB/T2"]


def test_a_folder_that_lost_all_its_tables_is_checked_also_when_they_are_few(scb, monkeypatch):
    many = [f"X{i}" for i in range(100)]
    monkeypatch.setattr(L, "ours", lambda source: [[f"AA/{n}", n] for n in many] + [["BB/T2", "T"]])
    scb.tree.update({"AA": [t for n in many for t in tables(n, text=n)], "BB": []})
    assert "must check 1 folders or tables that are missing, as BB/T2" in L.renew("scb", NOW)["error"]


def test_more_than_two_in_a_hundred_gone_is_checked_and_less_is_not(scb, monkeypatch):
    many = [f"X{i}" for i in range(100)]
    monkeypatch.setattr(L, "ours", lambda source: [[f"AA/{n}", n] for n in many])
    scb.tree["AA"] = [t for n in many[2:] for t in tables(n, text=n)]
    assert L.renew("scb", NOW)["gone"] == 2
    scb.tree["AA"] = scb.tree["AA"][3:]
    assert "must check 3 " in L.renew("scb", NOW + dt.timedelta(days=12))["error"]
    scb.tree["AA"] = scb.tree["AA"][1:]                          # the second round says more than the first: check that too
    assert "must check 1 " in L.renew("scb", NOW + dt.timedelta(days=15))["error"]
    assert L.renew("scb", NOW + dt.timedelta(days=18))["gone"] == 6


def test_a_folder_that_never_gave_a_table_is_only_written_down(scb):
    scb.tree[""] = folder("AA", "BB", "EMPTY")
    assert L.renew("scb", NOW)["error"] == "" and names()["failed_folders"] == {"EMPTY": "HTTP 404"}


def test_a_folder_of_the_last_good_list_counts_too(scb):
    scb.tree.update({"": folder("AA", "BB", "CC"), "CC": tables("T9")})
    L.renew("scb", NOW)
    scb.tree["CC"] = 404
    assert "as CC/" in L.renew("scb", NOW + dt.timedelta(days=12))["error"]


def test_a_list_of_more_than_one_day_says_moved_only_when_the_list_before_said_it(scb, monkeypatch):
    monkeypatch.setitem(L.SOURCES["scb"], "slice", 2)
    monkeypatch.setattr(L, "LOST_SHARE", 0.5)
    monkeypatch.setattr(L, "ours", lambda source: [["AA/T1", "T"], ["AA/T2", "T"], ["BB/T3", "T"]])
    for day in (0, 1):
        row = L.renew("scb", NOW + dt.timedelta(days=day))
    assert (row["error"], row["moved"], row["to_check"]) == ("", 0, 1) and names()["to_check"] == [["AA/T2", ["BB/T2"]]]
    for day in (12, 13):
        row = L.renew("scb", NOW + dt.timedelta(days=day))
    assert (row["moved"], row["to_check"]) == (1, 0)


def test_a_list_with_less_than_half_of_ours_is_not_good(scb, monkeypatch):
    monkeypatch.setattr(L, "ours", lambda source: [[f"AA/X{i}", ""] for i in range(7)])
    row = L.renew("scb", NOW)
    assert "it has 3 tables and ours has 7" in row["error"] and "good" not in row


@pytest.mark.parametrize("status", [429, 403])
def test_a_429_stops_the_try_and_the_round_goes_on_at_the_same_folder(scb, status):
    real = scb.tree["BB"]
    scb.tree["BB"] = status
    row = L.renew("scb", NOW)
    assert row["open_round"] and row["error"] == f"stopped: HTTP {status}" and scb.asked == ["", "AA", "BB"]
    scb.tree["BB"] = real
    row = L.renew("scb", NOW + dt.timedelta(days=1))
    assert scb.asked == ["", "AA", "BB", "BB"] and row["theirs"] == 3 and not row["open_round"]
    assert not os.path.exists(os.path.join(L.OUT, "scb.round.json"))


def test_a_round_in_slices_has_no_result_before_its_end(scb, monkeypatch):
    monkeypatch.setitem(L.SOURCES["scb"], "slice", 2)
    row = L.renew("scb", NOW)
    assert row["open_round"] and "good" not in row and row["error"].startswith("in work: 2 folders read, 1 known")
    assert L.renew("scb", NOW + dt.timedelta(days=1))["new"] == 1 and scb.asked == ["", "AA", "BB"]


def test_a_try_that_is_stopped_from_outside_is_said(scb, monkeypatch):
    class Cut(BaseException):
        pass

    def cut(*a, **k):
        raise Cut()
    monkeypatch.setattr(L.requests, "get", cut)
    with pytest.raises(Cut):
        L.renew("scb", NOW)
    assert L._load("record.json")["sources"]["scb"]["error"] == "the last try was cut"


def test_a_cut_try_with_an_open_round_does_not_keep_its_place(scb, monkeypatch):
    monkeypatch.setitem(L.SOURCES["scb"], "slice", 1)
    assert L.renew("scb", NOW)["progress"] is True
    assert L.turn(L._record(), NOW + dt.timedelta(days=1)) == "scb"

    def cut(*a, **k):
        raise RuntimeError("x")
    monkeypatch.setattr(L.requests, "get", cut)
    with pytest.raises(RuntimeError):
        L.renew("scb", NOW + dt.timedelta(days=1))
    assert L.turn(L._record(), NOW + dt.timedelta(days=2)) == "hagstofa"


def test_a_folder_that_failed_once_is_asked_again_at_the_end(scb, monkeypatch):
    real, fails = scb.get, ["BB"]

    def get(url, **k):
        got = real(url, **k)
        return Answer([], 404) if scb.asked[-1] in fails and fails.pop() else got
    monkeypatch.setattr(L.requests, "get", get)
    row = L.renew("scb", NOW)
    assert (row["error"], row["new"], row["not_known"]) == ("", 1, 0) and scb.asked == ["", "AA", "BB", "BB"]


def test_a_broken_record_is_not_written_over(scb):
    L.renew("scb", NOW)
    path = os.path.join(L.OUT, "record.json")
    with open(path, "w") as f:
        f.write("{x")
    with pytest.raises(ValueError):
        L.renew("scb", NOW + dt.timedelta(days=12))
    assert open(path).read() == "{x"


def test_the_process_ends_itself_after_the_time_of_a_try(monkeypatch):
    seen = []
    monkeypatch.setattr(L.faulthandler, "dump_traceback_later", lambda s, exit=False: seen.append((s, exit)))
    monkeypatch.setattr(L.faulthandler, "cancel_dump_traceback_later", lambda: seen.append("off"))
    monkeypatch.setattr(L, "_one", lambda source: seen.append(source) or 0)
    assert L.main(["--source", "scb"]) == 0 and seen == [(20 * 60, True), "scb", "off"]


def test_our_own_list_that_cannot_be_read_is_said_and_absent_is_not_empty(scb, monkeypatch):
    monkeypatch.setattr(L, "ours", lambda source: [])
    assert L.renew("scb", NOW)["error"] == "our own list is empty or absent"

    def broken(source):
        raise ValueError("x")
    monkeypatch.setattr(L, "ours", broken)
    assert "our own list could not be read (ValueError)" in L.renew("scb", NOW)["error"]


# ---------------------------------------------------------------------------------------------- the classes
def test_the_classes():
    mine = [["A/T1.px", "By sex, 2010-2024"], ["A/T2.PX", "x"], ["A/T3.px", "Hens"], ["A/T4.px", "x"], ["A/T5.px", "x"]]
    theirs = [["B/T1.px", "By sex, 2010-2025"], ["A/T2.PX", "x"], ["B/t2.px", "x"], ["B/T3.px", "Ships"], ["A/T5.px", "x"],
              ["B/T6.px", "y"]]
    assert L.compare(theirs, mine) == {"new": ["B/T6.px"], "moved": [["A/T1.px", ["B/T1.px"]]], "copy": ["B/t2.px"],
                                       "unclear": [["A/T3.px", ["B/T3.px"]]], "gone": ["A/T4.px"], "not_known": [], "to_check": []}


def test_moved_and_renamed_is_not_new():
    c = L.compare([["B/T9", "Hens, 2010-2025"]], [["A/T1", "Hens, 2010-2024"]])
    assert (c["new"], c["gone"], c["unclear"]) == ([], [], [["A/T1", ["B/T9"]]])
    c = L.compare([["B/T9", ""]], [["A/T1", ""]])                # no title says nothing
    assert (c["new"], c["gone"], c["unclear"]) == (["B/T9"], ["A/T1"], [])


def test_a_copy_that_changed_later_than_ours_is_for_a_person():
    mine = [["A/T1", "x"]]
    old, late = "2026-01-01T08:00:00", "2026-12-01T08:00:00"
    c = L.compare([["A/T1", "x", old], ["B/T1", "x", late]], mine)
    assert (c["copy"], c["unclear"]) == ([], [["A/T1", ["B/T1"]]])
    assert L.compare([["A/T1", "x", late], ["B/T1", "x", old]], mine)["copy"] == ["B/T1"]


def test_an_address_that_is_gone_while_we_have_the_other_one_already():
    assert L.compare([["B/T1", ""]], [["A/T1", ""], ["B/T1", ""]])["moved"] == [["A/T1", ["B/T1"]]]


# ---------------------------------------------------------------------------------------------- one request
def test_ecb_and_treasury(tmp_path, monkeypatch):
    monkeypatch.setattr(L, "OUT", str(tmp_path / "out"))
    monkeypatch.setattr(L, "ours", lambda s: [["ECB__EXR", ""]] if s == "ecb" else [["v2/debt/tror", ""]])
    ns = "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure"
    xml = (f'<m xmlns:s="{ns}"><s:Dataflow agencyID="ECB" id="EXR"/><s:Dataflow agencyID="ECB" id="NEW"/></m>')
    monkeypatch.setattr(L.requests, "get", lambda *a, **k: Answer(xml))
    assert L.renew("ecb", NOW)["new"] == 1 and names("ecb")["new"] == ["ECB__NEW"]
    apis = [{"apis": [{"endpoint_txt": f"/services/api/fiscal_service/{e}"} for e in ("v2/debt/tror", "v1/debt/new/")]}]
    monkeypatch.setattr(L.requests, "get", lambda *a, **k: Answer(apis))
    assert L.renew("treasury", NOW)["new"] == 1 and names("treasury")["new"] == ["v1/debt/new"]
    monkeypatch.setattr(L.requests, "get", lambda *a, **k: Answer("<html>"))
    assert L.renew("ecb", NOW)["error"] == "stopped: not XML"


def test_our_lists_are_read_in_the_form_of_each_source(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(L.config, "source_dir", lambda s: str(tmp_path / s))
    for s, name, d in (("hagstofa", "_catalog.json", [{"db": "D", "path": "a/T.px", "id": "T.px", "text": "t"}]),
                       ("scb", "_catalog.json", [{"path": "AA/T1", "id": "T1", "text": "t"}]),
                       ("treasury", "_treasury_catalog_final.json", {"v2/debt/tror": {"slug": "x"}})):
        (tmp_path / s).mkdir()
        (tmp_path / s / name).write_text(json.dumps(d))
    (tmp_path / "ecb").mkdir()
    for n in ("ECB__EXR__A__USD", "ECB__EXR__M", "ECB.DISS__BSI"):
        (tmp_path / "ecb" / f"{n}.parquet").write_bytes(b"")
    assert L.ours("hagstofa") == [["D/a/T.px", "t"]] and L.ours("scb") == [["AA/T1", "t"]]
    assert L.ours("treasury") == [["v2/debt/tror", ""]]
    assert L.ours("ecb") == [["ECB.DISS__BSI", ""], ["ECB__EXR", ""]]
    assert L.ours("ssb") == []


# ---------------------------------------------------------------------------------------------- whose turn it is
def test_one_try_in_twenty_hours_and_the_one_that_waited_longest_first():
    rows = {s: {"tried": days(i + 1), "good": days(i + 1)} for i, s in enumerate(L.SOURCES)}
    assert L.turn({"sources": rows}, NOW) is None                      # nothing is 10 days old
    rows["scb"] = {"tried": days(11), "good": days(11)}
    rows["hagstofa"] = {"tried": days(4), "good": days(30)}             # fails since long: it waits its turn
    assert L.turn({"sources": rows}, NOW) == "scb"
    rows["scb"] = {"tried": days(1), "good": days(11)}                  # and it waits some days after a try that failed
    rows["hagstofa"]["tried"] = days(2)
    assert L.turn({"sources": rows}, NOW) is None
    rows["scb"]["tried"] = days(3)
    assert L.turn({"sources": rows}, NOW) == "scb"
    rows["ssb"]["tried"] = L._z(NOW - dt.timedelta(hours=19))
    assert L.turn({"sources": rows}, NOW) is None
    assert L.turn({}, NOW) == "hagstofa"


@pytest.mark.parametrize("stuck", [False, True])
@pytest.mark.parametrize("n", [1, 2, 4, 6])
def test_every_list_is_new_within_fourteen_days(n, stuck):
    """The days as they come, ssb in n slices. `stuck`: from day 60 it reads nothing more. The others must not wait for it."""
    rows, slices, worst = {}, 0, 0.0
    for d in range(200):
        now = NOW + dt.timedelta(days=d)
        s, dead = L.turn({"sources": rows}, now), stuck and d >= 60
        if s:
            slices += s == "ssb" and not dead
            end = s != "ssb" or (not dead and slices % n == 0)
            rows.setdefault(s, {}).update(tried=L._z(now), open_round=not end, progress=s != "ssb" or not dead)
            if end:
                rows[s]["good"] = L._z(now)
        if d >= 30:
            worst = max(worst, *(L._age_days(rows[s].get("good"), now) for s in L.SOURCES if s != "ssb" or not stuck))
    assert worst <= 14


def test_a_try_that_read_no_folder_is_no_progress(scb):
    scb.tree["AA"] = 429
    assert L.renew("scb", NOW)["progress"] is True             # the first folder came
    assert L.renew("scb", NOW + dt.timedelta(days=1))["progress"] is False


# ---------------------------------------------------------------------------------------------- the mail
def _row(age, **more):
    return {"good": days(age), "tried": days(age), "error": "", "ours": 100, "new": 2, "new_ids": 2, "new_30": 1, "moved": 1, "unclear": 0, "gone": 0,
            "copy": 0, **more}


def test_the_mail_counts_the_new_tables_and_names_the_date():
    text = "\n".join(L.mail_lines({"sources": {"scb": _row(3), "ssb": _row(20, new_ids=5)}}, NOW))
    assert "new tables at the publisher that we do not have: 7 (last good list of 2 of 7 publishers)" in text
    more = "\n".join(L.mail_lines({"sources": {"scb": _row(3, not_known=4, to_check=6)}}, NOW))
    assert "4 in folders that do not answer, 6 to be checked" in more
    assert "check the list" not in text
    failed = "\n".join(L.mail_lines({"sources": {"scb": _row(3, error="stopped: HTTP 429")}}, NOW))
    assert f"last try {days(3)[:10]}: stopped: HTTP 429" in failed and "last try" not in text
    assert "check the list" in "\n".join(L.mail_lines({"sources": {"scb": _row(3, ours=100, gone=5)}}, NOW))
    assert f"scb: 2 new (1 first seen in 30 days), 1 moved, 0 unclear, 0 gone, list of {days(3)[:10]}" in text and "ATTENTION" not in text


@pytest.mark.parametrize("row", [_row(22), {"first_try": days(22), "tried": days(1), "error": "stopped: HTTP 429"}])
def test_a_list_older_than_21_days_is_red_also_when_there_never_was_one(row):
    lines = L.mail_lines({"sources": {"scb": row}}, NOW)
    assert "(ATTENTION)" in lines[1]


def test_no_record_says_unknown_and_a_broken_one_is_red(tmp_path, monkeypatch):
    for value in (None, {"sources": {}}):
        lines = L.mail_lines(value, NOW)
        assert "unknown" in lines[0] and "ATTENTION" not in lines[0]
    assert "ATTENTION" not in L.mail_lines({"sources": {}, "since": days(3)}, NOW)[0]
    assert "never did (ATTENTION)" in L.mail_lines({"sources": {}, "since": days(5)}, NOW)[0]
    assert "(ATTENTION)" in L.mail_lines({"unreadable": "ValueError"}, NOW)[0]


def test_from_the_heartbeat_to_the_mail(scb, monkeypatch, tmp_path):
    from tools import guard_heartbeat
    from updater import send_digest
    flag = tmp_path / "CUTOVER"
    monkeypatch.setattr(L.cutover, "FLAG_PATH", str(flag))
    assert guard_heartbeat._list_renewal_beat() == {"sources": {}, "since": None}
    flag.write_text("")
    os.utime(flag, (NOW.timestamp(), NOW.timestamp()))
    assert guard_heartbeat._list_renewal_beat() == {"sources": {}, "since": L._z(NOW)}
    L.renew("scb", NOW)
    beat = {"list_renewal": guard_heartbeat._list_renewal_beat()}
    assert "that we do not have: 1 " in send_digest.list_renewal_lines(beat, NOW)[0]
    with open(os.path.join(L.OUT, "record.json"), "w") as f:
        f.write("{x")
    assert "unreadable" in guard_heartbeat._list_renewal_beat()
    assert send_digest.list_renewal_lines({"unreadable": "x"}, NOW) == []


def test_the_launcher_starts_it_after_the_small_pass_only_and_after_the_lock_is_given_back():
    src = open(os.path.join(ROOT, "tools", "run_local_heavy.ps1"), encoding="utf-8-sig").read().replace("\r\n", "\n")
    at = src.index("'updater.list_renewal'")
    assert src.rindex("\nif ($passName -eq 'small') {", 0, at) > src.index("\nRelease-LocalHeavyLock\n")
    assert src.count("'updater.list_renewal'") == 1
