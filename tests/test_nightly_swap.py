"""tools/selfhost/nightly_swap.py - one catalogue swap for each night after T0.

The service, the router and swap.py are the real ones (tests/test_origin_service.py's Rig); the instances are stand-ins on
real copies. The kill tests end a real process in the middle of a swap."""
import contextlib
import datetime as dt
import json
import os
import shutil
import subprocess
import sys
import threading
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost"), ROOT]
import _fake_nightly as fake  # noqa: E402
import nightly_swap as ns  # noqa: E402
import swap  # noqa: E402
import t0_ready  # noqa: E402
from core import catalog_path  # noqa: E402
from test_origin_service import Rig, _kill_tree, _until, osv  # noqa: E402

POWERSHELL = shutil.which("powershell") if os.name == "nt" else None
NOW, DAY = ns.parse(fake.NOW), fake.DAY
OK_UTC = "2030-12-31T06:00:00Z"


def at(text):
    return ns.parse(text)


# ---- the clock ----------------------------------------------------------------------------------------------
@pytest.mark.parametrize("utc,local", [
    ("2027-03-14T07:59:00Z", "2027-03-14T01:59:00"), ("2027-03-14T08:00:00Z", "2027-03-14T03:00:00"),
    ("2026-11-01T06:59:00Z", "2026-11-01T01:59:00"), ("2026-11-01T07:00:00Z", "2026-11-01T01:00:00"),
    ("2026-07-01T00:00:00Z", "2026-06-30T19:00:00"), ("2027-01-01T05:59:00Z", "2026-12-31T23:59:00")])
def test_the_wall_clock_of_chicago(utc, local):
    assert ns.chicago(at(utc)).isoformat() == local


def test_the_wall_clock_is_the_one_of_the_time_zone_data():
    zoneinfo = pytest.importorskip("zoneinfo")
    try:
        zone = zoneinfo.ZoneInfo("America/Chicago")
    except zoneinfo.ZoneInfoNotFoundError:
        pytest.skip("no time zone data here")
    t = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
    while t.year < 2036:
        assert ns.chicago(t) == t.astimezone(zone).replace(tzinfo=None), t
        t += dt.timedelta(minutes=30 * 7)


@pytest.fixture
def cfg(tmp_path):
    (tmp_path / "logs").mkdir()
    (tmp_path / "work").mkdir()
    return ns.Cfg(logs=str(tmp_path / "logs"), work=str(tmp_path / "work"), state=str(tmp_path / "state.json"),
                  backup_log=str(tmp_path / "backup_log.jsonl"), public="")


def _backup(cfg, utc, **over):
    with open(cfg.backup_log, "a") as fh:
        fh.write(json.dumps({"utc": utc, "kind": "nightly", "result": "OK", **over}) + "\n")


def test_when_a_night_is_due(cfg):
    night = ("2031-01-15", "night")
    assert ns.due(cfg, {}, at("2031-01-16T05:35:00Z")) is None                       # 23:35, no word of the backup
    _backup(cfg, "2031-01-15T05:31:00+00:00")                                        # last night's
    _backup(cfg, "2031-01-16T05:31:00+00:00", kind="pinned")
    assert ns.due(cfg, {}, at("2031-01-16T06:30:00Z")) is None
    _backup(cfg, "2031-01-16T05:31:00+00:00", result="SKIPPED")                      # a skipped backup does not stop it
    assert ns.due(cfg, {}, at("2031-01-16T05:35:00Z")) == night
    os.remove(cfg.backup_log)
    assert ns.due(cfg, {}, at("2031-01-16T07:59:00Z")) is None                       # 01:59
    assert ns.due(cfg, {}, at("2031-01-16T08:00:00Z")) == night                      # 02:00 in any case
    assert ns.due(cfg, {}, at("2031-01-16T11:00:00Z")) == night                      # 05:00, the last start
    assert ns.due(cfg, {}, at("2031-01-16T11:01:00Z")) is None
    for rec in ({"night": "2031-01-15", "done": True}, {"night": "2031-01-15", "tries": {"night": 2}},
                {"night": "2031-01-15", "tries": {"night": 1}, "ended": "2031-01-16T08:20:00Z"}):
        assert ns.due(cfg, rec, at("2031-01-16T08:30:00Z")) is None
    assert ns.due(cfg, {"night": "2031-01-15", "tries": {"night": 1}, "ended": "2031-01-16T08:00:00Z"},
                  at("2031-01-16T08:30:00Z")) == night                               # one more try the same night
    assert ns.due(cfg, {"night": "2031-01-14", "done": True, "tries": {"night": 2}}, at("2031-01-16T08:30:00Z")) == night


def test_the_nights_on_which_the_clock_changes(cfg):
    # March: 02:00 does not exist. 01:59 is not due, one minute later (03:00) is
    assert ns.due(cfg, {}, at("2031-03-09T07:59:00Z")) is None
    assert ns.due(cfg, {}, at("2031-03-09T08:00:00Z")) == ("2031-03-08", "night")
    assert ns.due(cfg, {}, at("2031-03-09T10:00:00Z")) == ("2031-03-08", "night")    # 05:00 summer time
    assert ns.due(cfg, {}, at("2031-03-09T10:01:00Z")) is None
    # November: 01:30 comes twice and neither is due; one swap for the night
    for utc in ("2031-11-02T06:30:00Z", "2031-11-02T07:30:00Z"):
        assert ns.due(cfg, {}, at(utc)) is None
    assert ns.due(cfg, {}, at("2031-11-02T08:00:00Z")) == ("2031-11-01", "night")
    assert ns.due(cfg, {"night": "2031-11-01", "done": True}, at("2031-11-02T08:00:00Z")) is None


def test_a_missed_night_is_done_by_day(cfg):
    small = os.path.join(cfg.logs, "desktop_pass_small.last.json")
    day = ("2031-01-15", "day")
    assert ns.due(cfg, {}, at("2031-01-16T17:00:00Z")) is None                       # 11:00, the small pass runs
    for rec, go in (({"day": "2031-01-15", "done": True}, False), ({"day": "2031-01-16", "done": False}, False),
                    ({"day": "2031-01-16", "done": True}, True)):
        with open(small, "w") as fh:
            json.dump(rec, fh)
        assert (ns.due(cfg, {}, at("2031-01-16T17:00:00Z")) == day) is go
    os.remove(small)
    assert ns.due(cfg, {}, at("2031-01-16T20:00:00Z")) == day                        # 14:00 in any case
    assert ns.due(cfg, {"night": "2031-01-15", "tries": {"night": 2}}, at("2031-01-16T20:00:00Z")) == day
    assert ns.due(cfg, {"night": "2031-01-15", "tries": {"day": 1}}, at("2031-01-16T20:00:00Z")) is None
    assert ns.due(cfg, {}, at("2031-01-17T04:00:00Z")) is None                       # 22:00: too near to the next night
    with open(cfg.state, "w") as fh:
        json.dump({"active": "blue"}, fh)
    for copied, go in (("20310116T053100Z", False), ("20310115T200000Z", True)):     # 23:31 of the night; the day before
        with open(os.path.join(cfg.work, "instances.json"), "w") as fh:
            json.dump({"blue": {"copied_utc": copied}}, fh)
        assert (ns.due(cfg, {}, at("2031-01-16T20:00:00Z")) == day) is go


def test_nothing_before_t0(cfg, monkeypatch, tmp_path):
    monkeypatch.setattr(ns.cutover, "FLAG_PATH", str(tmp_path / "absent"))
    assert ns.tick(cfg, NOW) == 4 and os.listdir(cfg.logs) == []


# ---- whole swaps --------------------------------------------------------------------------------------------
class Night:
    """A rig with a running service, after a made-up T0."""

    def __init__(self, r, monkeypatch):
        self.r, self.where = r, fake.places(r)
        fake.after_t0(self.where, monkeypatch.setattr)
        self.cfg = fake.config(self.where)
        os.makedirs(self.cfg.logs, exist_ok=True)                 # on the computer it is there always
        self.sql("DROP TABLE unit_state", "CREATE TABLE unit_state(source_id TEXT, unit_id TEXT, last_success_utc TEXT)",
                 f"INSERT INTO unit_state VALUES ('ecb', 'u1', '{OK_UTC}')")
        self.p = r.service()
        r.wait("UP")

    def sql(self, *stmts):
        with catalog_path.writer_lock(), contextlib.closing(catalog_path.connect(write=True)) as c:
            for s in stmts:
                c.execute(s)
            c.commit()

    def add(self, *ids):
        for i in ids:
            self.sql(f"INSERT INTO series VALUES ('{i}', '{i.split(':')[0]}', 't {i}', 'g', 'pd')")

    def tick(self, now=NOW, **kw):
        code = ns.tick(self.cfg, now, **kw)
        return code, self.rec()

    def rec(self):
        return ns.read_json(self.cfg.file(".last.json"))

    def killed(self, point):
        r = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "tests", "_fake_nightly.py"),
                            json.dumps(self.where), point], capture_output=True, text=True, timeout=180)
        assert r.returncode == 9, r.stdout + r.stderr
        rec = self.rec()
        assert rec["night"] == DAY and rec["done"] is False and rec["ended"] is None, "the start is on record, no end"
        return rec

    def active(self):
        return json.load(open(self.cfg.state))["active"]

    def gens(self):
        return sorted(d for d in os.listdir(self.r.work) if d.startswith("gen-"))

    def held(self):
        return os.path.exists(self.cfg.file(".HOLD"))

    def serves(self, name):
        rec = _until(lambda: swap.load_instances(self.r.work).get(name))
        _until(lambda: self.r.status().get("active") == name and self.r.status()["state"] == "UP")
        status, headers, _ = self.r.ask("/v1/sources")
        assert status == 200 and headers["x-econ-instance"] == rec["instance"]


@pytest.fixture
def night(tmp_path, monkeypatch):
    r = Rig(tmp_path)
    try:
        yield Night(r, monkeypatch)
    finally:
        r.close()


def test_a_good_night_shows_the_new_series(night):
    night.add("ecb:new1", "noaa:new2")
    code, rec = night.tick()
    assert code == 0 and night.active() == "green" and not night.held()
    assert rec["night"] == DAY and rec["done"] is True and rec["exit"] == 0 and rec["new_series"] == 2
    assert rec["hold"] is False and rec["red"] is False and rec["small_losses"] == []
    assert rec["last_good_utc"] == rec["ended"]
    assert rec["series"] == 7 and rec["generation"].startswith("gen-green-")
    line = json.loads(open(night.cfg.file("_receipts.jsonl")).read())
    assert "package_commit" in line and line["asked"] == 2 and line["red"] == [] and line["copied_utc"] and line["lock_s"] >= 0
    assert swap.load_instances(night.r.work)["green"]["copied_utc"] == line["copied_utc"], "the mail reads the age there"
    assert open(night.cfg.file(".last.json")).read().isascii()
    before = night.gens()
    assert night.tick() == (0, rec) and night.gens() == before, "one swap for a night"
    # the next night has nothing new: it says so, and the time of the copied state is what users see
    code, rec = night.tick(at("2031-01-17T08:10:00Z"))
    assert code == 0 and rec["new_series"] == 0 and rec["night"] == "2031-01-16" and rec["reason"] == "0 new series"


@pytest.mark.parametrize("point", ["copy", "asked", "recorded"])
def test_killed_before_the_flip_the_next_start_repairs_and_the_night_still_gets_its_swap(night, point):
    night.add("ecb:new1")
    before = night.gens()
    night.killed(point)
    assert night.active() == "blue" and len(night.gens()) == 3, "an unfinished generation is there"
    assert os.path.exists(os.path.join(night.r.work, "service_request.json")) is (point != "copy")
    code, rec = night.tick()                             # the next start: repair only
    assert code == 0 and rec["ended"] and rec["exit"] is None and rec["done"] is False and not night.held()
    assert night.gens() == before and not os.path.exists(os.path.join(night.r.work, "service_request.json"))
    recs = swap.load_instances(night.r.work)
    assert recs["green"]["instance"] == "id-green" and recs["blue"]["state"] == "active", "the older record is back"
    assert not swap.port_held(night.r.ports["green"])
    night.serves("blue")
    code, rec = night.tick()                             # and then the second try
    assert code == 0 and rec["exit"] == 0 and rec["tries"] == {"night": 2} and night.active() == "green"


@pytest.mark.parametrize("point", ["flipped", "after"])
def test_killed_after_the_flip_the_generation_that_serves_is_never_touched(night, point):
    night.add("ecb:new1")
    night.killed(point)
    recs = swap.load_instances(night.r.work)
    serving = recs["green"]["gen"]
    assert night.active() == "green" and recs["green"]["state"] == ("starting" if point == "flipped" else "active")
    code, rec = night.tick()
    assert code == 0 and rec["done"] is True and rec["exit"] == 0 and rec["new_series"] == 1 and not night.held()
    recs = swap.load_instances(night.r.work)
    assert recs["green"]["state"] == "active" and "previous" not in recs["green"] and recs["blue"]["state"] == "stopped"
    assert os.path.isdir(serving) and os.path.isdir(recs["blue"]["gen"]), "both copies are there"
    night.serves("green")


def test_in_doubt_nothing_is_deleted(night, monkeypatch):
    night.killed("recorded")
    before = night.gens()
    monkeypatch.setattr(swap, "router_status", lambda url: {"active": "green", "inflight": {}})
    code, rec = night.tick()
    assert code == 1 and night.held() and rec["red"] and rec["hold"] and "in doubt" in rec["reason"]
    assert night.gens() == before and os.path.exists(os.path.join(night.r.work, "service_request.json"))


def test_a_router_that_does_not_answer_after_a_kill_is_a_hold(night):
    night.killed("flipped")
    before = night.gens()
    _kill_tree(night.p.pid)
    night.p.wait()
    night.cfg.origin_wait_s = 1.0
    code, rec = night.tick()
    assert code == 1 and night.held() and night.gens() == before and rec["done"] is True
    assert swap.load_instances(night.r.work)["green"]["state"] == "starting", "not even the record was changed"


def test_an_origin_that_is_down_costs_no_try(night):
    _kill_tree(night.p.pid)
    night.p.wait()
    night.cfg.origin_wait_s = 1.0
    code, rec = night.tick()
    assert code == 0 and "tries" not in rec and "the origin is not up" in rec["reason"] and not night.held()


def test_lost_rows_stop_the_flip_and_the_next_swap(night):
    night.sql("DELETE FROM series WHERE series_id='ecb:y'")
    before = night.gens()
    code, rec = night.tick()
    assert code == 1 and rec["exit"] == 2 and rec["red"] and rec["hold"] and rec["red_for"] == "rows"
    assert "ecb lost 1 of 2" in rec["reason"] and night.active() == "blue" and night.gens() == before
    for later in ("2031-01-16T08:40:00Z", "2031-01-16T20:00:00Z", "2031-01-17T08:10:00Z"):
        assert night.tick(at(later))[0] == 5, "no second swap before a person has looked"
    assert night.gens() == before and night.tick(by_hand=True)[0] == 5
    os.remove(night.cfg.file(".HOLD"))
    code, rec = night.tick(by_hand=True, accept={"ecb": 1})
    assert code == 0 and rec["small_losses"] == [{"source": "ecb", "lost": 1}] and rec["red"] is rec["hold"] is False


@pytest.mark.parametrize("blocked_in", ["package", "nowhere"])
def test_a_source_that_only_the_package_blocks_is_not_named(night, blocked_in):
    old = os.path.join(night.r.tmp, "older_checkout")
    shutil.copytree(night.r.worker, old)
    os.remove(os.path.join(old, ".dev.vars"))
    if blocked_in == "package":
        path = os.path.join(night.r.worker, "src", "denylist.ts")
        src = open(path, encoding="utf-8").read()
        assert src.count("new Set([\n") == 1
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(src.replace("new Set([\n", 'new Set([\n  "ecb",\n'))
    night.cfg.worker_dir = old
    night.sql("DELETE FROM series WHERE series_id='ecb:y'")
    code, rec = night.tick()
    assert code == 1 and rec["red_for"] == "rows" and night.active() == "blue"
    texts = [rec["reason"], open(night.cfg.file(".HOLD")).read()]
    texts += [open(os.path.join(night.cfg.logs, f)).read() for f in os.listdir(night.cfg.logs) if f.endswith(".log")]
    named = ["ecb lost" in t for t in texts]
    assert len(texts) == 3 and all(named) is (blocked_in == "nowhere") and any(named) is (blocked_in == "nowhere")
    assert ("a withheld source differs" in rec["reason"]) is (blocked_in == "package")


STRANGE = [b'{"utc": "2031-01-16T05:20:00+00:00", "kind": "pinned", "note": "caf\xe9"}\n', b"\xff\xfe\x00\n",
           b'["a list"]\n', b'{"utc": "0001-01-01T00:00:00+00:00", "kind": "nightly"}\n']


@pytest.mark.parametrize("strange", STRANGE)
@pytest.mark.parametrize("where", ["before", "after"])
def test_a_strange_line_in_the_log_of_the_backup_does_not_stop_a_swap(cfg, strange, where):
    good = b'{"utc": "2031-01-16T05:31:00+00:00", "kind": "nightly", "result": "OK"}\n'
    with open(cfg.backup_log, "wb") as fh:
        fh.write(strange)
    assert ns.due(cfg, {}, at("2031-01-16T05:35:00Z")) is None, "a strange line is not the word of the backup"
    assert ns.due(cfg, {}, at("2031-01-16T08:00:00Z")) == ("2031-01-15", "night"), "02:00 in any case"
    with open(cfg.backup_log, "wb") as fh:
        fh.write(strange + good if where == "before" else good + strange)
    assert ns.due(cfg, {}, at("2031-01-16T05:35:00Z")) == ("2031-01-15", "night")


def test_a_whole_swap_with_a_strange_byte_in_the_log_of_the_backup(night):
    with open(night.cfg.backup_log, "wb") as fh:
        fh.write(STRANGE[0])
    code, rec = night.tick()
    assert code == 0 and rec["done"] is True and rec["exit"] == 0 and night.active() == "green"


def test_a_secret_file_that_is_not_utf_8_is_red_at_once(night, monkeypatch):
    with open(os.path.join(night.r.worker, ".dev.vars"), "wb") as fh:
        fh.write(b"ORIGIN_SECRET=\xff\xfe\n")
    before = night.gens()
    monkeypatch.setattr(ns.time, "sleep", lambda s: pytest.fail("it waited"))
    code, rec = night.tick()
    monkeypatch.undo()
    assert code == 1 and rec["red_for"] == "secret" and "UnicodeDecodeError" in rec["reason"]
    assert "tries" not in rec and night.gens() == before and not night.held()


@pytest.mark.parametrize("status", [401, 403])
def test_a_wrong_secret_is_red_at_once_with_its_reason(night, monkeypatch, status):
    before, real = night.gens(), swap._get
    monkeypatch.setattr(swap, "_get", lambda *a, **k: (status, {}, b"{}"))
    monkeypatch.setattr(ns.time, "sleep", lambda s: pytest.fail("it waited"))
    code, rec = night.tick()
    monkeypatch.undo()
    assert code == 1 and rec["red"] and rec["red_for"] == "secret" and f"answers {status} to the secret" in rec["reason"]
    assert "tries" not in rec and not night.held() and night.gens() == before
    fake.after_t0(night.where, monkeypatch.setattr)
    assert swap._get is real
    code, rec = night.tick()                             # repaired: the same night still gets its swap
    assert code == 0 and rec["exit"] == 0 and rec["red"] is False


def test_no_secret_file_is_red_and_a_killed_swap_stays_to_be_repaired(night):
    night.killed("recorded")
    os.rename(os.path.join(night.r.worker, ".dev.vars"), os.path.join(night.r.tmp, "away"))
    before = night.gens()
    code, rec = night.tick()
    assert code == 1 and rec["red_for"] == "secret" and "gives no secret" in rec["reason"] and not rec["ended"]
    assert night.gens() == before and not night.held() and "SECRET=" not in json.dumps(rec)


def test_starts_that_cannot_begin_keep_one_log(night):
    _kill_tree(night.p.pid)
    night.p.wait()
    night.cfg.origin_wait_s = 0.1
    for _ in range(3):
        night.tick()
    assert [f for f in os.listdir(night.cfg.logs) if f.endswith(".log")] == ["catalogue_swap_waiting.log"]


@pytest.mark.parametrize("path,answers,red", [
    (".csv", [503, None], ""), (".csv", [TimeoutError(), None], ""), ("/v1/sources", [502, 503, None], ""),
    ("/v1/withheld", [503, None], ""), (".metadata.json", [503, 503, 503], "answers 503 for its metadata"),
    (".metadata.json", [404], "answers 404 for its metadata")])
def test_after_the_flip_one_slow_answer_is_asked_again(night, monkeypatch, path, answers, red):
    night.add("ecb:new1")
    left, real = list(answers), osv.get

    def get(port, p, *a, **k):
        if port == night.r.ports["router"] and p.endswith(path) and left:
            a_ = left.pop(0)
            if isinstance(a_, Exception):
                raise a_
            if a_:
                return a_, {}, b"{}"
        return real(port, p, *a, **k)
    monkeypatch.setattr(osv, "get", get)
    code, rec = night.tick()
    assert left == [] and night.active() == "green" and rec["exit"] == 0
    assert code == int(bool(red)) and night.held() is bool(red) and red in rec["reason"]


def test_a_withheld_id_that_answers_stops_the_flip(night):
    open(os.path.join(night.r.work, "next_mode"), "w").write("leak")
    code, rec = night.tick()
    assert code == 1 and rec["red_for"] == "withheld" and night.held() and night.active() == "blue"
    everything = rec["reason"] + open(night.cfg.file(".HOLD")).read()
    assert "ecb" not in everything and "noaa" not in everything, "the id is not printed"


@pytest.mark.parametrize("mode,add,why", [("newempty", ["ecb:new1"], "ecb: the CSV of a new series holds no value"),
                                          ("stale", [], "/v1/last-updates gives 2020-01-01")])
def test_a_red_check_after_the_flip_is_an_alarm_and_a_hold(night, mode, add, why):
    night.add(*add)
    open(os.path.join(night.r.work, "next_mode"), "w").write(mode)
    before = swap.load_instances(night.r.work)["blue"]["gen"]
    code, rec = night.tick()
    assert code == 1 and rec["exit"] == 0 and rec["red"] and rec["hold"] and why in rec["reason"]
    assert night.active() == "green" and "last_good_utc" not in rec, "there is no flip back"
    assert night.tick(at("2031-01-17T08:10:00Z"))[0] == 5 and os.path.isdir(before), "the way back is still there"


def test_a_held_lock_is_a_refusal_then_red_then_the_day(night):
    night.cfg.swap_args["lock_wait"] = 0
    stop = threading.Event()
    ready = threading.Event()

    def hold():                                          # another handle, as another process has it
        with swap.swap_lock(os.path.dirname(catalog_path.LOCK_PATH), catalog_path.LOCK_PATH):
            ready.set()
            stop.wait(120)
    t = threading.Thread(target=hold)
    t.start()
    ready.wait(20)
    try:
        real, naps = time.sleep, []

        def sleep(s):
            naps.append(s)
            real(min(s, 0.05))
        swap.time.sleep = sleep
        try:
            first, second = night.tick(), night.tick()
        finally:
            swap.time.sleep = real
        assert first[0] == 0 and first[1]["exit"] == 2 and "stayed held" in first[1]["reason"] and not first[1]["done"]
        assert second[0] == 1 and second[1]["red"] and second[1]["done"] is False and not night.held()
        assert night.active() == "blue" and night.tick(at("2031-01-16T08:50:00Z"))[1]["tries"] == {"night": 2}
        assert not os.path.exists(catalog_path.LOCK_PATH + ".want")
    finally:
        stop.set()
        t.join()
    code, rec = night.tick(at("2031-01-16T20:00:00Z"))   # the missed night, by day
    assert code == 0 and rec["done"] and rec["exit"] == 0 and rec["red"] is False and rec["night"] == DAY
    assert rec["tries"] == {"night": 2, "day": 1}


def test_a_full_disk_leaves_the_old_copy(night, monkeypatch):
    before = night.gens()
    real = swap.build_copies

    def full(catalogue, out, **kw):
        os.makedirs(out)
        open(os.path.join(out, "primary.sqlite"), "wb").write(b"half")
        raise OSError(28, "No space left on device")
    monkeypatch.setattr(swap, "build_copies", full)
    code, rec = night.tick()
    assert code == 0 and rec["exit"] == 2 and "No space left" in rec["reason"] and not night.held()
    assert night.gens() == before and night.active() == "blue"
    monkeypatch.setattr(swap, "build_copies", real)
    monkeypatch.setattr(swap.shutil, "disk_usage", lambda p: type("U", (), {"free": 1 << 30}))
    night.cfg.swap_args["space_check"] = True
    code, rec = night.tick()
    assert code == 1 and rec["exit"] == 2 and "GB free" in rec["reason"] and rec["red_for"] == "tries"
    night.serves("blue")


def test_no_record_no_swap(night, monkeypatch):
    """The disk of the record is full: the swap does not start, because nobody could see how it ended."""
    before = night.gens()
    monkeypatch.setattr(ns, "write_record", lambda *a: (_ for _ in ()).throw(OSError(28, "No space left")))
    with pytest.raises(OSError):
        ns.tick(night.cfg, NOW)
    assert night.gens() == before and night.active() == "blue" and night.held()


def test_an_old_package_is_red_at_once_and_does_not_hold(night, monkeypatch):
    monkeypatch.setattr(swap, "package_covers", lambda *a: (_ for _ in ()).throw(swap.PackageLacksIds("lacks 3 id(s)")))
    code, rec = night.tick()
    assert code == 1 and rec["red_for"] == "package" and rec["done"] and not night.held() and "3" not in rec["reason"]


def test_an_older_instance_that_stays_is_red_from_seven_o_clock(cfg, monkeypatch):
    with open(cfg.state, "w") as fh:
        json.dump({"active": "green", "targets": {"blue": "http://127.0.0.1:1", "green": "http://127.0.0.1:2"}}, fh)
    held = [True]
    monkeypatch.setattr(swap, "port_held", lambda port: held[0])
    rec = {"night": DAY, "done": True, "exit": 3, "old_left": "blue", "red": False}
    assert ns.old_instance(cfg, rec, at("2031-01-16T12:59:00Z")) is False and not rec["red"]
    assert ns.old_instance(cfg, rec, at("2031-01-16T13:00:00Z")) and rec["red"] and rec["red_for"] == "old"
    held[0] = False
    assert ns.old_instance(cfg, rec, at("2031-01-16T13:05:00Z")) and not rec["red"] and rec["old_left"] is None
    rec.update(old_left="green")                         # a person flipped back to it: it answers by right
    held[0] = True
    assert ns.old_instance(cfg, rec, at("2031-01-16T13:05:00Z")) and rec["old_left"] is None and not rec["red"]


def test_a_stop_file_stops_it_and_a_second_copy_leaves(night):
    open(night.cfg.file(".STOP"), "w").close()
    assert night.tick()[0] == 5 and night.rec() == {}
    os.remove(night.cfg.file(".STOP"))
    with swap.swap_lock(night.cfg.logs, night.cfg.file(".lock")):
        assert night.tick() == (0, {})
    with swap.swap_lock(night.r.work):                   # a person's swap runs: no try is counted
        assert night.tick() == (0, {})


def test_a_record_that_cannot_be_read_is_not_a_night_without_a_swap(night):
    with open(night.cfg.file(".last.json"), "w") as fh:
        fh.write('{"night": "2031-')
    before = night.gens()
    assert ns.tick(night.cfg, NOW) == 5 and night.held() and night.gens() == before and night.active() == "blue"


def test_a_swap_by_hand_answers_for_the_night(night):
    recs = swap.load_instances(night.r.work)
    recs["blue"]["copied_utc"] = "20310116T160000Z"
    swap.save_instances(night.r.work, recs)
    code, rec = night.tick(at("2031-01-16T20:00:00Z"))
    assert code == 0 and rec["night"] == DAY and rec["done"] is True and night.active() == "blue"
    assert rec["last_good_utc"] == "2031-01-16T16:00:00Z" and rec["by_hand"] is True, "the mail reads the age there"


def test_the_settings_are_not_in_the_code(cfg, monkeypatch):
    assert ns.Cfg().backup_log == ""
    monkeypatch.setattr(ns.Cfg, "file", lambda self, tail, logs=cfg.logs: os.path.join(logs, "catalogue_swap" + tail))
    assert ns.live().backup_log == ""                    # no file: the swap starts at 02:00
    with open(cfg.file(".settings.json"), "w") as fh:
        json.dump({"backup_log": cfg.backup_log}, fh)
    assert ns.live().backup_log == cfg.backup_log


def test_ids_of_a_source_that_is_not_served_are_not_asked_counted_or_named(night, monkeypatch):
    night.add("ecb:new1", "noaa_direct:new2")
    asked = []
    real = osv.get

    def get(port, path, *a, **k):
        asked.append(path)
        status, headers, body = real(port, path, *a, **k)
        if path == "/v1/sources" and port == night.r.ports["router"]:
            d = json.loads(body)
            body = json.dumps({"sources": [s for s in d["sources"] if s["source"] != "noaa_direct"]}).encode()
        return status, headers, body
    monkeypatch.setattr(osv, "get", get)
    code, rec = night.tick()
    assert code == 0 and rec["new_series"] == 1 and any("ecb:new1" in p for p in asked)
    assert not any("noaa_direct" in p for p in asked)
    logs = "".join(open(os.path.join(night.cfg.logs, f)).read() for f in os.listdir(night.cfg.logs))
    assert "noaa_direct" not in logs


@pytest.mark.parametrize("answers,red", [([404, 200], False), ([404, 404, 404], True)])
def test_the_public_address(night, monkeypatch, answers, red):
    night.add("ecb:new1")
    night.cfg.public = "https://public.test"
    urls = []
    monkeypatch.setattr(ns, "public_status", lambda url: urls.append(url) or answers[len(urls) - 1])
    code, rec = night.tick()
    assert urls[0] == "https://public.test/v1/series/ecb:new1.metadata.json" and rec["red"] is red and code == int(red)


def test_no_connection_to_the_public_address_is_a_note(night, monkeypatch):
    night.add("ecb:new1")
    night.cfg.public = "https://public.test"
    monkeypatch.setattr(ns, "public_status", lambda url: (_ for _ in ()).throw(OSError("no network")))
    code, rec = night.tick()
    assert code == 0 and "not reached" in rec["reason"]


# ---- the starter and the gate -------------------------------------------------------------------------------
PS1 = os.path.join(ROOT, "tools", "selfhost", "run_catalogue_swap.ps1")


def test_the_starter_is_ascii():
    assert open(PS1, "rb").read().isascii(), "PS 5.1 reads a .ps1 without a BOM as ANSI"


def test_the_starter_lets_python_see_the_packages_of_the_user():
    """PyYAML is there on the workstation, and the build of the copies stops without it."""
    with open(PS1, encoding="ascii") as fh:
        (start,) = [ln for ln in fh if "'--if-due'" in ln]
    assert "'-B'" in start and not {"'-I'", "'-s'"} & set(start.replace("(", " ").replace(",", " ").split())


@pytest.mark.skipif(not POWERSHELL, reason="Windows PowerShell only")
def test_the_starter(tmp_path):
    root = tmp_path / "root"
    (root / "tools" / "selfhost").mkdir(parents=True)
    shutil.copy(PS1, root / "tools" / "selfhost")
    job = root / "a job.py"
    job.write_text("import sys, time\nif sys.flags.isolated or sys.flags.no_user_site: raise SystemExit(9)\n"
                   "print(sys.argv[1:])\nif 'x' in open(__file__ + '.do').read(): time.sleep(60)\n"
                   "raise SystemExit(int(open(__file__ + '.do').read()))\n")
    do, flag = root / "a job.py.do", tmp_path / "flag"

    def run(*args):
        r = subprocess.run([POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                            str(root / "tools" / "selfhost" / "run_catalogue_swap.ps1"), *args, "-Python", sys.executable,
                            "-FlagPath", str(flag), "-Script", str(job)], capture_output=True, text=True, timeout=120)
        return r.returncode
    do.write_text("5")
    assert run("-IfDue") == 0 and not (root / "logs").exists(), "before T0 it starts nothing"
    flag.write_text("")
    assert run() == 2
    assert run("-IfDue") == 5 and os.listdir(root / "logs") == []
    do.write_text("x")
    assert run("-IfDue", "-LimitMin", "0.05") == 96
    assert "ended after 0.05 min" in (root / "logs" / "catalogue_swap.stderr.log").read_text()


def _gate_root(tmp_path):
    for rel in ("tools/selfhost/run_catalogue_swap.ps1", "tools/selfhost/nightly_swap.py",
                "tools/machine/RELAUNCH_GUARD.ps1.post-t0-copy"):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(os.path.join(ROOT, *rel.split("/")), tmp_path / rel)
    for rel, word in t0_ready.SWAP_READERS.items():
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text(f"x = {word}\n")
    return tmp_path


def test_the_gate_for_t0(tmp_path):
    root = _gate_root(tmp_path)
    ok, why = t0_ready.post_t0_swap(str(root))
    assert ok, why
    assert ("post-t0-swap", t0_ready.post_t0_swap) in t0_ready.CHECKS


@pytest.mark.parametrize("rel,old,new", [
    ("tools/machine/RELAUNCH_GUARD.ps1.post-t0-copy", "$swapRunner,'-IfDue'", "$swapRunner"),
    ("tools/machine/RELAUNCH_GUARD.ps1.post-t0-copy", "$swapRunner = ", "# $swapRunner = "),
    ("tools/selfhost/run_catalogue_swap.ps1", "'--if-due'", "'--status'"),
    ("tools/selfhost/nightly_swap.py", "service=True,", "service=False,"),
    ("tools/selfhost/nightly_swap.py", "catalogue=catalog_path.catalog_path()", "catalogue=OTHER"),
    ("tools/guard_heartbeat.py", "x = ", "# "),
    ("updater/desktop_passes.py", "catalogue_swap", "catalogue"),
    ("api/worker/src/guardHeartbeat.ts", "catalogue_swap_ok", "catalogue_swap")])
def test_the_gate_for_t0_can_fail(tmp_path, rel, old, new):
    root = _gate_root(tmp_path)
    text = (root / rel).read_text(encoding="utf-8-sig")
    assert old in text
    (root / rel).write_text(text.replace(old, new), encoding="utf-8")
    assert t0_ready.post_t0_swap(str(root))[0] is False


def test_the_receipt_of_s13(tmp_path):
    guard = os.path.join(ROOT, "tools", "machine", "RELAUNCH_GUARD.ps1.post-t0-copy")
    assert t0_ready.post_t0_swap_runner(guard, places={"a": ROOT})[0] is True
    assert t0_ready.post_t0_swap_runner(guard, places={"a": str(tmp_path / "absent")}) == (False, "a is not there")
    with open(guard, encoding="utf-8-sig") as fh:
        text = fh.read()
    without = tmp_path / "guard.ps1"
    without.write_text(text.replace("$swapRunner,'-IfDue'", "$swapRunner"), encoding="utf-8")
    assert without.read_text(encoding="utf-8") != text
    assert t0_ready.post_t0_swap_runner(str(without), places={"a": ROOT})[0] is False


def test_the_receipt_of_s13_prints_no_private_path(cfg, tmp_path, monkeypatch, capsys):
    """The whole output of t0_ready --s13, with planted paths in the setting and in the status of the service."""
    guard = os.path.join(ROOT, "tools", "machine", "RELAUNCH_GUARD.ps1.post-t0-copy")
    monkeypatch.setattr(t0_ready, "S13_CHECKS", [("swap-runner", lambda: t0_ready.post_t0_swap_runner(guard))])
    cfg.backup_log, cfg.worker_dir = str(tmp_path / "planted-backup" / "the.log"), str(tmp_path / "worker")
    monkeypatch.setattr(ns, "live", lambda: cfg)
    package = tmp_path / "planted-package"
    with open(os.path.join(cfg.work, swap.SERVICE_STATUS), "w") as fh:
        json.dump({"code": str(package)}, fh)

    def receipt():
        code = t0_ready.main(["--s13"])
        text = "".join(capsys.readouterr())
        assert "planted" not in text and str(tmp_path) not in text and "the.log" not in text
        return code, text
    code, text = receipt()
    assert code == 1 and 'the file that the setting "backup_log"' in text and "secret file" in text
    (tmp_path / "planted-backup").mkdir()
    for path in (cfg.backup_log, cfg.state):
        open(path, "w").close()
    (package / "api" / "worker").mkdir(parents=True)
    (package / "api" / "worker" / ".dev.vars").touch()
    (tmp_path / "worker" / "node_modules").mkdir(parents=True)
    assert receipt()[0] == 0, "with all places there it passes: the check looked at them"
    cfg.backup_log = ""
    code, text = receipt()
    assert code == 1 and 'the setting "backup_log" in logs/catalogue_swap.settings.json is not there' in text


def test_a_failed_swap_names_no_private_folder(night, monkeypatch):
    planted = os.path.join(night.r.tmp, "planted-package")

    def fail(**_k):
        open(os.path.join(planted, "api", ".dev.vars"))
    monkeypatch.setattr(swap, "swap", fail)
    code, rec = night.tick()
    assert code == 0 and rec["exit"] == 2 and "FileNotFoundError" in rec["reason"] and ".dev.vars" in rec["reason"]
    texts = [json.dumps(rec)] + [open(os.path.join(night.cfg.logs, f)).read() for f in os.listdir(night.cfg.logs)]
    assert len(texts) >= 3 and not any("planted" in t for t in texts)
    with pytest.raises(swap.SwapRefused) as e:
        swap.package_covers({"code": planted}, night.r.worker)
    assert "of the installed package is not readable" in str(e.value) and "planted" not in str(e.value)
