"""After T0: one catalogue swap for each night, so that users see the new series, dates and counts.

    python tools/selfhost/nightly_swap.py --if-due                    what the starter calls, every few minutes
    python tools/selfhost/nightly_swap.py --now [--accept-loss bea=1200]    by a person, after a look at the reason
    python tools/selfhost/nightly_swap.py --status

The swap itself is swap.py with service=True, in this process. This program decides WHEN, repairs what a killed swap left,
checks the new data after the flip, and keeps the record. It does not care who starts it: --if-due ends at once, and
writes nothing, when nothing is to do.

WHEN. A NIGHT is the Chicago day on which the big pass started. From 23:30: as soon as the backup of this night wrote its
line, good or not. From 02:00 without that line too. Last start 05:00, at most two tries. A night without a swap is done
by day, one try: after the small pass of the day, or from 14:00, until 21:00; not when a newer copy is shown already.
Nothing before T0, and nothing while logs/catalogue_swap.STOP or logs/catalogue_swap.HOLD is there.

HOLD. A second swap deletes the older good generation. So after a red check, or an end that is not understood, this program
writes logs/catalogue_swap.HOLD with the reason and starts nothing until a PERSON has removed it.

REPAIR of a killed swap, before each start and only when swap.lock is free. The ROUTER decides which generation serves, not
the word in instances.json: swap.py flips first and writes "active" after it. The generation that serves is never
touched. When the state file, the router and the record do not agree, nothing is deleted: HOLD.

AFTER THE FLIP, an alarm only: for each served source with new series (20 at most) one new id must give its metadata and a
CSV with a value through the router, and one of them its metadata at the public address. Without new series /v1/last-updates
must show the newest time of the copy. Red = HOLD; there is no flip back.

RECORD: logs/catalogue_swap.last.json (night, done, exit, last_good_utc, by_hand, new_series, small_losses, hold, red,
reason, ...). After a swap by hand with swap.py, last_good_utc is the time of that copy and by_hand is true.
RECEIPT: one line for each swap in logs/catalogue_swap_receipts.jsonl. LOG: logs/catalogue_swap_<UTC>.log; a start that
could not begin leaves its reason in logs/catalogue_swap_waiting.log.
SETTINGS: logs/catalogue_swap.settings.json, made by a person: {"backup_log": "<the file with one line for each backup>"}.
Without it the swap does not wait for the backup and starts at 02:00.
The exit number of a swap: 0 flipped; 3 flipped, the old instance was not stopped yet (looked at again, red from 07:00);
2 refused or failed before the flip. No text of this program holds a withheld id or the name of a source that is not served,
or a private folder: that of the backup's log or of the installed package.
"""
from __future__ import annotations

import argparse
import contextlib
import dataclasses
import datetime as dt
import http.client
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
sys.path[:0] = [HERE, REPO]

from core import cutover  # noqa: E402

MIN = 60
NIGHT_FROM, NIGHT_ANYWAY, NIGHT_LAST = 23 * MIN + 30, 2 * MIN, 5 * MIN      # minutes of the Chicago day
OLD_GONE_BY, DAY_ANYWAY, DAY_LAST = 7 * MIN, 14 * MIN, 21 * MIN
TRIES = {"night": 2, "day": 1}
RETRY_AFTER_MIN = 15
MOST_SOURCES = 20


@dataclasses.dataclass
class Cfg:
    """The places. No environment overrides them (as in core/cutover.py); tests make their own Cfg. The secret is read
    from the package that the status of the origin service names."""
    logs: str = os.path.join(REPO, "logs")
    work: str = r"F:\econ_origin\work"
    state: str = r"F:\econ_origin\router_state.json"
    router: str = "http://127.0.0.1:8787"
    worker_dir: str = os.path.join(REPO, "api", "worker")
    backup_log: str = ""                                     # logs/catalogue_swap.settings.json; live()
    public: str = "https://econdl-api.elkassabgi.workers.dev"
    origin_wait_s: float = 600.0
    port_wait_s: float = 180.0
    again_s: float = 20.0
    swap_args: dict = dataclasses.field(default_factory=dict)

    def file(self, tail: str) -> str:
        return os.path.join(self.logs, "catalogue_swap" + tail)


def live() -> Cfg:
    """The places of this computer, with the settings that are not in git."""
    cfg = Cfg()
    cfg.backup_log = str(read_json(cfg.file(".settings.json")).get("backup_log") or "")
    return cfg


class WrongSecret(RuntimeError):
    """The origin refuses our secret, or there is none. Waiting does not help: red at once, no try is counted."""


class Doubt(RuntimeError):
    """It is not sure which generation serves: nothing may be deleted, a person must look."""


class NotNow(RuntimeError):
    """The origin is not ready. No try is counted; the next start asks again."""


class OriginDown(NotNow):
    """It does not answer. With something of a killed swap on the disk this is a doubt."""


# ---- time ---------------------------------------------------------------------------------------------------
def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def iso(t: dt.datetime) -> str:
    return t.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse(v) -> dt.datetime | None:
    """A time of a record or of swap.py (20261223T010203Z), or None."""
    for form in ("%Y-%m-%dT%H:%M:%SZ", "%Y%m%dT%H%M%SZ"):
        with contextlib.suppress(ValueError, TypeError):
            return dt.datetime.strptime(v, form).replace(tzinfo=dt.timezone.utc)
    with contextlib.suppress(ValueError, TypeError):
        t = dt.datetime.fromisoformat(v)
        return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)
    return None


def chicago(t: dt.datetime) -> dt.datetime:
    """The wall clock of Chicago, without a zone. Counted here: Python on Windows has no time zone data of its own.
    Daylight time: from the second Sunday of March, 08:00 UTC, to the first Sunday of November, 07:00 UTC."""
    t = t.astimezone(dt.timezone.utc).replace(tzinfo=None)

    def sunday(month: int, nth: int) -> dt.datetime:
        first = dt.datetime(t.year, month, 1)
        return first + dt.timedelta(days=(6 - first.weekday()) % 7 + 7 * (nth - 1))
    summer = sunday(3, 2) + dt.timedelta(hours=8) <= t < sunday(11, 1) + dt.timedelta(hours=7)
    return t - dt.timedelta(hours=5 if summer else 6)


def night_of(local: dt.datetime) -> tuple[str, str]:
    """(the night that is due at this wall clock, "night" or "day")."""
    minute = local.hour * MIN + local.minute
    day = local.date() if minute >= NIGHT_FROM else local.date() - dt.timedelta(days=1)
    return day.isoformat(), "night" if minute >= NIGHT_FROM or minute <= NIGHT_LAST else "day"


def night_start(night: str) -> dt.datetime:
    """The wall clock at which this night begins. A backup or a copy after it belongs to the night."""
    return dt.datetime.fromisoformat(night) + dt.timedelta(minutes=NIGHT_FROM)


# ---- files --------------------------------------------------------------------------------------------------
def read_json(path: str) -> dict:
    try:
        with open(path, encoding="utf-8-sig") as fh:
            d = json.load(fh)
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}


def read_record(cfg: Cfg) -> dict:
    """The record; {} when there is none yet. Raises when it is there and cannot be read: that is not "no swap yet"."""
    for attempt in range(20):
        try:
            with open(cfg.file(".last.json"), encoding="utf-8-sig") as fh:
                return dict(json.load(fh))
        except FileNotFoundError:
            return {}
        except (OSError, ValueError, TypeError):
            if attempt == 19:
                raise
            time.sleep(0.05)
    raise AssertionError("not reached")


def active_name(cfg: Cfg) -> str | None:
    """The target that the router's state file names. A read can meet the moment in which the file is replaced."""
    for _ in range(20):
        name = read_json(cfg.state).get("active")
        if name:
            return name
        time.sleep(0.05)
    return None


def write_record(cfg: Cfg, rec: dict) -> None:
    import swap
    os.makedirs(cfg.logs, exist_ok=True)
    swap._write_json(cfg.file(".last.json"), rec)              # ASCII, a temporary file, then a move


def backup_answered(cfg: Cfg, night: str) -> bool:
    """The nightly backup of this night wrote its line: OK, SKIPPED or FAILED. A bad backup does not stop the swap.
    Another program writes this log: a strange byte or line in it never stops a start, it only does not count."""
    try:
        with open(cfg.backup_log, encoding="utf-8", errors="replace") as fh:
            lines = fh.readlines()[-50:]
    except (OSError, ValueError):                             # ValueError: a name that no file can have
        return False
    for ln in lines:
        with contextlib.suppress(ValueError, AttributeError, OverflowError):
            d = json.loads(ln)
            at = parse(d.get("utc"))
            # 30 minutes early: the big pass can end before its limit, and the backup follows it
            if d.get("kind") == "nightly" and at and chicago(at) >= night_start(night) - dt.timedelta(minutes=30):
                return True
    return False


def due(cfg: Cfg, rec: dict, now: dt.datetime) -> tuple[str, str] | None:
    """(night, "night" or "day") when a swap must start now, else None."""
    local = chicago(now)
    night, phase = night_of(local)
    minute = local.hour * MIN + local.minute
    same = rec.get("night") == night
    if same and rec.get("done"):
        return None
    if same and (rec.get("tries") or {}).get(phase, 0) >= TRIES[phase]:
        return None
    ended = parse(rec.get("ended"))
    if same and ended and dt.timedelta(0) <= now - ended < dt.timedelta(minutes=RETRY_AFTER_MIN):
        return None
    if phase == "night":
        go = NIGHT_ANYWAY <= minute <= NIGHT_LAST or backup_answered(cfg, night)
    else:
        small = read_json(os.path.join(cfg.logs, "desktop_pass_small.last.json"))
        finished = small.get("day") == local.date().isoformat() and small.get("done") is True
        go = minute <= DAY_LAST and (minute >= DAY_ANYWAY or finished) and not shown_since(cfg, night)
    return (night, phase) if go else None


def shown_since(cfg: Cfg, night: str) -> dt.datetime | None:
    """When the generation that serves was read, if that was after this night began: for example by a swap by hand."""
    shown = read_json(os.path.join(cfg.work, "instances.json")).get(read_json(cfg.state).get("active")) or {}
    at = parse(shown.get("copied_utc") or shown.get("started_utc"))
    return at if at and chicago(at) >= night_start(night) else None


# ---- the origin, and the repair of a killed swap -------------------------------------------------------------
def secret_of(cfg: Cfg) -> str:
    """The secret of the installed package: the file that the service itself reads. Never printed."""
    import swap
    status = {}
    for _ in range(20):                                       # a read can meet the moment in which it is replaced
        status = read_json(os.path.join(cfg.work, swap.SERVICE_STATUS))
        if status:
            break
        time.sleep(0.05)
    worker = swap.package_worker(status)
    try:
        return swap.read_secret(worker)
    except (OSError, ValueError, swap.SwapRefused) as e:      # ValueError: it is not UTF-8
        raise WrongSecret(f"the secret file of the installed origin package gives no secret ({type(e).__name__})") from None


def origin(cfg: Cfg) -> tuple[str, str, dict]:
    """(active, idle, instances) when the state file, the router and the serving instance agree. Raises NotNow when the
    service is not up or does not answer, WrongSecret when it refuses the secret, Doubt when they answer and do not
    agree."""
    import swap
    deadline = time.monotonic() + cfg.origin_wait_s
    while True:
        try:
            status, headers, _ = swap._get(cfg.router, "/v1/sources", secret_of(cfg))
            if status in (401, 403):
                raise WrongSecret(f"the origin answers {status} to the secret of the installed package: the instance that "
                                  "serves was started with another one")
            swap.service_is_up(cfg.work)
            st = read_json(cfg.state)
            active = st.get("active")
            if not active:
                raise ValueError("the state file names no target")
            seen = swap.router_status(cfg.router).get("active")
            if status != 200:
                raise swap.SwapRefused(f"the router answers {status}")
            break
        except (swap.SwapRefused, OSError, ValueError, http.client.HTTPException) as e:
            if time.monotonic() > deadline:
                raise OriginDown(f"the origin is not up ({swap.said(e)})") from None
            time.sleep(min(5.0, cfg.origin_wait_s / 10))
    instances = swap.load_instances(cfg.work)
    others = [n for n in st.get("targets") or {} if n != active]
    shown = instances.get(active) or {}
    if seen != active or len(others) != 1:
        raise Doubt(f"the state file names {active!r}, the router {seen!r}")
    if not shown.get("gen") or not os.path.isdir(shown["gen"]) or \
            headers.get(swap.INSTANCE_HEADER) != shown.get("instance"):
        raise Doubt(f"the instance that serves is not the one on record for {active!r}")
    return active, others[0], instances


def leftovers(cfg: Cfg) -> bool:
    """There may be something of a killed swap. It only reads."""
    import swap
    instances = read_json(os.path.join(cfg.work, "instances.json"))
    if os.path.exists(os.path.join(cfg.work, swap.SERVICE_REQUEST)):
        return True
    if any((i or {}).get("state") == "starting" for i in instances.values()):
        return True
    kept = [i["gen"] for i in instances.values() if (i or {}).get("gen")]
    return any(not any(swap._same(g, k) for k in kept) for g in _generations(cfg.work))


def _generations(work: str) -> list[str]:
    try:
        return [os.path.join(work, d) for d in sorted(os.listdir(work)) if d.startswith("gen-")]
    except OSError:
        return []


def repair(cfg: Cfg, log) -> tuple[str, str]:
    """Puts the origin's folder in order after a killed swap. Returns (active, idle). Deletes only generations of the IDLE
    name that no record keeps, and only after the serving instance is proved. Raises NotNow, Doubt, and
    swap.SwapRefused when a swap runs now."""
    import swap
    with swap.swap_lock(cfg.work), swap.swap_lock(os.path.dirname(cfg.state), os.path.abspath(cfg.state) + ".swaplock"):
        active, idle, instances = origin(cfg)
        shown, other = instances[active], instances.get(idle)
        serving = shown["gen"]
        if shown.get("state") == "starting":                  # killed between the flip and the record
            log(f"the swap to {active} was ended after its flip: the record is completed")
            shown["state"] = "active"
            shown.pop("previous", None)
            if other and other.get("state") == "active":
                other["state"] = "draining"
            swap.save_instances(cfg.work, instances)
        # active or not: a request that is still there is of a swap that is over
        if not swap.release_service(cfg.work, swap.port_of(read_json(cfg.state)["targets"][idle]), cfg.port_wait_s):
            raise NotNow(f"the port of {idle} still answers: the older instance is not gone")
        other = instances.get(idle)
        if other and other.get("state") == "starting":        # killed before the flip
            if swap._same(other.get("gen") or "", serving):
                raise Doubt("two records name the generation that serves")
            log(f"the swap to {idle} was ended before its flip: its generation is removed")
            if other.get("previous"):
                instances[idle] = other["previous"]
            else:
                instances.pop(idle)
            swap.save_instances(cfg.work, instances)
        elif other and other.get("state") in ("draining", "stop-failed", "active"):
            other["state"] = "stopped"
            swap.save_instances(cfg.work, instances)
        keep = [serving, *(i["gen"] for i in instances.values() if i.get("gen"))]
        for gen in _generations(cfg.work):
            if os.path.basename(gen).startswith(f"gen-{idle}-") and not any(swap._same(gen, k) for k in keep):
                if active_name(cfg) != active:
                    raise Doubt("the router was flipped during the repair")
                err = swap._remove_tree(gen)
                log(f"removed {gen}" if not err else f"could not remove {err}")
        return active, idle


# ---- the checks after the flip ------------------------------------------------------------------------------
def new_series(new: list[str], old: list[str], withheld: list[str]) -> dict[str, tuple[int, str]]:
    """{source: (how many series the new copy has and the old one has not, one of their ids)}. Withheld ids do not count."""
    import swap
    out: dict[str, tuple[int, str]] = {}
    marks = ",".join("?" * len(withheld))
    for n, o in zip(new, old):
        with contextlib.closing(swap.open_copy(n)) as con:
            con.execute("ATTACH DATABASE ? AS older", (swap.pathlib.Path(o).resolve().as_uri() + "?mode=ro",))
            for src, count, sid in con.execute(
                    "SELECT n.source_id, COUNT(*), MIN(n.series_id) FROM main.series n LEFT JOIN older.series o "
                    f"ON o.series_id = n.series_id WHERE o.series_id IS NULL AND n.series_id NOT IN ({marks}) "
                    "GROUP BY n.source_id", withheld):
                have = out.get(src, (0, sid))
                out[src] = (have[0] + count, min(have[1], sid))
    return out


def newest_update(primary: str, served: set[str]) -> str | None:
    import swap
    with contextlib.closing(swap.open_copy(primary)) as con:
        rows = con.execute("SELECT source_id, MAX(last_success_utc) FROM unit_state GROUP BY source_id").fetchall()
    return max((t for s, t in rows if t and s in served), default=None)


def public_status(url: str) -> int:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "econdl-ops-receipt/1"})
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


def after_flip(cfg: Cfg, new_gen: str, old_gen: str | None, log) -> dict:
    """{"new_series": n, "asked": ids asked, "red": [reasons], "notes": [..]}"""
    import swap
    if os.path.join(HERE, "service") not in sys.path:
        sys.path.insert(0, os.path.join(HERE, "service"))
    from origin_service import CSV_CAP, csv_has_values, get
    secret, port = secret_of(cfg), swap.port_of(cfg.router)
    tries = [3]

    def ask(path, cap=None):
        """Asked again after no connection or a 5xx. When that did not help one time, the later questions get one try."""
        good = False
        try:
            got = swap.ask_again(lambda: get(port, path, 60, secret, cap), cfg.again_s, tries[0])
            good = got[0] < 500
            return got
        finally:
            if not good:
                tries[0] = 1

    def series(sid):
        return "/v1/series/" + urllib.parse.quote(sid, safe=":")
    out: dict = {"new_series": None, "asked": 0, "red": [], "notes": []}
    status, _, body = ask("/v1/sources")
    served = {s.get("source") for s in json.loads(body).get("sources") or []} if status == 200 else set()
    if not served:
        out["red"].append(f"/v1/sources answered {status} after the flip")
        return out
    if not old_gen or not os.path.isdir(old_gen):
        out["red"].append("the older generation is not there: the new series cannot be found")
        return out
    slots = cfg.swap_args.get("slots") or swap.discover_slots(cfg.worker_dir)
    files = swap.generation_files(new_gen, slots)
    status, _, body = ask("/v1/withheld")
    found = new_series(files, swap.generation_files(old_gen, slots), swap.withheld_list(status, body))
    found = {s: v for s, v in found.items() if s in served}   # a source that is not served is not asked, counted or named
    out["new_series"] = sum(n for n, _ in found.values())
    good = None
    for src, (n, sid) in sorted(found.items(), key=lambda kv: (-kv[1][0], kv[0]))[:MOST_SOURCES]:
        status, _, _ = ask(series(sid) + ".metadata.json")
        if status == 451:                                     # a blocked part of a served source: right
            continue
        out["asked"] += 1
        if status != 200:
            out["red"].append(f"{src}: a new series answers {status} for its metadata")
            continue
        status, headers, body = ask(series(sid) + ".csv", CSV_CAP)
        if status != 200 or not csv_has_values(body, headers):
            out["red"].append(f"{src}: the CSV of a new series "
                              + ("holds no value" if status == 200 else f"answers {status}"))
            continue
        log(f"new series of {src}: {n:,}; {sid} answers with values")
        good = good or sid
    if good and cfg.public:
        for turn in range(3):
            try:
                status = public_status(cfg.public + series(good) + ".metadata.json")
            except OSError as e:
                status = type(e).__name__
            if status == 200 or turn == 2:
                break
            time.sleep(cfg.again_s)
        if isinstance(status, int) and status != 200:
            out["red"].append(f"a new series answers {status} at the public address")
        elif status != 200:                                   # no connection: the watch outside this computer reports it
            out["notes"].append(f"the public address was not reached ({status})")
    if not out["new_series"]:
        want = newest_update(files[0], served)
        status, _, body = ask("/v1/last-updates")
        units = json.loads(body).get("datasets") or [] if status == 200 else []
        have = max((d.get("last_updated") or "" for d in units if d.get("source") in served), default="")
        if want and have != want:
            out["red"].append(f"0 new series, and /v1/last-updates gives {have or status}, the copy holds {want}")
        out["notes"].append("0 new series")
    return out


# ---- one start ----------------------------------------------------------------------------------------------
def hold(cfg: Cfg, reason: str) -> None:
    with open(cfg.file(".HOLD"), "w", encoding="ascii", errors="replace") as fh:
        fh.write(f"{iso(utcnow())} {reason}\n\nNo catalogue swap starts while this file is here. A second swap deletes "
                 "the older good copy.\nLook at the reason, then delete this file.\n"
                 "How: tools/selfhost/service/README.md, \"The nightly swap\".\n")


def finish(cfg: Cfg, rec: dict, *, exit_code, why: str = "", kind: str = "", holds: bool = False, good: bool = False,
           done: bool = True) -> None:
    """Writes the end of one try. `kind`: what a red record is red for; "" = not red by this try."""
    now = utcnow()
    rec.update(ended=iso(now), exit=exit_code, done=done, reason=why[:400])
    if good:
        rec.update(last_good_utc=iso(now), red=False, red_for="")
    elif kind:
        rec.update(red=True, red_for=kind)
    if holds:
        hold(cfg, why)
        rec["hold"] = True
    write_record(cfg, rec)


def finish_flip(cfg: Cfg, rec: dict, exit_code: int, new_gen: str, old_gen: str | None, old: str | None, log) -> None:
    """After a flip, also one whose swap was killed: the checks, then the record."""
    import swap
    try:
        got = after_flip(cfg, new_gen, old_gen, log)
    except Exception as e:                                    # noqa: BLE001 - not understood = a person looks
        log(f"the checks after the flip failed: {swap.said(e)}")
        got = {"new_series": None, "asked": 0, "notes": [],
               "red": [f"the checks after the flip did not run ({type(e).__name__})"]}
    rec.update(new_series=got["new_series"], generation=os.path.basename(new_gen),
               old_left=old if exit_code == 3 else None)
    receipt(cfg, {"utc": iso(utcnow()), "night": rec.get("night"), "exit": exit_code, "generation": rec["generation"],
                  "copied_utc": rec.get("copied_utc"), "lock_s": rec.get("lock_s"), "series": rec.get("series"),
                  "commit": rec.get("commit"), "package_commit": rec.get("package_commit"),
                  "small_losses": rec.get("small_losses"),
                  "withheld_check": rec.get("withheld_check"),
                  "new_series": got["new_series"], "asked": got["asked"], "red": got["red"], "notes": got["notes"]})
    if got["red"]:
        finish(cfg, rec, exit_code=exit_code, why="after the flip: " + "; ".join(got["red"]), kind="new_ids", holds=True)
    else:
        finish(cfg, rec, exit_code=exit_code, why="; ".join(got["notes"]), good=True)


def receipt(cfg: Cfg, line: dict) -> None:
    with contextlib.suppress(OSError), open(cfg.file("_receipts.jsonl"), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(line) + "\n")


def resume(cfg: Cfg, rec: dict, log) -> None:
    """The last start did not write its end: the computer or a person ended it. Repairs, and says how far it came."""
    import swap
    active, idle = repair(cfg, log)
    instances = swap.load_instances(cfg.work)
    began, made = parse(rec.get("started")), parse(instances[active].get("started_utc"))
    if began and made and made >= began:                      # it had flipped: only the checks are open
        r = instances[active]
        counts = r.get("counts") or {}
        rec.update(copied_utc=r.get("copied_utc"), lock_s=r.get("read_s"), series=counts.get("catalogue_series"),
                   commit=r.get("commit"), package_commit=r.get("package_commit"),
                   small_losses=r.get("small_losses") or [])
        finish_flip(cfg, rec, 0, r["gen"], (instances.get(idle) or {}).get("gen"), None, log)
        return
    last = _last_try(rec)
    finish(cfg, rec, exit_code=None, why="the swap was ended from outside before its flip; the older copy serves",
           kind="tries" if last else "", done=rec.get("phase") == "day" and last)


def _last_try(rec: dict) -> bool:
    phase = rec.get("phase") or "night"
    return (rec.get("tries") or {}).get(phase, 0) >= TRIES[phase]


def one_swap(cfg: Cfg, rec: dict, night: str, phase: str, accept: dict, log) -> None:
    import swap
    from core import catalog_path
    active, idle = repair(cfg, log)
    if rec.get("night") != night:
        rec["tries"] = {}
    tries = {**(rec.get("tries") or {})}
    tries[phase] = tries.get(phase, 0) + 1
    rec.update(night=night, phase=phase, tries=tries, done=False, started=iso(utcnow()), ended=None, exit=None,
               pid=os.getpid(), reason="", new_series=None, small_losses=[], generation=None,
               copied_utc=None, lock_s=None, series=None, old_left=None, hold=False, by_hand=False)
    write_record(cfg, rec)                                    # first: without a record nobody sees how it ended
    try:
        got = swap.swap(**{**dict(catalogue=catalog_path.catalog_path(), state_path=cfg.state, router_url=cfg.router,
                                  work=cfg.work, worker_dir=cfg.worker_dir, service=True, accept=accept,
                                  log=log), **cfg.swap_args})
    except swap.CheckRed as e:
        log(f"REFUSED: {e}")
        finish(cfg, rec, exit_code=2, why=f"before the flip: {e}", kind=e.check, holds=True)
        return
    except swap.PackageLacksIds as e:
        log(f"REFUSED: {e}")
        finish(cfg, rec, exit_code=2, kind="package", why="the installed origin package lacks an id of the licence block "
               "list: the owner installs a new package, then the next night swaps")
        return
    except Exception as e:                                    # noqa: BLE001 - swap() raises nothing after its flip
        log(f"FAILED: {swap.said(e)}")
        if active_name(cfg) != active:
            finish(cfg, rec, exit_code=1, why=f"the swap failed ({type(e).__name__}) and the router changed", kind="crash",
                   holds=True)
            return
        last = _last_try(rec)
        why = str(e) if isinstance(e, swap.SwapRefused) else swap.said(e)
        finish(cfg, rec, exit_code=2, why="refused before the flip: " + why, kind="tries" if last else "",
               done=phase == "day" and last)
        return
    counts = got["counts"]
    rec.update(small_losses=got["small_losses"], copied_utc=got.get("copied_utc"), lock_s=got.get("read_s"),
               commit=got["commit"], package_commit=got["package_commit"], series=counts.get("catalogue_series"),
               withheld_check=got["withheld"])
    old_gen = (swap.load_instances(cfg.work).get(active) or {}).get("gen")
    finish_flip(cfg, rec, 3 if "stop_with" in got else 0, got["generation"], old_gen, active, log)


def old_instance(cfg: Cfg, rec: dict, now: dt.datetime) -> bool:
    """Exit 3: is the older instance gone? From 07:00 on it is red: the next swap would be refused. True = changed."""
    import swap
    name, st = rec.get("old_left"), read_json(cfg.state)
    if not name or name not in (st.get("targets") or {}):
        return False
    if st.get("active") == name or not swap.port_held(swap.port_of(st["targets"][name])):    # flipped back, or gone
        rec["old_left"] = None
        if rec.get("red_for") == "old":
            rec.update(red=False, red_for="", reason="")
        return True
    local, night = chicago(now), rec.get("night") or ""
    late = local.date().isoformat() > night and local.hour * MIN + local.minute >= OLD_GONE_BY or \
        (local.date() - dt.date.fromisoformat(night)).days > 1
    if late and not rec.get("red"):
        rec.update(red=True, red_for="old", reason="the older instance still answers: the next swap would be refused")
        return True
    return False


def tick(cfg: Cfg, now: dt.datetime | None = None, *, by_hand: bool = False, accept: dict | None = None) -> int:
    """One start. 0 = nothing to do, or done; 1 = something is red; 4 = before T0; 5 = a person must act first."""
    if not cutover.is_cut_over():
        return 4
    import swap
    now = now or utcnow()
    os.makedirs(cfg.logs, exist_ok=True)
    try:
        lock = swap.swap_lock(cfg.logs, cfg.file(".lock"))
        lock.__enter__()
    except swap.SwapRefused:
        if by_hand:
            print("nothing done: another start of this program works now")
        return 0
    try:
        return _tick(cfg, now, by_hand, accept or {})
    finally:
        lock.__exit__(None, None, None)


def _tick(cfg: Cfg, now: dt.datetime, by_hand: bool, accept: dict) -> int:
    import swap
    try:
        rec = read_record(cfg)
    except (OSError, ValueError, TypeError) as e:
        if not os.path.exists(cfg.file(".HOLD")):
            hold(cfg, f"logs/catalogue_swap.last.json is there and cannot be read ({type(e).__name__}): repair or delete it")
        return 5
    changed = False
    held = os.path.exists(cfg.file(".HOLD"))
    if bool(rec.get("hold")) != held:                         # a person removed the file, or made it
        rec["hold"], changed = held, True
    changed = old_instance(cfg, rec, now) or changed
    if changed:
        write_record(cfg, rec)
    if held or os.path.exists(cfg.file(".STOP")):
        return 5
    broken = bool(rec.get("started")) and not rec.get("ended")
    now_due = night_of(chicago(now)) if by_hand else due(cfg, rec, now)
    if not broken and not now_due:
        night, phase = night_of(chicago(now))
        if phase == "day" and not (rec.get("night") == night and rec.get("done")) and shown_since(cfg, night):
            # a person made a swap: this night needs none, and the big pass must not wait for one
            rec.update(night=night, done=True, by_hand=True, last_good_utc=iso(shown_since(cfg, night)),
                       reason="a copy made after this night began is shown already")
            if rec.get("red_for") != "old":                   # what was red is over: a newer copy serves
                rec.update(red=False, red_for="")
            write_record(cfg, rec)
        return 1 if rec.get("red") else 0
    log = _logger(cfg)
    try:
        if broken:
            resume(cfg, rec, log)
            if rec.get("done") or rec.get("hold"):
                return 1 if rec.get("red") else 0
            now_due = night_of(chicago(now)) if by_hand else None    # else the next start looks at the clock again
        if now_due:
            one_swap(cfg, rec, *now_due, accept, log)
    except WrongSecret as e:                                  # no end is written: a killed swap stays to be repaired
        log(f"not now: {e}")
        log.waiting()
        rec.update(red=True, red_for="secret", reason=f"no swap: {e}"[:400])
        write_record(cfg, rec)
    except NotNow as e:
        log(f"not now: {e}")
        if isinstance(e, OriginDown) and leftovers(cfg):
            _doubt(cfg, rec, f"a swap was ended from outside, and {e}", log)
        else:
            log.waiting()
            rec["reason"] = f"no swap: {e}"[:400]
            write_record(cfg, rec)
    except swap.LockBusy as e:                                # a person's swap runs; no try was counted
        log(f"not now: {e}")
        log.waiting()
    except Exception as e:                                    # noqa: BLE001 - Doubt, and all that is not understood
        _doubt(cfg, rec, str(e) if isinstance(e, Doubt) else swap.said(e), log)
    return 1 if rec.get("red") else 0


def _doubt(cfg: Cfg, rec: dict, why: str, log) -> None:
    log(f"IN DOUBT, nothing was deleted: {why}")
    finish(cfg, rec, exit_code=None, why=f"in doubt, nothing was deleted: {why}", kind="doubt", holds=True)


def _logger(cfg: Cfg):
    logs = sorted(f for f in os.listdir(cfg.logs) if f.startswith("catalogue_swap_2") and f.endswith(".log"))
    for old in logs[:-60]:
        with contextlib.suppress(OSError):
            os.remove(os.path.join(cfg.logs, old))
    path = cfg.file("_" + utcnow().strftime("%Y%m%dT%H%M%SZ") + ".log")

    def log(text) -> None:
        line = f"{iso(utcnow())} {text}"
        print(line, flush=True)
        with contextlib.suppress(OSError), open(path, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")

    def waiting() -> None:
        """This start could not begin. One such log is kept, so that they do not push out the logs of real swaps."""
        with contextlib.suppress(OSError):
            os.replace(path, cfg.file("_waiting.log"))
    log.waiting = waiting
    return log


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    how = ap.add_mutually_exclusive_group(required=True)
    how.add_argument("--if-due", action="store_true", help="for the starter: swap only when a night is due")
    how.add_argument("--now", action="store_true", help="for a person: swap now, whatever the clock says")
    how.add_argument("--status", action="store_true", help="print the record")
    ap.add_argument("--accept-loss", action="append", default=[], metavar="SOURCE=N", help="with --now: as in swap.py")
    a = ap.parse_args(argv)
    cfg = live()
    if a.status:
        print(json.dumps(read_json(cfg.file(".last.json")), indent=1))
        return 0
    if a.accept_loss and not a.now:
        ap.error("--accept-loss works only with --now")
    accept = {}
    if a.accept_loss:
        import swap
        accept = swap.parse_losses(a.accept_loss)
    code = tick(cfg, by_hand=a.now, accept=accept)
    if a.now and code in (4, 5):
        print({4: "refused: not cut over", 5: "refused: a HOLD or STOP file is there (logs/catalogue_swap.*)"}[code])
    return code


if __name__ == "__main__":
    raise SystemExit(main())
