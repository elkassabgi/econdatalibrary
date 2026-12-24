"""Move a crawler from the store's local folder to its waiting folder (core/crawl_out.py), before the switch.

    python tools/crawl_waiting.py prepare --source istat [--move LIST] [--not-done LIST] [--renew] [--apply]
    python tools/crawl_waiting.py check --source istat
    python tools/crawl_waiting.py restore-mark --source istat [--apply]
    python tools/crawl_waiting.py open-sending  --source istat --reason "the switch was given up" [--apply]
    python tools/crawl_waiting.py close-sending --source istat [--apply]

Without --apply it only says what it would do, with the sizes. `prepare --apply` wants logs/<job>.PAUSED, younger than the two
hours for which the guard respects it, and no process of the crawler. It refuses a crawler whose program does not ask
core/crawl_out.py for its folder: that one would go on in the store. The crawler that starts after it writes into the
waiting folder.

prepare, in this order. _preparing.json is there from the first step to the last, so a preparation that was cut can be told
from a lost _prepared.json. Without _prepared.json the crawler does not start (exit 4).
 1. Copy EVERYTHING of the store's folder that is not a finished data file, a temporary file or a cache. A rule and not a
    list of names, because a list had missed four marks. Names that this tool does not know are copied and printed. The
    write times stay: cbs_nl takes the time of a table's file as its release when it has no other mark.
 2. --move: the data files in LIST (one name per line) go from the store's folder to the waiting folder, by a rename.
 3. istat: the moved flows get their done mark in the waiting copy, but not those in --not-done and not those with gaps.
    gus_dbw: an area whose file in the store is not the one that its refresh mark was made from becomes due again, and
    its owed line is closed. The open sweep of the old program (parts/) is not copied.
    cbs_nl: the first preparation makes an empty receipts.jsonl of tools/publish_local_crawl.py when there is none. The
    crawler reads there which tables were sent, and stops when it cannot. Later a missing one was lost, so that is refused.
    istat, --not-done: flows with a missing window. Each is written into the list of gaps and is due now, because a whole
    file is asked again only from that list.
--move is refused after the switch: the store's folder is then what users get.
--renew: the marks of an earlier `prepare` go to _old_<time>/, and new ones are copied from the store. Data files that wait
stay in place. When the crawler has worked in the waiting folder, its marks there are the newer ones; then --renew names them
and refuses, and only --put-newer-marks-away does it.

restore-mark: _prepared.json was lost after the crawler worked. It is written again and nothing else is touched.

check: directly before the switch. Nobody may have written the marks in the store since `prepare`: each is still equal."""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shutil
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import crawl_out as co  # noqa: E402

MOVED = "_moved.json"
OURS = (co.PREPARED, co.PREPARING, co.SEND_OPEN, MOVED)
PAUSE_MAX_S = 120 * 60.0                                         # $PAUSE_MAX_MIN of tools/machine/RELAUNCH_GUARD.ps1
# the programs that write files of the source; each must ask core/crawl_out.py
PROGRAMS = {"istat": ("ingest_istat_sliced.py",), "cbs_nl": ("ingest_cbs_nl.py",),
            "gus_dbw": ("ingest_gus_dbw.py", "gus_dbw_refresh.py")}
PART = re.compile(r"\.part\d+\.parquet$")                       # cbs_nl's unfinished work, not a finished data file
TEMPORARY = re.compile(r"\.tmp$|\.tmp\.|\.cand$|\.new$|\.oslock$|^~")
CACHES = {"gus_dbw": {"_tmp", "parts"}}                        # not _cache: the publisher's lists, and the age of each
# istat has a second writer in the store's folder, the updater. Its notes stay there and change every day.
THE_UPDATERS = {"istat": re.compile(r"_rotation\.json|_new_files_\w+\.json|_catalogued_flows\.json")}
KNOWN = {
    "istat": r"_sliced_(done|unrecoverable|rows|gaps|tries|empty)\.json",
    "cbs_nl": r"_(modified|repull_\w+|accept_shrink|upstream_broken|probe_failures|title_failures|titles|round|schema_failures)"
              r"\.json|.+\.repull\.json|.+\.ckpt\.json|.+\.part\d+\.parquet",
    "gus_dbw": r"_checkpoint\.json|_cache|_lists\.json|_refresh_state\.json|_publish_owed\.jsonl|_published\.jsonl|_pages_owed\.json|_stopped\.json|_stopped_before\.jsonl|_\w*clear\w*\.jsonl?",
}
A_DAY_S = 86400.0


class Refused(SystemExit):
    def __init__(self, why):
        super().__init__(f"REFUSED: {why}. Nothing was changed")


def running(source: str) -> bool:
    from tools.guard_heartbeat import _alive_jobs_detail
    jobs = _alive_jobs_detail()
    if jobs is None:
        raise Refused("the list of the running programs could not be read")
    return any(j["name"] == f"ingest_{co.JOBS[source]}.py" for j in jobs)


def paused(source: str) -> bool:
    """The guard starts a stopped crawler within five minutes, unless this mark is there and young."""
    try:
        age = dt.datetime.now().timestamp() - os.path.getmtime(os.path.join(co.LOGS, f"{co.JOBS[source]}.PAUSED"))
    except OSError:
        return False
    return age < PAUSE_MAX_S - 600                               # ten minutes for the copy itself


def asks_for_its_folder(source: str) -> bool:
    """The entry program calls crawl_out.begin, and each other one uses crawl_out."""
    texts = []
    for name in PROGRAMS[source]:
        with open(os.path.join(ROOT, "jobs", name), encoding="utf-8") as f:
            texts.append("\n".join(x.split("#", 1)[0] for x in f))
    return bool(re.search(r"\bcrawl_out\.begin\(", texts[0])) and all(re.search(r"\bcrawl_out\.\w+\(", x) for x in texts)


def is_data(name: str) -> bool:
    return name.endswith(".parquet") and not PART.search(name)


def marks_of(source: str, folder: "str | None" = None) -> list:
    """The names (files, and folders whole) that go into the waiting folder; with `folder`, those that are in it."""
    skip, other = CACHES.get(source, set()), THE_UPDATERS.get(source)
    return sorted(e.name for e in os.scandir(folder or co.store_dir(source))
                  if e.name not in skip and e.name not in OURS and not e.name.startswith((co.SEND_OPEN, "_old_")) and not (other and other.fullmatch(e.name)) and (e.is_dir() or not (is_data(e.name) or TEMPORARY.search(e.name))))


def files_below(folder: str, names: list) -> list:
    out = []
    for n in names:
        p = os.path.join(folder, n)
        if os.path.isdir(p):
            out += [os.path.relpath(os.path.join(d, f), folder).replace("\\", "/") for d, _s, fs in os.walk(p) for f in fs]
        else:
            out.append(n)
    return sorted(out)


def _json(path: str, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return default


def _write(path: str, obj) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=1)
    os.replace(tmp, path)


def _now() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _lines(path: "str | None") -> list:
    if not path:
        return []
    with open(path, encoding="utf-8") as f:
        return [x.strip() for x in f if x.strip()]


def changed_areas(store: str, marks: "str | None" = None) -> list:
    """gus_dbw: the areas whose file is not the one that the refresh mark was made from: it is gone, it has another number of
    rows, or it was written more than a day before or after the mark (o7 gives an R2 copy the time of its upload)."""
    import pyarrow.parquet as pq
    out = []
    for area, rec in _json(os.path.join(marks or store, "_refresh_state.json"), {}).items():
        if not isinstance(rec, dict) or not rec.get("last_refresh"):
            continue
        path = os.path.join(store, f"area_{area}.parquet")
        try:
            when = dt.datetime.fromisoformat(rec["last_refresh"]).timestamp()
            same = pq.read_metadata(path).num_rows == rec.get("rows_after") and abs(os.path.getmtime(path) - when) <= A_DAY_S
        except (OSError, ValueError):
            same = False
        if not same:
            out.append(area)
    return sorted(out, key=lambda a: (len(a), a))


def sums_of(folder: str, names: list) -> dict:
    return {n: co.sha256(os.path.join(folder, n)) for n in names}


def newer_marks(source: str) -> list:
    """What the crawler (or a person) changed in the waiting folder since `prepare` ended. After a cut preparation: nothing,
    no crawler starts there. Without _prepared.json that cannot be told, so it is each mark that differs from the store's."""
    waiting = co.waiting_dir(source)
    if co.state(source) in ("none", "cut"):
        return []
    now = sums_of(waiting, files_below(waiting, marks_of(source, waiting)))
    was = (_json(os.path.join(waiting, co.PREPARED), {}) or {}).get("waiting")
    if was is None:
        store = co.store_dir(source)
        was = sums_of(store, files_below(store, marks_of(source)))
    moved = _json(os.path.join(waiting, MOVED), {})
    data = [e.name for e in os.scandir(waiting) if is_data(e.name) and e.name not in moved]
    return sorted({n for n in {*now, *was} if now.get(n) != was.get(n)} | set(data))


def wrong_base(source: str) -> list:
    """gus_dbw: areas whose mark in the waiting folder says "refreshed" while the file is not there and the store's one is
    not the file of that mark (R2's older one took its name). They would never be asked for again."""
    if source != "gus_dbw":
        return []
    waiting = co.waiting_dir(source)
    return [a for a in changed_areas(co.store_dir(source), waiting)
            if not os.path.exists(os.path.join(waiting, f"area_{a}.parquet"))]


def shorter_in_store(source: str) -> list:
    """istat: flows without a waiting file whose store file has fewer rows than the crawler wrote. Each is asked again whole."""
    waiting, out = co.waiting_dir(source), []
    rows = _json(os.path.join(waiting, "_sliced_rows.json"), {}) if source == "istat" else {}
    if rows:
        import pyarrow.parquet as pq
    for flow, n in rows.items():
        if os.path.exists(os.path.join(waiting, f"{flow}.parquet")):
            continue
        try:
            if pq.read_metadata(os.path.join(co.store_dir(source), f"{flow}.parquet")).num_rows < n:
                out.append(flow)
        except Exception:                                        # noqa: BLE001 - not there or not readable: asked again too
            out.append(flow)
    return sorted(out)


def make_due(waiting: str, areas: list) -> None:
    path = os.path.join(waiting, "_refresh_state.json")
    state = _json(path, {})
    for a in areas:
        state[a].pop("last_refresh", None)
        state[a]["due_again"] = "its file in the store is not the one of this mark (tools/crawl_waiting.py)"
    _write(path, state)
    from jobs import gus_dbw_refresh as R
    owed, _bad = R.owed_areas(waiting)
    with open(os.path.join(waiting, R.PUBLISHED_FILE), "a", encoding="utf-8") as f:
        for a in areas:
            if a in owed:
                f.write(json.dumps({"area": a, "md5": owed[a]["md5"], "closed_not_published": "the file of this line does not "
                                    "go into the waiting folder; the area is due again", "utc": _now()}, sort_keys=True) + "\n")


def receipts() -> str:
    from updater import writer_lock
    return os.path.join(writer_lock.LOCAL_PUBLISH_WORK, "cbs_nl", "receipts.jsonl")


def mark_gaps(waiting: str, flows: set) -> None:
    """istat: a whole file is asked again only when it is in the list of gaps and due. tries 0 = due now."""
    path = os.path.join(waiting, "_sliced_gaps.json")
    gaps = _json(path, {})
    now = dt.datetime.now().isoformat(timespec="seconds")
    for f in flows:
        old = gaps.get(f) if isinstance(gaps.get(f), dict) else {}
        gaps[f] = {"windows": old.get("windows") or ["a window did not come (--not-done)"], "first": old.get("first", now),
                   "last": now, "tries": 0}
    _write(path, gaps)


def prepare(source: str, move: list, not_done: set, renew: bool, apply: bool, away: bool = False) -> None:
    store, waiting = co.store_dir(source), co.waiting_dir(source)
    if not asks_for_its_folder(source):
        raise Refused(f"the crawler of {source} in this checkout does not ask core/crawl_out.py for its folder. It would go on "
                      f"in the store")
    if running(source):
        raise Refused(f"the crawler of {source} runs")
    if apply and not paused(source):
        raise Refused(f"logs/{co.JOBS[source]}.PAUSED is not there or is too old: the guard could start the crawler now")
    if move and co.cutover.is_cut_over():
        raise Refused("the switch is made, so the store's folder is what users get; --move would take files out of it")
    if not_done and source != "istat":
        raise Refused("--not-done is for istat")
    if co.cutover.is_cut_over() and not renew:
        raise Refused("the switch is made; the marks in the store's folder can be old. Look first, then --renew")
    if os.path.exists(waiting) and not renew:
        raise Refused(f"{waiting} is there already" + ("" if co.prepared(source) else ", from a preparation that was cut")
                      + ". --renew renames its marks and makes them anew")
    newer = newer_marks(source)
    for n in newer[:20]:
        print(f"  NEWER in the waiting folder: {n}")
    if newer and not away:
        raise Refused(f"{len(newer)} file(s) in {waiting} are newer than the preparation. The crawler has worked there. If only "
                      f"{co.PREPARED} is lost, use restore-mark. --put-newer-marks-away puts them away on purpose")
    no_receipts = source == "cbs_nl" and not os.path.exists(receipts())
    if no_receipts and co.state(source) not in ("none", "cut"):
        raise Refused(f"{receipts()} is not there. The first preparation makes it, so it was lost: put it back")
    if no_receipts:
        print(f"  {receipts()} is not there; an empty one is made: no table was sent with a receipt")
    names = marks_of(source)
    marks = files_below(store, names)
    unknown = [n for n in names if not re.fullmatch(KNOWN[source], n)]
    clash = [n for n in move if os.path.exists(os.path.join(waiting, n)) and os.path.exists(os.path.join(store, n))]
    bad = [n for n in move if not is_data(n) or os.path.basename(n) != n
           or not any(os.path.exists(os.path.join(d, n)) for d in (store, waiting))]
    if clash or bad:
        raise Refused(f"names that are in both folders: {clash[:5]}; names that are no data file of {source}: {bad[:5]}")
    size = sum(os.path.getsize(os.path.join(store, m)) for m in marks)
    to_move = [n for n in move if os.path.exists(os.path.join(store, n))]
    print(f"{source}: copy {len(marks)} file(s) that are not finished data, {size / 1e9:.3f} GB; move {len(to_move)} data "
          f"file(s), {sum(os.path.getsize(os.path.join(store, n)) for n in to_move) / 1e9:.3f} GB, by a rename")
    for n in unknown:
        print(f"  NOT KNOWN to this tool, copied all the same: {n}")
    for n in sorted(CACHES.get(source, set())):
        if os.path.exists(os.path.join(store, n)):
            print(f"  not copied: {n}")
    redo = changed_areas(store) if source == "gus_dbw" else []
    if redo:
        print(f"  {len(redo)} area(s) become due again: {', '.join(redo)}")
    if not apply:
        print("DRY RUN. Nothing was changed; --apply does it")
        return

    os.makedirs(waiting, exist_ok=True)
    _write(os.path.join(waiting, co.PREPARING), {"utc": _now()})
    if renew:
        n = sum(e.name.startswith("_old_") for e in os.scandir(waiting))
        old = os.path.join(waiting, f"_old_{_now()}_{n}")
        os.makedirs(old)
        # the mark goes first: a run that is cut here must not leave it over half of the marks
        for e in sorted(os.scandir(waiting), key=lambda e: e.name != co.PREPARED):
            if not e.name.startswith("_old_") and not (e.is_file() and is_data(e.name)) and e.name not in (MOVED, co.PREPARING):
                os.rename(e.path, os.path.join(old, e.name))
    sums = {}
    for m in marks:
        src, dst = os.path.join(store, m), os.path.join(waiting, m)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copy2(src, dst)
        sums[m] = co.sha256(src)
        if co.sha256(dst) != sums[m]:
            raise SystemExit(f"STOPPED: the copy of {m} is not equal. {co.PREPARED} was not written; run it again with --renew")
    moved = _json(os.path.join(waiting, MOVED), {})
    moved.update({n: co.sha256(os.path.join(store, n)) for n in to_move})
    _write(os.path.join(waiting, MOVED), moved)                 # the list with the sums goes first
    for n in to_move:
        os.rename(os.path.join(store, n), os.path.join(waiting, n))
        if co.sha256(os.path.join(waiting, n)) != moved[n]:
            raise SystemExit(f"STOPPED: {n} is not equal after the move. {co.PREPARED} was not written")
    if not_done:
        mark_gaps(waiting, not_done)
        print(f"  {len(not_done)} flow(s) with a missing window are due now: {', '.join(sorted(not_done)[:20])}")
    if source == "istat" and (move or not_done):
        path = os.path.join(waiting, "_sliced_done.json")
        gaps = _json(os.path.join(waiting, "_sliced_gaps.json"), {})
        done = set(_json(path, [])) - not_done
        add = {n[:-8] for n in move} - done - set(gaps)      # mark_gaps has put not_done there
        _write(path, sorted(done | add))
        print(f"  {len(add)} done mark(s) added; none for {len({n[:-8] for n in move} & set(gaps))} flow(s) with a "
              f"window that did not come")
    if redo:
        make_due(waiting, redo)
    if no_receipts:
        os.makedirs(os.path.dirname(receipts()), exist_ok=True)
        with open(receipts(), "a", encoding="utf-8"):            # "a": a line that came in the meantime stays
            pass
    finish(source, sums, len(moved), sums_of(waiting, files_below(waiting, marks_of(source, waiting))))
    print(f"PREPARED. The crawler of {source} writes into {waiting} from its next start; nothing is sent from there until "
          f"the switch")


def finish(source: str, sums: dict, moved: int, as_prepared: "dict | None") -> None:
    """`as_prepared`: the sums of the marks in the waiting folder before a crawler worked there; None = nobody knows."""
    waiting = co.waiting_dir(source)
    _write(os.path.join(waiting, co.PREPARED), {"utc": _now(), "marks": sums, "moved": moved, "waiting": as_prepared})
    for path in (os.path.join(waiting, co.PREPARING), co.not_prepared_mark(source)):
        try:
            os.remove(path)
        except FileNotFoundError:
            pass


def restore_mark(source: str, apply: bool) -> None:
    store, waiting, is_now = co.store_dir(source), co.waiting_dir(source), co.state(source)
    if is_now != "lost":
        raise Refused({"prepared": f"{co.PREPARED} is there", "none": f"{waiting} is not there",
                       "cut": "the preparation was cut, so the marks are not complete; use prepare --renew"}[is_now])
    if running(source):
        raise Refused(f"the crawler of {source} runs")
    print(f"{source}: {co.PREPARED} is written again. No other file in {waiting} is touched. `check` compares the store with "
          f"its marks of now: who wrote there before this moment cannot be seen")
    if not apply:
        print("DRY RUN. Nothing was changed; --apply does it")
        return
    moved = os.path.join(waiting, MOVED)
    # None: the crawler has worked here, so newer_marks() must go on comparing with the store
    finish(source, sums_of(store, files_below(store, marks_of(source))), len(_json(moved, {})), None)
    if os.path.exists(moved):                                    # the day since when sending is closed stays the old one
        when = os.path.getmtime(moved)
        os.utime(os.path.join(waiting, co.PREPARED), (when, when))


def check(source: str) -> int:
    store, waiting = co.store_dir(source), co.waiting_dir(source)
    rec = _json(os.path.join(waiting, co.PREPARED), None)
    if rec is None:
        print(f"NOT PREPARED: {source}")
        return 1
    now = files_below(store, marks_of(source))
    bad = [f"new in the store: {m}" for m in now if m not in rec["marks"]]
    bad += [f"gone from the store: {m}" for m in rec["marks"] if m not in now]
    bad += [f"changed in the store: {m}" for m in now if m in rec["marks"] and co.sha256(os.path.join(store, m)) != rec["marks"][m]]
    bad += [f"moved, but not in the waiting folder: {n}" for n in _json(os.path.join(waiting, MOVED), {})
            if not os.path.exists(os.path.join(waiting, n))]
    bad += [f"area {a}: its mark is not the one of the store's file, and no file waits; stop the crawler and make it due"
            for a in wrong_base(source)]
    for b in bad[:20]:
        print("  " + b)
    print(f"{source}: " + (f"STOP, {len(bad)} difference(s) since {rec['utc']}" if bad else
                           f"OK, {len(now)} mark(s) in the store as at {rec['utc']}, {rec['moved']} moved file(s) in place"))
    again = shorter_in_store(source)
    if again:
        print(f"  to know, no fault: {len(again)} flow(s) have fewer rows in the store than the crawler wrote, or no file, and are "
              f"asked again whole: {', '.join(again[:20])}")
    return 1 if bad else 0


def sending(source: str, open_it: bool, reason: str, apply: bool) -> None:
    path = os.path.join(co.waiting_dir(source), co.SEND_OPEN)
    if not co.prepared(source):
        raise Refused(f"{source} is not prepared, so sending is not closed")
    if open_it and not reason.strip():
        raise Refused("--reason is needed")
    if not apply:
        print(f"DRY RUN. It would {'write' if open_it else 'remove'} {path}")
    elif open_it:
        _write(path, {"utc": _now(), "reason": reason})
    elif os.path.exists(path):
        os.replace(path, f"{path}.closed_{_now()}")
    print(f"{source}: may a file go into the served store now? {'yes' if co.may_send(source) else 'no'}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("what", choices=("prepare", "check", "restore-mark", "open-sending", "close-sending"))
    ap.add_argument("--source", required=True, choices=sorted(co.JOBS))
    ap.add_argument("--move")
    ap.add_argument("--not-done")
    ap.add_argument("--reason", default="")
    ap.add_argument("--renew", action="store_true")
    ap.add_argument("--put-newer-marks-away", action="store_true")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    if a.what == "check":
        return check(a.source)
    if a.what == "prepare":
        prepare(a.source, _lines(a.move), set(_lines(a.not_done)), a.renew, a.apply, a.put_newer_marks_away)
    elif a.what == "restore-mark":
        restore_mark(a.source, a.apply)
    else:
        sending(a.source, a.what == "open-sending", a.reason, a.apply)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
