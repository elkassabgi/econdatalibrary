"""Can each parquet file of our own store be read? (python -m updater.store_audit daily|weekly)

WHY (2026-12-24). After the switch the files on this server are the only copy that is in use. A file that is damaged on the
disk is seen by a pass only when that source is updated and opens this very file, and that can be months later: then the
backup copies hold the same damaged file. Before the switch this program does nothing (core/cutover.py).

TWO LOOKS. `daily`: each parquet file that changed since the last complete daily look (at least DAY_BACK days): its footer
and the chunk of one column of one row group, another one each day. `weekly`: the footer of every parquet file. A look that
was stopped goes on at that place the next time; `good` is the START of the first look of a complete round, so no file was
looked at longer ago than that. Start both each day: a weekly round that is complete is not begun again for WEEK_REST days.

A DAMAGED FILE STAYS ON THE LIST until the same place in it is read well, or the file is another one and all of it is read
well. Both looks read every file of the list again; a good answer from another place says nothing. A damaged file that is GONE
stays on it, in red as "gone, no record", until its removal is on record (_on_record): it can have vanished by a fault too. A
file that comes back later is a new one: all of it is read.

Some programs take a file away for a good reason and leave no record. Then a person looks why it is gone and ends the red line:
    python -m updater.store_audit removed <name in the record> --by <who> --why <reason>

A FILE THAT ANOTHER PROGRAM HOLDS was not looked at. Each look of either kind asks for it again; after HELD_LOOKS looks in a
row the mail says it in red.

AN ERROR THAT IS NO KNOWN DAMAGE (list "strange"): it can be the file or the machine. Each look does the same check on the file
again ("checks"; all of it when it is another version), and only a good answer to that check takes it off the list. Until then
the mail counts it in red and no round is good; the look goes on. STRANGE_STOP such files one after the other end the look: that
is the machine. A file of this list that vanishes goes off it without a word, for nobody knows that it was damaged.

WHAT IT DOES NOT SEE. Damage in a chunk that it did not read, a file that is whole but holds wrong values, the CSVs and the
catalogue.

IT GIVES WAY. It does not start while a pass runs (logs/local_heavy.lock) and stops at the next file when one starts, for
both would read the same disk. A lane does not take that lock and can want to replace the file that is read just now, and
Windows refuses that while it is open. So a chunk of more than CHUNK_MAX bytes is not taken when the file has a smaller one.
It does not see the nightly backup: whoever starts it must give it an hour of its own. The proof of a new version of a damaged
file reads all of it, comes first and starts again after a stop: a very large one can take the whole daily look, and then the
weekly look, which has more time, proves it.

THE RECORD, data/_store_audit/record.json, goes with the heartbeat into the morning mail (beat_value, mail_lines). Two looks
can run at one time: each change is made under a lock on the record as it is then (_change). It only reads the store:
nothing is repaired here. The text of an error can hold a path, and with it a source that is withheld: "error" of a look has only
its class and number (_kind_of), the whole text ("error_text") stays in the record on the server."""
from __future__ import annotations

import argparse
import datetime as dt
import errno
import json
import os
import sys
import time
import zlib

import pyarrow as pa
import pyarrow.parquet as pq

from core import catalog_path, cutover, licence_targets
from core.atomic import atomic_replace

from . import blob, config, registry, writer_lock
from .list_renewal import _age_days, _now, _z

OUT = os.path.join(config.ROOT, "data", "_store_audit")
PASS_LOCK = os.path.join(config.ROOT, "logs", "local_heavy.lock")
DAY_BACK = 2.0
WEEK_REST = 6.5
HELD_LOOKS = 3
STRANGE_STOP = 5
RETIRED = "retired and ended: store objects"      # tools/retire_source.py writes it after the deletes
CHUNK_MAX = 64 << 20
MAX_MIN = {"daily": 10.0, "weekly": 600.0}
RED_DAYS = {"daily": 3.0, "weekly": 10.0}        # the last complete round began longer ago: red
NAMES = 20                                       # so many damaged files are named in the mail; the record names all
BEAT = ("good", "first_try", "tried", "seen", "read", "held", "minutes", "error")     # of a look; no path is in them
SAVE_S = 60.0                                    # the place and the findings are written at least so often


class Stop(Exception):
    """This look ends here; the next one goes on."""


class Fault(str):
    """Why a file cannot be read, and the place: None = its footer, else [row group, column]."""
    place = None


def _roots() -> list:
    return [config.DATA_ROOT, os.path.join(os.path.dirname(config.DATA_ROOT), "clean_grouped")]


def _path(name: str) -> str:
    return os.path.join(os.path.dirname(config.DATA_ROOT), *name.split("/"))


def _files() -> list:
    """[(name from the store's root on, path, mtime)] of each parquet file, by name. A folder that cannot be listed raises:
    files that nobody looked at must not count as good."""
    def fail(e):
        raise e
    out = []
    for root in _roots():
        if not os.path.isdir(root):
            continue
        for folder, _dirs, names in os.walk(root, onerror=fail):
            for n in names:
                if n.endswith(".parquet"):
                    p = os.path.join(folder, n)
                    try:
                        t = os.stat(p).st_mtime
                    except FileNotFoundError:                  # replaced or removed while we list
                        continue
                    out.append((os.path.relpath(p, os.path.dirname(root)).replace("\\", "/"), p, t))
    return sorted(out)


def _version(path: str) -> list:
    st = os.stat(path)
    return [st.st_mtime_ns, st.st_size]


def _pick(m, path: str, turn: int) -> list:
    """The row group and the column of this turn, among the chunks that are not too large; else the smallest one."""
    size = {(g, c): m.row_group(g).column(c).total_compressed_size
            for g in range(m.num_row_groups) if m.row_group(g).num_rows for c in range(m.num_columns)}
    small = [p for p, n in size.items() if n <= CHUNK_MAX] or [min(size, key=size.get)]
    return list(small[(zlib.crc32(os.path.basename(path).encode("utf-8")) + turn) % len(small)])


def _read(f, place) -> None:
    column = f.metadata.schema.column(place[1]).path
    for _ in f.iter_batches(batch_size=1 << 16, row_groups=[place[0]], columns=[column]):
        pass


def look(path: str, page: bool, turn: int = 0, places=()) -> str:
    """'' when the file can be read, else a Fault. page: also the chunk of this turn. places: also these chunks, one that the
    file does not have any more is a fault. Raises PermissionError when another program holds the file."""
    place = None
    try:
        with pq.ParquetFile(path) as f:
            m = f.metadata
            todo = [list(p) for p in places if p is not None]
            if page and m.num_rows and m.num_columns:
                todo.append(_pick(m, path, turn))
            for place in todo:
                if place[0] >= m.num_row_groups or place[1] >= m.num_columns:
                    return _fault("the place that was damaged is not in the file", place)
                _read(f, place)
        return ""
    except (OSError, pa.ArrowException) as e:
        if blob.is_damage(e, path):
            return _fault(_why(e), place)
        if isinstance(e, OSError) and e.errno is None:         # another program has locked a part of the file
            raise PermissionError(errno.EACCES, "a part of the file is locked", path) from e
        raise                                                  # e.g. too many open files: not this file's fault


def look_at_all(path: str, stop=lambda: None) -> str:
    """'' when every chunk of the file can be read: the proof that a new version of a damaged file is good."""
    place = None
    try:
        with pq.ParquetFile(path) as f:
            for g in range(f.metadata.num_row_groups):
                for c in range(f.metadata.num_columns if f.metadata.row_group(g).num_rows else 0):
                    stop()
                    place = [g, c]
                    _read(f, place)
        return ""
    except (OSError, pa.ArrowException) as e:
        if blob.is_damage(e, path):
            return _fault(_why(e), place)
        if isinstance(e, OSError) and e.errno is None:
            raise PermissionError(errno.EACCES, "a part of the file is locked", path) from e
        raise


def _ask(path: str, check, stop) -> str:
    """One check of a file: "whole", or [the turn of the chunk or None, the places]; it goes into the record as it is."""
    if check == "whole":
        return look_at_all(path, stop)
    turn, places = check
    return look(path, turn is not None, turn or 0, places)


def _fault(why: str, place) -> Fault:
    f = Fault(why)
    f.place = place
    return f


def _why(e) -> str:
    return f"{type(e).__name__}: {' '.join(str(e).split())[:120]}"


def _kind_of(e) -> str:
    """The error without its text: for the mail."""
    n = getattr(e, "errno", None)
    return type(e).__name__ + (f" {errno.errorcode.get(n, n)}" if n else "")


# ---- the record ---------------------------------------------------------------------------------------------------

def _record() -> dict:
    """RAISES when it is there and cannot be read: written new, the damage and the dates would be lost."""
    path = os.path.join(OUT, "record.json")
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as f:
        d = json.load(f)
    if not isinstance(d, dict):
        raise ValueError("record.json holds no record")
    return d


def _on_lock(do) -> bool:
    """do() on the lock file; False while Windows refuses it, because another look has that file open to read who holds it."""
    try:
        return do()
    except PermissionError:
        return False


def _change(fn, wait_s: float = 60.0) -> dict:
    """fn(record) on the record as it is now, under the lock, and write it. Returns it."""
    end = time.monotonic() + wait_s
    while not _on_lock(lambda: writer_lock.acquire("store_audit", "the record of the store audit")):
        if time.monotonic() > end:
            raise TimeoutError("another program holds the record of the store audit")
        time.sleep(0.2)
    try:
        d = _record()
        fn(d)
        os.makedirs(OUT, exist_ok=True)
        tmp = os.path.join(OUT, f"record.json.{os.getpid()}.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=1)
        atomic_replace(tmp, os.path.join(OUT, "record.json"))  # the heartbeat may be reading it
        return d
    finally:
        while not _on_lock(lambda: writer_lock.release("store_audit") is None) and time.monotonic() < end + wait_s:
            time.sleep(0.05)


def _registered() -> set:
    return {e["source_id"] for e in registry.load()["sources"]}


def _managed(name: str) -> bool:
    try:
        return name.split("/")[1] in _registered()
    except (Exception, SystemExit) as e:                       # noqa: BLE001 - registry.load exits when it finds no file
        print(f"[store-audit] the registry cannot be read: {_why(e)}", flush=True)
        return False


def _on_record(name: str, entry: dict) -> bool:
    """Was this damaged file removed on purpose, after the last look that saw it? Yes when its source was in the registry when
    the damage was found and is out of it now; when blob.delete_store_object deleted it and ended; or when the licence removal
    log says that the whole source was retired and its store objects are deleted (tools/retire_source.py). A registry or a log
    that cannot be read is no record."""
    source = name.split("/")[1]
    try:
        known = _registered()
        if entry.get("managed") and known and source not in known:
            return True
        seen = dt.datetime.fromisoformat(entry["seen"].replace("Z", "+00:00"))
        if any(d["file"] == name and dt.datetime.fromisoformat(d["ended"].replace("Z", "+00:00")) >= seen
               for d in blob.ended_store_deletes()):
            return True
        with open(os.path.join(catalog_path.LIVE_STATE_DIR, licence_targets.REMOVAL_LOG), encoding="utf-8") as f:
            lines = [json.loads(x) for x in f if x.strip()]
        return any(r["source"] == source and RETIRED in r["what"] and dt.datetime.fromisoformat(r["at"]) >= seen for r in lines)
    except FileNotFoundError:
        return False
    except (Exception, SystemExit) as e:                       # noqa: BLE001 - it stays in red
        print(f"[store-audit] the record of removals cannot be read: {_why(e)}", flush=True)
        return False


def removed(name: str, by: str, why: str, now=None) -> str:
    """A person says that a damaged file that is gone was taken away for a good reason. '' when that is on the record now, else
    why not. The entry of the damage is kept with it; a file of that name that comes back is read whole."""
    by, why = by.strip(), why.strip()
    if not by or len(why) < 10:
        return "a name and a reason of at least 10 characters are necessary"
    if not os.path.isdir(config.DATA_ROOT):
        return "the store is not there"
    no = []

    def put(d):
        entry = d.get("damaged", {}).get(name)
        if entry is None:
            no.append("this name is not on the list of damaged files")
            return
        try:
            os.stat(_path(name))
            no.append("the file is there: put a good one in its place, and the next look ends the red line")
            return
        except FileNotFoundError:
            pass
        except OSError as e:
            no.append(f"it is not known if the file is gone ({_kind_of(e)})")
            return
        at = _z(now or _now())
        d.setdefault("signed", []).append({"file": name, "by": by, "why": why, "at": at, "damage": entry})
        d.setdefault("removed", {})[name] = at
        del d["damaged"][name]
    _change(put)
    return "".join(no)


class _Findings:
    """What this look found and did not write yet."""

    def __init__(self, kind, now):
        self.kind, self.day = kind, _z(now)
        self.clear()

    def clear(self):
        self.damaged, self.good, self.strange, self.clear_now = {}, {}, {}, {}
        self.gone, self.held, self.read, self.back = set(), set(), set(), set()

    def into(self, d: dict) -> None:
        bad, held, strange = d.setdefault("damaged", {}), d.setdefault("held", {}), d.setdefault("strange", {})
        for name, entry in self.good.items():
            if bad.get(name) == entry:                         # another look can have found one more place meanwhile
                del bad[name]
        for name, (version, fault) in self.damaged.items():
            e = bad.get(name)
            if not e or e["version"] != version:
                e = {"version": version, "places": [], "why": str(fault), "found": e["found"] if e else self.day,
                     "managed": bool(e and e.get("managed")) or _managed(name)}
            if fault.place not in e["places"]:
                e = {**e, "places": [*e["places"], fault.place]}
            e = {**e, "seen": self.day}
            e.pop("gone", None)
            bad[name] = e
        for name in self.gone:
            if name in bad and _on_record(name, bad[name]):
                del bad[name]
                d.setdefault("removed", {})[name] = self.day
            elif name in bad:
                bad[name].setdefault("gone", self.day)
        for name in self.held:
            h = held.setdefault(name, {"looks": 0, "since": self.day})
            h["looks"] += 1
        for name, entry in self.clear_now.items():
            if strange.get(name) == entry:                     # as above
                del strange[name]
        for name, (version, check, text) in self.strange.items():
            e = strange.get(name) or {"since": self.day, "version": version, "checks": []}
            checks = e["checks"] if check in e["checks"] else [*e["checks"], check]
            if e["version"] != version or "whole" in checks:
                checks = ["whole"]
            strange[name] = {"since": e["since"], "seen": self.day, "version": version, "checks": checks, "why": text}
        for name in self.back:
            d.get("removed", {}).pop(name, None)
        for name in self.gone:
            strange.pop(name, None)
        for name in self.read | self.gone:
            held.pop(name, None)


# ---- one look -----------------------------------------------------------------------------------------------------

def audit(kind: str, now=None) -> dict:
    """One look. Returns its row of the record, with all damaged files."""
    if not cutover.is_cut_over():
        return {"error": "nothing is looked at before the switch", "damaged": {}, "seen": 0, "read": 0, "held": 0}
    now, t0 = now or _now(), time.monotonic()

    def begin(d):
        row = d.setdefault(kind, {})
        row.setdefault("first_try", _z(now))
        row.update(tried=_z(now), error="the last look was cut")   # this stays when the process is stopped
        if not row.get("round"):
            since = now.timestamp() - DAY_BACK * 86400
            if row.get("good"):
                since = min(since, now.timestamp() - _age_days(row["good"], now) * 86400)
            row["round"] = {"start": _z(now), "since": since, "after": ""}
    record = _change(begin)
    this = dict(record[kind]["round"])
    found, seen, read, size, saved = _Findings(kind, now), 0, 0, 0, time.monotonic()
    held, strange, why, text = set(), set(), "", ""             # held, strange: the names of this look, each counted one time

    def stop():
        if os.path.exists(PASS_LOCK):
            raise Stop("stopped: a pass runs")
        if time.monotonic() - t0 > MAX_MIN[kind] * 60:
            raise Stop(f"stopped after {MAX_MIN[kind]:.0f} minutes")

    def save():
        def put(d):
            found.into(d)
            d[kind]["round"] = dict(this)
        out = _change(put)
        found.clear()
        return out

    def one(name, path, need) -> str:
        """Do the checks need(version) on the file. The last of them when all were good, else ''. Raises only Stop, and what
        save() raises."""
        nonlocal read, size
        version = check = None
        try:
            version = _version(path)
            for check in need(version):
                fault = _ask(path, check, stop)
                if fault:
                    break
        except FileNotFoundError:
            found.gone.add(name)
            return ""
        except PermissionError:
            if name not in held:
                found.held.add(name)
            held.add(name)
            found.read.discard(name)
            return ""
        except Stop:
            raise
        except Exception as e:                                 # noqa: BLE001 - no known damage: the next files are read too
            print(f"[store-audit] AN ERROR THAT IS NO KNOWN DAMAGE {name}: {_why(e)}", flush=True)
            found.strange[name] = (version, check or "whole", _why(e))
            strange.add(name)
            found.read.discard(name)
            return ""
        read += 1
        size += version[1]
        found.read.add(name)
        if fault:
            found.damaged[name] = (version, fault if isinstance(fault, Fault) else _fault(str(fault), None))
            print(f"[store-audit] DAMAGED {name}: {fault}", flush=True)
            save()
            return ""
        return check

    try:
        # First what is damaged, what was held and what gave a strange error, by the check that this file needs.
        # A file that was held or strange one time in this look is not asked for again in it: a good answer from another place
        # says nothing. A file that came back ("removed") goes off that list only when all of it was read.
        first, in_a_row, today, unsure = set(), 0, [now.toordinal(), []], record.get("strange", {})
        for name, e in sorted(record.get("damaged", {}).items()):
            stop()
            same = [None, e["places"]] if not e.get("gone") else "whole"
            if one(name, _path(name), lambda v, e=e, same=same: [same if v == e["version"] else "whole"]):
                found.good[name] = e
        for name in sorted(record.get("removed", {})):
            stop()
            if os.path.exists(_path(name)):
                first.add(name)
                if one(name, _path(name), lambda v: ["whole"]):
                    found.back.add(name)
                    if name in unsure:
                        found.clear_now[name] = unsure[name]
        for name in sorted({**record.get("held", {}), **unsure}):
            stop()
            if name in first | held | strange:
                continue
            first.add(name)
            e = unsure.get(name)
            if one(name, _path(name), lambda v, e=e: [today] if not e else e["checks"] if v == e["version"] else ["whole"]) and e:
                found.clear_now[name] = e
        first |= set(unsure) | held | strange
        save()
        files = _files()
        seen = len(files)
        if not seen:
            raise Stop("no store file was found")
        for name, path, mtime in files:
            if name <= this["after"] or name in first or kind == "daily" and mtime < this["since"]:
                continue
            stop()
            n = len(strange)
            one(name, path, lambda v: [today if kind == "daily" else [None, []]])
            this["after"] = name
            in_a_row = in_a_row + 1 if len(strange) > n else 0
            if in_a_row >= STRANGE_STOP:
                raise Stop(f"stopped: {in_a_row} files one after the other gave an error that is no known damage")
            if time.monotonic() - saved > SAVE_S:
                save()
                saved = time.monotonic()
    except Stop as e:
        why = str(e)
    except Exception as e:                                     # noqa: BLE001 - the record says it, and the mail
        why, text = _kind_of(e), _why(e)

    def end(d):
        found.into(d)
        row = d[kind]
        row.update(seen=seen, read=read, held=len(held), bytes=size, minutes=round((time.monotonic() - t0) / 60, 1),
                   error=why, error_text=text)
        if why:
            row["round"] = dict(this)
        else:
            row["done"], row["round"] = this["start"], None    # what changes during the round is of the next one
        if not d["strange"]:                                   # also a round of the other kind that waited only for these files
            for r in (d[k] for k in RED_DAYS if k in d):
                if r.get("done") != r.get("good"):
                    r["good"] = r["done"]
                    r["error"] = r["error"] if r.get("round") else ""
        elif not why:
            row["error"] = f"{len(d['strange']):,} file(s) gave an error that is no known damage"
    record = _change(end)
    bad = {n: e["why"] for n, e in record["damaged"].items()}
    row = {**record[kind], "damaged": bad}
    print(f"[store-audit] {kind}: {seen:,} files, {read:,} read (they hold {size / 1e9:.1f} GB), {len(held):,} held by "
          f"another program, {len(bad):,} damaged, {row['minutes']} min" + (f"; {row['error']}" if row["error"] else ""),
          flush=True)
    return row


# ---- the morning mail ---------------------------------------------------------------------------------------------

def beat_value() -> dict:
    """What the heartbeat carries. RAISES on a broken record."""
    if not cutover.is_cut_over():
        return {"since": None, "looks": {}}
    d = _record()
    bad = d.get("damaged", {})
    return {"since": _z(dt.datetime.fromtimestamp(os.stat(cutover.FLAG_PATH).st_mtime, dt.timezone.utc)),
            "looks": {k: {x: d[k].get(x) for x in BEAT if x in d[k]} for k in RED_DAYS if k in d}, "bad": len(bad),
            "strange": len(d.get("strange", {})),
            "damaged": {n: e["why"] + (f"; gone, no record of its removal, since {e['gone'][:10]}" if e.get("gone") else "")
                        for n, e in sorted(bad.items())[:NAMES]},
            "held": sum(1 for h in d.get("held", {}).values() if h["looks"] >= HELD_LOOKS)}


def mail_lines(value, now, managed=None, gated=None) -> tuple:
    """(for the red box, for the list); nothing before the switch. A file is named only when its folder is a source of the
    registry (`managed`) that is not withheld (`gated`); None for either = no file is named."""
    looks = value.get("looks") if isinstance(value, dict) else None
    if not isinstance(looks, dict):
        return ["Our own store files: the record of the audit cannot be read, so damage is unknown."], []
    if not value.get("since"):
        return [], []
    red, lines = [], []
    if value.get("bad"):
        red.append(f"{value['bad']:,} FILE(S) OF OUR OWN STORE CANNOT BE READ. Put them back from the backup copy before the "
                   f"backups are rotated, then run the source. A file that is gone for a good reason: see updater/store_audit.py.")
        said = 0
        for n, w in sorted((value.get("damaged") or {}).items()):
            source = (n.split("/") + [""])[1]
            if managed is not None and gated is not None and source in managed and source.lower() not in gated:
                red.append(f"{n}: {w}")
                said += 1
        if value["bad"] > said:
            red.append(f"{value['bad'] - said:,} of them not named here; data/_store_audit/record.json on the server names all")
    if value.get("held"):
        red.append(f"{value['held']:,} store file(s) could not be looked at in {HELD_LOOKS} looks or more, one after the other: "
                   f"another program holds them.")
    if value.get("strange"):
        red.append(f"{value['strange']:,} store file(s) gave an error that is no known damage: nobody knows if they are good. "
                   f"data/_store_audit/record.json on the server names them.")
    for kind, days in RED_DAYS.items():
        r = looks.get(kind) or {}
        start = r.get("good") or r.get("first_try") or value["since"]
        text = (f"{kind} look at our store files: "
                + (f"each file looked at since {r['good'][:16]}Z" if r.get("good") else "never complete")
                + (f"; last try {str(r.get('tried'))[:16]}Z: {r.get('read', 0):,} of {r.get('seen', 0):,} files read, "
                   f"{r.get('held', 0):,} held, {r.get('minutes', 0)} min" if r.get("tried") else "")
                + (f"; {r['error']}" if r.get("error") else ""))
        if _age_days(start, now) > days:
            red.append(f"{text}; older than {days:.0f} days")
        else:
            lines.append("  " + text)
    return red, [*lines, ""] if lines else []


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], allow_abbrev=False)
    ap.add_argument("kind", choices=[*sorted(MAX_MIN), "removed"])
    ap.add_argument("name", nargs="?", help="removed: the damaged file that is gone, as the record names it")
    ap.add_argument("--by", default="", help="removed: who says it")
    ap.add_argument("--why", default="", help="removed: the reason")
    a = ap.parse_args(argv)
    if (a.kind == "removed") != bool(a.name) or a.kind != "removed" and (a.by or a.why):
        ap.error("a name, --by and --why belong to 'removed', and only to it")
    if not cutover.is_cut_over():
        print("[store-audit] before the switch: not started", flush=True)
        return 0
    if a.kind == "removed":
        no = removed(a.name, a.by, a.why)
        print(f"[store-audit] {a.name}: " + (f"NOT DONE, {no}" if no else "its removal is on record"), flush=True)
        return 1 if no else 0
    if os.path.exists(PASS_LOCK):
        print("[store-audit] a pass runs: not started", flush=True)
        return 0
    row = _record().get("weekly") or {}
    if a.kind == "weekly" and _age_days(row.get("done"), _now()) < WEEK_REST:
        print(f"[store-audit] the weekly round of {row['done']} is complete: not started", flush=True)
        return 0
    row = audit(a.kind)
    return 1 if row["damaged"] or row["error"] else 0


if __name__ == "__main__":
    sys.exit(main())
