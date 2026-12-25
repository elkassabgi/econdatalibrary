"""Read whole PxWeb tables from the publisher into a folder, in pieces: every value of every list.

    python tools/load_pxweb_whole.py --source scb --tables LIST --out FOLDER [--most N] [--only LIST=CODE,CODE]
    python tools/load_pxweb_whole.py --source scb --out FOLDER --check [--tables LIST]

The updater asks a table above its cell limit for all periods but ONE value of each other list (scb.py `_build_query`,
ingest_scb.py `query_table`), so a large table is held in part. This program reads such a table whole. It writes only
into FOLDER: no store, no catalogue, no key. The write to the store is another program with its own review.

LIST has one table a line: the publisher's path, for example `HA/HA0201/HA0201B/ImpTotalKNMan`. For each table:
  meta.json     the publisher's metadata as it came, and the plan (limits, pieces)
  pieces.jsonl  one line for each finished piece: number, cells asked, cells received, how many are empty or zero, the
                publisher's `updated` time, the place and the sha256 in pieces.bin. The last line of a number counts
  pieces.bin    the answers as they came, one gzip member for each piece
  done.json     written last: cells asked = cells received = the product of the lists that the publisher has NOW, and all
                pieces from one version of the table; else it is not written

Stop and go on: a line is written after its piece is safe on the disk; a second start cuts what has no line and goes on
with the first piece that is missing. The metadata is read again before a table goes on and before it is finished. New
codes in one list (a new month) are read into the folder `plus` of the table; any other change of the lists begins the
table again, and its old folder gets another name. A file STOP in FOLDER ends the run after the piece at hand.
Polite: one request at a time, a gap after each answer, one process for each source. HTTP 403 or 429 ends the run and
no other run starts on that UTC day; that mark and the lock are in one place of this computer for all FOLDERs. A server error is asked again after 30, 120 and 300 s, then the run ends.
An answer with other codes, another number of cells or another order than asked ends the run: it is a fault, not a note.

Exit codes: 0 all tables of LIST are done, 1 a table was refused by the publisher, or is still not of one version (the
next start reads its old pieces again), or --check found a fault or a table of LIST that is not finished, 3 stopped
for the day by the publisher, 4 the publisher does not answer or answers wrongly, 5 ended on request (STOP, --most, a
closed window, little disk)."""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import itertools
import json
import os
import re
import shutil
import sys
import tempfile
import time
from math import ceil, prod
from urllib.parse import quote

# cells and values in one answer that we ask (the publisher's own limits are in the notes), the gap in seconds
SOURCES = {
    # `?config` on 2026-12-24: 150,000 cells, 110,000 values, 30 calls in 10 s
    "scb": {"base": "https://api.scb.se/OV0104/v1/doris/en/ssd", "cells": 150_000, "values": 110_000, "gap": 2.15},
    # API guide: 800,000 cells, 30 calls a minute
    "ssb": {"base": "https://data.ssb.no/api/v0/en/table", "cells": 400_000, "values": 100_000, "gap": 2.5},
    "statfin": {"base": "https://pxdata.stat.fi/PxWeb/api/v1/en/StatFin", "cells": 108_000, "values": 50_000, "gap": 2.15},
    "stat_estonia": {"base": "https://andmed.stat.ee/api/v1/en/stat", "cells": 500_000, "values": 50_000, "gap": 2.15},
    "hagstofa": {"base": "https://px.hagstofa.is/pxen/api/v1/en", "cells": 100_000, "values": 50_000, "gap": 2.15},
}
UA = {"User-Agent": "catalogue-list-reader/1.0"}
WAITS = (30, 120, 300)
ROUNDS = 3                   # how often the old pieces are read again when the publisher changes a table during the reading


class Stop(Exception):
    def __init__(self, code: int, why: str):
        super().__init__(why)
        self.code = code


class Refused(Exception):
    """The publisher has no such table, or refuses the question (400, 404)."""


class Unfinished(Exception):
    """The table is read, but not of one version."""


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def folder_of(out: str, source: str, table: str, only: dict | None = None) -> str:
    """The folder of a table. A reading of a part (`only`) has its own folder."""
    name = table + (json.dumps(only, sort_keys=True) if only else "")
    leaf = re.sub(r"[^A-Za-z0-9_.-]", "_", table.rsplit("/", 1)[-1])[:60]
    return os.path.join(out, source, f"{leaf}_{hashlib.sha256(name.encode()).hexdigest()[:8]}")


def lists_of(meta: dict, only: dict | None = None) -> list[tuple[str, list[str]]]:
    """[(list, its codes)] in the publisher's order; of the lists in `only` just the codes named there."""
    v = meta.get("variables") if isinstance(meta, dict) else None
    if not v or any(not x.get("values") or len(set(x["values"])) != len(x["values"]) for x in v):
        raise Refused("the metadata names no list, an empty list, or a list with one code two times")
    lists = [(x["code"], [str(c) for c in x["values"]]) for x in v]
    for code, want in (only or {}).items():
        have = dict(lists).get(code, [])
        if not want or set(want) - set(have):
            raise Refused(f"the table has no list {code} with {sorted(set(want) - set(have))[:3]}")
    return [(c, [x for x in vals if x in only[c]] if only and c in only else vals) for c, vals in lists]


def plan(sizes: list[int], cells: int, values: int) -> list[int]:
    """The step of each list: a piece holds `step` codes of it. The steps with the fewest pieces are taken.

    Some lists are whole in each piece, one is cut into runs, the others give one code. All choices are tried."""
    best = None
    n = len(sizes)
    for whole in itertools.product((False, True), repeat=n):
        inner = prod(s for s, w in zip(sizes, whole) if w)
        if inner > cells:
            continue
        for cut in [i for i in range(n) if not whole[i]] or [None]:
            step = [s if w else 1 for s, w in zip(sizes, whole)]
            if cut is not None:
                step[cut] = min(sizes[cut], cells // inner)
                step[cut] = min(step[cut], values - (sum(step) - step[cut]))
            if min(step) < 1 or sum(step) > values:
                continue
            count = prod(ceil(s / k) for s, k in zip(sizes, step))
            if best is None or count < best[0]:
                best = (count, step)
    if best is None:
        raise Refused("no piece fits the limits")
    return best[1]


def piece(lists, step, number: int) -> list[tuple[str, list[str]]]:
    """The codes of piece `number`; the last list changes first."""
    out = []
    for (code, vals), k in reversed(list(zip(lists, step))):
        number, at = divmod(number, ceil(len(vals) / k))
        out.append((code, vals[at * k:(at + 1) * k]))
    if number:
        raise IndexError("no such piece")
    return out[::-1]


def read_answer(body: bytes, asked) -> dict:
    """{asked, received, empty, zero, updated}, or ValueError when the answer is not what was asked."""
    j = json.loads(body.decode("utf-8-sig"))
    if j.get("id") != [c for c, _ in asked]:
        raise ValueError(f"lists {j.get('id')}, asked {[c for c, _ in asked]}")
    for (code, vals), size in zip(asked, j["size"], strict=True):
        index = j["dimension"][code]["category"]["index"]
        got = index if isinstance(index, list) else [c for c, _ in sorted(index.items(), key=lambda x: x[1])]
        if got != vals or size != len(vals):
            raise ValueError(f"list {code}: {len(got)} codes, {len(vals)} asked, or another order")
    want, v = prod(len(x) for _, x in asked), j["value"]
    if isinstance(v, dict):                      # json-stat2 may name only the filled cells
        if any(not 0 <= int(i) < want for i in v):
            raise ValueError("a cell outside the lists")
        v = [v.get(str(i)) for i in range(want)]
    if len(v) != want:
        raise ValueError(f"{len(v)} cells, {want} asked")
    return {"asked": want, "received": len(v), "empty": sum(x is None for x in v), "zero": sum(x == 0 for x in v if x is not None),
            "updated": j.get("updated")}


class Http:
    def __init__(self, source: str, session=None, sleep=time.sleep, marks=()):
        self.s, self.sleep, self.marks = SOURCES[source], sleep, marks
        if session is None:
            import requests                                              # noqa: PLC0415
            session = requests.Session()
        self.session = session

    def ask(self, table: str, query=None) -> bytes:
        url = self.s["base"] + "/" + "/".join(quote(p) for p in table.split("/"))
        why = ""
        for wait in (*WAITS, None):
            if any(os.path.exists(m) for m in self.marks):
                raise Stop(5, "a mark for quiet hours is set")
            try:
                if query is None:
                    r = self.session.get(url, headers=UA, timeout=120)
                else:
                    r = self.session.post(url, headers=UA, timeout=300, json={
                        "query": [{"code": c, "selection": {"filter": "item", "values": v}} for c, v in query],
                        "response": {"format": "json-stat2"}})
                code, body = r.status_code, r.content
            except Exception as e:                                       # noqa: BLE001 - the network, asked again
                code, body, why = 0, b"", type(e).__name__
            self.sleep(self.s["gap"])
            if code == 200:
                return body
            if code in (403, 429):
                raise Stop(3, f"HTTP {code}")
            if code and code < 500:
                raise Refused(f"HTTP {code}")
            why = why if not code else f"HTTP {code}"
            if wait is not None:
                print(f"  {why}, asked again in {wait} s", flush=True)
                self.sleep(wait)
        raise Stop(4, f"no answer: {why}")


def read_meta(http, table: str) -> dict:
    body = http.ask(table)
    try:
        return json.loads(body.decode("utf-8-sig"))
    except ValueError as e:
        raise Stop(4, f"{table}: the metadata is not JSON: {e}") from None


def added(old, new) -> dict | None:
    """What the lists `new` have more than `old`: {} nothing, {list: codes} new codes in ONE list, None another change."""
    if [c for c, _ in old] != [c for c, _ in new]:
        return None
    more = {}
    for (code, a), (_, b) in zip(old, new):
        had = set(a)
        if [x for x in b if x in had] != a:
            return None
        if len(b) > len(a):
            more[code] = [x for x in b if x not in had]
    return more if len(more) < 2 else None


def durable(path: str, data: bytes) -> None:
    with open(path + ".tmp", "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(path + ".tmp", path)


def ledger(folder: str) -> tuple[dict, int]:
    """({piece: its last line}, bytes of pieces.jsonl that are whole lines)"""
    got, end = {}, 0
    try:
        with open(os.path.join(folder, "pieces.jsonl"), "rb") as f:
            for line in f:
                if not line.endswith(b"\n"):
                    break
                x = json.loads(line)
                got[x["n"]] = x
                end += len(line)
    except FileNotFoundError:
        pass
    return got, end


def load_table(http, folder: str, table: str, left, stop, only: dict | None = None, plus_for: str | None = None) -> str:
    """Read `table`. `left`: a list with one number, the pieces that this run may still read.
    `plus_for`: only for the folder `plus`, whose codes come from metadata that was read just before: the newest version of
    the table that the main folder has. Older pieces are read again."""
    again = plus_for is None
    if os.path.exists(os.path.join(folder, "done.json")):
        with open(os.path.join(folder, "done.json"), encoding="utf-8") as f:
            d = json.load(f)                     # no "plus" in it: from the first program, which did not read the lists again
        if "plus" in d and (again or d["versions"][0] >= plus_for):
            return "already done"
    mp = os.path.join(folder, "meta.json")
    if os.path.exists(mp):
        with open(mp, encoding="utf-8") as f:
            m = json.load(f)
        if (m["table"], m.get("only")) != (table, only):
            raise Stop(4, f"{folder} belongs to {m['table']}")
        if again and added(lists_of(m["answer"], only), lists_of(read_meta(http, table), only)) is None:
            begin_again(folder, table)
    if not os.path.exists(mp):
        os.makedirs(folder, exist_ok=True)
        meta = read_meta(http, table)
        lists = lists_of(meta, only)
        m = {"table": table, "only": only, "read": now(), "limits": [http.s["cells"], http.s["values"]],
             "step": plan([len(v) for _, v in lists], http.s["cells"], http.s["values"]), "answer": meta}
        durable(mp, json.dumps(m, ensure_ascii=False).encode())
    lists, step = lists_of(m["answer"], only), m["step"]
    total = prod(ceil(len(v) / k) for (_, v), k in zip(lists, step))
    cells = prod(len(v) for _, v in lists)
    got, whole = ledger(folder)
    bp, lp = os.path.join(folder, "pieces.bin"), os.path.join(folder, "pieces.jsonl")
    end = max((x["at"] + x["len"] for x in got.values()), default=0)
    with open(bp, "ab") as b, open(lp, "ab") as ln:
        if b.seek(0, os.SEEK_END) < end:
            raise Stop(4, f"{table}: pieces.bin is shorter than its list says")
        b.truncate(end)
        ln.truncate(whole)

        def one(n):
            stop()
            if left[0] < 1:
                raise Stop(5, "the wanted number of pieces is read")
            asked, t0 = piece(lists, step, n), time.monotonic()
            body = http.ask(table, asked)
            try:
                x = read_answer(body, asked)
            except (ValueError, KeyError, TypeError) as e:
                raise Stop(4, f"{table} piece {n}: the answer is not what was asked: {e}") from None
            z = gzip.compress(body, 6, mtime=0)
            at = b.seek(0, os.SEEK_END)
            b.write(z)
            b.flush()
            os.fsync(b.fileno())
            x = {"n": n, **x, "at": at, "len": len(z), "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(), "utc": now(),
                 "s": round(time.monotonic() - t0, 1)}
            ln.write(json.dumps(x).encode() + b"\n")
            ln.flush()
            os.fsync(ln.fileno())
            got[n] = x
            left[0] -= 1

        for n in range(total):
            if n not in got:
                one(n)
        def newest():
            return max((x["updated"] or "" for x in got.values()), default="")

        def refresh(at_least):                   # the publisher changed the table while it was read
            for _ in range(ROUNDS):
                new = max(newest(), at_least)
                old = [n for n, x in sorted(got.items()) if (x["updated"] or "") != new]
                if not old:
                    break
                print(f"  {table}: {len(old)} pieces are from an older version, read again", flush=True)
                for n in old:
                    one(n)

        refresh(plus_for or "")
        plus, n = None, cells
        if again:
            meta = read_meta(http, table)
            more = added(lists, lists_of(meta, only))
            if more:                             # a new month, for example
                plus = read_plus(http, folder, table, left, stop, {**(only or {}), **more}, newest())
                for _ in range(ROUNDS):          # the main folder and `plus` must be of one version too
                    if plus["versions"] == [newest()]:
                        break
                    refresh(plus["versions"][0])
                    plus = read_plus(http, folder, table, left, stop, {**(only or {}), **more}, newest())
                n += plus["cells"]
    if again and more is None:                   # the files are closed here, so the folder can get another name
        begin_again(folder, table)
        raise Unfinished("the publisher changed the lists during the reading, the table begins again at the next start")
    if again and n != prod(len(v) for _, v in lists_of(meta, only)):
        raise Stop(4, f"{table}: {n} cells read, the publisher's lists have another number")
    s = {k: sum(x[k] for x in got.values()) for k in ("asked", "received", "empty", "zero", "len", "bytes")}
    if sorted(got) != list(range(total)) or not s["asked"] == s["received"] == cells:
        raise Stop(4, f"{table}: {cells} cells in the lists, {s['asked']} asked, {s['received']} received")
    versions = {x["updated"] or "" for x in got.values()} | set(plus["versions"] if plus else [])
    if len(versions) != 1:
        raise Unfinished(f"the pieces are of {len(versions)} versions, the old ones are read again at the next start")
    durable(os.path.join(folder, "done.json"), json.dumps({
        "table": table, "done": now(), "pieces": total, "cells": cells, **s, "versions": sorted(versions), "plus": bool(plus),
        "first": min(x["utc"] for x in got.values()), "last": max(x["utc"] for x in got.values())}, ensure_ascii=False).encode())
    return (f"{total} pieces, {cells:,} cells asked and received, {s['empty']:,} empty, {s['zero']:,} zero"
            + (f", and {plus['cells']:,} cells of new codes" if plus else ""))


def read_plus(http, folder: str, table: str, left, stop, only: dict, version: str) -> dict:
    """The new codes, in the folder `plus`; its done.json."""
    sub = os.path.join(folder, "plus")
    if os.path.exists(os.path.join(sub, "meta.json")):
        with open(os.path.join(sub, "meta.json"), encoding="utf-8") as f:
            if json.load(f).get("only") != only:                             # one more month came
                begin_again(sub, table)
    load_table(http, sub, table, left, stop, only, plus_for=version)
    return done_of(sub)


def begin_again(folder: str, table: str) -> None:
    """The folder of an open reading gets another name; nothing is deleted."""
    new = next(x for n in itertools.count(1) if not os.path.exists(x := f"{folder}.old_{n}"))
    os.rename(folder, new)
    print(f"  {table}: other lists at the publisher; the old reading is now {os.path.basename(new)}", flush=True)


def done_of(folder: str) -> dict:
    """done.json of a finished reading, or ValueError: a reading without it, or of more than one version, is not used."""
    try:
        with open(os.path.join(folder, "done.json"), encoding="utf-8") as f:
            d = json.load(f)
    except FileNotFoundError:
        raise ValueError("not finished") from None
    if "plus" not in d:
        raise ValueError("from the first program: the lists were not read again")
    if len(d["versions"]) != 1:
        raise ValueError(f"{len(d['versions'])} versions of the table in one reading")
    return d


def answers(folder: str):
    """(asked lists, answer) of each piece of a finished table, proved by its sha256. For the programs that come after."""
    d = done_of(folder)
    with open(os.path.join(folder, "meta.json"), encoding="utf-8") as f:
        m = json.load(f)
    lists, (got, _) = lists_of(m["answer"], m.get("only")), ledger(folder)
    with open(os.path.join(folder, "pieces.bin"), "rb") as b:
        for n, x in sorted(got.items()):
            b.seek(x["at"])
            body = gzip.decompress(b.read(x["len"]))
            if hashlib.sha256(body).hexdigest() != x["sha256"]:
                raise ValueError(f"piece {n} is damaged")
            yield piece(lists, m["step"], n), body
    if d.get("plus"):
        yield from answers(os.path.join(folder, "plus"))


def check(folder: str) -> str | None:
    """None, or what is wrong with a finished table. Reads each answer again from the disk."""
    try:
        parts = [done_of(folder)]
        if parts[0].get("plus"):
            parts.append(done_of(os.path.join(folder, "plus")))
        cells = pieces = 0
        for asked, body in answers(folder):
            cells += read_answer(body, asked)["received"]
            pieces += 1
        want = sum(d["cells"] for d in parts), sum(d["pieces"] for d in parts)
        return None if (cells, pieces) == want else f"{cells} cells in {pieces} pieces, {want[0]} in {want[1]} noted"
    except Exception as e:                                               # noqa: BLE001 - every fault is reported
        return f"{type(e).__name__}: {e}"


def lock(path: str):
    """One process for each source: the lock is the open file, so it ends with the process."""
    f = open(path, "a+b")                                                # noqa: SIM115
    try:
        if os.name == "nt":
            import msvcrt                                                # noqa: PLC0415
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl                                                 # noqa: PLC0415
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        raise Stop(5, "another process reads this source") from None
    return f


def main(argv=None, session=None, sleep=time.sleep) -> int:
    ap = argparse.ArgumentParser(allow_abbrev=False)
    ap.add_argument("--source", required=True, choices=sorted(SOURCES))
    ap.add_argument("--out", required=True)
    ap.add_argument("--tables")
    ap.add_argument("--most", type=int, default=10**9, help="pieces that this run may read")
    ap.add_argument("--only", action="append", default=[], metavar="LIST=CODE,CODE",
                    help="of this list only these codes (new periods, for example); the reading has its own folder")
    ap.add_argument("--min-free-gb", type=int, default=50, help="the run ends when the disk of FOLDER has less")
    ap.add_argument("--mark", action="append", default=[], help="a file that ends the run while it exists")
    ap.add_argument("--state", default=os.path.join(tempfile.gettempdir(), "pxweb_load_state"),
                    help="where the lock and the mark of a stopped day are: the same for all runs on a computer")
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args(argv)
    root = os.path.join(a.out, a.source)
    only = {k: sorted(set(v.split(","))) for k, _, v in (x.partition("=") for x in a.only)} or None
    if len(only or {}) != len(a.only):
        ap.error("--only names one list two times")
    if not a.tables and not a.check:
        ap.error("--tables or --check")
    tables = []
    if a.tables:
        with open(a.tables, encoding="utf-8") as f:
            tables = list(dict.fromkeys(x.strip() for x in f if x.strip() and not x.startswith("#")))
    if a.check:
        names = [os.path.basename(folder_of(a.out, a.source, t, only)) for t in tables] or sorted(
            n for n in os.listdir(root) if ".old_" not in n and os.path.exists(os.path.join(root, n, "done.json")))
        bad = [(n, w) for n in names if (w := check(os.path.join(root, n)))]
        for n, w in bad:
            print("FAULT", n, w)
        print(f"{len(names)} tables read again from the disk, {len(bad)} with a fault")
        return 1 if bad or not names else 0
    os.makedirs(root, exist_ok=True)
    os.makedirs(a.state, exist_ok=True)
    day, refused, open_ = os.path.join(a.state, a.source + "_stopped_day.txt"), [], []

    def stop():
        if os.path.exists(os.path.join(a.out, "STOP")) or any(os.path.exists(m) for m in a.mark):
            raise Stop(5, "STOP or a mark for quiet hours")
        if shutil.disk_usage(root).free < a.min_free_gb * 10**9:
            raise Stop(5, f"less than {a.min_free_gb} GB free")

    try:
        held = lock(os.path.join(a.state, a.source + ".lock"))
        try:
            if os.path.exists(day):
                with open(day, encoding="utf-8") as f:
                    if f.read().strip() == now()[:10]:
                        raise Stop(3, "the publisher stopped us today")
            http, left = Http(a.source, session, sleep, a.mark), [a.most]
            for i, t in enumerate(tables, 1):
                stop()
                try:
                    said = load_table(http, folder_of(a.out, a.source, t, only), t, left, stop, only)
                    print(f"{now()} [{i}/{len(tables)}] {t}: {said}", flush=True)
                except Unfinished as e:
                    open_.append(t)
                    print(f"{now()} [{i}/{len(tables)}] {t}: NOT FINISHED: {e}", flush=True)
                except Refused as e:
                    refused.append(t)
                    print(f"{now()} [{i}/{len(tables)}] {t}: REFUSED {e}", flush=True)
                    if len(refused) >= 3 and refused[-3:] == tables[i - 3:i]:
                        raise Stop(4, "three tables in a row were refused") from None
        except Stop as e:
            if e.code == 3 and str(e).startswith("HTTP"):
                durable(day, now()[:10].encode())
            raise
        finally:
            held.close()
    except Stop as e:
        print(f"{now()} END {e.code}: {e}", flush=True)
        return e.code
    print(f"{now()} END: {len(tables)} tables, refused {len(refused)}: {refused}, not finished {len(open_)}: {open_}", flush=True)
    return 1 if refused or open_ else 0


if __name__ == "__main__":
    sys.exit(main())
