#!/usr/bin/env python3
"""cnb: read the bank's year files 1991 to today once and replace the stored history.

WHAT IT REPAIRS (measured 2026-12-24). The first loader (jobs/ingest_cnb.py) read the column names of a year file
from its FIRST header line only. The Czech National Bank writes a new header line in the middle of a file when its
list of currencies changes (1991, 1993, 1995, 1997, 1998, 2005, 2009, 2022). From that line on the values went to
the wrong currencies: 13,350 stored values were another currency's rate (GBP of 2005-12-22 was 28.865, the bank
says 42.398), 754 had no counterpart at all (RUB after 2022-03-01) and 2,800 were absent. The daily fetcher reads
each header, but it asks for the newest years only, so it never came back to these days.

  build    ONE GET per year at --rate seconds (default 2), or --bank DIR (files kept by an earlier build). Checks
           each header block, builds the new parquet, compares it with the stored one by year and currency, and
           writes everything to --out: bank/<year>.txt, bank/SHA256.tsv, old.parquet, cnb.parquet, changes.tsv,
           plan.json. Writes nothing to the store. The stored file is read from R2 or given with --old FILE.
  apply    --out DIR --plan-sha S (the SHA-256 of plan.json that a reviewer passed). Backs up the served parquet
           and every served CSV of the source, replaces the parquet, makes the CSVs again, then proves them.
           It needs no catalogue and no checkout with data: the CSV text is made here, and apply refuses before the
           write unless the same function makes every CSV that is served now, byte for byte, up to the last day of that
           CSV, from one of three: the served parquet, the new one, or the first loader's reading of the bank's files
           (what is served before the first repair, and what a stopped apply leaves).
           WHEN IT STOPS HALF-WAY, or a daily run brought old values back: build and apply again with a new --out.
  prove    read only: every served CSV and the served parquet against the new file. Exit 0 only when all are equal.
  mirror   --out DIR --mirror FILE, only after an apply with a good proof: replaces a local copy of the parquet
           (backed up first).
  restore  --out DIR: puts the backup of apply back on R2 (only while the served parquet is the one apply wrote, or
           already the old one: it can be run again); with --mirror FILE it puts the local copy back too (only while that is the one mirror wrote).

THE LOCAL COPY is written to a new file beside it and swapped in one step. mirror and restore refuse while
logs/local_heavy.lock of that checkout exists (the file is looked for, never opened). When another program holds the
copy open, Windows refuses the swap: 5 tries in 10 seconds, then exit 3, and the old copy is still whole.

STORE ACCESS: core/r2_util.py of the live checkout, function client(), as the desktop tools use it. It loads the
credentials in its own process. This tool opens no credential file, takes none as an argument and prints none; an error
of the store client is printed as its code only, because its text can hold the address of the account.

WHAT build REFUSES: a header cell that is not "<amount> <CODE>", a currency twice in one header, a data line with
another number of cells than its header, a day twice, out of order or of another year, a past year with fewer than
240 days; a change on a day that does not stand under a SECOND or later header of its file (only a tail after the
newest stored day may be added); a year with changes that is not in LISTED; a stored id that would vanish.

ONLY THE INVENTED VALUES GO AWAY. No id disappears: BEC, ISK, RUB, ROL and XCU keep the days that the bank
published. Their first and last day in the catalogue can then be too wide until the catalogue's own date tool
runs; this tool does not write the catalogue and not the updater's state (a state cursor that is later than the
data of a dead currency holds nothing back: cnb asks by year, not by cursor).

THE DAILY RUN writes the same object with a plain read-modify-write, so a run that read the OLD file before this
write and wrote after it would bring the old values back without an error. Three things stand against that:
apply asks tools/ci_writer_gate.py first and goes on only when it says CLEAR (no run in flight, none due); the
write is one conditional PUT on the ETag that build measured, so a daily run between build and apply refuses it
(build again); and prove is run once more after the next daily run. Before T0 only: after it apply refuses.

Exit: 0 done, 1 the publisher or the store did not answer (nothing written), 2 refused (nothing written), 3 a check
failed after the write, or it is not known if the write was done (run prove)."""
from __future__ import annotations

import argparse
import collections
import csv
import datetime as dt
import gzip
import hashlib
import importlib.util
import io
import json
import math
import os
import re
import subprocess
import sys
import time
import urllib.parse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import pyarrow as pa                                                   # noqa: E402
import pyarrow.parquet as pq                                           # noqa: E402

from core import catalog_path, cutover                                               # noqa: E402
from updater import blob, merge                                        # noqa: E402
from updater.strategies.fetchers import cnb as C                       # noqa: E402

LISTED = (1991, 1993, 1995, 1997, 1998, 2005, 2009, 2022)              # the files with more than one header line
FIRST_YEAR = C.EARLIEST_YEAR
MIN_DAYS = 240
UA = {"User-Agent": "econdatalibrary-history-repair/1.0"}
GATE = os.path.join(ROOT, "tools", "ci_writer_gate.py")
STORE_KEY = f"clean_full/{C.SOURCE}/{C.FILE}"
CSV_PREFIX = "series/" + urllib.parse.quote(f"{C.SOURCE}:", safe="")
_HEAD = re.compile(r"(\d+) ([A-Z]{3})")
OK, NO_ANSWER, REFUSED, DEFECT = 0, 1, 2, 3
PROVED = "applied_and_proved.txt"                                      # apply writes it last, restore removes it first


class NotKnown(Exception):
    """The store gave no answer to the write nor to the question after it."""


class Refused(Exception):
    """A check says no. Nothing was written to the store."""


def sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def code_of(e: BaseException) -> str:
    """An error as a short word: the store's error code or the class name, never the text of a client error."""
    r = getattr(e, "response", None)
    return str((r.get("Error") or {}).get("Code") or type(e).__name__) if isinstance(r, dict) else type(e).__name__


def say(m: str) -> None:
    print(f"[cnb-history] {m}", flush=True)


def write(path: str, data: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".part", "wb") as fh:
        fh.write(data)
    os.replace(path + ".part", path)


def read(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


# ---- the bank's files --------------------------------------------------------------------------------------------

def check_year(text: str, year: int, this_year: int) -> dict:
    """{date: number of the header block it stands under}. Raises Refused on anything that is not understood."""
    n_cells, block, days, last = 0, 0, {}, None
    for no, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        cells = [c.strip() for c in line.split("|")]
        if cells[0] == "Date":
            codes = []
            for c in cells[1:]:
                m = _HEAD.fullmatch(c)
                if not m or int(m[1]) <= 0:
                    raise Refused(f"{year} line {no}: header cell {c!r} is not '<amount> <CODE>'")
                codes.append(m[2])
            if len(set(codes)) != len(codes) or not codes:
                raise Refused(f"{year} line {no}: a currency stands twice in one header, or none does")
            n_cells, block = len(cells), block + 1
            continue
        if not block:
            raise Refused(f"{year} line {no}: a data line before the first header")
        if len(cells) != n_cells:
            raise Refused(f"{year} line {no}: {len(cells)} cells under a header of {n_cells}")
        try:
            d, m, y = map(int, cells[0].split("."))
            day = dt.date(y, m, d)
        except ValueError:
            raise Refused(f"{year} line {no}: {cells[0]!r} is not a day") from None
        if day.year != year or (last and day <= last):
            raise Refused(f"{year} line {no}: {day} is of another year, repeated or out of order")
        days[day] = block
        last = day
    if len(days) < MIN_DAYS and year < this_year:
        raise Refused(f"{year}: only {len(days)} days in the file")
    return days


def fetch(year: int) -> bytes:
    import requests                                                    # noqa: PLC0415
    for a in range(3):
        try:
            r = requests.get(f"{C.BASE}?year={year}", headers=UA, timeout=(10, 120))
            if r.status_code == 200 and r.content.lstrip(b"\xef\xbb\xbf").startswith(b"Date|"):
                return r.content
            why = f"HTTP {r.status_code}, {len(r.content)} bytes"
        except requests.RequestException as e:
            why = type(e).__name__
        say(f"{year}: {why}")
        time.sleep(5 * (a + 1))
    raise ConnectionError(f"{year}: no year file")


def bank_rows(texts: dict, parse=C._parse_year) -> tuple[dict, dict]:
    """({(series_key, date): value}, {date: header block}) of all files, by the fetcher's own parser."""
    this_year, rows, blocks = max(texts), {}, {}
    for y in sorted(texts):
        days = check_year(texts[y], y, this_year)
        blocks.update(days)
        for k, d, v in parse(texts[y]):
            if (k, d) in rows or d not in days or not math.isfinite(v) or v <= 0:
                raise Refused(f"{y}: {k} {d} {v}: twice, outside the file, or not a rate")
            rows[(k, d)] = v
    return rows, blocks


def first_loader_rows(out: str, plan: dict) -> dict:
    """What the first loader made of the bank's files of this build: only the first header line of each file counts."""
    raw = read(os.path.join(out, "bank", "SHA256.tsv")).decode()
    if sha(raw.rstrip("\n").encode()) != plan["bank_sha256"]:
        raise Refused("bank/SHA256.tsv is not the one of plan.json")
    rows = {}
    for name, digest, _ in (ln.split("\t") for ln in raw.splitlines()):
        b = read(os.path.join(out, "bank", name))
        if sha(b) != digest:
            raise Refused(f"bank/{name} is not the one of plan.json")
        head, *rest = b.decode("utf-8-sig").splitlines()
        rows.update({(k, d): v for k, d, v in C._parse_year("\n".join([head] + [x for x in rest if not x.startswith("Date")]))})
    return rows


# ---- the comparison ----------------------------------------------------------------------------------------------

def as_rows(tbl) -> dict:
    out = dict(zip(zip(tbl["series_key"].to_pylist(), tbl["obs_date"].to_pylist()), tbl["value"].to_pylist()))
    if len(out) != tbl.num_rows:
        raise Refused("the stored file has a (series, day) twice")
    return out


def compare(old: dict, new: dict, blocks: dict) -> list[tuple]:
    """[(series_key, day, 'changed'|'removed'|'added', old, new)]. Raises Refused outside the known fault."""
    newest = max(d for _, d in old)
    diff = []
    for kd in sorted(old.keys() | new.keys()):
        a, b = old.get(kd), new.get(kd)
        if a == b:
            continue
        what = "added" if a is None else "removed" if b is None else "changed"
        if what == "added" and kd[1] > newest:
            what = "tail"
        elif blocks.get(kd[1], 0) < 2 or kd[1].year not in LISTED:
            raise Refused(f"{kd[0]} {kd[1]} would be {what} ({a} -> {b}), and that day is not under a second header of "
                          f"a listed year: this is not the known fault, look first")
        diff.append((*kd, what, a, b))
    gone = {k for k, _ in old} - {k for k, _ in new}
    if gone:
        raise Refused(f"stored series would vanish: {sorted(gone)}")
    return diff


def table_of(rows: dict):
    ks = sorted(rows)
    return pa.table({"series_key": pa.array([k for k, _ in ks], pa.string()),
                     "obs_date": pa.array([d for _, d in ks], pa.date32()),
                     "value": pa.array([rows[k] for k in ks], pa.float64())})


def build(a, store=None) -> int:
    this_year = dt.datetime.now(dt.timezone.utc).year
    texts, sums = {}, []
    if a.bank:
        kept = {r[0]: r[1] for r in csv.reader(io.StringIO(read(os.path.join(a.bank, "SHA256.tsv")).decode()), delimiter="\t")}
    for y in range(FIRST_YEAR, this_year + 1):
        if a.bank:
            b = read(os.path.join(a.bank, f"{y}.txt"))
            if kept.get(f"{y}.txt") != sha(b):
                raise Refused(f"{y}.txt is not the file of SHA256.tsv")
        else:
            b = fetch(y)
            time.sleep(max(1.0, a.rate))
        write(os.path.join(a.out, "bank", f"{y}.txt"), b)
        sums.append(f"{y}.txt\t{sha(b)}\t{len(b)}")
        texts[y] = b.decode("utf-8-sig")
    write(os.path.join(a.out, "bank", "SHA256.tsv"), ("\n".join(sums) + "\n").encode())

    raw = read(a.old) if a.old else (store or _r2(write=False)).get(STORE_KEY)
    if not raw:
        raise Refused("no stored file to compare with")
    write(os.path.join(a.out, "old.parquet"), raw)
    old = as_rows(pq.read_table(io.BytesIO(raw), columns=["series_key", "obs_date", "value"]))
    new, blocks = bank_rows(texts)
    multi = sorted({d.year for d, b in blocks.items() if b > 1})
    if multi != list(LISTED):
        raise Refused(f"the files with more than one header are {multi}, LISTED says {list(LISTED)}")
    diff = compare(old, new, blocks)
    body = merge._table_to_bytes(merge._sort(table_of(new), C.DEDUP))
    if as_rows(pq.read_table(io.BytesIO(body))) != new:
        raise Refused("the new file does not read back as it was built")
    write(os.path.join(a.out, C.FILE), body)

    by = collections.Counter((k, d.year, w) for k, d, w, _, _ in diff)
    lines = ["series_key\tyear\twhat\tdays\tfirst day\told\tnew"]
    first = {}
    for k, d, w, x, z in diff:
        first.setdefault((k, d.year, w), (d, x, z))
    lines += ["\t".join(map(str, (*g, n, *first[g]))) for g, n in sorted(by.items())]
    write(os.path.join(a.out, "changes.tsv"), ("\n".join(lines) + "\n").encode())
    tot = collections.Counter(w for _, _, w, _, _ in diff)
    plan = {"built_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "old_etag": hashlib.md5(raw).hexdigest(), "old_sha256": sha(raw), "old_rows": len(old),
            "new_sha256": sha(body), "new_rows": len(new), "series": len({k for k, _ in new}),
            "equal": len(old.keys() & new.keys()) - tot["changed"], **{w: tot[w] for w in ("changed", "removed", "added", "tail")},
            "years_changed": sorted({d.year for _, d, w, _, _ in diff if w != "tail"}), "files_with_more_headers": multi,
            "bank_sha256": sha("\n".join(sums).encode())}
    write(os.path.join(a.out, "plan.json"), json.dumps(plan, indent=1, sort_keys=True).encode())
    say(json.dumps(plan))
    say(f"plan sha256 {sha(read(os.path.join(a.out, 'plan.json')))}")
    return OK


# ---- the served side ---------------------------------------------------------------------------------------------

def load_plan(out: str, plan_sha: str | None = None) -> tuple[dict, dict, bytes]:
    raw = read(os.path.join(out, "plan.json"))
    if plan_sha is not None and sha(raw) != plan_sha:
        raise Refused("plan.json is not the one of --plan-sha")
    plan, body = json.loads(raw), read(os.path.join(out, C.FILE))
    if sha(body) != plan["new_sha256"]:
        raise Refused("cnb.parquet is not the one of plan.json")
    return plan, as_rows(pq.read_table(io.BytesIO(body))), body


def csv_rows(body: bytes) -> dict:
    """{date: value} of one served CSV."""
    body = gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body
    rd = csv.reader(io.StringIO(body.decode("utf-8")))
    if next(rd, None) != ["series_id", "obs_date", "value"]:
        raise ValueError("another header")
    out: dict = {}
    for _sid, d, v in rd:
        if dt.date.fromisoformat(d) in out:
            raise ValueError(f"{d} twice")
        out[dt.date.fromisoformat(d)] = float(v)
    return out


def csv_text(rows: dict, sid: str, until=None) -> bytes:
    """The served CSV of one series (core.derive_csv's text)."""
    days = sorted(d for k, d in rows if k == sid and (until is None or d <= until))
    body = "".join(f"{sid},{d},{rows[(sid, d)]}\n" for d in days)
    return ("series_id,obs_date,value\n" + body).encode()


def series_of(key: str) -> str:
    """'series/cnb%3ACNB_FX%3AGBP_CZK.csv' -> 'CNB_FX:GBP_CZK'"""
    return urllib.parse.unquote(key[len("series/"):-len(".csv")]).split(":", 1)[1]


def prove(store, new: dict) -> list[str]:
    """What is wrong with the served side ([] = every CSV and the parquet equal the new file; a tail that a later
    daily run added is allowed)."""
    newest, bad = max(d for _, d in new), []
    want: dict = {}
    for (k, d), v in new.items():
        want.setdefault(k, {})[d] = v
    served = as_rows(pq.read_table(io.BytesIO(store.get(STORE_KEY)), columns=["series_key", "obs_date", "value"]))
    if {kd: v for kd, v in served.items() if kd[1] <= newest} != new:
        bad.append("the served parquet is not the new file")
    keys = sorted(k for k in store.list_meta(CSV_PREFIX) if k.endswith(".csv"))
    if not keys:
        bad.append("no served CSV found")
    for key in keys:
        sid = series_of(key)
        try:
            got = {d: v for d, v in csv_rows(store.get(key)).items() if d <= newest}
        except Exception as e:                                         # noqa: BLE001 - named, never counted as good
            bad.append(f"{key}: not read ({code_of(e)})")
            continue
        if got != want.get(sid):
            n = sum(got.get(d) != want.get(sid, {}).get(d) for d in got.keys() | want.get(sid, {}).keys())
            bad.append(f"{key}: {n} day(s) are not the new file's")
    say(f"proof: {len(keys)} served CSVs and the parquet against {len(new):,} rows of the bank: "
        f"{'all equal' if not bad else f'{len(bad)} problem(s)'}")
    return bad


def gate_is_clear() -> tuple[bool, str]:
    p = subprocess.run([sys.executable, GATE], cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace",
                       timeout=600)
    lines = [ln for ln in (p.stdout or "").splitlines() if ln.strip()]
    return p.returncode == 0, lines[-1] if lines else (p.stderr or "")[-200:]


def _r2(write: bool):
    """The bucket, through the live checkout's own core/r2_util.py (this code may run from a worktree)."""
    if cutover.is_cut_over():
        raise Refused("after T0 R2 is frozen: this tool is for the time before it")
    spec = importlib.util.spec_from_file_location("live_r2_util", os.path.join(catalog_path.LIVE_STORE_ROOT, "core", "r2_util.py"))
    live = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(live)
    r2 = blob.R2Blob(write=write)
    r2._client = live.client(write=write)
    return r2


def swap_local(path: str, body: bytes, now: str, sleep=time.sleep) -> str | None:
    """Replace a local copy whose SHA-256 is `now`. None = done, else why not (the old copy is then whole)."""
    lock = os.path.join(os.path.dirname(path), "..", "..", "..", "logs", "local_heavy.lock")
    for _ in range(5):
        if os.path.exists(lock):
            return "a local pass is at work (local_heavy.lock)"
        try:
            if sha(read(path)) != now:
                return "the local copy is not the expected file"
            write(path, body)
            return None
        except PermissionError:
            sleep(2)
        finally:
            if os.path.exists(path + ".part"):
                os.remove(path + ".part")
    return "another program holds the local copy open"


def mirror(a) -> int:
    _, _, body = load_plan(a.out)
    kept, b = os.path.join(a.out, "backup", "mirror.parquet"), read(a.mirror)
    if not os.path.exists(os.path.join(a.out, PROVED)):
        raise Refused("apply did not end with a good proof for this --out")
    if sha(b) == sha(body):
        say("the local copy is the new file already")
        return OK
    if os.path.exists(kept) and read(kept) != b:
        raise Refused(f"{kept} holds another file: it is never written over")
    write(kept, b)
    why = swap_local(a.mirror, body, sha(b))
    say(f"local copy {a.mirror}: " + (why or f"replaced; the old one (sha256 {sha(b)}) is {kept}"))
    return DEFECT if why else OK


def put_parquet(store, body: bytes, if_match: str) -> bool:
    """The conditional write. True = the store holds `body`, False = the store refused it. The answer can get lost (the
    client then asks again and is refused by its own write), so without a yes the object itself is asked."""
    want = hashlib.md5(body).hexdigest()
    try:
        if store.put_if(STORE_KEY, body, if_match=if_match) is not None:
            return True
        why = "refused"
    except Exception as e:                                             # noqa: BLE001
        why = code_of(e)
    try:
        now = hashlib.md5(store.get(STORE_KEY)).hexdigest()
    except Exception as e:                                             # noqa: BLE001
        raise NotKnown(f"the write ended with {why}, reading it back with {code_of(e)}") from None
    say(f"the write ended with {why}; the store holds " + ("the new object" if now == want else "another object"))
    return now == want


def apply(a, store=None, gate=gate_is_clear) -> int:
    plan, new, body = load_plan(a.out, a.plan_sha)
    store = store or _r2(write=True)
    clear, why = gate()
    say(f"writer gate: {why}")
    if not clear:
        raise Refused("another writer is at work or due")
    raw = store.get(STORE_KEY)
    if hashlib.md5(raw).hexdigest() != plan["old_etag"]:
        raise Refused("the served parquet changed after build: build again")
    bdir = os.path.join(a.out, "backup")
    if os.path.exists(os.path.join(bdir, "SHA256.tsv")):
        raise Refused(f"{bdir} holds a backup already: it is never written over")
    keys = sorted(k for k in store.list_meta(CSV_PREFIX) if k.endswith(".csv"))
    known = (as_rows(pq.read_table(io.BytesIO(raw), columns=["series_key", "obs_date", "value"])), new,
             first_loader_rows(a.out, plan))
    lines, strange = [], []
    for i, key in enumerate([STORE_KEY, *keys]):
        b = raw if not i else store.get(key)
        name = C.FILE if not i else key[len("series/"):]
        write(os.path.join(bdir, name), b)
        if sha(read(os.path.join(bdir, name))) != sha(b):
            raise Refused(f"the backup of {key} does not read back")
        lines.append(f"{name}\t{sha(b)}\t{len(b)}\t{key}")
        if i:                                                          # a CSV may be a day behind the parquet, no more
            text = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
            last = max(csv_rows(b), default=None)
            if not any(text == csv_text(rows, series_of(key), last) for rows in known):
                strange.append(key)
    write(os.path.join(bdir, "SHA256.tsv"), ("\n".join(lines) + "\n").encode())
    say(f"backup: {len(lines)} objects in {bdir}")
    unknown = [k for k in keys if series_of(k) not in {x for x, _ in new}]
    if unknown:
        raise Refused(f"served CSVs without a series in the new file: {unknown[:5]}")
    if strange:
        raise Refused(f"{len(strange)} served CSVs are not what this tool makes from a known file: {strange[:5]}")
    if not put_parquet(store, body, plan["old_etag"]):
        raise Refused("R2 refused the write: the object changed in this minute; build again")
    # ---- from here on the store has changed ----
    say("parquet replaced")
    try:
        for key in keys:
            store.put_atomic(key, csv_text(new, series_of(key)))
        bad = prove(store, new)
    except Exception as e:                                             # noqa: BLE001
        say(f"STOPPED AFTER THE WRITE ({code_of(e)}). The parquet is new, some CSVs may be old: "
            f"build and apply again with a new --out. The way back is restore --out {a.out}")
        return DEFECT
    for x in bad:
        say(x)
    if not bad:
        write(os.path.join(a.out, PROVED), b"yes\n")
    say("next: `mirror` for the local copy, and `prove` once more after the next daily run")
    return DEFECT if bad else OK


def restore(a, store=None) -> int:
    plan, _, body = load_plan(a.out)
    store = store or _r2(write=True)
    bdir = os.path.join(a.out, "backup")
    rows = [ln.split("\t") for ln in read(os.path.join(bdir, "SHA256.tsv")).decode().splitlines()]
    held = {key: read(os.path.join(bdir, name)) for name, _, _, key in rows}
    if any(sha(held[key]) != s for _, s, _, key in rows) or sha(held[STORE_KEY]) != plan["old_sha256"]:
        raise Refused("the backup is damaged")
    kept = os.path.join(bdir, "mirror.parquet")
    if a.mirror and not os.path.exists(kept):
        raise Refused("`mirror` never ran for this --out: run restore without --mirror; nothing was put back")
    if os.path.exists(os.path.join(a.out, PROVED)):
        os.remove(os.path.join(a.out, PROVED))
    raw = held.pop(STORE_KEY)
    if hashlib.md5(store.get(STORE_KEY)).hexdigest() != hashlib.md5(raw).hexdigest() \
            and not put_parquet(store, raw, hashlib.md5(body).hexdigest()):
        raise Refused("the served parquet is not the one that apply wrote, nor the old one; nothing was put back. "
                      "The way forward is build and apply with a new --out")
    for key, b in held.items():
        store.put_atomic(key, gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    say(f"restored the parquet and {len(held)} CSVs")
    if not a.mirror:
        say("the local copy was not touched (give --mirror FILE to put it back)")
        return OK
    if read(a.mirror) == read(kept):
        say("the local copy is the old one already")
        return OK
    why = swap_local(a.mirror, read(kept), sha(body))
    say(f"local copy {a.mirror}: " + (why or "put back"))
    return DEFECT if why else OK


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=("build", "apply", "mirror", "prove", "restore"))
    ap.add_argument("--out", required=True)
    ap.add_argument("--bank", help="build: a folder bank/ of an earlier build, instead of the publisher")
    ap.add_argument("--old", help="build: the stored parquet as a file")
    ap.add_argument("--rate", type=float, default=2.0)
    ap.add_argument("--plan-sha")
    ap.add_argument("--mirror", help="mirror, restore: the local copy of the parquet")
    a = ap.parse_args(argv)
    if a.mode == "apply" and not a.plan_sha:
        ap.error("apply needs --plan-sha")
    if a.mode == "mirror" and not a.mirror:
        ap.error("mirror needs --mirror")
    try:
        if a.mode == "prove":
            return DEFECT if [say(x) or x for x in prove(_r2(write=False), load_plan(a.out)[1])] else OK
        return {"build": build, "apply": apply, "mirror": mirror, "restore": restore}[a.mode](a)
    except Refused as e:
        say(f"REFUSED: {e}")
        return REFUSED
    except NotKnown as e:
        say(f"NOT KNOWN if the parquet was written ({e}). Run prove, then build and apply again with a new --out")
        return DEFECT
    except ConnectionError as e:
        say(f"NO ANSWER: {e}")
        return NO_ANSWER
    except Exception as e:                                             # noqa: BLE001 - its text can hold an address
        say(f"STOPPED: {code_of(e)}. In restore some objects may be back and others not: run it again" if a.mode == "restore"
            else f"STOPPED: {code_of(e)}. Nothing was written to the store")
        return DEFECT if a.mode == "restore" else NO_ANSWER


if __name__ == "__main__":
    sys.exit(main())
