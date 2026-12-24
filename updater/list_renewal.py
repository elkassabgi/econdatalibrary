"""Which tables does a publisher have today that we do not have? VERSION 1: IT NAMES AND COUNTS, it takes in nothing.

Seven sources work from a list of tables that was made once (_catalog.json in the store folder) and that no pass makes new.
A table that the publisher added later was never seen, and every pass read as clean. This step reads the publisher's list
again and compares.

    python -m updater.list_renewal            one publisher, the one whose turn it is; at most one try in 20 hours
    python -m updater.list_renewal --source scb       that one, now

WHEN. Once a day, after the small pass (tools/run_local_heavy.ps1). A list is due when it is DUE_DAYS old. A round that is
not at its end (ssb goes in slices) goes on the next day, as long as its last try read a folder. Else the publisher that
waited longest since its last TRY goes first, so one that fails each day does not keep the others back. With ssb in up to 6
slices no list gets older than 14 days, if no try fails.
WHAT IT ASKS. Folder lists only (PxWeb), or one request (ecb, treasury). No metadata of a table and no data. One request at
a time. The first HTTP 429 or 403 ends the try; what was read is kept and the round goes on at the next turn.
WHAT IT WRITES. data/_list_renewal/ only: record.json (counts and dates, for the heartbeat), <source>.json (the names) and
<source>.round.json (a round that is not at its end). Nothing in the store, the catalogue or the state.

A ROUND IS GOOD only if every folder answered under which our list or the last good round has a table, and if it did not
come back with less than half of our tables. A round that is not good changes no count and no date.

THE CLASSES (compare()). A table id is the last part of the address without .px, in small letters.
  new      an address with an id that we do not have
  moved    our address is gone, and the id is at one or more other addresses. Our store keys hold the address: taken in, it
           would be served twice
  copy     our address is there, and the id is at an address that we do not have too
  unclear  the id is known, but the title at the other address is a different one (years left out): perhaps an id that
           was used again. A person decides
  gone     our address is gone and the id is nowhere. Named, never deleted
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
import time
import xml.etree.ElementTree as ET

import requests

from . import blob, config

OUT = os.path.join(config.ROOT, "data", "_list_renewal")
UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
DUE_DAYS = 10             # a full round in 14 days: tests/test_list_renewal.py plays the days
TRY_HOURS = 20            # one try a day, also when the small pass starts more than once
RED_DAYS = 21
MAX_MIN = 15.0            # one try; the PxWeb lists took 3 to 6 minutes on 2026-12-24
SOURCES = {
    "hagstofa": {"base": "https://px.hagstofa.is/pxen/api/v1/en", "rate": 0.3, "dbs": None},
    "stat_estonia": {"base": "https://andmed.stat.ee/api/v1/en/stat", "rate": 0.3, "dbs": [""]},
    "stat_latvia": {"base": "https://data.stat.gov.lv/api/v1/en", "rate": 0.3, "dbs": ["OSP_PUB", "OSP_OD"],
                    "slash": "/"},
    "scb": {"base": "https://api.scb.se/OV0104/v1/doris/en/ssd", "rate": 0.3, "dbs": [""]},
    # HTTP 429 after 41 requests, twice, at 0.25 s (2026-12-24)
    "ssb": {"base": "https://data.ssb.no/api/v0/en/table", "rate": 2.5, "dbs": [""], "slice": 250},
    "ecb": {"base": "https://data-api.ecb.europa.eu/service/dataflow"},
    "treasury": {"base": "https://api.fiscaldata.treasury.gov/services/dtg/metadata/"},
}


class Stop(Exception):
    """The publisher does not want more requests now (429, 403), or the time of the try is over."""


class Bad(Exception):
    """This answer is no list."""


# --------------------------------------------------------------------------------------------- small files
def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _z(t: dt.datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def _age_days(z, now) -> float:
    """Days since the time `z`. No time, or no readable one, is for ever ago."""
    try:
        return (now - dt.datetime.fromisoformat(str(z).replace("Z", "+00:00"))).total_seconds() / 86400
    except (ValueError, TypeError):
        return float("inf")


def _load(name) -> dict:
    try:
        with open(os.path.join(OUT, name), encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}


def _save(name, d) -> None:
    os.makedirs(OUT, exist_ok=True)
    tmp = os.path.join(OUT, f"{name}.{os.getpid()}.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=1)
    os.replace(tmp, os.path.join(OUT, name))


# --------------------------------------------------------------------------------------------- the publisher
def _get(url, tries=3):
    """The JSON of one GET, or the text when it is no JSON. Raises Stop on 429 and 403, Bad on everything else."""
    last = ""
    for i in range(tries):
        try:
            r = requests.get(url, headers=UA, timeout=60)
        except requests.RequestException as e:
            last = type(e).__name__
        else:
            if r.status_code in (403, 429):
                raise Stop(f"HTTP {r.status_code}")
            if r.status_code == 200:
                try:
                    return json.loads(r.content.decode("utf-8-sig"))
                except ValueError:
                    return r.text
            last = f"HTTP {r.status_code}"
            if r.status_code in (400, 404):
                break
        if i + 1 < tries:
            time.sleep(5 * (i + 1))
    raise Bad(last)


def _walk(spec, rnd, stop_at) -> bool:
    """Go on with the round `rnd` {queue, tables, failed, folders}. True when it is at its end. Raises Stop."""
    if "queue" not in rnd:
        dbs = spec["dbs"]
        if dbs is None:
            root = _get(spec["base"])
            time.sleep(spec["rate"])
            dbs = [x["dbid"] for x in root if isinstance(x, dict) and x.get("dbid")] if isinstance(root, list) else []
            if not dbs:
                raise Bad("no database in the first answer")
        rnd.update(queue=[[d, ""] for d in dbs], tables=[], failed={}, folders=0)
    seen = {tuple(q) for q in rnd["queue"]}
    left = spec.get("slice", 10 ** 9)
    while rnd["queue"]:
        if left <= 0 or time.monotonic() > stop_at:
            return False
        left -= 1
        db, path = rnd["queue"][0]
        try:
            items = _get("/".join(p for p in (spec["base"], db, path) if p) + spec.get("slash", ""))
            if not isinstance(items, list):
                raise Bad("not a list")
        except Bad as e:
            rnd["failed"]["/".join(p for p in (db, path) if p)] = str(e)
            items = []
        rnd["queue"].pop(0)                                  # after the request: a Stop leaves the folder in the queue
        rnd["folders"] += 1
        for it in items:
            if not isinstance(it, dict) or not it.get("id"):
                continue
            child = f"{path}/{it['id']}".lstrip("/")
            if it.get("type") == "t":
                rnd["tables"].append(["/".join(p for p in (db, child) if p), it.get("text") or ""])
            elif it.get("type", "l") == "l" and (db, child) not in seen:
                seen.add((db, child))
                rnd["queue"].append([db, child])
        time.sleep(spec["rate"])
    return True


def _one_request(source, spec, rnd) -> bool:
    got = _get(spec["base"])
    if source == "ecb":
        if not isinstance(got, str):
            raise Bad("not XML")
        try:
            flows = [f for f in ET.fromstring(got).iter() if f.tag.endswith("}Dataflow")]
        except ET.ParseError as e:
            raise Bad("not XML") from e
        rnd["tables"] = [[f"{f.get('agencyID')}__{f.get('id')}", ""] for f in flows]
    else:
        ends = {}
        for d in got if isinstance(got, list) else []:
            for a in d.get("apis") or []:
                m = re.search(r"(v\d+/.+?)/*$", str(a.get("endpoint_txt") or ""))
                if m:
                    ends[m.group(1)] = a.get("table_name") or ""
        rnd["tables"] = [[k, v] for k, v in sorted(ends.items())]
    rnd.update(failed={}, folders=1)
    return True


# --------------------------------------------------------------------------------------------- what we have
def ours(source) -> list:
    """[[address, title]] of the list that the fetcher of `source` works from. ecb works from its stored files."""
    out = config.source_dir(source)
    if source == "ecb":
        return [[a, ""] for a in sorted({"__".join(n.split("__")[:2]) for n in
                                         (f[:-len(".parquet")] for f in blob.list_parquets(out)) if "__" in n})]
    name = "_treasury_catalog_final.json" if source == "treasury" else "_catalog.json"
    d = json.loads((blob.read_bytes(os.path.join(out, name)) or b"null").decode("utf-8"))
    if source == "treasury":
        return [[k, ""] for k in d or {}]
    return [["/".join(p for p in (t.get("db"), t["path"]) if p), t.get("text") or ""] for t in d or []]


# --------------------------------------------------------------------------------------------- compare
def table_id(address) -> str:
    return re.sub(r"\.px$", "", address.rsplit("/", 1)[-1].lower())


def _title(t) -> str:
    """A title without years, periods and signs: "BY SEX, 2010-2024" and "by sex, 2010-2025" are one."""
    return " ".join(re.sub(r"\b\d{4}\w*|\W+", " ", t.lower()).split())


def compare(theirs, mine) -> dict:
    """The classes of the module text, each a sorted list; moved and unclear are [our address, [their addresses]]."""
    t_by, m_by = dict(map(tuple, theirs)), dict(map(tuple, mine))
    where, known = {}, {}
    for a in sorted(t_by):
        where.setdefault(table_id(a), []).append(a)
    for a in sorted(m_by):
        known.setdefault(table_id(a), []).append(a)
    out = {"new": sorted(a for a in t_by if table_id(a) not in known), "moved": [], "copy": [], "unclear": [], "gone": []}
    for i, held in sorted(known.items()):
        there = where.get(i, [])
        other = [a for a in there if a not in m_by]
        titles = {_title(m_by[a]) for a in held if m_by[a]}
        same = [a for a in other if not titles or not t_by[a] or _title(t_by[a]) in titles]
        strange = [a for a in other if a not in same]
        lost = [a for a in held if a not in t_by]
        if strange:
            out["unclear"].append([held[0], strange])
        for a in lost:
            to = same or [b for b in there if b in m_by]     # the second: at another address that we have already
            if to:
                out["moved"].append([a, to])
            elif not strange:
                out["gone"].append(a)
        if same and not lost:
            out["copy"].extend(same)
    out["copy"].sort()
    return out


def not_good(rnd, mine, before) -> str:
    """Why this round is no list to believe, or ''. `before`: the addresses of the last good round."""
    held = [a for a, _t in mine] + list(before)
    for folder, why in sorted(rnd["failed"].items()):
        if any(a.startswith(folder + "/") for a in held):
            return f"the folder {folder} did not answer ({why})"
    if not mine:
        return "our own list is empty or absent"
    if len(rnd["tables"]) < len(mine) / 2:
        return f"it has {len(rnd['tables'])} tables and ours has {len(mine)}"
    return ""


# --------------------------------------------------------------------------------------------- one try
def turn(record, now) -> "str | None":
    """The source whose turn it is, or None."""
    rows = record.get("sources") or {}
    if any(_age_days(r.get("tried"), now) * 24 < TRY_HOURS for r in rows.values()):
        return None
    due = [s for s in SOURCES if rows.get(s, {}).get("open_round") or _age_days(rows.get(s, {}).get("good"), now) >= DUE_DAYS]
    return min(due, key=lambda s: (not (rows.get(s, {}).get("open_round") and rows[s].get("progress")),
                                   rows.get(s, {}).get("tried") or "", list(SOURCES).index(s)), default=None)


def renew(source, now=None) -> dict:
    """One try for `source`. Returns its row of the record."""
    now = now or _now()
    record = _load("record.json")
    row = record.setdefault("sources", {}).setdefault(source, {})
    row["tried"] = _z(now)
    row.setdefault("first_try", _z(now))
    row["error"] = "the last try was cut"                    # this stays when the process is stopped
    _save("record.json", record)
    spec, rnd = SOURCES[source], _load(f"{source}.round.json")
    had = rnd.get("folders", 0)
    try:
        end = (_walk(spec, rnd, time.monotonic() + MAX_MIN * 60) if "dbs" in spec else _one_request(source, spec, rnd))
        why = "" if end else f"in work: {rnd['folders']} folders read, {len(rnd['queue'])} known to be left"
    except (Stop, Bad) as e:
        end, why = False, f"stopped: {e}"
    if end:
        try:
            mine = ours(source)
            before = _load(f"{source}.json")
            why = not_good(rnd, mine, before.get("addresses") or [])
            if not why:
                c = compare(rnd["tables"], mine)
                row.update(good=_z(now), theirs=len(rnd["tables"]), ours=len(mine), **{k: len(v) for k, v in c.items()},
                           new_ids=len({table_id(a) for a in c["new"]}))
                seen = before.get("first_seen") or {}
                _save(f"{source}.json", {"good": row["good"], **c, "failed_folders": rnd["failed"],
                                         "first_seen": {a: seen.get(a, row["good"]) for a in c["new"]},
                                         "addresses": sorted(a for a, _t in rnd["tables"])})
        except Exception as e:                               # noqa: BLE001 - our own list could not be read: say it
            why = f"our own list could not be read ({type(e).__name__})"
    row["error"] = why
    row["open_round"] = not end and "queue" in rnd
    row["progress"] = rnd.get("folders", 0) > had
    if row["open_round"]:
        _save(f"{source}.round.json", rnd)
    else:
        try:
            os.remove(os.path.join(OUT, f"{source}.round.json"))
        except FileNotFoundError:
            pass
    _save("record.json", record)
    print(f"[list-renewal] {source}: " + (why or f"{row['theirs']} at the publisher, {row['ours']} in our list, "
          f"{row['new']} new, {row['moved']} moved, {row['unclear']} unclear, {row['gone']} gone"), flush=True)
    return row


# --------------------------------------------------------------------------------------------- the morning mail
def beat_value() -> dict:
    """What the heartbeat carries: counts, dates and the last error of the sources in SOURCES. RAISES on a broken record."""
    path = os.path.join(OUT, "record.json")
    if not os.path.exists(path):
        return {"sources": {}}
    with open(path, encoding="utf-8") as f:
        rows = json.load(f)["sources"]
    return {"sources": {s: rows[s] for s in SOURCES if s in rows}}


def mail_lines(value, now) -> list:
    """The section of the mail, from beat_value() of the workstation. `(ATTENTION)` marks a line that must be red.

    A source is never called complete here: the numbers are those of the last good list, and its date stands beside them."""
    if value is not None and not isinstance((value if isinstance(value, dict) else {}).get("sources"), dict):
        return ["  publishers' lists: the record on the workstation cannot be read, new tables are unknown (ATTENTION)", ""]
    rows = (value or {}).get("sources")
    if not rows:
        return ["  publishers' lists: not read yet, whether a publisher has new tables is unknown", ""]
    good = {s: r for s, r in rows.items() if r.get("good")}
    out = [f"  new tables at the publisher that we do not have: {sum(r.get('new_ids', 0) for r in good.values())}"
           f" (last good list of {len(good)} of {len(SOURCES)} publishers)"]
    for s in sorted(SOURCES, key=lambda s: (-rows.get(s, {}).get("new_ids", 0), s)):
        r = rows.get(s)
        if r is None:
            continue
        old = _age_days(r.get("good") or r.get("first_try"), now)
        text = (f"     {s}: {r['new_ids']} new, {r['moved']} moved, {r['unclear']} unclear, {r['gone']} gone, "
                f"list of {r['good'][:10]}" if r.get("good") else f"     {s}: no good list yet")
        if old > RED_DAYS:
            text += f", {'older than' if r.get('good') else 'tried for more than'} {RED_DAYS} days (ATTENTION)"
        if r.get("error"):
            text += f"; last try {str(r.get('tried'))[:10]}: {str(r['error'])[:120]}"
        out.append(text)
    return out + [""]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], allow_abbrev=False)
    ap.add_argument("--source", choices=sorted(SOURCES))
    a = ap.parse_args(argv)
    source = a.source or turn(_load("record.json"), _now())
    if source is None:
        print("[list-renewal] nothing is due", flush=True)
        return 0
    row = renew(source)
    return 0 if not row["error"] or row["open_round"] else 1


if __name__ == "__main__":
    sys.exit(main())
