"""istat: which flows a turn asks, and the flow files that wait for the store.

The updater walks the files that the STORE lists. Files that the crawler made and that the store does not have were never
asked for again. On 2026-12-24 that was 1,775 of 2,530 files, the monthly unemployment rate among them.

WHERE THEY WAIT: core.crawl_out.waiting_dir("istat"), with both stores. While the store is R2 also the crawler's own folder,
because jobs/ingest_istat_sliced.py writes there; under a local store that folder IS the store.
A new file goes to the store in the moment when its flow is asked, never before: so no file is there without the new
periods and without its CSVs. It is a copy: the waiting file stays where it is, and a file that the store has is kept.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import time
import uuid

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from core import crawl_out, cutover

from ... import blob, config
from ...notes import NEW_FILES_NOTE

# Asked first in EVERY turn, because a whole round takes weeks and these are monthly or quarterly. A flow without a
# catalogue row is left out until it has one (the consumer prices with base 2025, 167_*).
HEADLINE = (
    "151_874_DF_DCCV_TAXDISOCCUMENS1_1",       # unemployment rate, monthly
    "151_877_DF_DCCV_DISOCCUPTMENS1_1", "151_877_DF_DCCV_DISOCCUPTMENS1_2",       # unemployed, monthly
    "150_872_DF_DCCV_TAXOCCUMENS1_1", "150_875_DF_DCCV_OCCUPATIMENS1_1",          # employment, monthly
    "163_184", "163_156",                      # gross domestic product, quarterly
    "167_745", "167_746", "167_747",           # consumer prices, base 2025, monthly
)
# New files in one turn. A turn of 60 min asks about 67 flows (2026-11-25): 10 headline flows and 20 new ones leave more
# than half of it for the stored flows that people read now.
NEW_PER_TURN = 20
# A catalogue with fewer rows for the stored flows than this is not whole: 755 of 755 stored flows had a row on 2026-12-24.
# Above it, a turn that finds less than SHARE of the most that a turn ever found does not believe the catalogue either.
MIN_CATALOGUED = 700
SHARE = 0.95
COUNT_FILE = "_catalogued_flows.json"
# Flows whose file went to the store and that no turn has handed to the CSV step yet: [flow]. The CSV step comes after the
# whole turn, so a turn that is killed leaves them without a CSV. The next turn asks them first.
CARRIED_FILE = "_new_files_carried.json"
MIN_AGE_S = 3600
SOURCE_FILE = "_new_files_source.json"          # {flow: [size, time]} of the waiting file that went to the store
REFUSED_FILE = "_new_files_refused.json"       # beside the store's files: {flow: why}, for a person to read

# The crawler's logs of 2026-07-19 to 2026-08-03 name a window without an answer for these files; for the other 1,769
# files that only the folder has, ISTAT gave the whole flow in one answer. Such a file is taken when the crawler has
# written it again (then it has a record in _sliced_rows.json).
WINDOW_MISSING = frozenset((
    "122_54_DF_DCSC_TUR_1", "143_497_DF_DCSP_IPAB_6", "164_164_DF_DASH_DCIS_RICPOPRES2011_24",
    "164_164_DF_DCIS_RICPOPRES2011_11", "164_164_DF_DCIS_RICPOPRES2011_12", "172_1197_DF_DCCV_COMPL1_UNT2020_9"))


def catalogued_flows(source: str) -> "set | str":
    """The flows that have a catalogue row (istat:<flow> or istat:<flow>#<part>), or why it is not readable."""
    try:
        from core import catalog_path                                  # noqa: PLC0415
        con = catalog_path.connect_path(catalog_path.under(config.ROOT), write=False)
        try:
            rows = con.execute("SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                               (source + ":", source + ";")).fetchall()
        finally:
            con.close()
    except Exception as e:                                             # noqa: BLE001
        return f"is not readable ({type(e).__name__})"
    return {r[0].split(":", 1)[1].split("#", 1)[0] for r in rows}


def whole_catalogue(folder: str, stored: set, source: str) -> "set | str":
    """catalogued_flows(), or why it cannot be believed. A catalogue that has lost rows would stop those flows for ever:
    a flow without a row is not asked."""
    known = catalogued_flows(source)
    if isinstance(known, str):
        return known
    path = os.path.join(folder, COUNT_FILE)
    try:
        last = int(json.loads(blob.read_bytes(path) or b"{}").get("flows", 0))
    except Exception as e:                                             # noqa: BLE001 - then only MIN_CATALOGUED holds
        print(f"[istat] {COUNT_FILE} is not readable ({type(e).__name__})", flush=True)
        last = 0
    n, least = len(known & stored), max(MIN_CATALOGUED, SHARE * last)
    if n < least:
        return (f"has rows for {n:,} of {len(stored):,} stored flows, and {least:,.0f} are the least (if flows were "
                f"removed on purpose, remove {COUNT_FILE})")
    if n > last:                                                       # never smaller: small losses would add up
        try:
            blob.write_bytes_atomic(path, json.dumps({"flows": n}).encode("utf-8"))
        except Exception as e:                                         # noqa: BLE001
            print(f"[istat] {COUNT_FILE} was not written ({type(e).__name__})", flush=True)
    return known


def _crawler_note(folder: str, name: str) -> dict:
    """A note that cannot be read RAISES: "no gaps" would let a file with a hole through."""
    try:
        with open(os.path.join(folder, name), encoding="utf-8") as f:
            d = json.load(f)
    except FileNotFoundError:
        return {}
    if not isinstance(d, dict):
        raise ValueError(f"{name} is no object")
    return d


def fault(path: str, flow: str, written: dict, gaps: dict) -> str | None:
    """Why this file must not go to the store, or None. A fault of one file never stops the others."""
    try:
        return _fault(path, flow, written, gaps)
    except Exception as e:                                             # noqa: BLE001
        return f"cannot be checked ({type(e).__name__})"


def _fault(path: str, flow: str, written: dict, gaps: dict) -> str | None:
    if flow in gaps:
        return "ISTAT gave no answer for some periods of it"
    if flow in WINDOW_MISSING and flow not in written:
        return "a window of time is missing; to be crawled again"
    try:
        tbl = pq.read_table(path, columns=["series_key", "obs_date", "value"])
    except (pa.ArrowInvalid, KeyError) as e:
        return f"cannot be read ({type(e).__name__})"
    n = tbl.num_rows
    if n < written.get(flow, 0):
        return f"{n:,} rows, but {written[flow]:,} were written"
    values = pc.sum(pc.is_finite(tbl.column("value"))).as_py() or 0
    if 2 * values < n:
        return f"only {values:,} of {n:,} rows have a value; a person must look"
    span = pc.min_max(tbl.column("obs_date")).as_py()
    if span["min"] is None or not (dt.date(1500, 1, 1) <= span["min"] and span["max"] <= dt.date(2200, 12, 31)):
        return f"dates from {span['min']} to {span['max']}"
    return None


def waiting_files(folder: str, stored: list, source: str) -> dict:
    """{name: path} of every flow file that waits and that the store lacks; of two with one name the younger one.
    RAISES when the switch is made and the waiting folder is not prepared (tools/crawl_waiting.py puts a mark there last,
    after the crawler's notes): without the folder nothing would come in and nobody would know, and without the notes a file
    with a hole would go through."""
    if cutover.is_cut_over() and not crawl_out.prepared(source):
        raise FileNotFoundError(f"the waiting folder has no {crawl_out.PREPARED}")
    have, out = set(stored), {}
    for d in (crawl_out.waiting_dir(source), folder):                  # under a local store `folder` is the store: all in `have`
        for n in os.listdir(d) if os.path.isdir(d) else ():
            if n.endswith(".parquet") and n not in have:
                p = os.path.join(d, n)
                if n not in out or os.path.getmtime(p) > os.path.getmtime(out[n]):
                    out[n] = p
    return out


def not_taken(folder: str, stored: list, source: str) -> list:
    """Flows with a waiting file that is not the one that went to the store, while the store has a file: the crawler took
    a flow with a gap again. The store's file is never replaced from here, so a person must know."""
    place, have, out = crawl_out.waiting_dir(source), set(stored), []
    if not os.path.isdir(place):
        return []
    went = json.loads(blob.read_bytes(os.path.join(folder, SOURCE_FILE)) or b"{}")
    for n in sorted(os.listdir(place)):
        if n in have and went.get(n[:-8]) != _print(os.path.join(place, n)):
            out.append(n[:-8])
    return out


def _print(path: str) -> list:
    st = os.stat(path)
    return [st.st_size, int(st.st_mtime)]


def new_files(folder: str, files: dict, known: set, tally, room: int, source: str) -> tuple[list, list, dict, int]:
    """-> (up to `room` files that go to the store in this turn, headline flows first; every catalogued file that
    waits; {flow: why} of the refused; how many are too young). A refused file is booked once, in the turn that first
    sees the reason; after that it stands in REFUSED_FILE, in the log and in the count of the mail."""
    names = [n for n in files if n[:-8] in known]
    if not names:
        return [], [], {}, 0
    rank = {f: i for i, f in enumerate(HEADLINE)}
    names.sort(key=lambda n: (rank.get(n[:-8], len(rank)), n))
    notes = crawl_out.out_dir(source)
    written, gaps = _crawler_note(notes, "_sliced_rows.json"), _crawler_note(notes, "_sliced_gaps.json")
    path = os.path.join(folder, REFUSED_FILE)
    raw = blob.read_bytes(path)
    try:
        before = dict(json.loads(raw or b"{}"))
    except (ValueError, TypeError):
        before = {}                                                    # then each refused file is booked once more
    refused = {f: why for f, why in before.items() if f + ".parquet" in names}
    take, young = [], 0
    for n in names:
        if len(take) >= room:
            break
        flow = n[:-8]
        try:
            if time.time() - os.path.getmtime(files[n]) < MIN_AGE_S:
                young += 1
                continue
        except OSError:                                                # it went away: the crawler writes it again
            continue
        why = fault(files[n], flow, written, gaps)
        if why is None:
            refused.pop(flow, None)
            take.append(n)
            continue
        if refused.get(flow) != why:
            tally.transient_unit(f"{flow}: new file not taken into the store: {why}")
        refused[flow] = why
    if refused != before:
        blob.write_bytes_atomic(path, json.dumps(refused, indent=1, sort_keys=True).encode("utf-8"))
    print(f"[istat] {len(names)} catalogued file(s) wait for the store: {len(take)} go to the store in "
          f"this turn, {len(refused)} refused" + (f" ({'; '.join(f'{f}: {w}' for f, w in sorted(refused.items()))})"
                                                  if refused else ""), flush=True)
    return take, names, refused, young


class ChangedAfterCheck(Exception):
    """The crawler wrote the waiting file again after fault() had read it."""


def put_new(waiting: str, path: str, checked: list) -> bool:
    """Create the store's file `path` from the waiting file that had the print `checked` when it was checked. False: the
    store has one already, and that one is kept."""
    with open(waiting, "rb") as f:
        data = f.read()
        st = os.fstat(f.fileno())
    if [len(data), int(st.st_mtime)] != checked or _print(waiting) != checked:
        raise ChangedAfterCheck(waiting)
    r2 = blob._r2_routed()
    if r2 is not None:
        made = r2.put_if(blob._path_to_key(path), data, if_none_match=True) is not None
    else:
        tmp = f"{path}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
        try:
            with open(tmp, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.link(tmp, path)                                         # fails when there is one; a rename can write over it
            made = True
        except FileExistsError:
            made = False
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)
    if not made:
        print(f"[istat] {os.path.basename(path)} is in the store already; it is kept as it is", flush=True)
    return made


class Turn:
    """What one turn asks: `files` in order, `first` (they do not move the rotation bookmark), `carry` (new files, each
    goes to the store when its flow is asked) and note() for the mail."""

    def __init__(self, folder: str, stored: list, rotated: list, source: str, tally):
        self.carry: set = set()
        self.taken: list = []
        self.waiting: list = []
        self.refused: dict = {}
        self.left_out: list = []
        self.folder = folder
        self.source = source
        self.owed: set = set()
        self.files_waiting: dict = {}
        self.checked: dict = {}                                        # {name: print} taken BEFORE the check reads the file
        self.no_row = 0
        self.not_taken: list = []
        self.why_none = "the pass ended before it asked one"            # what the mail says when files wait and none went
        room = NEW_PER_TURN
        try:
            self.owed = self._read_owed()
        except Exception as e:                                         # noqa: BLE001
            room = 0                                                   # a list that is not known must not be written over
            self.why_none = f"{CARRIED_FILE} could not be read"
            tally.transient_unit(f"new files: {CARRIED_FILE} could not be read ({type(e).__name__}), none taken")
        try:
            self.files_waiting = waiting_files(folder, stored, source)
            self.not_taken = not_taken(folder, stored, source)
        except Exception as e:                                         # noqa: BLE001 - the stored flows are asked anyway
            tally.transient_unit(f"new files: the look at the waiting files failed ({type(e).__name__}), none taken")
        if not crawl_out.may_send(source):
            room, self.why_none = 0, (f"nothing goes to the store between the preparation of the switch "
                                      f"({crawl_out.closed_since(source)}) and the switch")
        known = whole_catalogue(folder, {n[:-8] for n in stored}, source)
        if isinstance(known, str):
            print(f"[istat] the catalogue {known}: every stored flow is asked and no new file is taken", flush=True)
            self.waiting, self.why_none = list(self.files_waiting), f"the catalogue {known}"
            if blob._r2_routed() is not None or self.waiting or not known.startswith("is not readable"):
                tally.transient_unit(f"the catalogue {known}")
        else:
            earlier = len(self.owed & known & {n[:-8] for n in stored})
            if room and earlier >= room:
                self.why_none = f"{earlier} of earlier passes come first"
            room -= earlier
            self.no_row = sum(n[:-8] not in known for n in self.files_waiting)
            try:
                self.checked = {n: _print(p) for n, p in self.files_waiting.items()}
                new, self.waiting, self.refused, young = new_files(folder, self.files_waiting, known, tally, room, source)
                self.carry = set(new)
                if room > 0 and not new:
                    self.why_none = f"{len(self.refused)} are refused and {young} are younger than an hour"
            except Exception as e:                                     # noqa: BLE001 - the stored flows are asked anyway
                self.waiting, self.why_none = list(self.files_waiting), "the look at them failed"
                tally.transient_unit(f"new files: the look at the waiting files failed ({type(e).__name__}), none taken")
            self.left_out = sorted(n[:-8] for n in rotated if n[:-8] not in known)
            rotated = [n for n in rotated if n[:-8] in known]
        there = set(rotated) | self.carry
        first = [f + ".parquet" for f in HEADLINE if f + ".parquet" in there]
        first += sorted({f + ".parquet" for f in self.owed} & there - self.carry - set(first))
        first += sorted(self.carry - set(first))
        self.first = set(first)
        self.files = first + [n for n in rotated if n not in self.first]

    def _read_owed(self) -> set:
        try:
            return {f for f in json.loads(blob.read_bytes(os.path.join(self.folder, CARRIED_FILE)) or b"[]")
                    if isinstance(f, str)}
        except (ValueError, TypeError):                                # broken: the rotation reaches those flows
            print(f"[istat] {CARRIED_FILE} is not a list and is begun again", flush=True)
            return set()

    def _write_owed(self, flows: set) -> None:
        blob.write_bytes_atomic(os.path.join(self.folder, CARRIED_FILE), json.dumps(sorted(flows)).encode("utf-8"))
        self.owed = flows

    def put(self, path: str) -> None:
        if not crawl_out.may_send(self.source):                        # it can be closed while a pass runs
            raise PermissionError("closed")
        self._write_owed(self.owed | {os.path.basename(path)[:-8]})    # FIRST: a kill can come at any time after it
        self.why_none = "no copy into the store succeeded"
        name = os.path.basename(path)
        if not put_new(self.files_waiting[name], path, self.checked[name]):
            self.not_taken = sorted({*self.not_taken, name[:-8]})
            self.why_none = "the store got another file for it in the meantime"
            return
        self.taken.append(path)
        try:                                                           # AFTER the copy: a kill between the two names a file
            note = os.path.join(self.folder, SOURCE_FILE)              # that did go in, never hides one that did not
            went = json.loads(blob.read_bytes(note) or b"{}")
            went[name[:-8]] = self.checked[name]
            blob.write_bytes_atomic(note, json.dumps(went).encode("utf-8"))
        except Exception as e:                                         # noqa: BLE001 - the file is in the store
            print(f"[istat] {SOURCE_FILE} was not written ({type(e).__name__})", flush=True)

    def handed_over(self, flows) -> None:
        """The turn returns its Result with these flows, so the CSV step gets them. The others stay on the list."""
        if self.owed & set(flows):
            try:
                self._write_owed(self.owed - set(flows))
            except Exception as e:                                     # noqa: BLE001 - they are asked once more
                print(f"[istat] {CARRIED_FILE} was not written ({type(e).__name__})", flush=True)

    def note(self) -> str:
        """The segment for the pass's message, or "" when there is nothing to say. No "; " in it: notes are split there."""
        parts = []
        if self.waiting:
            parts.append(f"{len(self.waiting) - len(self.taken):,} still wait, {len(self.taken)} went to the store in this "
                         f"pass" + ("" if self.taken else f" because {self.why_none}")
                         + (f", {len(self.refused)} of the waiting are refused ({', '.join(sorted(self.refused)[:3])})"
                            if self.refused else ""))
        if self.no_row:
            parts.append(f"{self.no_row:,} files wait for a catalogue row")
        if self.not_taken:
            parts.append(f"{len(self.not_taken):,} newer files are not taken because the store has one already "
                         f"({', '.join(self.not_taken[:3])})")
        if self.left_out:
            parts.append(f"{len(self.left_out):,} stored flows have no catalogue row and are not asked "
                         f"({', '.join(self.left_out[:3])})")
        return f"{NEW_FILES_NOTE} {', and '.join(parts)}" if parts else ""
