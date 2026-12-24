"""The series of ours that the publisher's file of today has no numbers for. Made for the fao_* sources; a loader that reads the
publisher's WHOLE file can use it.

WHY. FAO takes codes out of a file, or gives a quantity another code, and the old series then stands still. The loader keeps its
numbers, as it must, but nothing told a user, and the API gave the last pass of the whole source as the date of the series.

THE LIST is one object for each source in the store of the served files, _aqueduct/standing/<source>.json:
    {"version": 1, "source": "fao_ic", "publisher": "FAO", "file": "2025-11-20", "projections_after": 2025 or null,
     "ids": {"FAO_IC:6109.1.23018": {"last": "2024-10-01", "on": "fao_ic:FAO_IC:6224.1.23018", "times": 0.1}, ...}}
  file   the date that the publisher gives the file that we read last
  last   the date of the last file that had numbers for this series. Not there: we never read one that had them (the series came with
         an older copy, whose file date we do not have, or its catalogue row is younger than that file)
  on     the series in which the numbers go on; only when proved() says so. times: our old number x times = the new number
  projections_after   the file marks every number of a later year as a forecast
The worker reads it (api/worker/src/standing.ts): the sentence in metadata.json and in the CSV, and the date of the series. So no
catalogue row changes, and a series that comes back leaves the list with the next pass.

WHEN. After each pass that read and merged a whole file: the loader writes the list, and says in the daily mail which series are new in it,
with the codes that could follow. The first list is no news. When the old list cannot be read, nothing is written: its dates would be lost.
Beside it lies <source>.in_file.json, for the loader only: the published series that the last file had. Only they can get "last"."""
from __future__ import annotations

import collections
import json

from . import blob

VERSION = 1
COMMON = 3                # years that both series must have
AGREE = 0.9               # the share of them in which the numbers must agree
ROUNDED = 10              # with another unit the publisher rounds: a new number under this proves nothing by its rounding
MOST_LOOKED = 300         # for so many new ones the codes that could follow are looked for


def object_key(source: str) -> str:
    return f"_aqueduct/standing/{source}.json"


def in_file_key(source: str) -> str:
    return f"_aqueduct/standing/{source}.in_file.json"


def _store():
    """The store that the worker reads; None on a run that serves nobody (a test, a trial on local files before T0)."""
    from core import cutover                                         # noqa: PLC0415
    if blob._r2_routed() is None and not cutover.is_cut_over():
        return None
    return blob.csv_store()


def _agree(a: float, b: float) -> bool:
    return abs(a - b) <= 0.01 * abs(a)


def proved(old: dict, new: dict, times: float = 1.0) -> bool:
    """Are these two {year: number} the same quantity? At least COMMON common years, and the numbers agree in 9 of 10 of them: within 1 %, or
    within the rounding of a whole number when the unit is another one. In COMMON of these both numbers are other ones each time and not
    0: a row of zeros or of one number proves nothing. A year that agrees only by the rounding counts there from ROUNDED on: 6 to 14
    times 0.1 is always "about 1"."""
    years = old.keys() & new.keys()
    close = {y for y in years if _agree(old[y] * times, new[y])}
    good = close | {y for y in years if times != 1 and abs(old[y] * times - new[y]) <= 0.5}
    tell = [y for y in good if y in close or abs(new[y]) >= ROUNDED]
    return len(years) >= COMMON and len(good) >= AGREE * len(years) and all(len({x[y] for y in tell} - {0.0}) >= COMMON for x in (old, new))


def ratio(old: dict, new: dict) -> "float | None":
    """The one number between two series, when there is one: 1.0, or another constant."""
    years = [y for y in old.keys() & new.keys() if old[y] and new[y]]
    if not years:
        return None
    r = sorted(new[y] / old[y] for y in years)[len(years) // 2]
    r = 1.0 if abs(r - 1) <= 0.01 else r
    return r if proved(old, new, r) else None


def make(source: str, publisher: str, file: str, gone: set, before: "dict | None", had_it: "dict | None", projections_after: "int | None",
         goes_on) -> dict:
    """The new list. before: the old one, None = there was none. had_it: in_file.json of the pass before. goes_on(ids) -> {id: (new public id,
    times)}, the proved ones. The same file can come twice, and a catalogue row can be younger than the last file: neither gives a date."""
    had = (before or {}).get("ids") or {}
    older = had_it["file"] if had_it and had_it["file"] < file else None
    in_it = set(had_it["ids"]) if older else set()
    on = goes_on(gone)
    ids = {}
    for k in sorted(gone):
        e = {}
        last = had[k].get("last") if k in had else older if k in in_it else None
        if last:
            e["last"] = last
        if k in on:
            e["on"], times = on[k]
            if times != 1:
                e["times"] = times
        ids[k] = e
    return {"version": VERSION, "source": source, "publisher": publisher, "file": file, "projections_after": projections_after, "ids": ids}


def read(store, key: str, source: str, kind: type) -> "dict | None":
    """One object of the last pass, None when there is none. Raises for one that cannot be used."""
    raw = store.get(key)
    if raw is None:
        return None
    doc = json.loads(raw)
    if doc.get("version") != VERSION or doc.get("source") != source or not isinstance(doc.get("ids"), kind) or not doc.get("file"):
        raise ValueError(f"{key} has another form")
    return doc


def news(before: "dict | None", now: dict, could_follow) -> "str | None":
    """The line of the daily mail, None when FAO took no series out since the last pass. could_follow(ids) -> {id: a text with the codes}."""
    if before is None:
        return None
    new = sorted(k for k in now["ids"].keys() - before["ids"].keys() if "last" in now["ids"][k])
    if not new:
        return None
    on = [k for k in new if "on" in now["ids"][k]]
    rest = [k for k in new if "on" not in now["ids"][k]]
    seen = collections.Counter(could_follow(rest[:MOST_LOOKED]).values())
    text = (f"{len(new):,} series stand still: {now['publisher']}'s file of {now['file']} has no numbers for them, the file of "
            f"{now['ids'][new[0]]['last']} had (e.g. {new[0]}). ")
    if on:
        text += f"{len(on):,} of them go on in another series of ours, proved by the numbers; the pages say so. "
    if seen:
        text += "The same numbers now stand under other codes: " + "; ".join(f"{t} ({n:,} series)" for t, n in seen.most_common(5)) + \
                ". A person must add the pair of codes to the map of the loader; tools/add_fao_series.py then adds the series that are missing. "
    elif rest:
        text += "No other series of the file has the same numbers. "
    return text.strip()


def renew(source: str, publisher: str, file: str, known: set, in_file: set, projections_after, goes_on, could_follow) -> "str | None":
    """Write the list of this pass; the line for the mail, or None. known: the published series; in_file: those that the file has numbers for."""
    store = _store()
    if store is None:
        return None
    try:
        before = read(store, object_key(source), source, dict)
        had_it = read(store, in_file_key(source), source, list)
    except Exception as e:                                           # noqa: BLE001 - the pass itself is good: say it, and keep the list
        return f"the list of the series that stand still could not be read ({type(e).__name__}); it stays as it is: {object_key(source)}"
    now = make(source, publisher, file, known - in_file, before, had_it, projections_after, goes_on)
    has_it = {"version": VERSION, "source": source, "file": file, "ids": sorted(known & in_file)}
    for key, doc, old in ((object_key(source), now, before), (in_file_key(source), has_it, had_it)):    # the list first: with it the date is kept
        if doc != old:
            store.put_atomic(key, json.dumps(doc, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    print(f"[standing] {source}: {len(now['ids']):,} series without numbers in the file of {file}, "
          f"{sum('on' in e for e in now['ids'].values()):,} go on in another one", flush=True)
    return news(before, now, could_follow)
