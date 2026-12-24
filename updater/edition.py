"""Whole editions: a publisher that puts out its complete table again, and no longer gives some of the old numbers.

The merge never removes a row, so such a source keeps numbers of an older edition beside the new ones. For a source with a
block `whole_edition` in the registry this module removes them, and only them. NO SOURCE HAS THE BLOCK until the owner has
said yes for that source. Without the block the fetcher does what it always did.

WHICH ROWS LEAVE. One question for each stored series of the part that the block names: does the new edition have a value for
it? Yes: its stored rows that the new edition does not give leave. No: the series has ENDED; its rows stay, it is written
down once and is not counted as a loss again.

THE STOPS (_stops). Counted against the live file as it was before the FIRST try for this edition NAME, over all tries of that
name, so small losses cannot add up. A person can allow (b), (c) and (d) for one file, with exactly these numbers (`allow`).

THE MEMORY is a set of files that no reader of the store opens (blob.SUPERSEDED_PREFIX), one set for each write:
  <edition>.<first 12 of the sha256>.<n>.parquet       the rows that left ("left") and those of ended series ("ended")
                                         .json          the counts, and every id that the live write changes
                                         .done.json     the mark: all CSVs are made. Written by finish(), last
                                         .notused.json  the mark of a record whose live write never came
Order: the rows and the record, read back; the live file, only if nobody changed it since; the CSV step (orchestrator); the
mark. A pass that dies in between is found by the next one: the record names the content of the live file before and after,
so it is known if the write came, and the ids go to the CSV step again. Nothing of this is in state.db.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import math
import os
import re

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import blob, merge
from .errors import DefinitiveError, TransientError

DEDUP = ("series_key", "obs_date")
MAX_PART_LEFT = 0.10        # (b) of one family or one country
MAX_LEFT = 0.05             # (c) of all
MAX_ENDED = 10              # (d) and never more than 1% of the series
MAX_ENDED_SHARE = 0.01
MIN_SIZE = 0.95             # (f) the new edition against the live part
_NAME = re.compile(r"[A-Za-z0-9_-]{1,40}")
_SHA = re.compile(r"[0-9a-f]{64}")
_FILE = re.compile(r"([A-Za-z0-9_-]+)\.([0-9a-f]{12})\.(\d+)\.(parquet|json|done\.json|notused\.json)")
_RULE_KEYS = {"file", "current", "other", "one_period", "allow"}
_ALLOW_KEYS = {"edition", "sha256", "left", "ended", "families", "countries"}


def problems(block) -> list:
    """What is wrong with a registry block `whole_edition` (registry.validate)."""
    if not isinstance(block, dict):
        return ["whole_edition must be a block"]
    bad = [f"whole_edition: unknown key {k!r}" for k in sorted(set(block) - _RULE_KEYS)]
    if not re.fullmatch(r"[A-Za-z0-9_]+\.parquet", str(block.get("file") or "")):
        bad.append("whole_edition.file must name one parquet file")
    try:
        if not {"family", "country"} <= set(re.compile(block["current"]).groupindex):
            bad.append("whole_edition.current needs the groups family and country")
        if block.get("other") is not None:
            re.compile(block["other"])
    except (KeyError, TypeError, re.error) as e:
        bad.append(f"whole_edition: a pattern is missing or wrong ({type(e).__name__})")
    one = block.get("one_period")
    if one is not None and not (isinstance(one, list) and all(isinstance(x, str) for x in one)):
        bad.append("whole_edition.one_period must be a list of families")
    a = block.get("allow")
    if a is not None:
        if not isinstance(a, dict) or set(a) != _ALLOW_KEYS:
            bad.append(f"whole_edition.allow needs exactly {sorted(_ALLOW_KEYS)}")
        elif not (_NAME.fullmatch(str(a["edition"])) and _SHA.fullmatch(str(a["sha256"]))
                  and all(type(a[k]) is int for k in ("left", "ended"))
                  and all(isinstance(a[k], list) for k in ("families", "countries"))):
            bad.append("whole_edition.allow: edition, sha256 (64 characters), left and ended (numbers), families and "
                       "countries (lists)")
    return bad


def rule_of(unit) -> "dict | None":
    return (getattr(unit, "config", None) or {}).get("whole_edition") or None


class Outcome:
    """What one pass did. `ids`: {series: newest date} for the CSV step. `marks`: for Result.edition. `stop`: why the new
    edition was not written, or None. `withdrawn`: for Result.withdrawn_numbers."""

    def __init__(self):
        self.rows, self.added, self.ids, self.notes, self.withdrawn = 0, 0, {}, [], []
        self.last: "str | None" = None                     # the newest date of the live file
        self.stop: "str | None" = None
        self.marks: "dict | None" = None


# ---------------------------------------------------------------------------------------------------- tables
def _rows(table) -> list:
    return list(zip(table.column("series_key").to_pylist(), table.column("obs_date").to_pylist(),
                    table.column("value").to_pylist()))


def _number(v) -> bool:
    return v is not None and math.isfinite(v)


def _content(rows) -> str:
    """One name for the content of the live file, whoever encoded it."""
    h = hashlib.sha256()
    for k, d, v in sorted(rows, key=lambda r: (r[0], r[1], repr(r[2]))):
        h.update(f"{k}\x1f{d}\x1f{v!r}\n".encode("utf-8"))
    return h.hexdigest()


def _bytes(table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="zstd")
    return buf.getvalue()


class _Memory:
    """A blob handle for merge.merge_and_write: the merge reads the live rows that stay, and all its guards and its
    changed-key report work as always, but the result comes back here and is not published."""

    def __init__(self, data):
        self.data = data

    def get(self, _key):
        return self.data

    def put_atomic(self, _key, data, **_kw):
        self.data = data


# ---------------------------------------------------------------------------------------------------- the memory
class _Records:
    def __init__(self, source: str, file: str):
        self.folder = f"{blob.SUPERSEDED_PREFIX}{source}/{file.removesuffix('.parquet')}/"
        self.kinds: dict = {}                              # (edition, sha12, n) -> {kinds}
        for key in blob.superseded_list(self.folder):
            m = _FILE.fullmatch(key[len(self.folder):])
            if m:
                self.kinds.setdefault((m[1], m[2], int(m[3])), set()).add(m[4])
        self.all = {}
        for name, kinds in self.kinds.items():
            if "json" in kinds:
                rec = json.loads(blob.superseded_get(self.key(name, "json")))
                rec["name"], rec["done"], rec["notused"] = name, "done.json" in kinds, "notused.json" in kinds
                self.all[name] = rec
        self.order = sorted(self.all.values(), key=lambda r: (r["time_utc"], r["name"]))

    def key(self, name, kind) -> str:
        return f"{self.folder}{name[0]}.{name[1]}.{name[2]}.{kind}"

    def open(self) -> list:
        return [r for r in self.order if not r["done"] and not r["notused"]]

    def used(self, live: str) -> list:
        """The records whose write is in the live file, newest first: from the content of the live file back."""
        at, seen, out = live, set(), []
        while True:
            r = next((r for r in reversed(self.order) if r["after"] == at and r["name"] not in seen and not r["notused"]), None)
            if r is None:
                return out
            seen.add(r["name"])
            out.append(r)
            at = r["before"]

    def ended(self, live_rows: dict) -> set:
        """Series that an earlier edition ended, and whose rows are still the same."""
        out = set()
        for r in self.order:
            if r["done"] and r["ended"]:
                old: dict = {}
                t = pq.read_table(io.BytesIO(blob.superseded_get(self.key(r["name"], "parquet"))))
                for k, d, v, kind in zip(*(t.column(c).to_pylist() for c in ("series_key", "obs_date", "value", "kind"))):
                    if kind == "ended":
                        old.setdefault(k, {})[d] = v
                same = lambda a, b: a.keys() == b.keys() and all(repr(a[d]) == repr(b[d]) for d in a)       # noqa: E731 - NaN
                out |= {k for k, v in old.items() if same(live_rows.get(k, {}), v)}
        return out


def _write_record(recs: _Records, rec: dict, rows: list) -> tuple:
    """The rows and the record, under the next free number; both read back. Returns the name."""
    taken = [n for (e, s, n) in recs.kinds if (e, s) == (rec["edition"], rec["sha256"][:12])]
    name = (rec["edition"], rec["sha256"][:12], max(taken, default=0) + 1)
    rows = sorted(rows, key=lambda r: (r[3], r[0], r[1]))
    body = _bytes(pa.table({
        "series_key": pa.array([r[0] for r in rows], pa.string()), "obs_date": pa.array([r[1] for r in rows], pa.date32()),
        "value": pa.array([r[2] for r in rows], pa.float64()), "kind": pa.array([r[3] for r in rows], pa.string()),
        "edition": pa.array([rec["edition"]] * len(rows), pa.string())}))
    text = json.dumps({**rec, "n": name[2]}, ensure_ascii=False, sort_keys=True, indent=1).encode("utf-8")
    for kind, data in (("parquet", body), ("json", text)):
        blob.superseded_put(recs.key(name, kind), data)
        if blob.superseded_get(recs.key(name, kind)) != data:
            raise TransientError(f"{recs.key(name, kind)} does not read back as written; the live file was not touched")
    return name


# ---------------------------------------------------------------------------------------------------- the stops
def _count(rows, place) -> dict:
    out: dict = {}
    for k, *_ in rows:
        p = place(k)
        out[p] = out.get(p, 0) + 1
    return out


def _stops(rule, base, past, left, new_ended, part, new, family, country) -> tuple:
    """([stops that nobody can allow], [stops that `allow` can lift], what is over: (left, ended, families, countries))."""
    one = set(rule.get("one_period") or ())
    hard, soft = [], []

    def newest(rows):
        out: dict = {}
        for k, d, _v in rows:
            f = family(k)
            if f not in one and (f not in out or d > out[f]):
                out[f] = d
        return out
    old_top, new_top = newest(part), newest(new)
    late = sorted(f for f, d in old_top.items() if f not in new_top or new_top[f] < d)
    if late:
        hard.append(f"(a) the newest period is missing in {len(late)} families ({', '.join(late[:5])})")
    for what, place in (("family", family), ("country", country)):
        a, b = {place(k) for k, *_ in part}, {place(k) for k, *_ in new}
        if a - b and b - a:
            hard.append(f"(e) a {what} ends and another begins ({', '.join(sorted(a - b)[:3])} / {', '.join(sorted(b - a)[:3])})")
    if len(new) < MIN_SIZE * len(part):
        hard.append(f"(f) the new edition has {len(new):,} rows, the live part {len(part):,}")

    over = {}
    for what, place, skip in (("families", family, one), ("countries", country, set())):
        gone = _count([r for r in left if family(r[0]) not in one], place)
        for r in past:
            for k, n in r["left"][what].items():
                gone[k] = gone.get(k, 0) + n
        over[what] = sorted(k for k, n in gone.items() if k not in skip and n > MAX_PART_LEFT * base[what].get(k, 0))
        if over[what]:
            soft.append(f"(b) more than {MAX_PART_LEFT:.0%} of the rows leave in {len(over[what])} {what} ({', '.join(over[what][:6])})")
    n_left = len(left) + sum(r["left"]["rows"] for r in past)
    if n_left > MAX_LEFT * base["rows"]:
        soft.append(f"(c) {n_left:,} of {base['rows']:,} rows leave")
    n_ended = len(new_ended | {k for r in past for k in r["ended"]})
    if n_ended > min(MAX_ENDED, MAX_ENDED_SHARE * base["series"]):
        soft.append(f"(d) {n_ended:,} of {base['series']:,} series end")
    return hard, soft, (n_left, n_ended, over["families"], over["countries"])


def _allowed(rule, recs, edition, sha256, numbers) -> bool:
    a = rule.get("allow")
    if not a or (a["edition"], a["sha256"]) != (edition, sha256):
        return False
    if any(r["done"] and (r["edition"], r["sha256"]) == (edition, sha256) for r in recs.order):
        return False                                       # used once: it does not stay open
    return (a["left"], a["ended"], sorted(a["families"]), sorted(a["countries"])) == numbers


def permission_open(source: str, block) -> "str | None":
    """For the health report: a permission whose edition is finished must leave the registry."""
    a = (block or {}).get("allow")
    if not a:
        return None
    if any(r["done"] and (r["edition"], r["sha256"]) == (a["edition"], a["sha256"])
           for r in _Records(source, block["file"]).order):
        return (f"WHOLE EDITION: {a['edition']} is stored and finished, its permission is still in the registry: take "
                f"whole_edition.allow out (reviewed change)")
    return None


# ---------------------------------------------------------------------------------------------------- one pass
def _now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds")


def _withdrawn(rec, file) -> list:
    w = rec["withdrawn"]
    if not w["cells"] and not w["zeros"]:
        return []
    return [{"group": file, "noted_utc": rec["time_utc"], **w,
             "allowed_by": f"edition {rec['edition']}: the publisher no longer gives them"}]


def publish(source: str, path: str, rule: dict, new, *, edition: "str | None", sha256: "str | None") -> Outcome:
    """`new`: the complete new edition (series_key, obs_date, value), its name and the sha256 of the publisher's file; or
    None when there is none in this pass: then only what an earlier pass left open is taken up again."""
    file = rule["file"]
    if os.path.basename(path) != file:
        raise ValueError(f"{source}: whole_edition.file is {file}, not {os.path.basename(path)}")
    out, recs = Outcome(), _Records(source, file)
    live, tag = blob.read_tagged(path)
    live_rows = _rows(live) if live is not None else []
    before = _content(live_rows)
    used, opened = recs.used(before), recs.open()
    in_live = {r["name"] for r in used}
    owed = [r for r in opened if r["name"] in in_live]
    states = {before} | {r["before"] for r in used}
    if any(r["name"] not in in_live and r["before"] not in states for r in opened):
        out.rows, out.last = len(live_rows), str(max((d for _k, d, _v in live_rows), default="")) or None
        out.stop = (f"{source}/{file}: the live file is neither the one before nor the one after an open edition record; "
                    f"nothing written, a person must look")
        return out
    marks = {"source": source, "file": file, "done": [list(r["name"]) for r in owed],
             "notused": [list(r["name"]) for r in opened if r["name"] not in in_live]}
    out.rows, out.last = len(live_rows), str(max((d for _k, d, _v in live_rows), default="")) or None
    # Every pass gives the numbers of the finished editions again (the state keeps one row for each time_utc): the state of
    # the pass that wrote the mark can be lost, and without that row the value check reads the removal as a loss.
    for r in used:
        if r["done"]:
            out.withdrawn += _withdrawn(r, file)
    for r in owed:                                          # a pass died, or its CSVs were not all made
        out.ids.update(r["ids"])
        out.withdrawn += _withdrawn(r, file)
        out.notes.append(f"edition {r['edition']}: taken up again, {len(r['ids']):,} CSVs")
    if owed:
        blob.mirror_live(path, live)
    if new is not None:
        _publish_new(out, recs, marks, used, live, live_rows, before, tag, path, source, rule, new, edition, sha256)
    if marks["done"] or marks["notused"]:
        out.marks = {**marks, "csvs": bool(out.ids)}
    return out


def _publish_new(out, recs, marks, used, live, live_rows, before, tag, path, source, rule, new, edition, sha256) -> None:
    file = rule["file"]
    if not _NAME.fullmatch(edition or "") or not _SHA.fullmatch(sha256 or ""):
        out.stop = f"{source}/{file}: the edition has no name or no sha256 ({edition!r}); nothing written"
        return
    current = re.compile(rule["current"])
    other = re.compile(rule["other"]) if rule.get("other") else None
    new = new.filter(pc.fill_null(pc.is_finite(new.column("value")), False))          # a cell without a value is not given
    new_rows = list({(k, d): (k, d, v) for k, d, v in _rows(new)}.values())           # keep-last, as the merge

    def place(name):
        return lambda k: current.fullmatch(k)[name]
    family, country = place("family"), place("country")

    strange = sorted({k for k, *_ in live_rows if bool(current.fullmatch(k)) == bool(other and other.fullmatch(k))}
                     | {k for k, *_ in new_rows if not current.fullmatch(k)})
    if strange:
        out.stop = (f"edition {edition}: {len(strange):,} ids fit no pattern or two ({', '.join(strange[:3])}); "
                    f"nothing written")
        return
    by_id: dict = {}
    for k, d, v in live_rows:
        by_id.setdefault(k, {})[d] = v
    known_ended = recs.ended(by_id)
    given = {(k, d) for k, d, _v in new_rows}
    new_ids = {k for k, _d in given}
    part = [r for r in live_rows if current.fullmatch(r[0]) and (r[0] not in known_ended or r[0] in new_ids)]
    left = [r for r in part if r[0] in new_ids and (r[0], r[1]) not in given]
    new_ended = {r[0] for r in part} - new_ids

    if part:
        same_name = [r for r in recs.order if r["edition"] == edition]
        base = same_name[0]["base"] if same_name else {
            "rows": len(part), "series": len({k for k, *_ in part}),
            "families": _count(part, family), "countries": _count(part, country)}
        in_live = {r["name"] for r in used}
        past = [r for r in same_name if r["done"] or r["name"] in in_live]
        hard, soft, numbers = _stops(rule, base, past, left, new_ended, part, new_rows, family, country)
        # soft counts what earlier tries of this name took away too: it speaks only when this pass takes more away
        if hard or (soft and (left or new_ended) and not _allowed(rule, recs, edition, sha256, numbers)):
            out.stop = (f"edition {edition} is not stored: {'; '.join(hard + soft)}. Rows that leave {numbers[0]:,}, series "
                        f"that end {numbers[1]:,}, families {numbers[2]}, countries {numbers[3]}, sha256 {sha256}")
            return
    else:
        base = {"rows": 0, "series": 0, "families": {}, "countries": {}}

    gone = {(r[0], r[1]) for r in left}
    stay = None
    if live is not None:
        stay = _bytes(live.filter(pa.array([(k, d) not in gone for k, d, _v in live_rows], pa.bool_())))
    box = _Memory(stay)
    clean = pa.table({"series_key": pa.array([r[0] for r in new_rows], pa.string()),
                      "obs_date": pa.array([r[1] for r in new_rows], pa.date32()),
                      "value": pa.array([r[2] for r in new_rows], pa.float64())})
    _n, _last, changed = merge.merge_and_write(path, clean, mode="merge", dedup_keys=DEDUP, blob=box, report_changed_keys=True)
    final_rows = _rows(pq.read_table(io.BytesIO(box.data)))
    after = _content(final_rows)
    ids = set(changed) | {r[0] for r in left}
    if after == before and not new_ended:
        return                                              # this edition is stored
    top: dict = {}
    for k, d, _v in final_rows:
        if k in ids and (k not in top or d > top[k]):
            top[k] = d
    old_numbers = [r for r in part if _number(r[2])]
    lost = [r for r in left if _number(r[2])]
    rec = {"source": source, "file": file, "edition": edition, "sha256": sha256, "time_utc": _now(), "before": before,
           "after": after, "base": base, "ended": sorted(new_ended),
           "left": {"rows": len(left), "families": _count([r for r in left if family(r[0]) not in set(rule.get("one_period") or ())], family),
                    "countries": _count([r for r in left if family(r[0]) not in set(rule.get("one_period") or ())], country)},
           "withdrawn": {"cells": sum(r[2] != 0 for r in lost), "zeros": sum(r[2] == 0 for r in lost), "covered": len(old_numbers),
                         "sample": [f"{k} {d}" for k, d, _v in lost[:5]]},
           "ids": {k: str(top[k]) for k in sorted(ids)}}
    # A pass that died before the live write left the same record: go on with it, never a second one.
    same = next((r for r in recs.open() if (r["edition"], r["sha256"], r["before"], r["after"], r["ended"])
                 == (edition, sha256, before, after, rec["ended"])), None)
    if same:
        name, rec = same["name"], same
    else:
        name = _write_record(recs, rec, [(*r, "left") for r in left]
                             + [(*r, "ended") for r in part if r[0] in new_ended])
    if after != before:
        blob.write_tagged(path, box.data, tag)              # refuses when somebody changed the live file since `tag`
    marks["done"].append(list(name))
    marks["notused"] = [n for n in marks["notused"] if n != list(name)]
    out.last = str(max(d for _k, d, _v in final_rows))
    out.rows, out.added = len(final_rows), len(final_rows) - len(live_rows) + len(left)
    out.ids.update(rec["ids"])
    out.withdrawn += _withdrawn(rec, file)
    text = f"edition {edition} stored: {out.added:,} new rows, {len(ids):,} series changed"
    if left:
        text += (f"; {len(left):,} values that the publisher no longer gives left {len({r[0] for r in left}):,} series "
                 f"(kept aside)")
    if new_ended:
        text += f"; {len(new_ended)} series ended and keep their old values: {', '.join(sorted(new_ended)[:20])}"
    out.notes.append(text)


def finish(marks: dict, csvs_made: bool) -> "str | None":
    """Called by the orchestrator after the CSV step. None, or why the edition stays open (the pass is then not ok)."""
    if marks["done"] and marks["csvs"] and not csvs_made:
        return (f"EDITION OPEN: {marks['source']}/{marks['file']}: not all CSVs are made; the next pass makes them again")
    folder = f"{blob.SUPERSEDED_PREFIX}{marks['source']}/{marks['file'].removesuffix('.parquet')}/"
    try:
        for kind in ("done", "notused"):
            for e, s, n in marks[kind]:
                key = f"{folder}{e}.{s}.{n}.{kind}.json"
                if blob.superseded_get(key) is None:
                    blob.superseded_put(key, json.dumps({"time_utc": _now()}).encode("utf-8"))
    except Exception as e:                                                # noqa: BLE001 - the data and the CSVs are right
        return f"EDITION OPEN: {marks['source']}/{marks['file']}: the mark was not written ({type(e).__name__})"
    return None
