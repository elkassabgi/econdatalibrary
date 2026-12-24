"""Are the notes "we hold only a part of this table" still true? Read-only: the store is read, nothing in it is changed.

    python tools/check_part_notes.py --out <result.json>                     # the store of this machine or of the backend
    python tools/check_part_notes.py --out <result.json> --root <folder>     # a folder with <source>/<file>.parquet
    node catalog/sync_notices.mjs --from <result.json>                       # corrects the notes from the result

WHY. A note in catalog/source_notices.json (a notice with `own`) says what we hold with a date: "Up to 2024-12-31 we hold only:
...", or "Before 2026-04-01 we hold only: ... The other groups begin on that date". A pass that takes a new date, or a load of
the whole table, makes such a sentence false, and the catalogue ids that tools/check_notice_scopes.mjs compares stay the same.

WHAT IS READ. For each noted table the number of series on each date, from the columns series_key and obs_date. A row group whose
smallest and largest key show that it has no noted table is not read. Under the R2 backend these are ranged reads with one ETag.

"We hold only: ..." is a note for one series; for more it says the number: "Up to 2024-12-31 we hold only 2 series: ...".
A note is OLD when it says "Up to D", that is still true, and the store has newer dates. A monthly table does this all the time. It is
counted in one line and never red.
A note is FALSE when
  * it says "Up to D" and a date up to D has more series than the note says, or D is not there any more;
  * it says "Before D" and the first date with more series is not D, or the other groups begin in steps and it does not say so;
  * every date has more series: a person says whether that is the whole table. If it is, --from takes the note out with --confirm; if it
    is not, the person writes the words again, with the number of series;
  * the store has no row of the table, the old dates hold ANOTHER series than at the last run, or dates with one series and dates
    with more than one change places. These three need a person: the result has no `fact`, and --from leaves them.
NOT SEEN: a word that was wrong from the start (it is made from the publisher's labels), and the first run cannot say that the
held series is another one, because --out has no key of it yet.

--out is the result AND the memory: `since` stays from run to run, and `keys` has the held series of each table with the words that
were there. When a person corrects the words, the check learns the series again and is quiet. (The publisher gave the same group another
code: the person puts the code into the words.) A memory that cannot be read is said one time and begun again.
Exit 0 = nothing is false for more than 3 days. 1 = RED: a note is false, or could not be measured, for more than 3 days.
4 = something could not be measured now; that is never "true". 3 = the program failed and wrote no result.
(1 is also Python's own code for a crash, and 2 its code for a wrong argument or a missing file: both are red in the daily run.)"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import hashlib
import io
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import pyarrow as pa                                                   # noqa: E402
import pyarrow.compute as pc                                           # noqa: E402
import pyarrow.parquet as pq                                           # noqa: E402

DAYS = 3
FILE = {"scb": lambda table: table.split(":")[0] + ".parquet"}         # the store file of a table, for each source with such notes
ONE = re.compile(r"Up to (\d{4}-\d\d-\d\d) we hold only(?: (\d+) series)?: (.+)")
LATE = re.compile(r"Before (\d{4}-\d\d-\d\d) we hold only(?: (\d+) series)?: (.+)\. The other groups begin "
                  r"(?:on that date|between that date and (\d{4}-\d\d-\d\d))")
HEAD = re.compile(r"^(.*?):[^:=]*=")                                   # the table: all before the first ":dimension="


class NotMeasured(Exception):
    pass


class _Ranges(io.RawIOBase):
    """A stored object as a file: each read is one ranged GET, and all of them must come from one version."""

    def __init__(self, store, key: str):
        self.store, self.key, self.at = store, key, 0
        first = store.get_range(key, "bytes=-65536")
        if first is None:
            raise NotMeasured("not in the store")
        self.tail, self.size, self.etag = first
        self.got = len(self.tail)

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.at

    def seek(self, n, whence=0):
        self.at = n + (0, self.at, self.size)[whence]
        return self.at

    def read(self, n=-1):
        end = self.size if n is None or n < 0 else min(self.size, self.at + n)
        if end <= self.at:
            return b""
        start = self.size - len(self.tail)
        if self.at >= start:
            data = self.tail[self.at - start:end - start]
        else:
            part = self.store.get_range(self.key, f"bytes={self.at}-{end - 1}", if_match=self.etag)
            if part is None or len(part[0]) != end - self.at:
                raise NotMeasured("a ranged read came back short")
            data = part[0]
            self.got += len(data)
        self.at = end
        return data


def notes_of(file: dict) -> dict:
    """{id: words} of all notices with own words for each series."""
    out = {}
    for entry in file.values():
        for n in entry if isinstance(entry, list) else [entry]:
            if "own" in n:
                out.update({i: v[0] for i, v in n["scope"]["ids"].items()})
    return out


def said_by(words: str) -> tuple:
    """(what the note says of the dates, the number of series, the words for them)."""
    if m := ONE.fullmatch(words):
        return {"until": m[1]}, int(m[2] or 1), m[3]
    if m := LATE.fullmatch(words):
        return {"before": m[1], "steps": m[4]}, int(m[2] or 1), m[3]
    raise NotMeasured("the words of the note have no form that this program knows")


def fact_of(dates: list, held: int = 1) -> tuple:
    """What is true of a table with these [(date, number of series)], oldest first, when `held` series are the part that a note
    names: (fact or None, words for a person)."""
    more = [d for d, n in dates if n > held]
    if max((n for d, n in dates if not more or d < more[0]), default=held) < held:
        return None, "the store has fewer series than the note says"
    if not more:
        return {"until": dates[-1][0]}, None
    if any(n <= held and d > more[0] for d, n in dates):
        return None, "dates with the noted series only and dates with more change places"
    if more[0] == dates[0][0]:
        return {"loaded": True}, None
    most, at = max(n for _, n in dates), dict(dates)[more[0]]
    # a table with a few groups that begin one after the other: "on that date" would be false
    steps = next(d for d, n in dates if n == most) if at < most < 10 else None
    return {"before": more[0], "steps": steps}, None


def read_tables(f, tables: set) -> tuple:
    """({table: [(date, series), ...]}, {table: a series of its first date}, row groups read, all row groups) of one parquet file."""
    pf = pq.ParquetFile(f)
    col = pf.schema_arrow.names.index("series_key")
    lo_hi = [(t + ":", t + ";") for t in tables]                       # ";" is the sign after ":"
    count, first, read = collections.defaultdict(collections.Counter), {}, 0
    for g in range(pf.num_row_groups):
        st = pf.metadata.row_group(g).column(col).statistics
        if st is not None and st.has_min_max and not any(a <= st.max and st.min < b for a, b in lo_hi):
            continue
        read += 1
        t = pf.read_row_group(g, columns=["series_key", "obs_date"])
        enc = pc.dictionary_encode(t["series_key"].combine_chunks())
        enc = enc.combine_chunks() if isinstance(enc, pa.ChunkedArray) else enc
        keys = enc.dictionary.to_pylist()
        names = [m[1] if (m := HEAD.match(k or "")) and m[1] in tables else None for k in keys]
        keep = pc.is_in(enc.indices, value_set=pa.array([i for i, n in enumerate(names) if n], pa.int32()))
        days = t["obs_date"].combine_chunks().filter(keep)
        if days.null_count:
            raise NotMeasured("a row without a date")
        for k, d in zip(enc.indices.filter(keep).to_pylist(), days.to_pylist()):
            name, day = names[k], d.isoformat()[:10]
            count[name][day] += 1
            if name not in first or (day, keys[k]) < first[name]:
                first[name] = (day, keys[k])
    return {n: sorted(c.items()) for n, c in count.items()}, {n: k for n, (_, k) in first.items()}, read, pf.num_row_groups


def check(file: dict, opener, before: dict, now: dt.datetime) -> dict:
    """The result for a notices file. `opener(source, name)` gives a readable parquet file; `before` = the result of the last run."""
    notes, groups, out = notes_of(file), collections.defaultdict(set), {"false": [], "old": [], "not_measured": [], "keys": {}}
    at = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    unread = {x["id"]: x["since"] for x in before.get("not_measured", [])}
    # a false note that could not be measured in between keeps its day
    since = {**{x["id"]: x["false_since"] for x in before.get("not_measured", []) if x["false_since"]},
             **{x["id"]: x["since"] for x in before.get("false", [])}}

    def not_measured(i, why):
        out["not_measured"].append({"id": i, "why": why, "since": unread.get(i, at), "false_since": since.get(i)})
    old_keys = before.get("keys", {})
    for i in notes:
        source, _, table = i.partition(":")
        if source in FILE:
            groups[source, FILE[source](table)].add(table)
        else:
            not_measured(i, "no rule for the store file of this source")
    read = [0, 0, 0]
    for (source, name), tables in sorted(groups.items()):
        try:
            with opener(source, name) as f:
                got, keys, a, b = read_tables(f, tables)
                read = [read[0] + a, read[1] + b, read[2] + getattr(f, "got", 0)]
        except Exception as e:                                         # noqa: BLE001 - its type only: an address can stand in the text
            why = str(e) if isinstance(e, NotMeasured) else type(e).__name__
            got, keys = None, {}
        for t in sorted(tables):
            i = f"{source}:{t}"
            try:
                if got is None:
                    raise NotMeasured(f"{name}: {why}")
                said, held, words = said_by(notes[i])
            except NotMeasured as e:
                not_measured(i, str(e))
                if i in old_keys:
                    out["keys"][i] = old_keys[i]
                continue
            fact, person = fact_of(got[t], held) if t in got else (None, "the store has no row of this table")
            still = False                                              # is "Up to D" true of the dates up to D?
            if t in keys:
                known = old_keys.get(i)
                out["keys"][i] = known if known and known[0] == words else [words, keys[t]]
                upto = [(d, n) for d, n in got[t] if d <= said.get("until", "")]
                still = bool(upto) and upto[-1][0] == said["until"] and max(n for _, n in upto) == held
                if out["keys"][i][1] != keys[t]:
                    still = False
                    if fact and "loaded" not in fact:
                        fact, person = None, f"the old dates hold another series than before: {keys[t]}"
            elif i in old_keys:
                out["keys"][i] = old_keys[i]
            if fact != said:
                x = {"id": i, "said": said, "fact": fact, "why": person or "the dates moved", "series": got[t][-1][1] if t in got else 0}
                if still:
                    out["old"].append(x)
                else:
                    out["false"].append({**x, "since": since.get(i, at)})
    return {"at": at, "notes": len(notes), "row_groups": read[:2], "bytes": read[2], **out}


def verdict(res: dict, now: dt.datetime) -> tuple:
    """(exit code, the lines for the report)."""
    def age(x):
        return now - dt.datetime.strptime(x["since"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
    late, unread = (sum(age(x) > dt.timedelta(days=DAYS) for x in res[k]) for k in ("false", "not_measured"))
    code = 1 if late or unread else 4 if res["not_measured"] or res.get("memory") else 0
    word = {0: "ok", 1: "RED", 4: "NOT MEASURED"}[code]
    lines = [f"part notes: {word}; {res['notes']} notes, {len(res['false'])} false ({late} for more than {DAYS} days), "
             f"{len(res['not_measured'])} not measured ({unread} for more than {DAYS} days), {len(res['old'])} old: still true, newer dates came"]
    if res.get("memory"):
        lines.append(f"  the last result could not be read ({res['memory']}): the days are counted from now")
    for x in res["false"]:
        lines.append(f"  FALSE since {x['since']}: {x['id']}: says {x['said']}, true is {x['fact'] or 'for a person: ' + x['why']}")
    lines += [f"  NOT MEASURED: {x['id']}: {x['why']} (since {x['since']})" for x in res["not_measured"]]
    return code, lines


def _opener(root):
    if root:
        return lambda source, name: open(os.path.join(root, source, name), "rb")
    from core import cutover                                           # noqa: PLC0415
    from updater import blob, config                                   # noqa: PLC0415
    # after T0 the store of this machine is the one that is served, whatever the backend variable still says
    if os.environ.get("AQUEDUCT_BACKEND", "local").strip().lower() == "r2" and not cutover.is_cut_over():
        store = blob.R2Blob(write=False)
        return lambda source, name: _Ranges(store, f"clean_full/{source}/{name}")
    return lambda source, name: open(os.path.join(config.source_dir(source), name), "rb")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0], allow_abbrev=False)
    ap.add_argument("--out", required=True, help="the result and the memory of this check (JSON); not in the store")
    ap.add_argument("--root", help="a folder with <source>/<file>.parquet in place of the store")
    ap.add_argument("--file", default=os.path.join(ROOT, "catalog", "source_notices.json"), help="the notices")
    a = ap.parse_args(argv)
    now = dt.datetime.now(dt.timezone.utc)
    try:
        with open(a.file, encoding="utf-8") as f:                      # text mode: the same hash for LF and CRLF
            text = f.read()
        file, opener, before, memory = json.loads(text), _opener(a.root), {}, None
        if os.path.exists(a.out):
            try:
                with open(a.out, encoding="utf-8") as f:
                    before = json.load(f)
                verdict(before, now)                                   # it has the form of a result
                check({}, opener, before, now)
            except Exception as e:                                     # noqa: BLE001 - said in the report, and begun again
                before, memory = {}, type(e).__name__
        res = {"file_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(), "memory": memory, **check(file, opener, before, now)}
        code, lines = verdict(res, now)
        res["lines"] = lines                                           # updater/send_digest.py prints them
        os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
        with open(a.out + ".tmp", "w", encoding="utf-8", newline="\n") as f:
            json.dump(res, f, indent=1)
        os.replace(a.out + ".tmp", a.out)
    except Exception as e:                                             # noqa: BLE001 - its type only
        print(f"part notes: NOT MEASURED; the program failed: {type(e).__name__}")
        return 3
    print("\n".join(lines))
    return code


if __name__ == "__main__":
    sys.exit(main())
