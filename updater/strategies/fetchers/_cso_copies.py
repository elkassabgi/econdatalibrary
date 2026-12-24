"""CSO: a table that stands two times in our store, and the switch that takes the old copy out.

HOW IT CAME (measured on R2's files, 2026-12-24: 98 tables in two subject files, 61 with the dimensions in another
order in the key, 9 with other dimensions; 986,783 cells stand two times, 11,860 of them with two values).
The subject file of a table came from a list that was replaced as a whole on each refresh. When CSO moved a table,
its next load went to the new file and nobody took the rows out of the old one. A new order of the dimensions makes a
new key, so the merge kept both. The public CSV of a table reads its rows from ALL files, thus it shows both.

THE RULE. Old rows go only when CSO's whole answer holds each of their cells (the same dimension values and the same
period). If one is missing, that copy is the only one of it: all old rows of the table stay and the table is named.

THE ORDER. The caller has already written the new rows. Only then is an old file written again without the old rows,
one atomic write for each file. A process that dies between two writes leaves a table two times, never in no file.
The caller moves the release cursor after this, so the table is loaded and looked at again.

THE SWITCH (environment, CSO_REPLACE_OLD_COPIES). Not set: this module does nothing. `list`: the pass prints what it
would do and changes nothing. `yes`: it does it. Rows of public data go out, so `yes` needs the owner's word.
"""
from __future__ import annotations

import os

import pyarrow as pa
import pyarrow.compute as pc

from ... import blob, config, merge

SWITCH = "CSO_REPLACE_OLD_COPIES"
MODES = ("", "list", "yes")


def switch() -> str:
    return os.environ.get(SWITCH, "").strip().lower()


def _span_tables() -> list:
    with open(os.path.join(config.JOBS_DIR, "cso_span_tables.tsv"), encoding="utf-8") as f:
        return [ln.split("\t")[0] for ln in f if ln.strip() and not ln.startswith("#")][1:]


SPAN_TABLES = _span_tables()                              # their keys can end with a span of time: ':PERIOD=2016-2021'
_SPAN_END = "^(CSO:(?:" + "|".join(SPAN_TABLES) + "):.*):PERIOD=$"


def form(keys):
    """The keys without their codes: 'CSO:A0207:STATISTIC=:C02199V02655='. Works on an Arrow column. The span at the end
    of a key of SPAN_TABLES is time, no dimension: '2018' and '2018-2021' stand in one table, in one form."""
    return pc.replace_substring_regex(pc.replace_substring_regex(keys, "=[^:]*", "="), _SPAN_END, r"\1")


def _by_key(keys, judge):
    """judge(distinct keys) for each row. A key stands once for each period, so a pattern on each ROW of the store
    took four minutes for 437 MB."""
    chunks = keys.chunks if isinstance(keys, pa.ChunkedArray) else [keys]
    out = []
    for c in chunks:
        e = c.dictionary_encode()
        out.append(pc.take(judge(e.dictionary), e.indices))
    return pa.chunked_array(out, pa.bool_())


def form_of(key: str) -> str:
    return form(pa.array([key]))[0].as_py()


def _table_of(forms):
    parts = pc.split_pattern(forms, ":", max_splits=2)
    long = pc.greater_equal(pc.list_value_length(parts), 3)           # a real key has a third part
    padded = pc.if_else(long, forms, "::")
    return pc.list_element(pc.split_pattern(padded, ":", max_splits=2), 1)


def forms(path) -> dict:
    """{table: {form}} of one subject file, batch by batch (a runner has 16 GB)."""
    out: dict = {}
    for b in blob.iter_batches(path, columns=["series_key"]):
        for f in pc.unique(form(pc.unique(b.column(0)))).to_pylist():
            if f and f.startswith("CSO:") and f.count(":") >= 2:
                out.setdefault(f.split(":")[1], set()).add(f)
    return out


def two_times(files: dict) -> dict:
    """{table: [(file, form)]} for each table with more than one of them. `files`: {name: forms(path)}."""
    at: dict = {}
    for name, tables in files.items():
        for t, fs in tables.items():
            at.setdefault(t, []).extend((name, f) for f in fs)
    return {t: sorted(v) for t, v in sorted(at.items()) if len(v) > 1}


def _old_mask(keys, new_forms: dict, is_home):
    """True for the rows of these tables that are not in the present form in the present file.
    `new_forms` {table: form of the new keys}; `is_home` the tables whose rows belong in this file."""
    def judge(distinct):
        fs = form(distinct)
        ours = pc.is_in(_table_of(fs), value_set=pa.array(sorted(new_forms), pa.string()))
        good = pc.is_in(fs, value_set=pa.array(sorted(new_forms[t] for t in is_home), pa.string()))
        return pc.and_(ours, pc.invert(good))
    return _by_key(keys, judge)


def _cell(key: str, date) -> tuple:
    """One cell of a table: its dimension values in no order, and its period."""
    return ":".join(sorted(key.split(":")[2:])), date


def _rows(path, new_forms, is_home, old: bool):
    """[(key, date, value)] of these tables in one file: the old rows, or the present ones."""
    out = []
    for b in blob.iter_batches(path, columns=["series_key", "obs_date", "value"]):
        t = pa.Table.from_batches([b])
        if old:
            m = _old_mask(t["series_key"], new_forms, is_home)
        else:
            present = pa.array(sorted(new_forms[x] for x in is_home), pa.string())
            m = _by_key(t["series_key"], lambda distinct: pc.is_in(form(distinct), value_set=present))
        t = t.filter(m)
        out += zip(t["series_key"].to_pylist(), t["obs_date"].to_pylist(), t["value"].to_pylist())
    return out


def _take_out(path, new_forms, is_home, count: int) -> None:
    """Write one file again without the old rows of these tables. Refuses when the count is not the one judged."""
    whole = blob.read_table(path)
    m = _old_mask(whole["series_key"], new_forms, is_home)
    keep = whole.filter(pc.invert(m))
    if keep.num_rows != whole.num_rows - count:
        raise ValueError(f"{keep.num_rows} rows would stay of {whole.num_rows}, and {count} old ones were judged")
    # This count is the guard here: merge's own shrink limit is for a short download.
    merge.merge_and_write(path, keep, mode="overwrite", min_ratio=0.0, allow_empty=True)


def replace(out_dir, fresh: dict, tally, mode: str) -> list:
    """`fresh` {table: (subject, rows of CSO's whole answer)}, already stored. Returns the tables that changed.

    One line for each (table, file) is printed in both modes: OLD COPY, the action, table, file, old rows, rows with
    another value than CSO's answer, old rows that the answer lacks, the first of these."""
    if not mode or not fresh:
        return []
    new_forms = {t: form_of(rows[0][0]) for t, (_, rows) in fresh.items()}
    home = {t: f"{sbj}.parquet" for t, (sbj, _) in fresh.items()}
    old: dict = {}                                     # {table: {file: [(key, date, value)]}}
    for name in blob.list_parquets(out_dir):
        here = {t for t in fresh if home[t] == name}
        for r in _rows(os.path.join(out_dir, name), new_forms, here, old=True):
            old.setdefault(r[0].split(":")[1], {}).setdefault(name, []).append(r)
    go: dict = {}                                      # {file: {table: number of old rows}}
    kept, lines = {}, []
    for t, by_file in sorted(old.items()):
        new = {_cell(k, d): v for k, d, v in fresh[t][1]}
        stored = {_cell(k, d) for k, d, _ in _rows(os.path.join(out_dir, home[t]), {t: new_forms[t]}, {t}, old=False)}
        lost = {f: [r for r in rs if _cell(r[0], r[1]) not in new or _cell(r[0], r[1]) not in stored]
                for f, rs in by_file.items()}
        n_lost = sum(map(len, lost.values()))
        if n_lost:
            kept[t] = n_lost
        for f, rs in by_file.items():
            if not n_lost:
                go.setdefault(f, {})[t] = len(rs)
            other = sum(1 for k, d, v in rs if new.get(_cell(k, d), v) != v)
            first = f"{lost[f][0][0]} {lost[f][0][1]}" if lost[f] else ""
            lines.append((t, f, len(rs), other, len(lost[f]), first))
    for t, f, *rest in lines:
        what = "KEEP" if t in kept else "TAKE OUT" if mode == "yes" else "WOULD TAKE OUT"
        print("[cso] OLD COPY\t" + "\t".join(map(str, (what, t, f, *rest))), flush=True)
    print(f"[cso] {SWITCH}={mode}: {len(fresh)} tables loaded, {len(old)} have old rows, {len(kept)} of them keep them "
          f"because CSO's answer lacks a cell", flush=True)
    if mode != "yes":
        return []
    failed = set()
    for f, tables in sorted(go.items()):
        try:
            _take_out(os.path.join(out_dir, f), {t: new_forms[t] for t in tables},
                      {t for t in tables if home[t] == f}, sum(tables.values()))
        except Exception as e:                                   # noqa: BLE001
            if type(e).__name__ == "UnitTimeout":
                raise
            failed |= set(tables)
            print(f"[cso] {f}: old rows NOT taken out ({type(e).__name__}: {str(e)[:200]}) - {', '.join(tables)}", flush=True)
            tally.transient_unit(f"{f}: old rows of {len(tables)} tables not taken out ({type(e).__name__})")
    if kept:
        names = sorted(kept)
        more = f" +{len(names) - 8} more" if len(names) > 8 else ""
        tally.transient_unit(f"{len(names)} tables keep old rows that CSO's answer lacks: {', '.join(names[:8])}{more}")
    done = sorted({t for tables in go.values() for t in tables})
    for t in done:
        if t not in failed:
            tally.revised_unit(t)
    return done                                        # a table of a failed file may have changed in another one
