"""BEA Regional from BEA's public zip files (https://apps.bea.gov/regional/zip/<name>.zip, no key). Reads files that are on
the disk; no network here.

THE SERIES KEY HAS THE TABLE IN IT: '<TableName>:<LineCode>:<GeoFips>', for example 'CAINC1:3:05000'. The older key
'<LineCode>:<GeoFips>' was the same for different series: line 3 is another thing in each table (ledger R1104).

ONE FILE FOR EACH TABLE: <T>__ALL_AREAS_y1_y2.csv, or the one file that a table has (MARPP_MSA_, PARPP_PORT_, SARPP_STATE_,
PRGDP1-1_PR_). The files for one state hold the same lines again. SAORSA.zip is an older edition of the tables in SAOR.zip.

A CELL is a number, or one of BEA's marks (value empty, the mark in value_note), or (*), which rounds to zero (0 with the
note, as jobs/ingest_bea_full.cell). ANY OTHER TEXT STOPS THE TABLE: a new mark needs a decision, not a guess.
A line without one number gives no series: it would be a page without a value.

NAMES. BEA shows what a line belongs to by the spaces before its description: 'Other' stands four times in PRGDP3-1. A series
has the names above it in `parents`, and a `title` that no other line of the same table and area has."""
from __future__ import annotations

import csv
import datetime as dt
import io
import os
import re
import zipfile

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

LEFT_OUT = {"SAORSA.zip"}
# the tables that the zips had on 2026-12-23. A table that is lost or new needs a person, so the build stops
EXPECTED = frozenset("""
CAGDP1 CAGDP11 CAGDP2 CAGDP8 CAGDP9 CAINC1 CAINC30 CAINC4 CAINC5N CAINC5S CAINC6N CAINC6S CAINC91 MAIRPD MARPP PAIRPD
PARPP PRGDP1-1 PRGDP1-2 PRGDP1-3 PRGDP1-4 PRGDP2-1 PRGDP2-2 PRGDP2-3 PRGDP2-4 PRGDP3-1 PRGDP3-2 PRGDP3-3 PRGDP3-4
PRGDP4-1-1 PRGDP4-1-2 PRGDP4-1-3 PRGDP4-2-1 PRGDP4-2-2 PRGDP4-2-3 PRGDP4-2-4 SAGDP1 SAGDP11 SAGDP2 SAGDP3 SAGDP4
SAGDP5 SAGDP6 SAGDP7 SAGDP8 SAGDP9 SAINC1 SAINC11 SAINC12 SAINC30 SAINC35 SAINC4 SAINC40 SAINC50 SAINC51 SAINC5H
SAINC5N SAINC5S SAINC6N SAINC6S SAINC70 SAINC7H SAINC7N SAINC7S SAINC91 SAIRPD SAOACTVA SAOCOMP SAOEMP SAOVA SAPCE1
SAPCE2 SAPCE3 SAPCE4 SAPCE5 SARPI SARPP SASUMMARY SQGDP1 SQGDP11 SQGDP2 SQGDP8 SQGDP9 SQINC1 SQINC11 SQINC12 SQINC35
SQINC4 SQINC5H SQINC5N SQINC5S SQINC6N SQINC6S SQINC7H SQINC7N SQINC7S TASUMMARY1 TASUMMARY2
""".split())
HEAD = ["GeoFIPS", "GeoName", "Region", "TableName", "LineCode", "IndustryClassification", "Description", "Unit"]
NO_NUMBER = ("(D)", "(NA)", "(NM)", "(L)", "(T)")
ROUNDS_TO_ZERO = "(*)"
_ALL = re.compile(r"(.+?)__ALL_AREAS_\d{4}_\d{4}\.csv")
_ONE = re.compile(r"(.+?)_(?:STATE|MSA|PORT)_\d{4}_\d{4}\.csv")
_PART = re.compile(r"(.+?)_[A-Z]{2,4}_\d{4}_\d{4}\.csv")
_PR = re.compile(r"(PRGDP.+?)_PR_\d{4}_\d{4}\.csv")
_PERIOD = re.compile(r"(\d{4})(?::Q([1-4]))?")
# a comma only between groups of three digits: 1,200.5 is a number, 1,5 is not
_NUMBER = r"^-?(([0-9]+|[0-9]{1,3}(,[0-9]{3})+)(\.[0-9]*)?|\.[0-9]+)([eE][-+]?[0-9]+)?$"
_FOOTNOTE = re.compile(r"(?:\s+\d+/(?:\s*,\s*\d+/)*)+\s*$")
_BLOCK = 20_000                                          # lines that are turned into arrays at one time


class BadTable(ValueError):
    """The file is not what this reader knows. Nothing of the table may be used."""


def table_of(member: str) -> "str | None":
    """The table whose full file this member is, else None."""
    m = _ALL.fullmatch(member) or _ONE.fullmatch(member) or _PR.fullmatch(member)
    return m[1] if m else None


def tables(folder: str) -> dict:
    """{table: (zip path, member)} of all zips in the folder. Refused: a table in two places, and a csv file that is neither the
    full file of a table nor the file of one state (<table>_AL_y1_y2.csv) of a table that has its full file in the same zip."""
    out: dict = {}
    for f in sorted(os.listdir(folder)):
        if not f.endswith(".zip") or f in LEFT_OUT:
            continue
        p = os.path.join(folder, f)
        with zipfile.ZipFile(p) as z:
            files = z.namelist()
        here = set()
        for m in files:
            t = table_of(m)
            if t and t in out:
                raise BadTable(f"{t} is in two places: {out[t]} and {(p, m)}")
            if t:
                out[t] = (p, m)
                here.add(t)
        for m in files:
            part = _PART.fullmatch(m)
            if m.lower().endswith(".csv") and table_of(m) is None and not (part and part[1] in here):
                raise BadTable(f"{p}: {m} is a file name that is not known")
        if not here:
            raise BadTable(f"{p}: no table in it")
    return out


def period(text: str) -> dt.date:
    """2025 -> 2025-12-31, 2026:Q3 -> 2026-07-01: the dates of jobs/ingest_bea_full.pdate, so the stored dates do not move."""
    m = _PERIOD.fullmatch(text)
    if not m:
        raise BadTable(f"not a period: {text!r}")
    return dt.date(int(m[1]), 12, 31) if m[2] is None else dt.date(int(m[1]), int(m[2]) * 3 - 2, 1)


def _cells(texts: list, where: str) -> tuple:
    """(value array, note array) of a flat list of cell texts."""
    t = pc.utf8_trim_whitespace(pa.array(texts, pa.string()))
    number = pc.match_substring_regex(t, _NUMBER)
    t = pc.replace_substring(t, ",", "")
    small = pc.equal(t, ROUNDS_TO_ZERO)
    known = pc.or_(pc.or_(number, small), pc.is_in(t, value_set=pa.array(NO_NUMBER)))
    if not pc.all(known).as_py():
        bad = sorted(set(t.filter(pc.invert(known)).to_pylist()))
        raise BadTable(f"{where}: a cell is no number and no known mark: {bad[:5]}")
    none = pa.scalar(None, pa.string())
    try:
        value = pc.cast(pc.if_else(small, "0", pc.if_else(number, t, none)), pa.float64())
    except pa.ArrowInvalid as e:                       # Arrow refuses 1e999 as text, some versions give inf
        raise BadTable(f"{where}: a number cannot be read or is too large: {str(e)[:80]}") from None
    if pc.any(pc.is_inf(value)).as_py():
        raise BadTable(f"{where}: a number is too large")
    return value, pc.if_else(number, none, t)


def clean(text: str) -> str:
    """A name without BEA's footnote signs: 'Population (persons) 1/ ' and 'Far West *'."""
    return re.sub(r"\s*\*+$", "", _FOOTNOTE.sub("", " ".join(text.split()))).strip()


def line_names(table: str, lines: dict) -> dict:
    """{line code: (parents, label)} for {line code: (depth, description, unit)}. `parents` are the names above the line, from
    the top, joined with ' > '. `label` is the description, and with as many of the names above it (the nearest first) as make
    label and unit different from those of every other line of the table; when even that is not enough, with the line code."""
    above, stack = {}, []
    for code in sorted(lines, key=int):
        depth, name, _unit = lines[code]
        while stack and stack[-1][0] >= depth:
            stack.pop()
        above[code] = [x[1] for x in stack]
        stack.append((depth, name))
    label, n = {c: lines[c][1] for c in lines}, 0
    while True:
        count: dict = {}
        for c in lines:
            k = (label[c].lower(), lines[c][2].lower())
            count.setdefault(k, []).append(c)
        twins = [c for cs in count.values() if len(cs) > 1 for c in cs]
        if not twins:
            return {c: (" > ".join(above[c]), label[c]) for c in lines}
        n += 1
        if n > 20:
            raise BadTable(f"{table}: no name of its own for the lines {sorted(twins, key=int)[:9]}")
        for c in twins:
            up = above[c][::-1][:n]
            label[c] = f"{lines[c][1]} ({', '.join(up)})" if up else lines[c][1]
            if n > max(len(above[x]) for x in twins):
                label[c] = f"{label[c]} [line {c}]"


def read_table(zip_path: str, member: str) -> dict:
    """One table: {table, rows, series, silent, periods, lines, no_number, title, release}.

    rows    series_key, obs_date, value, value_note, sorted by key and date
    series  series_key, geo_fips, geo_name, line_code, description, unit, parents, title; one row for each key in `rows`
    silent  the same columns for the lines without one number: a stored table that is newer can have numbers for them
    release the text after 'Last updated:'; no_number = the lines that gave no series"""
    table = table_of(member)
    if table is None:
        raise BadTable(f"{member} is not the full file of a table")
    seen, info, silent, foot, blocks, keys, texts, no_number = set(), [], [], [], [], [], [], 0
    of_line, last = {}, ("", -1)                         # line code -> (depth, description, unit); (area, line) before this one
    with zipfile.ZipFile(zip_path) as z, z.open(member) as fh:
        rd = csv.reader(io.TextIOWrapper(fh, "latin-1", newline=""))
        head = [x.strip() for x in next(rd, [])]
        if head[:len(HEAD)] != HEAD or len(head) == len(HEAD):
            raise BadTable(f"{member}: the header is {head[:9]}")
        days = [period(x) for x in head[len(HEAD):]]
        if any(b <= a for a, b in zip(days, days[1:])) or len({len(x) for x in head[len(HEAD):]}) != 1:
            raise BadTable(f"{member}: the periods are not of one kind and in order")
        n = len(days)

        def block():
            value, note = _cells(texts, member)
            shown = pc.is_valid(value).to_numpy(zero_copy_only=False).reshape(-1, n).any(axis=1)
            info.extend(k for k, ok in zip(keys, shown) if ok)
            silent.extend(k for k, ok in zip(keys, shown) if not ok)
            names = pa.array([k[0] for k in keys], pa.string())
            tbl = pa.table({"series_key": names.take(pa.array(np.repeat(np.arange(len(keys)), n))),
                            "obs_date": pa.array(days * len(keys), pa.date32()), "value": value, "value_note": note})
            blocks.append(tbl.filter(pa.array(shown.repeat(n))))
            lost = int((~shown).sum())
            keys.clear()
            texts.clear()
            return lost

        for r in rd:
            if len(r) <= 2:                                              # the note lines at the end
                foot += [x.strip() for x in r if x.strip()]
                continue
            if foot:
                raise BadTable(f"{member}: a data line after the notes")
            if len(r) != len(head):
                raise BadTable(f"{member}: a line with {len(r)} fields, not {len(head)}")
            fips, line = r[0].replace('"', "").strip(), r[4].strip()
            if r[3].strip() != table:
                raise BadTable(f"{member}: a line of table {r[3].strip()!r}")
            if any(c in x for x in r[:len(HEAD)] for c in "\r\n"):
                raise BadTable(f"{member}: a line break in a name: {r[:8]}")
            if not re.fullmatch(r"[0-9]{5}", fips) or not re.fullmatch(r"0|[1-9][0-9]*", line):
                raise BadTable(f"{member}: GeoFIPS {fips!r}, LineCode {line!r}")
            key = f"{table}:{line}:{fips}"
            if key in seen:
                raise BadTable(f"{member}: two lines for {key}")
            seen.add(key)
            geo, name, unit = clean(r[1]), clean(r[6]), " ".join(r[7].split())
            if not geo or not name or not unit:
                raise BadTable(f"{member}: {key} has no area name, no description or no unit")
            mine = (len(r[6]) - len(r[6].lstrip(" ")), name, unit)
            if of_line.setdefault(line, mine) != mine:
                raise BadTable(f"{member}: line {line} has two names, units or depths: {of_line[line]} and {mine}")
            if fips == last[0] and int(line) < last[1]:
                raise BadTable(f"{member}: the lines of {fips} are not in order: {line} after {last[1]}")
            last = (fips, int(line))
            keys.append((key, fips, geo, line, name, unit))
            texts.extend(r[len(HEAD):])
            if len(keys) == _BLOCK:
                no_number += block()
        if keys:
            no_number += block()
    if not info:
        raise BadTable(f"{member}: no line with a number")
    release = [x for x in foot if x.startswith("Last updated:")]
    title = [x for x in foot if x.startswith(table + ":")]
    if len(release) != 1 or len(title) != 1:
        raise BadTable(f"{member}: the notes at the end are not complete: {foot[:6]}")
    title = re.sub(r"\s+\d+\.$", "", title[0][len(table) + 1:].strip())
    called = line_names(table, of_line)
    names = ("series_key", "geo_fips", "geo_name", "line_code", "description", "unit", "parents", "title")

    def named(lines: list) -> pa.Table:
        full = [(*x, called[x[3]][0], f"{called[x[3]][1]}, {x[2]}, {x[5]} ({title}, {table})") for x in sorted(lines)]
        return pa.table({c: pa.array([x[i] for x in full], pa.string()) for i, c in enumerate(names)})

    return {"table": table, "periods": n, "lines": len(seen), "no_number": no_number,
            "rows": pa.concat_tables(blocks).combine_chunks().sort_by([("series_key", "ascending"), ("obs_date", "ascending")]),
            "series": named(info), "silent": named(silent),
            "title": title,
            "release": " ".join(release[0][len("Last updated:"):].split())}


def smaller(old: dict, new: dict) -> list:
    """What a new edition of a table has less of than the stored one ({lines, periods, series}): a person must look."""
    return [f"{k}: {old[k]:,} -> {new[k]:,}" for k in ("lines", "periods", "series") if new[k] < old[k]]


def new_ids(old_id: str, have: dict) -> list:
    """The new ids for an old id 'bea:<LineCode>:<GeoFips>', in the order of the tables. `have` is {table: the set of
    'LineCode:GeoFips' that the table has}: only ids that exist are named. [] for an id that is not a Regional one."""
    m = re.fullmatch(r"bea:([0-9]+:[0-9]{5})", old_id)
    return [f"bea:{t}:{m[1]}" for t in sorted(have) if m[1] in have[t]] if m else []
