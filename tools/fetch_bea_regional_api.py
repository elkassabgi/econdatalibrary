"""Read BEA Regional tables that have no zip file (the seven SAAC tables of arts and culture) from BEA's service, in the form
of tools/build_bea_regional.py: rows with BEA's marks as empty cells, and a name for each series.

    python tools/fetch_bea_regional_api.py --out F [--tables T ...] [--max-questions 400]

It reads only, and writes only under --out: F/<table>.parquet, F/_series/<table>.parquet and at the end F/_fetch.json. Then
tools/publish_bea_regional.py prepare --fetched F takes them.

The answers come through jobs/ingest_bea_full.py: its call() with the rate limits of BEA (strict: a question without an answer
ends the run, it is never "no rows") and its cell(), the one reading of a number or a mark. The names of the lines are those
of BEA's own list, the area and the unit those of the rows.

A TABLE IS REFUSED, and then nothing is final, when a row is of another table or line, a cell has two values, an area or a line
has two names or units, a period cannot be read, or no line has a number.

IT ASKS LITTLE AND STOPS EARLY. The kinds of area are found with the first line of a table (7 questions), the other lines are asked
for these kinds only. The seven tables need about 320 questions. The run ends at --max-questions, and at the first answer that is
not an answer: another HTTP status than 200, an error of BEA other than "no data", a connection that failed, an answer with neither
rows nor an error. Nothing is asked twice. A line of BEA's list that has no row at all refuses its table. What is less than that is
printed and stands in _fetch.json: a line without rows for one kind of area (no_rows), a series with marks only (only_marks).

THE KEY IS NEVER PRINTED. It is in the address of each question, so the text of an error is never shown, only its kind; the log
of the network library is off; and every line that this program prints goes through say(), which takes the key out.

EXIT CODE: 0 = all tables. 1 = a table was refused. 2 = stopped."""
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import re
import sys

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import bea_regional as R                                                   # noqa: E402
from tools.build_bea_regional import sha256                                          # noqa: E402

TABLES = "SAACArtsComp SAACArtsEmp SAACArtsVA SAACCompLQ SAACCompRatio SAACVALQ SAACVARatio".split()
NAMES = ("series_key", "geo_fips", "geo_name", "line_code", "description", "unit", "parents", "title")


class Stop(BaseException):
    """Ends the run. Not an Exception: call() tries again after every Exception."""


class Questions:
    """The session that jobs/ingest_bea_full.py asks with: it counts, and it ends the run at the first refusal."""

    def __init__(self, inner, limit: int, classify):
        self.inner, self.limit, self.classify, self.asked = inner, limit, classify, 0

    def get(self, url, params=None, timeout=None):
        if self.asked >= self.limit:
            raise Stop(f"the limit of {self.limit} questions is reached")
        self.asked += 1
        try:
            r = self.inner.get(url, params=params, timeout=timeout, allow_redirects=False)
            body = r.json() if r.status_code == 200 else None
        except Exception as e:                                                       # noqa: BLE001 - its text holds the address
            raise Stop(f"question {self.asked}: {type(e).__name__}") from None
        if r.status_code != 200:
            raise Stop(f"question {self.asked}: BEA answered with HTTP {r.status_code}")
        api = body.get("BEAAPI") if isinstance(body, dict) else None
        if not isinstance(api, dict):
            raise Stop(f"question {self.asked}: no answer of BEA's service")
        res = api.get("Results")
        res = res[0] if isinstance(res, list) and res else res
        error = api.get("Error") or (res.get("Error") if isinstance(res, dict) else None)
        if error and self.classify(error, strict=True) != "nodata":
            raise Stop(f"question {self.asked}: BEA answered with an error")
        if not error and (params or {}).get("method") != "GetParameterValuesFiltered":       # call() would make [] of it
            data = res.get("Data") if isinstance(res, dict) else None
            if not isinstance(data, list) or not data:
                raise Stop(f"question {self.asked}: BEA answered with neither rows nor an error")
        return r


def one(have: dict, key, value: str, what: str) -> None:
    if not value or have.setdefault(key, value) != value:
        raise R.BadTable(f"{what} {key}: {have.get(key)!r} and {value!r}")


def table_of_answers(table: str, title: str, lines: dict, answers, cell, pdate) -> tuple:
    """(rows, series, the ids that have only marks) from {line code: BEA's name of it} and [(line code, one row of BEA), ...]."""
    area, unit, got = {}, {}, {}
    for line, r in answers:
        if r.get("Code") not in (None, f"{table}-{line}"):
            raise R.BadTable(f"{table} line {line}: a row of {r.get('Code')!r}")
        fips, day = str(r.get("GeoFips") or "").strip(), pdate(r.get("TimePeriod"))
        if not re.fullmatch(r"[0-9]{5}", fips) or day is None:
            raise R.BadTable(f"{table} line {line}: area {fips!r}, period {r.get('TimePeriod')!r}")
        one(area, fips, R.clean(str(r.get("GeoName") or "")), f"{table}: area")
        one(unit, line, " ".join(str(r.get("CL_UNIT") or "").split()), f"{table}: unit of line")
        value, note = cell(r)
        if value is None and note is None:
            raise R.BadTable(f"{table}:{line}:{fips} {day}: neither a number nor a mark")
        k = (f"{table}:{line}:{fips}", day)
        if got.setdefault(k, (value, note)) != (value, note):
            raise R.BadTable(f"{k[0]} {day}: two values")
    shown = {k for (k, _), (v, _) in got.items() if v is not None}
    if not shown:
        raise R.BadTable(f"{table}: no line with a number")
    rows = [(k, d, v, n) for (k, d), (v, n) in sorted(got.items(), key=lambda x: x[0]) if k in shown]
    called = R.line_names(table, {c: (0, R.clean(lines[c]), unit[c]) for c in unit})
    names = []
    for k in sorted(shown):
        _, line, fips = k.split(":")
        parents, label = called[line]
        names.append((k, fips, area[fips], line, R.clean(lines[line]), unit[line], parents, f"{label}, {area[fips]}, {unit[line]} ({title}, {table})"))
    return (pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()), "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                      "value": pa.array([r[2] for r in rows], pa.float64()), "value_note": pa.array([r[3] for r in rows], pa.string())}),
            pa.table({c: pa.array([n[i] for n in names], pa.string()) for i, c in enumerate(NAMES)}),
            sorted({k for k, _ in got} - shown))


def fetch(table: str, ing, T, title: str) -> tuple:
    """What table_of_answers gives, and {line: the kinds of area without a row}."""
    lines = {}
    for p in T._param_values_filtered("Regional", "LineCode", TableName=table):
        lines[str(p.get("Key") or "").strip()] = T._strip_table_tag(str(p.get("Desc") or "").strip())
    if not lines or any(not re.fullmatch(r"0|[1-9][0-9]*", c) or not name for c, name in lines.items()):
        raise R.BadTable(f"{table}: BEA's list of the lines is not complete")
    answers, geos, empty = [], list(ing.REGIONAL_GEOS), {}
    for i, c in enumerate(sorted(lines, key=int)):
        got = {geo: ing.call(strict=True, datasetname="Regional", TableName=table, GeoFips=geo, LineCode=c, Year="ALL") for geo in geos}
        answers += [(c, r) for rows in got.values() for r in rows]
        if i == 0:
            geos = [geo for geo in geos if got[geo]]
        none = [geo for geo in geos if not got[geo]]
        if none == geos:
            raise R.BadTable(f"{table}: BEA lists line {c}, and no area has a row of it")
        if none:
            empty[c] = none
    return *table_of_answers(table, title, lines, answers, ing.cell, ing.pdate), empty


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter, allow_abbrev=False)
    ap.add_argument("--out", required=True)
    ap.add_argument("--tables", nargs="+", default=TABLES, choices=sorted(R.EXPECTED | set(TABLES)), metavar="T")
    ap.add_argument("--max-questions", type=int, default=400)
    a = ap.parse_args(argv)
    if os.path.exists(a.out) and os.listdir(a.out):
        raise SystemExit(f"--out {a.out} is not empty")
    from jobs import ingest_bea_full as ing                                          # noqa: PLC0415 - its import asks for the key
    from pipeline import title_bea as T                                              # noqa: PLC0415
    if not hasattr(ing, "cell"):
        raise SystemExit("jobs/ingest_bea_full.py has no cell(): without it a mark of BEA would become a 0")
    logging.disable(logging.CRITICAL)
    asked = Questions(ing._session(), a.max_questions, ing._classify_error)
    ing._session = lambda: asked

    def say(text) -> None:
        print(re.sub(re.escape(ing.KEY), "***", str(text), flags=re.I) if ing.KEY else text, flush=True)

    listed = {ing._pk(p): T._desc(p, ing._pk(p)) for p in ing.load_manifest()["param_values"]["Regional"]["TableName"]}
    os.makedirs(os.path.join(a.out, "_series"))
    done, day = {}, dt.datetime.now(dt.timezone.utc).date().isoformat()
    for t in sorted(set(a.tables)):
        try:
            if not listed.get(t):
                raise R.BadTable(f"{t}: BEA's list of the tables has no name for it")
            rows, names, only_marks, empty = fetch(t, ing, T, R.clean(T._strip_table_tag(listed[t])))
        except R.BadTable as e:
            say(f"REFUSED {e}")
            return 1
        except Stop as e:
            say(f"STOPPED at {t}, {e}. Nothing is final")
            return 2
        except Exception as e:                                                       # noqa: BLE001 - the text can hold the key
            say(f"FAILED {t}: {type(e).__name__}")
            return 2
        path = os.path.join(a.out, t + ".parquet")
        pq.write_table(rows, path, compression="zstd")
        named = os.path.join(a.out, "_series", t + ".parquet")
        pq.write_table(names, named, compression="zstd")
        done[t] = {"sha256": sha256(path), "names_sha256": sha256(named), "only_marks": only_marks, "no_rows": empty, "day": day, "series": names.num_rows, "rows": rows.num_rows, "marks": rows.column("value").null_count}
        say(f"{t} {({k: v for k, v in done[t].items() if 'sha256' not in k})}, {asked.asked} questions so far")
    with open(os.path.join(a.out, "_fetch.json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump(done, f, indent=1, sort_keys=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
