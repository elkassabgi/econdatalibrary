"""The answers for a table that is given in one file for each year: api/worker/src/yearFiles.ts for the local server.

The rules, the words and the fields are those of the TypeScript file, which explains them. tests/fixtures/year_files_cases.json
holds requests with their answers; the worker's test and api/test_conformance.py must both give them. Change both files together.
"""
from __future__ import annotations

import gzip
import json
import os
import re
from urllib.parse import quote

YEAR_MARK = "In several files, by year"
PARAMS = ("year", "month", "piece", "v")
_YEAR, _MONTH, _PIECE = r"(\d{4}|none)", r"(0[1-9]|1[0-2])", r"[1-9]\d{0,3}"
_DAY, _VERSION = r"\d{4}-(0[1-9]|1[0-2])-\d{2}", r"[0-9A-Za-z]{8,40}"


def _is(pattern: str, x) -> bool:
    return isinstance(x, str) and re.fullmatch(pattern, x, re.ASCII) is not None


def _whole(x) -> bool:
    return isinstance(x, int) and not isinstance(x, bool) and x > 0


def has_year_files(metadata: "str | None") -> bool:
    try:
        doc = json.loads(metadata or "{}")
    except ValueError:
        return False
    return isinstance(doc, dict) and doc.get("year_files") is True


def _address(series_id: str) -> str:
    return f"/v1/series/{quote(series_id, safe=chr(33) + chr(39) + '()*')}"      # encodeURIComponent


def file_key(series_id: str, f: dict) -> str:
    return (f"year_files/{quote(series_id, safe='')}/{f['version']}/{f['year']}" + (f"-{f['month']}" if f.get("month") else "")
            + (f"_p{f['piece']}" if f.get("piece") else "") + ".csv")


def file_url(series_id: str, f: dict) -> str:
    return (f"{_address(series_id)}.csv?year={f['year']}" + (f"&month={f['month']}" if f.get("month") else "")
            + (f"&piece={f['piece']}" if f.get("piece") else "") + f"&v={f['version']}")


def _good_file(f) -> bool:
    if not isinstance(f, dict) or not _is(_YEAR, f.get("year")) or not _is(_VERSION, f.get("version")):
        return False
    if "month" in f and (not _is(_MONTH, f["month"]) or f["year"] == "none") or "piece" in f and not (_whole(f["piece"]) and f["piece"] < 10_000):
        return False
    if not _whole(f.get("rows")) or not _whole(f.get("bytes")) or not _is("[0-9a-f]{64}", f.get("sha256")):
        return False
    days = [f.get("first_date", ""), f.get("last_date", "")]
    if f["year"] == "none":
        return days == [None, None]
    start = f["year"] + (f"-{f['month']}" if f.get("month") else "")
    return all(_is(_DAY, d) and d.startswith(start) for d in days) and days[0] <= days[1]


def _fit_together(files: list) -> bool:
    def time(f):
        return ("z" if f["year"] == "none" else f["year"], f.get("month", ""))
    for b, f in zip([None] + files, files):
        first = f.get("piece", 1) == 1
        if b is None or b["year"] != f["year"]:
            ok = first and (b is None or time(b) < time(f))
        elif b.get("month") == f.get("month"):
            ok = "piece" in b and f.get("piece") == b["piece"] + 1
        else:
            ok = first and "month" in b and "month" in f and b["month"] < f["month"]
        if not ok:
            return False
    return True


class Store:
    """The served objects as files: `key` below `root`, packed or not."""

    def __init__(self, root: str):
        self.root = root

    def read(self, key: str) -> "bytes | None":
        try:
            with open(os.path.join(self.root, *key.split("/")), "rb") as fh:
                data = fh.read()
        except FileNotFoundError:
            return None
        return gzip.decompress(data) if data[:2] == b"\x1f\x8b" else data

    def year_list(self, series_id: str) -> "dict | None":
        """The list, or None when it is absent or does not agree with itself."""
        try:
            doc = json.loads(self.read(f"year_files/{quote(series_id, safe='')}/list.json") or b"")
        except ValueError:
            return None
        files = doc.get("files") if isinstance(doc, dict) else None
        if not isinstance(files, list) or not files or not all(map(_good_file, files)):
            return None
        words = doc.get("exception", "x")
        if doc.get("series_id") != series_id or not isinstance(doc.get("version"), str) or doc.get("rows") != sum(f["rows"] for f in files) \
                or not isinstance(words, str) or not words.strip():
            return None
        days = sorted(d for f in files if f["first_date"] for d in (f["first_date"], f["last_date"])) or [None]
        if "start_date" not in doc or "end_date" not in doc or (doc["start_date"], doc["end_date"]) != (days[0], days[-1]):
            return None
        return doc if _fit_together(files) else None


def text(doc: dict) -> str:
    years = sorted({f["year"] for f in doc["files"]} - {"none"})
    n, span = len(doc["files"]), f" from {years[0]} to {years[-1]}" if years else ""
    return (f"This table has {doc['rows']:,} rows. That is too much for one file, so we give it as {n:,} files, "
            + (f"one for each year{span}" if n == len(years) else f"by year{span}; a large year is in more than one file")
            + ". Together they hold every row that we have of this table." + (f" {doc['exception']}" if doc.get("exception") else "")
            + (f" Add ?year={years[-1]} to the address, or see the list of files in the metadata." if years
               else " See the list of files in the metadata."))


def _shown(series_id: str, files: list) -> list:
    return [{**f, "csv_url": file_url(series_id, f)} for f in files]


def metadata(store: Store, series_id: str) -> dict:
    doc = store.year_list(series_id)
    if doc is None:
        detail = "The list of the files can not be read now. Please try again later."
        return {"error": "data_unavailable", "detail": detail, "csv_url": None, "files": None, "files_note": detail}
    return {"csv_url": None, "start_date": doc["start_date"], "end_date": doc["end_date"], "rows": doc["rows"], "files_note": text(doc),
            "files_version": doc["version"], "files": _shown(series_id, doc["files"])}


def file_name(series_id: str, f: dict, date_from=None, date_to=None) -> str:
    part = "rows_without_a_date" if f["year"] == "none" else f["year"]
    if date_from or date_to:
        part = "_".join(x for x in (date_from and f"from_{date_from}", date_to and f"to_{date_to}") if x)
    else:
        part += (f"-{f['month']}" if f.get("month") else "") + (f"_p{f['piece']}" if f.get("piece") else "")
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", series_id)[:150] + f"_{part}.csv"


def _part(f: dict, date_from=None, date_to=None) -> str:
    dates = (f" from {date_from}" if date_from else "") + (f" to {date_to}" if date_to else "")
    return ("only " + ("the rows without a date" if f["year"] == "none" else f"year {f['year']}") + (f", month {f['month']}" if f.get("month") else "")
            + (f", piece {f['piece']}" if f.get("piece") else "") + (f", and of it only the dates{dates}" if dates else "")
            + ". This is not the whole table: it is given in several files, by year, and the metadata has their list.")


def _error(status: int, error: str, detail: str, series_id: "str | None" = None, files: "list | None" = None) -> tuple:
    doc = {"error": error}
    if series_id is not None:
        doc["series_id"] = series_id
    doc["detail"] = detail
    if series_id is not None:
        doc["years_url"] = f"{_address(series_id)}.metadata.json"
        if files is not None:
            doc["files"] = _shown(series_id, files)
    return status, doc, {"Cache-Control": "no-store"}


def _bad(detail: str) -> tuple:
    return _error(400, "bad_request", detail)


def answer(store: Store, series_id: str, qs: dict, date_from: "str | None", date_to: "str | None") -> tuple:
    """(status, CSV bytes or an error object, headers) for the address of the CSV of a table in years."""
    year, month, piece, v = ((qs[k][0] if k in qs else None) for k in PARAMS)
    if year is not None and not _is(_YEAR, year):
        return _bad("year must be four digits, or none for the rows without a date")
    if month is not None and not _is(_MONTH, month):
        return _bad("month must be two digits, 01 to 12")
    if piece is not None and not _is(_PIECE, piece):
        return _bad("piece must be a number from 1")
    if v is not None and not _is(_VERSION, v):
        return _bad("v is not a version of a file")
    if year is None and (month, piece, v) != (None, None, None):
        return _bad("month, piece and v need year")
    if year is not None and (date_from or date_to):
        return _bad("use year, or from and to, not both")

    missing = _error(502, "data_unavailable", "This file of the table can not be read now. Please try again later.", series_id)
    if year is not None and v is not None:
        f = {"year": year, "version": v, **({"month": month} if month else {}), **({"piece": int(piece)} if piece else {})}
        return _send(store, series_id, f, None, None, _error(
            410, "file_replaced", "This version of the file is not here any more. The list of files in the metadata has the new addresses.", series_id))
    doc = store.year_list(series_id)
    if doc is None:
        return _error(502, "data_unavailable", "This table is given in files by year, and their list can not be read now. Please try again later.", series_id)
    if year is not None:
        of = [f for f in doc["files"] if f["year"] == year]
        if not of:
            what = "a period without a date" if year == "none" else f"the year {year}"
            return _error(404, "year_not_found", f"This table has no rows for {what}. The list of files in the metadata has its years.", series_id)
        hit = [f for f in of if (month is None or f.get("month") == month) and (piece is None or str(f.get("piece")) == piece)]
        if len(hit) == 1:
            return _send(store, series_id, hit[0], None, None, missing)
        if not hit:
            return _error(404, "year_not_found", f"The year {year} has no such file. Its files are in this answer.", series_id, of)
        return _error(400, "table_in_years", f"The year {year} is in {len(hit)} files. Choose one of them.", series_id, hit)
    if not date_from and not date_to:
        return _error(400, "table_in_years", text(doc), series_id)
    hit = [f for f in doc["files"] if f["first_date"] and (not date_to or f["first_date"] <= date_to) and (not date_from or f["last_date"] >= date_from)]
    if len(hit) == 1:
        return _send(store, series_id, hit[0], date_from, date_to, missing)
    if not hit:
        return _error(502, "resolver_empty", "This table has no row in the dates that you ask for. The list of files in the metadata has its years.", series_id)
    return _error(400, "table_in_years", f"The dates that you ask for are in {len(hit):,} files. We do not join files in one answer. Load them one by one, "
                  "or ask for dates in one year.", series_id, hit if len(hit) <= 40 else None)


def _send(store: Store, series_id: str, f: dict, date_from, date_to, gone: tuple) -> tuple:
    data = store.read(file_key(series_id, f))
    if data is None:
        return gone
    if date_from or date_to:
        head, *rows = data.decode("utf-8").splitlines(keepends=True)
        rows = [r for r in rows if (d := r.split(",")[1]) and (not date_from or d >= date_from) and (not date_to or d <= date_to)]
        if not rows:
            return 502, {"error": "resolver_empty", "series_id": series_id, "detail": "the series id resolves to a stored object but it has "
                         "zero observations. Refusing to emit an empty series silently."}, {}
        data = "".join([head, *rows]).encode("utf-8")
    return 200, data, {"X-Econdl-Part": _part(f, date_from, date_to),
                       "Content-Disposition": f'attachment; filename="{file_name(series_id, f, date_from, date_to)}"'}


def window(qs: dict, date_from: "str | None", date_to: "str | None") -> tuple:
    """`year` for a table with ONE file: (from, to, None), or (None, None, refusal)."""
    other = next((k for k in ("month", "piece", "v") if k in qs), None)
    if other:
        return None, None, _bad(f"{other} is only for a table that is given in files by year; this one is one file")
    if "year" not in qs:
        return date_from, date_to, None
    if date_from or date_to:
        return None, None, _bad("use year, or from and to, not both")
    year = qs["year"][0]
    if not _is(r"\d{4}", year):
        return None, None, _bad("year must be four digits")
    return f"{year}-01-01", f"{year}-12-31", None
