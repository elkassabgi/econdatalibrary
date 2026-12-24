"""S5 bulk fetcher — Reserve Bank of Australia statistical tables (~224 CSVs → one parquet).

RBA copyright, free for non-commercial research with attribution. Single parquet
clean_full/rba/rba.parquet, schema (series_key, obs_date, value); series_key = the RBA Series ID
(ARBALNOIW, …) or "<file>:col<n>" for unlabelled columns. The RBA CSVs have NO server-side date
filter, so a row-level delta is impossible — but each CSV is served with a Last-Modified header and
the site honours conditional GETs (verified: If-Modified-Since → 304, 0 bytes when unchanged).

So the refresh is a per-file conditional GET: scrape the tables index for the CSV links, then GET each
with If-Modified-Since = its stored Last-Modified. A 304 skips the file with no body (cheap, not
counted — it is up to date); a 200 is parsed and its rows merged (dedup series_key+obs_date,
never-shrink). Per-file Last-Modified lives in a blob-routed sidecar (R36: it must survive on the
STORE, not the ephemeral CI runner, or every run re-downloads all 224 files).

HONEST-STATUS: a file whose GET fails after retries (timeout/5xx) -> transient_unit (kept, retried);
a changed 200 that parses to rows -> added_unit; a changed 200 that parses to ZERO rows -> empty_unit
and its Last-Modified is NOT advanced (so a parser break re-surfaces rather than being sealed in).
An index-page fetch failure -> TransientError (whole run partial; nothing silently no_change).

ONE KEY AND DAY MORE THAN ONCE: files can share a Series ID, and a file can have several rows for a day.
The merge keeps the last one. _two_values counts the days with different values among the files of this
run; the note has the numbers and the log has the names. The status of the run does not change.

FILES THAT ARE READ TOGETHER (_FIRST, _SECOND): when the first file of a pair changed, the run also reads
the second one, changed or not, so the order of the merge is the same in each run. When the second one
cannot be read, the first is held back, named in the note, and asked again in the next run.
"""
from __future__ import annotations
import csv
import datetime as dt
import io
import os
import re
import time

import pyarrow as pa
import requests

from ... import config, blob, merge
from ...errors import TransientError
from ..base import Result
from ._common import Tally, finalize
from ._state_file import load_state

SOURCE = "rba"
BASE = "https://www.rba.gov.au"
INDEX = "/statistics/tables/"
UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com",
      "Accept": "text/html,text/csv,application/csv,*/*"}
PARQUET = "rba.parquet"
SIDECAR = "_lastmod.json"          # {csv_path: Last-Modified} — blob-routed
DEDUP = ("series_key", "obs_date")
RATE = 0.4
_FIRST, _SECOND = "/b13.1.2-", "/b13.2.1-"     # read together, merged in this order
_TRANSIENT_HTTP = (429, 500, 502, 503, 504)


def _load_sidecar(out_dir):
    return load_state(out_dir, SIDECAR, SOURCE,
                      "do not delete this file and do not write {}: the files that left the index page are then not "
                      "named any more; put an older copy back")


def _save_sidecar(out_dir, data):
    import json
    blob.write_bytes_atomic(os.path.join(out_dir, SIDECAR),
                            json.dumps(data, sort_keys=True).encode("utf-8"))


def _parse_date(s):
    s = (s or "").strip()
    try:
        if len(s) == 11 and s[2] == "-":            # DD-Mon-YYYY
            return dt.datetime.strptime(s, "%d-%b-%Y").date()
        if len(s) == 10 and s[2] == "/" and s[5] == "/":   # DD/MM/YYYY
            return dt.datetime.strptime(s, "%d/%m/%Y").date()
        if len(s) == 10 and s[4] == "-":            # YYYY-MM-DD
            return dt.date.fromisoformat(s)
        if len(s) == 4 and s.isdigit():             # YYYY
            return dt.date(int(s), 12, 31)
        if len(s) == 7 and s[4] in ("-", "/"):      # YYYY-MM
            return dt.date(int(s[:4]), int(s[5:7]), 1)
    except (ValueError, TypeError):
        pass
    return None


def _parse_csv(content, csv_path):
    """RBA CSV → (keys, dates, vals). Same layout the ingester consumes (metadata rows, a
    'Series ID' row, then DATE,val,val,… rows)."""
    keys, dates, vals = [], [], []
    text = content.decode("utf-8-sig", errors="replace")
    lines = text.splitlines()
    if len(lines) < 11:
        return keys, dates, vals
    sid_row = data_start = None
    for idx, line in enumerate(lines):
        if line.lower().startswith("series id,"):
            sid_row, data_start = idx, idx + 1
            break
    if sid_row is None:
        for idx in range(5, min(20, len(lines))):
            parts = lines[idx].split(",")
            if parts and _parse_date(parts[0].strip()):
                sid_row, data_start = idx - 1, idx
                break
    if sid_row is None or data_start is None:
        return keys, dates, vals
    rows = list(csv.reader(io.StringIO("\n".join(lines))))
    if sid_row >= len(rows):
        return keys, dates, vals
    series_ids = rows[sid_row][1:]
    prefix = os.path.basename(csv_path).replace(".csv", "")
    for row in rows[data_start:]:
        if not row:
            continue
        d = _parse_date(row[0].strip())
        if d is None:
            continue
        for ci, raw in enumerate(row[1:]):
            raw = raw.strip()
            if not raw or raw in ("", "..", "N/A", "n/a", "na", "—"):
                continue
            try:
                v = float(raw.replace(",", ""))
            except ValueError:
                continue
            sid = (series_ids[ci].strip()
                   if ci < len(series_ids) and series_ids[ci].strip()
                   else f"{prefix}:col{ci + 1}")
            keys.append(sid); dates.append(d); vals.append(v)
    return keys, dates, vals


def _get(sess, url, since_lm, tries=4):
    """Conditional GET. Returns ('not_modified',None,None) | ('ok',bytes,last_modified) |
    ('gone',None,'HTTP <status>'). Exhausted retries on a retryable fault -> TransientError."""
    headers = dict(UA)
    if since_lm:
        headers["If-Modified-Since"] = since_lm
    for a in range(tries):
        try:
            r = sess.get(url, headers=headers, timeout=120)
        except (requests.Timeout, requests.ConnectionError) as e:
            if a == tries - 1:
                raise TransientError(f"rba: {e}")
            time.sleep(min(5 * (a + 1), 30)); continue
        if r.status_code == 304:
            return "not_modified", None, None
        if r.status_code == 200:
            return "ok", r.content, r.headers.get("Last-Modified")
        if r.status_code in (400, 404):
            return "gone", None, f"HTTP {r.status_code}"
        if r.status_code in _TRANSIENT_HTTP:
            if a == tries - 1:
                raise TransientError(f"rba HTTP {r.status_code}")
            time.sleep(60 if r.status_code == 429 else min(5 * (a + 1), 30)); continue
        return "gone", None, f"HTTP {r.status_code}"
    raise TransientError("rba: retry budget exhausted")


def _links(sess):
    _, content, _ = _get(sess, BASE + INDEX, None)   # raises TransientError on failure
    if not content:
        raise TransientError("rba: empty index page")
    html = content.decode("utf-8", errors="replace")
    return sorted(set(re.findall(r'href="(/statistics/tables/csv/[^"]+\.csv)"', html)))


def _two_values(keys, dates, vals):
    """{series_key: days} for which the rows hold two or more DIFFERENT values for one day."""
    seen, days = {}, {}
    for k, d, v in zip(keys, dates, vals):
        w = seen.setdefault((k, d), v)
        if w != v and not (w != w and v != v):       # NaN and NaN are the same
            days.setdefault(k, set()).add(d)
    return {k: len(s) for k, s in sorted(days.items())}


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, PARQUET)
    sess = requests.Session()

    sidecar = _load_sidecar(out_dir)
    links = _links(sess)
    if not links:
        raise TransientError("rba: index returned no CSV links")

    tally = Tally()
    # The sidecar has each file that gave rows; the series keys do not name their file.
    tally.not_listed(SOURCE, set(sidecar) - set(links))
    parts = {}                            # {link: (keys, dates, values)}, in the order of links
    new_lm = {}
    again = {}                            # {second file of a pair: the first one, which changed}

    for link in links:
        try:
            status, content, lm = _get(sess, BASE + link, None if link in again else sidecar.get(link))
        except TransientError:
            tally.transient_unit()
            time.sleep(RATE); continue
        if status == "not_modified":
            time.sleep(RATE); continue    # up to date — skipped, not counted (faostat semantics)
        # A link in the sidecar has given rows that were merged; the series keys do not name their file.
        if status == "gone":
            tally.missing_unit(SOURCE, link, f"{lm}, though the index page links it", held=link in sidecar)
            time.sleep(RATE); continue
        k, d, v = _parse_csv(content, link)
        if not k:
            # changed file, no parseable rows: do NOT advance Last-Modified
            tally.missing_unit(SOURCE, link, "a changed file with 0 rows", held=link in sidecar)
            time.sleep(RATE); continue
        parts[link] = (k, d, v)
        new_lm[link] = lm                 # advance only on a clean parse
        second = link.replace(_FIRST, _SECOND)
        if second != link and (second in links or second in sidecar):
            again[second] = link
        time.sleep(RATE)

    for second, first in again.items():
        if second not in parts:
            del parts[first], new_lm[first]
            tally.transient_unit(f"{os.path.basename(first)} held back, {os.path.basename(second)} not read")
    keys, dates, vals = [], [], []
    for k, d, v in parts.values():
        keys.extend(k); dates.extend(d); vals.extend(v)
        tally.added_unit(len(k))

    two = _two_values(keys, dates, vals)
    if keys:
        tbl = pa.table({
            "series_key": pa.array(keys, pa.string()),
            "obs_date": pa.array(dates, pa.date32()),
            "value": pa.array(vals, pa.float64()),
        })
        try:
            n, md = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP)
        except Exception:
            # a merge guard (e.g. never-shrink) tripped: keep data + DON'T advance any sidecar
            # Last-Modified, surface as partial so the files are re-evaluated next tick.
            tally.transient_unit()
            return finalize(tally, blob.row_count(path) if blob.exists(path) else 0, since or None,
                            source=SOURCE)
        total = n
        cursors = _series_maxes(tbl)
        last_obs = md
        # persist the advanced Last-Modified ONLY after the merge succeeded.
        sidecar.update({k: v for k, v in new_lm.items() if v})
        _save_sidecar(out_dir, sidecar)
    else:
        total = blob.row_count(path) if blob.exists(path) else 0
        cursors = {}
        last_obs = since or None

    res = finalize(tally, total, last_obs, source=SOURCE, series_cursors=cursors)
    if two:
        res.error = (f"{res.error or ''}; {sum(two.values())} days of {len(two)} series have two or more "
                     f"values in the bank's files, the last one is kept").lstrip("; ")
        print(f"[{SOURCE}] two or more values for one day, the last one is kept (series: days): "
              + ", ".join(f"{k}: {n}" for k, n in two.items()), flush=True)
    return res


def _series_maxes(tbl):
    out = {}
    for k, d in zip(tbl.column("series_key").to_pylist(), tbl.column("obs_date").to_pylist()):
        if d is None:
            continue
        if k not in out or d > out[k]:
            out[k] = d
    return {k: v.isoformat() for k, v in out.items()}
