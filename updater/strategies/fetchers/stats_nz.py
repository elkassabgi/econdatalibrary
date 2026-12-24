"""S1 bulk fetcher — Stats NZ large-dataset CSVs (stats.govt.nz, CC BY 4.0, no key).

THE ADDRESSES COME FROM THE PUBLISHER'S OWN DOWNLOAD PAGE (PAGE). It lists the newest file of each dataset. Until
2026-12-24 this fetcher made the addresses itself, for twelve datasets, always with ".csv", and said nothing about one
that it did not find. Ten of the twelve were never found, and retail trade stood still from the December 2024 quarter,
because its file is a zip since then: every pass was green (R159 repaired the period in the address, not this).

HELD names the two datasets of which we hold rows. One of them without a file on the page is an error with its name;
the stored rows stay, and the other one goes on. All 1,320 public series are of these two.

NOT HELD (never stored, so not asked; new series need catalogue rows): consumers price index, labour market statistics,
balance of payments, producers price index, business financial data, international trade, building consents, travel and
migration, national accounts (income and expenditure), estimated resident population.

WHAT A FILE MUST PASS before a row of it is merged: one table; its newest date is the quarter of its name; at most
LOST_IDS_MAX of the ids that we hold are missing in it (names changed, or a part of the table is lost). Measured on
2026-12-24: retail December 2024 to September 2026, 328 of 328 ids, no unit or title changed, 3,464 of 26,478 values
revised; gross domestic product March 2026 to September 2026, 992 of 992 public ids, 32,248 of 95,725 values revised.

VINTAGE. The change signal is the address and its HTTP validator (ETag / Last-Modified / Content-Length) for each
dataset. It moves when Stats NZ republishes a file OR when a newer period appears.

PARSING IS REUSED from jobs.ingest_statsnz (parse_statsnz_date, ingest_csv) so the fetcher and
the first-pass ingest emit byte-identical series_keys — the duplication invariant.

HONEST-STATUS: the page does not come -> TransientError (partial, retried, data kept). A dataset without a file, a file
that does not come, and a file that does not pass -> the pass is partial and names it, and its vintage is NOT advanced,
so it comes back on a later pass instead of being sealed in.
"""
from __future__ import annotations
import datetime as dt
import hashlib
import html
import io
import json
import os
import re
import zipfile

import pyarrow as pa
import requests

from ... import config, blob, merge
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._common import CURSOR_CAP, Deadline, Tally, cursors_from_table, finalize, merge_cursor_map
from ._vintage import http_vintage
from jobs import ingest_statsnz as ig     # reuse the production parser

SOURCE = "stats_nz"
DEDUP = ("series_key", "obs_date")
SIDECAR = "_bulk_vintages.json"
BUDGET_MIN = 12
UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}

PAGE = "https://www.stats.govt.nz/large-datasets/csv-files-for-download/"
HOST = "https://www.stats.govt.nz"
_QUARTER_MONTH = {"march": 3, "june": 6, "september": 9, "december": 12}
LOST_IDS_MAX = 0.05
# The September quarter is dated 09-01 and the next one comes until about 20 March, 200 days later. A file that is older
# than this is not the newest: the page kept it, and the new one has another name.
OLD_FILE_DAYS = 240

# (folder, file name, series_key prefix)
HELD = (("Gross-domestic-product", "gross-domestic-product", "gdp_quarterly"),
        ("Retail-trade-survey", "retail-trade-survey", "retail"))


def _discover(sess) -> tuple:
    """([(address, prefix, first day of the quarter's last month)], [prefix without a file on the page], [what to say of a
    dataset whose file is not the newest]). The newest quarter for each dataset. The page comes from the network, so a
    bad answer raises."""
    r = sess.get(PAGE, headers=UA, timeout=60)
    if r.status_code != 200:
        raise TransientError(f"HTTP {r.status_code} at {PAGE}")
    text = html.unescape(r.text).replace("\\/", "/")            # the list is JSON inside an attribute
    found, missing, behind = [], [], []
    today = dt.datetime.now(dt.timezone.utc).date()
    for folder, name, prefix in HELD:
        # the whole name, so "...-quarter-visualisation.csv" beside it is not taken
        pat = re.compile(rf"/assets/Uploads/{folder}/{folder}-[A-Za-z]+-\d{{4}}-quarter/Download-data/"
                         rf"{name}-([a-z]+)-(\d{{4}})-quarter\.(csv|zip)(?![\w.-])", re.I)
        files = [(dt.date(int(m[2]), _QUARTER_MONTH[m[1].lower()], 1), m[3].lower() == "csv", m[0])
                 for m in pat.finditer(text) if m[1].lower() in _QUARTER_MONTH]
        if files:
            day, _csv, path = max(files)
            found.append((HOST + path, prefix, day))
            # The page can keep an old file while the new one has another name: then every pass would be green again.
            newest = max(dt.date(int(y), _QUARTER_MONTH[q.lower()], 1) for q, y in
                         re.findall(rf"{folder}-(March|June|September|December)-(\d{{4}})-quarter", text, re.I))
            if newest > day:
                behind.append(f"{prefix}: the page shows {newest}, but the file with the known name is of {day}")
            elif (today - day).days > OLD_FILE_DAYS:
                behind.append(f"{prefix}: the newest file on the page is of {day}, {(today - day).days} days old; "
                              f"has it another name now?")
        else:
            missing.append(prefix)
    return found, missing, behind


def _table(raw: bytes, name: str) -> tuple:
    """(csv bytes, None) or (None, why not). A zip must hold exactly one table with the dataset's name."""
    if raw[:4] != b"PK\x03\x04":
        return raw, None
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as z:
            inside = [n for n in z.namelist() if re.fullmatch(rf"(.*/)?{name}[^/]*\.csv", n, re.I)]
            if len(inside) != 1:
                return None, f"the zip holds {len(inside)} tables with the name {name}"
            return z.read(inside[0]), None
    except (zipfile.BadZipFile, OSError) as e:
        return None, f"the zip cannot be read ({type(e).__name__})"


def _why_not(rows, day, held: set) -> "str | None":
    """Why the rows of a file are not merged, or None."""
    if not rows:
        return "0 rows"
    newest = max(r[1] for r in rows)
    if newest != day:
        return f"it ends at {newest}, not at {day}"
    lost = held - {str(r[0]) for r in rows}
    if len(lost) > LOST_IDS_MAX * len(held):
        return f"{len(lost)} of {len(held)} stored series are not in it, for example {min(lost)}"
    return None


def current_vintage(unit) -> "str | None":
    """Hash of every address and its HTTP validator. Moves on a new file OR a new period. None (so the pass asks for
    everything) when a dataset has no file or an old one, or a validator does not come."""
    sess = requests.Session()
    try:
        found, missing, behind = _discover(sess)
        stamps = [(prefix, url, http_vintage(url, session=sess)) for url, prefix, _day in sorted(found)]
    except Exception:                                        # noqa: BLE001
        return None
    if missing or behind or not all(v for _p, _u, v in stamps):
        return None
    return f"stats_nz:{hashlib.sha256(repr(stamps).encode()).hexdigest()[:16]}"


def _load(out_dir) -> dict:
    raw = blob.read_bytes(os.path.join(out_dir, SIDECAR))
    if not raw:
        return {}
    try:
        return json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return {}


def _save(out_dir, data) -> None:
    blob.write_bytes_atomic(os.path.join(out_dir, SIDECAR),
                            json.dumps(data, indent=2, sort_keys=True).encode("utf-8"))


def update(unit, since) -> Result:
    cursors: dict[str, str] = {}
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    sess = requests.Session()

    try:
        found, missing, behind = _discover(sess)
    except Exception as e:                                   # noqa: BLE001
        raise TransientError(f"stats_nz: the download page did not come: {e!r}") from e

    sidecar = _load(out_dir)
    tally = Tally()
    published = 0
    maxd = None
    dl = Deadline(minutes=BUDGET_MIN)
    for prefix in missing:
        tally.missing_unit(SOURCE, prefix, "no file on the publisher's download page",
                           held=blob.exists(os.path.join(out_dir, f"{prefix}.parquet")))
    for text in behind:
        tally.transient_unit(text)
    not_in_file = []

    for url, prefix, day in found:
        path = os.path.join(out_dir, f"{prefix}.parquet")
        try:
            cur_v = f"{url}|{http_vintage(url, session=sess)}"
        except Exception:                                    # noqa: BLE001
            cur_v = url
        if sidecar.get(prefix) == cur_v and blob.exists(path):
            continue                                         # already current — costs nothing
        if dl.spent():
            print(f"[stats_nz] budget {BUDGET_MIN} min spent — {prefix} deferred", flush=True)
            tally.deferred_unit(prefix)
            continue

        raw = ig.try_download(url)
        if raw is None:
            tally.transient_unit(prefix)
            continue
        body, why = _table(raw, next(n for _f, n, p in HELD if p == prefix))
        if body is not None:
            try:
                rows = ig.ingest_csv(body, prefix)
                held = set(blob.read_table(path, columns=["series_key"]).column("series_key").unique().to_pylist()) \
                    if blob.exists(path) else set()
                why = _why_not(rows, day, held)
                lost = sorted(held - {str(r[0]) for r in rows})
            except Exception as e:                           # noqa: BLE001
                why = f"it cannot be read ({type(e).__name__})"
        if why:
            # Do NOT advance the vintage: a parser break must resurface next run.
            tally.transient_unit(f"{prefix}: {url.rsplit('/', 1)[1]}: {why}; nothing merged")
            continue
        if lost:
            not_in_file.append(f"{prefix}: {len(lost)} stored series not in the new file ({', '.join(lost[:20])})")
            print(f"[stats_nz] {prefix}: stored series that the new file does not hold: {', '.join(lost)}", flush=True)

        tbl = pa.table({
            "series_key": pa.array([str(r[0]) for r in rows], pa.string()),
            "obs_date": pa.array([r[1] for r in rows], pa.date32()),
            "value": pa.array([float(r[2]) for r in rows], pa.float64()),
        })
        before = blob.row_count(path) if blob.exists(path) else 0
        try:
            n, md = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP)
        except DefinitiveError:
            tally.transient_unit(prefix)                     # one dataset must not sink the source
            continue
        published += n
        # Which series moved (contract §5.7). Without it the orchestrator cannot re-derive
        # these series' CSVs and the published downloads drift away from the parquet.
        merge_cursor_map(cursors, cursors_from_table(tbl, cap=CURSOR_CAP), cap=CURSOR_CAP)
        tally.added_unit(max(0, n - before), prefix)
        if md and (maxd is None or str(md) > str(maxd)):
            maxd = md
        sidecar[prefix] = cur_v                              # advance ONLY after a clean publish

    _save(out_dir, sidecar)
    if published == 0:
        published = sum(blob.row_count(os.path.join(out_dir, f))
                        for f in blob.list_parquets(out_dir))
    res = finalize(tally, published, maxd or (since or None), source=SOURCE,
                   series_cursors=cursors or None)
    if not_in_file:
        res.error = "; ".join([res.error or "", *not_in_file]).lstrip("; ")
    return res
