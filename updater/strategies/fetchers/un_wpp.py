"""S5 bulk fetcher — UN World Population Prospects (WPP 2024). Two fixed CSV.GZ bulk files.

Layout: 2 parquets under clean_full/un_wpp/ — indicators_medium.parquet (4.6M rows) and
indicators_other.parquet (23.3M rows); each is a full 1950-2100 snapshot. Schema
(series_key, obs_date, value); series_key = "WPP:{Indicator}:{Variant}:{Location}", built by
jobs.ingest_un_wpp.parse_wpp_csv which this fetcher imports so keys match disk byte-for-byte.

Why conditional-GET and not date-tail: obs_date runs to 2101 (projections), so max(obs_date) can
never be a staleness signal, and no server-side date/since parameter exists on these bulk files.
The vintage lives entirely in the HTTP validators — and the server honours them properly
(verified: If-Modified-Since=stored LM -> 304 no body; If-None-Match=stored ETag -> 304;
an older date -> 200 full body). Only 2 fixed URLs, so unlike rba there is no index to scrape.

Steady state is therefore ~free: two conditional GETs that 304 (the current files are the
Dec-2024 release). The expensive parse only runs when the UN actually republishes a revision.

Store I/O via blob (R36); the Last-Modified/ETag sidecar lives on the store. Each file is merged
independently so peak memory stays one file, not both.

HONEST-STATUS: a fetch failing after retries -> transient_unit (kept, retried). A changed 200 that
parses to zero rows -> structural_unit with its validator NOT advanced, so the break re-surfaces.
Cursors emitted for merged series (R41).
"""
from __future__ import annotations
import json
import os

import pyarrow as pa
import requests

from ... import config, blob, merge
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._common import CURSOR_CAP, Tally, finalize, merge_cursor_map
from jobs import ingest_un_wpp as ig   # reuse FILES + THE csv parser / key builder

SOURCE = "un_wpp"
DEDUP = ("series_key", "obs_date")
SIDECAR = "_validators.json"       # {label: {"lm": Last-Modified, "etag": ETag}}
UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
_TRANSIENT_HTTP = (429, 500, 502, 503, 504)


def _load_sidecar(out_dir) -> dict:
    raw = blob.read_bytes(os.path.join(out_dir, SIDECAR))
    if not raw:
        return {}
    try:
        return json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return {}


def _save_sidecar(out_dir, data) -> None:
    blob.write_bytes_atomic(os.path.join(out_dir, SIDECAR),
                            json.dumps(data, indent=2, sort_keys=True).encode("utf-8"))


def _targets():
    """[(label, url, out_name), ...] from the ingester's FILES map.

    ig.FILES values are ALREADY absolute URLs (they embed BASE), and the on-disk name is
    exactly f"{label}.parquet" — mirroring ingest_un_wpp.main(). Getting either wrong would
    write to a brand-new file instead of merging into the existing one.
    """
    return [(label, url, f"{label}.parquet") for label, url in ig.FILES.items()]


def _cond_get(url, stored, tries=4):
    """Conditional GET honouring BOTH validators. Returns
    ('not_modified',None,None,None) | ('ok',bytes,lm,etag) | ('gone',None,'HTTP <status>',None)."""
    headers = dict(UA)
    if stored.get("lm"):
        headers["If-Modified-Since"] = stored["lm"]
    if stored.get("etag"):
        headers["If-None-Match"] = stored["etag"]
    for a in range(tries):
        try:
            r = requests.get(url, headers=headers, timeout=600)
        except (requests.Timeout, requests.ConnectionError) as e:
            if a == tries - 1:
                raise TransientError(f"un_wpp: {e}")
            continue
        if r.status_code == 304:
            return "not_modified", None, None, None
        if r.status_code == 200:
            return "ok", r.content, r.headers.get("Last-Modified"), r.headers.get("ETag")
        if r.status_code in (400, 404):
            return "gone", None, f"HTTP {r.status_code}", None
        if r.status_code in _TRANSIENT_HTTP:
            if a == tries - 1:
                raise TransientError(f"un_wpp HTTP {r.status_code}")
            continue
        return "gone", None, f"HTTP {r.status_code}", None
    raise TransientError("un_wpp: retry budget exhausted")


def current_vintage(unit):
    """Hash over BOTH WPP files' HTTP validators — the strategy-level gate this fetcher lacked.

    Without it detect_change returned the "force" sentinel, meaning undeterminable, so the
    orchestrator invoked update() on every tick. That was not wasteful in practice — update()
    already does per-file conditional GETs with stored If-Modified-Since / If-None-Match and
    does almost nothing on a 304 — but it kept the source out of the live tier, because a
    source whose gate cannot say "nothing moved" is not one you schedule.

    MEASURED before being relied on (R164): both files answer HEAD 200 with a strong ETag and a
    Last-Modified, and both are IDENTICAL across two probes —
        indicators_medium  ETag "0x8DD1BA9EBFD1565"  Last-Modified Fri, 13 Dec 2024 19:11:17 GMT
        indicators_other   ETag "0x8DD1BA9F6387B38"  Last-Modified Fri, 13 Dec 2024 19:11:35 GMT
    A validator that flapped per request would make the token move constantly and re-download
    forever; one that never moves would freeze the source. These do neither.

    Returns None if either file cannot be probed — undeterminable is reported honestly, and the
    strategy then fetches under cadence rather than assuming nothing changed.
    """
    import hashlib
    sess = requests.Session()
    parts = []
    for label, url, _out in _targets():
        try:
            r = sess.head(url, headers=UA, timeout=180, allow_redirects=True)
        except Exception:                                      # noqa: BLE001
            return None
        if r.status_code != 200:
            return None
        v = (r.headers.get("ETag") or r.headers.get("Last-Modified")
             or r.headers.get("Content-Length"))
        if not v:
            return None
        parts.append(f"{label}={v}")
    if not parts:
        return None
    return f"{SOURCE}:" + hashlib.sha256("|".join(sorted(parts)).encode()).hexdigest()[:16]


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    sidecar = _load_sidecar(out_dir)

    tally = Tally()
    cursors: dict[str, str] = {}
    cursors_capped = False
    maxd = None
    published = 0

    for label, url, out_name in _targets():
        stored = sidecar.get(label) or {}
        try:
            status, content, lm, etag = _cond_get(url, stored)
        except TransientError as e:
            tally.transient_unit(f"{label}: conditional GET failed — {str(e)[:120]}")
            continue
        if status == "not_modified":
            continue                       # current -> skipped, not counted
        path = os.path.join(out_dir, out_name)
        before = blob.row_count(path) if blob.exists(path) else 0
        if status == "gone":
            tally.missing_unit(SOURCE, label, f"{lm} at {url}", held=before > 0)
            continue

        try:
            keys, dates, vals = ig.parse_wpp_csv(content, label)
        except Exception as e:  # noqa: BLE001
            tally.transient_unit(f"{label}: CSV parse failed — {type(e).__name__}")
            continue
        if not keys:
            # Real body, zero rows. Named and partial, not structural: finalize() raises on any
            # structural unit, which would abort the source and stop the OTHER file from
            # publishing too. The validator is NOT advanced, so a later pass asks again.
            tally.missing_unit(SOURCE, label, "a real body with 0 rows", held=before > 0)
            continue

        tbl = pa.table({
            "series_key": pa.array(keys, pa.string()),
            "obs_date": pa.array(dates, pa.date32()),
            "value": pa.array(vals, pa.float64()),
        })
        try:
            n, md = merge.merge_and_write(path, tbl, mode="merge", whole=True, dedup_keys=DEDUP)
        except DefinitiveError as e:
            tally.transient_unit(f"{label}: merge refused over {before:,} stored — "
                                 f"{str(e)[:110]}")
            continue
        published += n
        tally.added_unit(max(0, n - before))
        # BOUNDED (2026-07-30) — found by tools/audit_cursor_blowup.py. 27,756,924
        # store rows folded one cursor per series with no cap.
        if merge_cursor_map(cursors, ((k, d.isoformat()) for k, d in zip(keys, dates)
                                      if d is not None)):
            cursors_capped = True
        if md and (maxd is None or str(md) > str(maxd)):
            maxd = md
        sidecar[label] = {"lm": lm or stored.get("lm"), "etag": etag or stored.get("etag")}

        # free the parsed arrays before the next (much larger) file
        del keys, dates, vals, tbl, content

    _save_sidecar(out_dir, sidecar)

    if published == 0:
        published = sum(blob.row_count(os.path.join(out_dir, f))
                        for f in blob.list_parquets(out_dir))

    if cursors_capped:
        print(f"[un_wpp] cursor set hit the {CURSOR_CAP:,} cap — further changed series are "
              f"not individually reported", flush=True)
    return finalize(tally, published, maxd or (since or None), source=SOURCE,
                    series_cursors=cursors)
