"""S5 bulk fetcher — IDB (Inter-American Development Bank) Open Data, CKAN. CC-BY 4.0, no key.

One parquet per CKAN RESOURCE: clean_full/idb/{pkg_slug}__{resource_id[:8]}.parquet (553 on R2),
schema (series_key, obs_date, value); series_key = "IDB:" + ":".join([slug, indicator, country])
built by jobs.ingest_idb.rows_to_long — imported here so keys match disk byte-for-byte.

Manifest = CKAN `current_package_list_with_resources` (paginated, offset honored): every resource
carries `last_modified` (verified live: 2,602/2,607 populated, newest = today, proving the signal
advances on real updates). There is NO server-side date filter (datastore_search `since` -> HTTP 409)
and NO HTTP conditional-GET (no Last-Modified/ETag on the API responses), so the CKAN per-resource
last_modified IS the gate, stored in a blob-routed sidecar.

Steady-state cost is low by design: almost all resources cluster at one 2025-03 bulk load, so only
actively-maintained sets (idb-projects-dataset, procurement, sanctioned-firms) move on a given tick.

Rate: the CKAN endpoint is shared and rate-limited; the ingester's proven pacing (RATE=0.3s between
requests, 60s sleep on 429) is reused via its get_json, and this fetcher stays SERIAL (R40b — never
exceed what the server tolerates; parallelism here would just draw 429s).

ONE VALUE PER DATE (2026-12-23): for the packages in ingest_idb.TOTAL_ROW_PACKAGES only the national total row is
kept. A stored file from before that rule holds the total and its parts under one key, so its first new fetch
REPLACES the file; every later one merges as usual. The old file is copied to _before_totals/ first and the copy is
read back; no copy, no replacement. A file with no total at all is replaced by an empty one, never left as it was.
The sidecar entry says which rule wrote a file: SCHEME is part of it, so each such resource is fetched again once.
A series-date without exactly one total is written with its reason to _refused_totals.json, never published.

HONEST-STATUS: manifest failure -> TransientError. A per-resource fetch failure -> transient_unit.
A resource over the row cap, or one that yields no date+value pattern -> empty_unit (its vintage
still advances; a real change moves last_modified and we re-examine). Cursors emitted (R41).
"""
from __future__ import annotations
import hashlib
import io
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq

from ... import config, blob, merge
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._common import Deadline, Tally, finalize
from jobs import ingest_idb as ig   # reuse CKAN client + THE row->long key builder

# MAX_PER_RUN already bounds how MANY resources a run touches, but not how LONG they
# take: one large CKAN datastore paged at CKAN's own speed can eat the whole run on
# its own. Count caps and time caps are not substitutes for each other.
BUDGET_MIN = 20

SOURCE = "idb"
DEDUP = ("series_key", "obs_date")
SIDECAR = "_bulk_vintages.json"     # {resource_id: last_modified}
PKG_PAGE = 100
# bound a run; backlog drains over ticks. The variable is for the one desktop pass that fetches all files again.
MAX_PER_RUN = int(os.environ.get("AQUEDUCT_IDB_MAX_PER_RUN") or 40)
SCHEME = "|national-totals-1"       # after the last_modified of a resource whose file holds only totals
REFUSED = "_refused_totals.json"    # {resource_id: {"<series_key>": {"<date>": reason}}}
BEFORE = "_before_totals"           # the stored files as they were, "<name>.parquet.bak" (no reader lists .bak)
MAX_LOST = 0.03                     # of the stored series-dates, when the first new fetch replaces the file


def _manifest(raise_transient: bool):
    """Walk current_package_list_with_resources -> [(pkg_slug, resource_dict), ...]."""
    out = []
    offset = 0
    while True:
        j = ig.get_json(f"{ig.BASE}/current_package_list_with_resources",
                        params={"limit": PKG_PAGE, "offset": offset})
        if not j:
            if not out and raise_transient:
                raise TransientError("idb: CKAN package list unreachable")
            break
        pkgs = j.get("result") or []
        if not pkgs:
            break
        for pkg in pkgs:
            slug = pkg.get("name", "")
            for res in pkg.get("resources", []) or []:
                if res.get("datastore_active"):
                    out.append((slug, res))
        if len(pkgs) < PKG_PAGE:
            break
        offset += PKG_PAGE
    if not out and raise_transient:
        raise TransientError("idb: CKAN manifest returned no datastore resources")
    return out


def current_vintage(unit) -> str | None:
    try:
        res = _manifest(raise_transient=False)
    except Exception:
        return None
    if not res:
        return None
    h = hashlib.sha256()
    for _slug, r in sorted(res, key=lambda x: str(x[1].get("id", ""))):
        h.update(f"{r.get('id','')}={r.get('last_modified','')};".encode())
    return f"idb:{h.hexdigest()[:16]}"


def _pairs(tbl) -> set:
    return set(zip(tbl.column("series_key").to_pylist(), tbl.column("obs_date").to_pylist()))


def _kept_before(out_dir, path) -> bool:
    """True when the stored file has a proven copy under BEFORE. A readable copy is never written again: it is the
    file from before the first replacement (a pass can stop after a replacement and before the sidecar is saved)."""
    keep = os.path.join(out_dir, BEFORE, os.path.basename(path) + ".bak")
    old = blob.read_bytes(keep)
    if old:
        try:
            pq.read_metadata(io.BytesIO(old))
            return True
        except Exception:                                    # noqa: BLE001 - a damaged copy is written again
            pass
    raw = blob.read_bytes(path)
    if not raw:
        return False
    blob.write_bytes_atomic(keep, raw)
    return blob.read_bytes(keep) == raw


def _load_sidecar(out_dir, name=SIDECAR) -> dict:
    raw = blob.read_bytes(os.path.join(out_dir, name))
    if not raw:
        return {}
    try:
        return json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return {}


def _save_sidecar(out_dir, data, name=SIDECAR) -> None:
    blob.write_bytes_atomic(os.path.join(out_dir, name),
                            json.dumps(data, sort_keys=True).encode("utf-8"))


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)

    resources = _manifest(raise_transient=True)
    sidecar = _load_sidecar(out_dir)
    refused_by = _load_sidecar(out_dir, REFUSED)

    todo = []
    for slug, res in resources:
        rid = res.get("id", "")
        if not rid:
            continue
        lm = str(res.get("last_modified") or "") + (SCHEME if slug in ig.TOTAL_ROW_PACKAGES else "")
        path = os.path.join(out_dir, f"{slug}__{rid[:8]}.parquet")
        if sidecar.get(rid) == lm and blob.exists(path):
            continue
        todo.append((slug, res, rid, lm))
    todo.sort(key=lambda x: x[2])

    tally = Tally()
    cursors: dict[str, str] = {}
    maxd = None
    published = 0
    capped = len(todo) > MAX_PER_RUN
    dl = Deadline(minutes=BUDGET_MIN)

    for slug, res, rid, lm in todo[:MAX_PER_RUN]:
        rname = (res.get("name") or res.get("description") or slug)[:40]
        if dl.spent():
            # Time budget gone even though the COUNT cap had room. Mark the run capped
            # so it reports partial and the remainder drains in a later pass.
            print(f"[idb] budget {BUDGET_MIN} min spent — {slug} not pulled this run; "
                  f"a later pass retries it", flush=True)
            tally.deferred_unit(slug)
            capped = True
            continue
        j0 = ig.get_json(f"{ig.BASE}/datastore_search", params={"resource_id": rid, "limit": 0})
        if not j0:
            # Name the resource. "10/40 sub-unit(s) transient-failed" told a reader nothing
            # about WHICH of idb's 40 resources were failing, so the same row appeared whether
            # one dataset had been retired or the whole CKAN endpoint was flaking.
            tally.transient_unit(f"{slug}/{rid[:8]}: datastore_search returned nothing")
            continue
        r0 = j0.get("result", {})
        total = r0.get("total", 0)
        fields = r0.get("fields", [])
        path = os.path.join(out_dir, f"{slug}__{rid[:8]}.parquet")
        on_disk = blob.exists(path)
        before = blob.row_count(path) if on_disk else 0
        # a stored file that still mixes the total with its parts (not judged by the row count: a failed count reads 0)
        convert = bool(slug in ig.TOTAL_ROW_PACKAGES and on_disk
                       and not str(sidecar.get(rid) or "").endswith(SCHEME))
        if convert and (not total or total > ig.MAX_RESOURCE_ROWS):
            # never marked done: its old rows contradict each other and nothing here can replace them
            tally.transient_unit(f"{slug}/{rid[:8]}: the stored file mixes totals and parts, and the publisher's "
                                 f"file has {total or 0} rows (cap {ig.MAX_RESOURCE_ROWS}); an operator must act")
            continue
        if not total or total > ig.MAX_RESOURCE_ROWS:
            # LABELLED, and the reason distinguished: over-cap is a policy exclusion, not an
            # empty resource, and the tally counts both under `empty` with nothing to
            # tell them apart. The label is collected, not printed - see Tally.empty_ids.
            why = "over cap" if total and total > ig.MAX_RESOURCE_ROWS else "no rows"
            tally.empty_unit(f"{slug}/{rid[:8]}: {why}")
            sidecar[rid] = lm
            continue

        rows = ig.fetch_resource_all_rows(rid, total)
        if not rows:
            # DISTINCT from the case above: search SAID there were `total` rows and the fetch
            # returned none. Carrying the count is what makes that visible.
            tally.transient_unit(f"{slug}/{rid[:8]}: 0 of {total} rows fetched")
            continue

        n_rows = len(rows)
        if slug in ig.TOTAL_ROW_PACKAGES:
            if n_rows < total:
                # A short read could lack a total and look like the publisher's own gap.
                tally.transient_unit(f"{slug}/{rid[:8]}: {n_rows} of {total} rows fetched")
                continue
            only = ig.TOTALS_FILE_ONLY if rid == ig.TOTALS_FILE else None
            rows, refused = ig.national_totals(rows, fields, only)
            at = {}
            for ind, ctry, year, why in refused:
                d = ig.parse_date(year)
                if d is not None:
                    at.setdefault("IDB:" + ":".join(x for x in (slug, ind, ctry) if x), {})[d.isoformat()] = why
            refused_by.pop(rid, None)
            if at:
                refused_by[rid] = at
                print(f"[idb] {rid[:8]}: {len(refused)} series-date(s) in {len(at)} series have no single national "
                      f"total and are not published", flush=True)
        keys, dates, vals = ig.rows_to_long(rows, slug, rname, fields)
        if not vals and not convert:
            tally.empty_unit(f"{slug}/{rid[:8]}: no date+value pattern in {n_rows} rows"
                             + ("" if len(rows) == n_rows else " (no national total)"))
            sidecar[rid] = lm
            continue

        tbl = pa.table({
            "series_key": pa.array(keys, pa.string()),
            "obs_date": pa.array(dates, pa.date32()),
            "value": pa.array(vals, pa.float64()),
        })
        mode, ratio = "merge", 0.97
        if convert:
            # The stored rows mix the total with its parts: replace them. The row count falls by design, so the
            # guard counts series-dates: each stored one must be in the new file, or refused with a reason. The
            # publisher's file was read whole (checked above), so a series that is not in it at all is no longer
            # published (census indicators of some countries): it is named, and its id has to be withheld.
            stored = _pairs(blob.read_table(path, columns=["series_key", "obs_date"]))
            if only is not None:            # the other indicators are served from their own files
                stored = {(k, d) for k, d in stored if k.split(":")[2] in only}
            named = {(k, d) for k, ds in refused_by.get(rid, {}).items() for d in ds}
            gone = {k for k, _d in stored} - set(keys) - {k for k, _d in named}
            for k in gone:
                refused_by.setdefault(rid, {})[k] = {"all": "no longer published"}
            if gone:
                print(f"[idb] {rid[:8]}: {len(gone)} stored series are no longer published", flush=True)
            stored = {(k, d) for k, d in stored if k not in gone}
            lost = sum(1 for k, d in stored - _pairs(tbl) if (k, d.isoformat()) not in named)
            if lost > MAX_LOST * len(stored) or (gone and not stored):
                tally.transient_unit(f"{slug}/{rid[:8]}: {lost} of {len(stored)} stored series-dates are not in the "
                                     f"publisher's file and have no reason; the stored file stays")
                continue
            if lost:
                print(f"[idb] {rid[:8]}: {lost} of {len(stored)} stored series-dates are no longer published",
                      flush=True)
            if not _kept_before(out_dir, path):
                tally.transient_unit(f"{slug}/{rid[:8]}: no proven copy of the old file; not replaced")
                continue
            mode, ratio, before = "overwrite", 0.0, 0
        try:
            n, md = merge.merge_and_write(path, tbl, mode=mode, dedup_keys=DEDUP, min_ratio=ratio,
                                          allow_empty=convert)
        except DefinitiveError as e:
            tally.transient_unit(f"{slug}/{rid[:8]}: merge guard — {str(e)[-60:]}")
            continue
        if not n:
            print(f"[idb] {rid[:8]}: NO NATIONAL TOTAL in the publisher's file; the old contradictory rows were "
                  f"removed. Withhold these ids: {', '.join(sorted(refused_by.get(rid, {})))[:600]}", flush=True)
            tally.empty_unit(f"{slug}/{rid[:8]}: no national total, old rows removed")
            sidecar[rid] = lm
            continue
        published += n
        tally.added_unit(max(0, n - before))
        for k, d in zip(keys, dates):
            iso = d.isoformat()
            if k not in cursors or iso > cursors[k]:
                cursors[k] = iso
        if md and (maxd is None or str(md) > str(maxd)):
            maxd = md
        sidecar[rid] = lm                 # advance ONLY after a clean publish

    _save_sidecar(out_dir, sidecar)
    _save_sidecar(out_dir, refused_by, REFUSED)

    # KEEP THE TRUE MERGE COUNT BEFORE SUBSTITUTING. `published` is rows merged this run; the
    # fallback below replaces it with the whole store so a quiet run still reports the source's
    # real size. That substitution is fine for `obs` and was disastrous for anything reading it
    # as a merge count: the orchestrator's coherence check saw obs=15,066,444 with no cursors
    # and booked a full_rederive_owed debt for fifteen million observations on runs that merged
    # ZERO - the same figure on 2026-08-19, 08-25 and 09-01, because it is the store's total.
    merged_this_run = published

    if published == 0:
        published = sum(blob.row_count(os.path.join(out_dir, f))
                        for f in blob.list_parquets(out_dir))

    res_out = finalize(tally, published, maxd or (since or None), source=SOURCE,
                       series_cursors=cursors, merged_rows=merged_this_run)
    if capped:
        res_out.new_vintage = None
    return res_out
