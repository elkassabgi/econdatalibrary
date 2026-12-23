"""S1 bulk fetcher — U.S. Energy Information Administration bulk datasets (api.eia.gov, no key).

29 bulk datasets (AEO vintages, STEO, EBA, ELEC, INTL, NG, PET, …), one zip each, published with
a manifest. The store already holds 52 parquets and the first alone carries 10.7M rows.

THIS SOURCE WAS SCHEDULED AND COULD NOT RUN. eia sits in the updater-heavy matrix and in the
registry with NO fetcher, so the orchestrator printed "PENDING eia — no adapter built" and
skipped it — the 05:50 heavy run on 2026-07-30 showed exactly that, all four matrix jobs
reporting "0 unit(s) processed" and exiting 0. Same state cepii_gravity was in, and the reason
tools/audit_schedule_coverage.py now demands an adapter before counting anything as scheduled.

THE VINTAGE IS PUBLISHER-SUPPLIED, PER DATASET — the best case there is. api.eia.gov/bulk/
manifest.txt gives every dataset an accessURL and a `last_updated`, populated for 29 of 29
(measured). That is EIA's own statement of when each bulk file changed: nothing to infer from
headers, nothing that can flap, and none of the defect class that bit fed_board (Last-Modified
regenerated per request), bis (ETags flapping across replicas) or whr (a CDN reporting its
cache-FILL time). One small text file per run, then work only where a stamp moved.

REUSED WHOLESALE from jobs.ingest_eia: fetch_manifest, download (5-try backoff, and it only
short-circuits when an EXPECTED size matches, so it is not a staleness bomb) and write_dataset,
which already streams the zip line-by-line and flushes in BATCH row-groups — so the 10M-row
datasets never materialise. main() is NOT reused: it has no last_updated gate and would
re-download all 29 every run.

CURSORS KEY ON series_id, NOT series_key. EIA's data parquet is
[series_id, obs_date, value, period, freq]. Passing the default column name would silently
yield no cursors, and a fetcher that merges rows while reporting none is demoted to partial with
its vintage withheld — it would republish forever with stale CSVs (R174).

HONEST-STATUS: manifest unreachable -> TransientError (partial, retried, data kept). A
per-dataset download or parse failure -> transient_unit for that dataset only, so one bad zip
cannot stop the other 28. A dataset that downloads but writes ZERO rows -> structural_unit with
its last_updated NOT recorded, so a parser break resurfaces on a later pass instead of being sealed in.

A STAMP IS DONE ONLY AFTER THE CSV STEP (_csv_pending.py, 2026-12-23). It was noted when the file was published, so a
pass that died before its CSV step left old CSVs that nobody owed. Until that step is finished each pass now reads the
dataset's series again from its file, without a download.

THE CHANGED LIST NAMES CATALOGUE IDS (2026-12-23). A download has a catalogue id, not a store series: 268,502 ids, most
of them tables, for about 3.8 million series. The list held series and was cut at CURSOR_CAP before anything was matched,
so a dataset of many series and few tables lost its tail. Now the series are matched first (_changed_ids) and only a
matched list that is still too long is cut. That cut is a debt: cursor_cap_hit makes the orchestrator book a full
re-derive. PET alone has 93,159 ids (registry.yaml, catalog_scope), so each new PET file books it.
"""
from __future__ import annotations
import hashlib
import json
import os
import sqlite3

from ... import blob, config
from ...errors import TransientError
from ..base import Result
from ._common import CURSOR_CAP, Deadline, Tally, cursors_from_parquet
from ._csv_pending import CsvPending, csvs_wait
from jobs import ingest_eia as ig     # manifest + the production downloader and parser

SOURCE = "eia"
# THE STORE'S REAL IDENTITY IS 3 COLUMNS, exactly the bls.py precedent ("the four",
# Ahmed's go 2026-08-31; measured in R527's correction): EIA distinguishes rows sharing
# (series_id, obs_date) by `period` — EBA's first row group holds 1,000,000 rows,
# 41,707 distinct (series_id, obs_date) pairs, 999,951 distinct with period added:
# period resolves 958,244 of 958,293 collisions. The writer never merges (whole-dataset
# overwrite via write_dataset), so nothing on disk changes and NO public id changes —
# this declaration is what the dedup auditor reads (R281: auditors must read DEDUP from
# the module, not assume the default pair) and what any FUTURE merge must inherit
# (R280: an under-keyed merge collapses the store on first contact).
#
# RESIDUE DISCLOSURE (R535): even at 3 columns, EBA keeps 7,443 duplicate groups
# (14,886 rows of 151,651,834), 6,314 of them with DIFFERING values — concentrated
# on DST fall-back dates (2024-11-02, 2025-11-02 measured) under byte-IDENTICAL
# period tokens, with NO on-disk column that discriminates them: they are
# append-era revision twins, not a missing 4th key column. NG keeps 6 groups and
# PET 30, all value-identical. A future merge inheriting this key will collapse
# each group to one value; that is stated here so it cannot re-arm R280 with
# better-looking numbers. The historical twins await their own one-time cleanup
# decision (WU-6 family) — this declaration alone changes nothing on disk.
DEDUP = ("series_id", "obs_date", "period")
SIDECAR = "_manifest_updated.json"
BUDGET_MIN = 25


def _manifest():
    try:
        return ig.fetch_manifest() or {}
    except Exception:                                        # noqa: BLE001
        return {}


def current_vintage(unit):
    """Hash of every dataset's own last_updated stamp. One small manifest fetch."""
    if csvs_wait(config.source_dir(SOURCE), SOURCE):
        return None                                          # replaced files still wait for their CSVs
    ds = _manifest()
    if not ds:
        return None
    h = hashlib.sha256()
    for k in sorted(ds):
        h.update(f"{k}={(ds[k] or {}).get('last_updated')};".encode())
    return f"eia:{len(ds)}:{h.hexdigest()[:16]}"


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


def _safe(key: str) -> str:
    return key.replace("/", "_").replace(":", "_")


def _changed_ids(paths) -> tuple:
    """({catalogue id without 'eia:': newest date}, reason why that is not the complete list or '', series that no
    catalogue id serves) for the series in these store files.

    A series belongs to EVERY id that is the series itself or a dot-prefix of it: the rule of econdl._resolve._resolve_eia,
    so the ids are those whose CSV reads the series. The first element is None when the catalogue holds no eia id."""
    from ... import orchestrate                              # noqa: PLC0415 - it imports the fetchers
    try:
        con = orchestrate._catalogue_ro()
        try:
            served = {r[0][len(SOURCE) + 1:] for r in con.execute(
                "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?", (f"{SOURCE}:", f"{SOURCE};"))}
        finally:
            con.close()
    except sqlite3.Error as e:
        raise TransientError(f"eia: the catalogue cannot be read ({e!r}), so the changed CSVs have no names; the stored "
                             f"datasets stay pending") from e
    if not served:
        return None, "the catalogue holds no eia id", 0
    ids: dict = {}
    unread, unserved = [], 0
    for path in paths:
        series = cursors_from_parquet(path, key_col="series_id", cap=0)     # EIA keys on series_id; 0 = not cut
        if not series:                                       # {} is also its answer for a file that it cannot read
            unread.append(os.path.basename(path))
        for key, last in series.items():
            hit = orchestrate._dot_table_ids(key, served)
            unserved += not hit
            for i in hit:
                if last > ids.get(i, ""):
                    ids[i] = last
    if unread:
        return ids, f"no series read from {', '.join(unread)}", unserved
    if len(ids) > CURSOR_CAP:
        return ({i: ids[i] for i in sorted(ids)[:CURSOR_CAP]},
                f"{len(ids):,} changed catalogue ids, cut at {CURSOR_CAP:,}", unserved)
    return ids, "", unserved


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(ig.RAW, exist_ok=True)
    os.makedirs(ig.META, exist_ok=True)

    ds = _manifest()
    if not ds:
        raise TransientError("eia: bulk manifest unreachable")

    def path_of(key):
        return os.path.join(out_dir, _safe(key) + ".parquet")
    sidecar = _load(out_dir)
    pending = CsvPending(out_dir, SOURCE, sidecar, lambda: _save(out_dir, sidecar), path_of)
    pending.begin()
    tally = Tally()
    published = 0
    unchanged = 0
    dl = Deadline(minutes=BUDGET_MIN)

    for key in sorted(ds):
        meta = ds[key] or {}
        stamp = meta.get("last_updated") or ""
        safe = _safe(key)
        data_path = path_of(key)

        if stamp and pending.held(key) == stamp and blob.exists(data_path):
            unchanged += 1
            continue
        if dl.spent():
            tally.deferred_unit(f"{key} deferred (budget {BUDGET_MIN} min)")
            continue

        url = meta.get("accessURL")
        if not url:
            tally.transient_unit(f"{key}: manifest entry has no accessURL")
            continue

        zip_path = os.path.join(ig.RAW, safe + ".zip")
        try:
            if not ig.download(url, zip_path):
                tally.transient_unit(key)
                continue
            pending.forget([key])                            # write_dataset writes over the file in place
            stats = ig.write_dataset(key, zip_path)
        except Exception:                                    # noqa: BLE001
            tally.transient_unit(key)
            continue
        finally:
            try:
                os.remove(zip_path)                          # never let a stale zip satisfy a later run
            except OSError:
                pass

        # write_dataset returns n_obs / n_series / n_categories — READ from its actual return,
        # not guessed. A wrong key here is not cosmetic: n_rows 0 means tally.added stays 0,
        # finalize reports no_change, and orchestrate._derive_changed_csvs only runs on "ok" —
        # so a dataset would publish 119,105 rows and its CSVs would never be derived. That is
        # R174 arriving from a different direction, and the first smoke run hit it exactly.
        n_rows = int((stats or {}).get("n_obs") or 0)
        if not n_rows and not os.path.exists(data_path):
            # Downloaded fine, wrote nothing — a real break. Stamp NOT recorded.
            tally.structural_unit(f"{key}: bulk zip parsed to 0 rows")
            continue

        for p in (data_path, os.path.join(ig.META, safe + ".parquet")):
            if os.path.exists(p):
                blob.publish_file(p)
        published += n_rows
        tally.added_unit(n_rows, key)
        pending.replaced(key, stamp)                         # ONLY after publishing
        pending.save()                                       # now: a pass that dies later need not download it again

    for key in sorted(pending.owed):
        tally.revised_unit(key)
    if unchanged:
        print(f"[eia] {unchanged}/{len(ds)} dataset(s) unchanged by manifest last_updated — "
              f"skipped", flush=True)
    ids, cut, unserved = _changed_ids([path_of(k) for k in sorted(pending.parts)]) if pending.parts else ({}, "", 0)
    if cut:
        print(f"[eia] the list of changed CSVs is not complete: {cut}; cursor_cap_hit is set, so the orchestrator "
              f"books a full re-derive debt", flush=True)
    if published == 0:
        published = sum(blob.row_count(os.path.join(out_dir, f))
                        for f in blob.list_parquets(out_dir))
    res = pending.result(tally, published, since or None, series_cursors=ids or None)
    res.cursor_cap_hit = bool(cut)
    if pending.parts and not cut:
        res.changed_keys = ids                               # complete; {} = no CSV reads any of these series
    notes = [res.error, cut and f"CSV list not complete: {cut}",
             unserved and f"csv coverage note: {unserved:,} changed series have no catalogue id"]   # base.NON_FAILURE_NOTES
    res.error = "; ".join(x for x in notes if x) or None
    return res
