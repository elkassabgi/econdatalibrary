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
re-derive.

ONLY THE SERIES THAT CHANGED (2026-12-23). Each new file restates the whole history, and PET alone has 93,159 ids
(registry.yaml, catalog_scope), so each new PET file booked that debt. Now the file before it is kept until the new one
is written, and the two are compared series by series (_differs): a revised, a new and a removed row each count, also
when the last date stays the same. The comparison is used only when the CSVs are known to follow the old file
(CSV_DONE in the sidecar). In every other case - first pass with this code, a pass that died during the replacement, an
old file that is not the stored one, a comparison that failed - all series of the dataset are reported, as before.
jobs/ingest_eia.py run by hand replaces files too, and calls replaced_by_hand first.
"""
from __future__ import annotations
import hashlib
import json
import os
import sqlite3

from ... import blob, config, writer_lock
from ...errors import TransientError
from ..base import Result
from ._common import CURSOR_CAP, Deadline, Tally, cursors_from_parquet
from . import _csv_pending
from ._csv_pending import CsvPending, csvs_wait
from ._state_file import load_state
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
# In the sidecar: {dataset: the stamp whose CSV step is finished}. A sidecar of before 2026-12-23 does not have it: its
# stamps were noted when the file was published, not after the CSVs.
CSV_DONE = "_csv_done"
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
    return load_state(out_dir, SIDECAR, SOURCE,
                      "do not delete this file: put an older copy back. Without it a left-over .parquet.old file goes "
                      "back over the newer file until the download is done; {} is right only when no such file is in the "
                      "folder, and then every dataset is loaded again")


def _save(out_dir, data) -> None:
    blob.write_bytes_atomic(os.path.join(out_dir, SIDECAR),
                            json.dumps(data, indent=2, sort_keys=True).encode("utf-8"))


def _safe(key: str) -> str:
    return key.replace("/", "_").replace(":", "_")


def _served() -> set:
    """The catalogue's eia ids, without 'eia:'."""
    from ... import orchestrate                              # noqa: PLC0415 - it imports the fetchers
    con = orchestrate._catalogue_ro()
    try:
        return {r[0][len(SOURCE) + 1:] for r in con.execute(
            "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?", (f"{SOURCE}:", f"{SOURCE};"))}
    finally:
        con.close()


def _ids_of(path, served, changed=None) -> tuple:
    """({catalogue id without 'eia:': newest date in this file}, series that no id serves) for the series `changed`, or
    for all series of the file. (None, 0): the file cannot be read.

    A series belongs to EVERY id that is the series itself or a dot-prefix of it: the rule of
    econdl._resolve._resolve_eia, so the ids are those whose CSV reads the series. The date is the newest of ALL series
    of the id. A removed series counts for the ids that still have other rows here."""
    from ... import orchestrate                              # noqa: PLC0415
    series = cursors_from_parquet(path, key_col="series_id", cap=0)         # EIA keys on series_id; 0 = not cut
    if not series:                                           # {} is also its answer for a file that it cannot read
        return None, 0
    newest, hit, unserved = {}, set(), 0
    for key, last in series.items():
        ids = orchestrate._dot_table_ids(key, served)
        for i in ids:
            if last > newest.get(i, ""):
                newest[i] = last
        if changed is None or key in changed:
            unserved += not ids
            hit.update(ids)
    for key in (changed or set()) - series.keys():
        hit.update(orchestrate._dot_table_ids(key, served))
    if hit - newest.keys():
        print(f"[eia] {os.path.basename(path)}: {len(hit - newest.keys()):,} catalogue ids have no row any more; their "
              f"CSVs stay as they are", flush=True)
    return {i: newest[i] for i in hit if i in newest}, unserved


def _differs(old_path, new_path) -> set:
    """The series whose rows are not the same in the two files, a series of only one of them included.

    Per series: the number of rows and the sum of a 64-bit hash of each row, so the order of the rows does not matter, a
    row that is there twice counts twice (EBA has such rows, see DEDUP), and memory follows the number of series, not of
    rows. A change that leaves both equal is possible, at about 1 in 2^64 for a changed series."""
    import duckdb                                            # noqa: PLC0415
    one = ("SELECT series_id, count(*) AS n, sum(hash(obs_date, value, period, freq)) AS h FROM read_parquet(?) "
           "GROUP BY series_id")
    con = duckdb.connect()
    try:
        con.execute("SET memory_limit='6GB'")
        con.execute("SET threads=8")
        con.execute("SET temp_directory=''")                 # no spill: above the limit it fails, and all is reported
        return {r[0] for r in con.execute(
            f"SELECT coalesce(a.series_id, b.series_id) FROM ({one}) a FULL JOIN ({one}) b ON a.series_id = b.series_id "
            "WHERE a.n IS DISTINCT FROM b.n OR a.h IS DISTINCT FROM b.h", [old_path, new_path]).fetchall()}
    finally:
        con.close()


def _csvs_unknown(key, pending) -> None:
    """Before the file of a dataset is replaced: from here on its CSVs are not known to follow its file. A pass that
    dies in between leaves a file that a later comparison would call unchanged, so this is stored FIRST."""
    pending.forget([key])
    if pending.versions.get(CSV_DONE, {}).pop(key, None) is not None:
        pending.save_versions()


def replaced_by_hand(key) -> None:
    """jobs/ingest_eia.py calls this before it writes a dataset: no CSV step follows such a run."""
    out_dir = config.source_dir(SOURCE)
    sidecar = _load(out_dir)
    pending = CsvPending(out_dir, SOURCE, sidecar, lambda: _save(out_dir, sidecar)).load()
    data_path = os.path.join(out_dir, _safe(key) + ".parquet")
    if os.path.exists(data_path + ".old"):                   # without the marks a later pass would put it back
        if key in pending.parts or key in sidecar.get(CSV_DONE, {}):
            os.remove(data_path + ".old")                    # its delete failed; if it fails again, this run stops here
        else:
            os.replace(data_path + ".old", data_path)        # a killed pass: this one is the whole file
    _csvs_unknown(key, pending)


def _put_back(old_path, data_path) -> None:
    """The new file could not be written: the store keeps the old one."""
    try:
        os.replace(old_path, data_path)
    except OSError as e:
        print(f"[eia] {os.path.basename(data_path)}: the old file could not be put back ({e!r}); it is in {old_path}",
              flush=True)


def _owed_before(key, pending, sidecar) -> "dict | None":
    """{catalogue id: date} whose CSVs do not follow the stored file of this dataset. None: not known."""
    if key in pending.parts:
        info = pending.parts[key][1]
        return None if info is None else info["ids"]
    done = sidecar.get(CSV_DONE, {})
    return {} if key in done and done[key] == sidecar.get(key) else None


def _compared(key, old_path, new_path, owed) -> "dict | None":
    """{"ids": the changed catalogue ids and those in `owed`, "unserved": number}, or None: report every series."""
    try:
        served, changed = _served(), _differs(old_path, new_path)
        ids, unserved = _ids_of(new_path, served, changed)
        if not served or ids is None:
            return None
    except Exception as e:                                   # noqa: BLE001 - too much is reported, never too little
        print(f"[eia] {key}: the old and the new file are not compared ({e!r}); all its series are reported", flush=True)
        return None
    print(f"[eia] {key}: {len(changed):,} series changed, {len(ids):,} catalogue ids", flush=True)
    return {"ids": {**owed, **ids}, "unserved": unserved}


def _changed_ids(parts, path_of) -> tuple:
    """({catalogue id without 'eia:': newest date}, reason why that is not the complete list or '', changed series that
    no catalogue id serves) for the pending parts. The first element is None when the catalogue holds no eia id."""
    ids: dict = {}
    served, unread, unserved = None, [], 0
    for part in sorted(parts):
        info = parts[part][1]
        if info is None:
            if served is None:
                try:
                    served = _served()
                except sqlite3.Error as e:
                    raise TransientError(f"eia: the catalogue cannot be read ({e!r}), so the changed CSVs have no "
                                         f"names; the stored datasets stay pending") from e
                if not served:
                    return None, "the catalogue holds no eia id", 0
            got, n = _ids_of(path_of(part), served)
            if got is None:
                unread.append(os.path.basename(path_of(part)))
                continue
        else:
            got, n = info["ids"], info["unserved"]
        unserved += n
        for i, last in got.items():
            if last > ids.get(i, ""):
                ids[i] = last
    if unread:
        return ids, f"no series read from {', '.join(unread)}", unserved
    if len(ids) > CURSOR_CAP:
        return ({i: ids[i] for i in sorted(ids)[:CURSOR_CAP]},
                f"{len(ids):,} changed catalogue ids, cut at {CURSOR_CAP:,}", unserved)
    return ids, "", unserved


def update(unit, since) -> Result:
    try:                                                     # until this process ends: its CSVs are made after this
        writer_lock.hold("eia_writer", "the eia fetcher")
    except SystemExit as e:                                  # tools/derive_eia_tables.py writes the CSVs now
        raise TransientError(f"eia: {e}") from e
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(ig.RAW, exist_ok=True)
    os.makedirs(ig.META, exist_ok=True)

    sidecar = _load(out_dir)
    ds = _manifest()
    if not ds:
        raise TransientError("eia: bulk manifest unreachable")

    def path_of(key):
        return os.path.join(out_dir, _safe(key) + ".parquet")
    pending = CsvPending(out_dir, SOURCE, sidecar, lambda: _save(out_dir, sidecar), path_of)

    def settle(parts):
        stamps = {k: v for k, (v, _info) in parts.items()}
        sidecar.update(stamps)
        sidecar.setdefault(CSV_DONE, {}).update(stamps)
        _save(out_dir, sidecar)
    pending.begin(settle)
    tally = Tally()
    published = 0
    unchanged = 0
    dl = Deadline(minutes=BUDGET_MIN)

    for key in sorted(ds):
        meta = ds[key] or {}
        stamp = meta.get("last_updated") or ""
        safe = _safe(key)
        data_path = path_of(key)
        old_path = data_path + ".old"
        if os.path.exists(old_path) and key not in pending.parts and key not in sidecar.get(CSV_DONE, {}):
            _put_back(old_path, data_path)                   # a pass was killed while it wrote: its file is only a part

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
        aside, stats = False, None
        info = None                                          # None: every series of the dataset is reported
        try:
            if not ig.download(url, zip_path):
                tally.transient_unit(key)
                continue
            owed = _owed_before(key, pending, sidecar)
            if owed is not None and _csv_pending.not_the_stored_file(data_path):
                owed = None
            _csvs_unknown(key, pending)
            if os.path.exists(data_path):
                os.replace(data_path, old_path)
                aside = True
            stats = ig.write_dataset(key, zip_path)
            if owed is not None and os.path.exists(data_path):
                info = _compared(key, old_path, data_path, owed)
        except Exception:                                    # noqa: BLE001
            tally.transient_unit(key)
            continue
        finally:
            written = bool((stats or {}).get("n_obs"))
            if aside and not written:
                _put_back(old_path, data_path)
            for p in (zip_path, old_path) if written else (zip_path,):     # no stale zip may satisfy a later run
                try:
                    os.remove(p)
                except OSError:
                    pass

        # write_dataset returns n_obs / n_series / n_categories — READ from its actual return,
        # not guessed. A wrong key here is not cosmetic: n_rows 0 means tally.added stays 0,
        # finalize reports no_change, and orchestrate._derive_changed_csvs only runs on "ok" —
        # so a dataset would publish 119,105 rows and its CSVs would never be derived. That is
        # R174 arriving from a different direction, and the first smoke run hit it exactly.
        n_rows = int((stats or {}).get("n_obs") or 0)
        if not n_rows:
            # Downloaded fine, wrote nothing — a real break. Stamp NOT recorded.
            tally.structural_unit(f"{key}: bulk zip parsed to 0 rows")
            continue

        for p in (data_path, os.path.join(ig.META, safe + ".parquet")):
            if os.path.exists(p):
                blob.publish_file(p)
        published += n_rows
        tally.added_unit(n_rows, key)
        pending.replaced(key, stamp, info)                   # ONLY after publishing
        pending.save()                                       # now: a pass that dies later need not download it again

    for key in sorted(pending.owed):
        tally.revised_unit(key)
    if unchanged:
        print(f"[eia] {unchanged}/{len(ds)} dataset(s) unchanged by manifest last_updated — "
              f"skipped", flush=True)
    ids, cut, unserved = _changed_ids(pending.parts, path_of) if pending.parts else ({}, "", 0)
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
             unserved and f"csv coverage note: {unserved:,} changed series have no catalogue id"]   # NON_FAILURE_NOTES
    res.error = "; ".join(x for x in notes if x) or None
    return res
