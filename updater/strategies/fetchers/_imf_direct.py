"""Shared implementation for the IMF direct fetchers (api.imf.org SDMX 2.1).

One module per source is required — the registry resolves
`fetchers/<source_id>.py` — so each imf_<flow>_direct source is a three-line module
that calls into here. That keeps every dataset its OWN unit: its own out_dir, its
own state row, its own CSV-coherence mapping, and a failure in one that cannot sink
the other six. A single module looping all seven would have shared one out_dir and
broken the catalog-id mapping outright.

CHANGE SIGNAL - CORRECTED 2026-09-23: there is none; every run pulls the whole flow. This said
"the dataflow's published version moves whenever they republish". MEASURED FALSE: EER read
6.0.0 on 2026-08-05 and on 2026-09-23 while 2026-M07 and M08 were appended in between. The
version is still read (it keys the sliced-pull resume, and current_vintage() reports it), but
nothing may SKIP a pull on it: run() never does (see there), and the strategy's
detect_change() cannot either, because finalize() stamps new_vintage "date-tail", which never
equals a flow version (tests/test_imf_direct_pulls_on_unchanged_version.py pins both). Whole
flows are small enough for this: EER is 14.4 MB and ~10 s.

THE CHANGED SET (run(..., measured=True); 2026-12-23). Without it a pass reports EVERY series of the flow, so every
pass derives every CSV again, and what the derive budget does not reach goes to csv_retry_queue: 360,302 ids of
imf_bop, gfsbs, gfscofog, irfcl and pip on 2026-12-23, most of them already current. A measured pass reports only the
keys whose stored value the merge changed (a new series, a new period, another value), keeps them on an owed mark
until the orchestrator has recorded the pass (_owed_mark.py), and reads a revision with no added row as ok, not as
no_change - no_change skips the CSV step, so such a revision used to reach the store and never a user.
What it does NOT report, because the store does not change: a value that IMF removed (the merge never shrinks, so the
stored value stays; the count is printed) and an attribute in ingest_imf_direct.NON_IDENTITY (never stored).
A changed unit code is another key, so it is a new series. A dimension that IMF adds or drops moves EVERY key: the
new keys would stand beside the old ones, and the catalogue ids would go on serving the old rows. That happened to
imf_gfssoo_direct on 2026-10-28 (ledger R1725). A measured pass refuses it before the merge. imf_gfssoo_direct itself
is NOT measured until its keys are repaired: its report would name keys whose ids still resolve to the August rows.

WHY THESE ARE NEW SOURCE IDS: see jobs/ingest_imf_direct.py. IMF retired IFS and
re-keyed these datasets, and our relay-era crosswalk is uneven (FDI 95.3%,
APDREO 100%, WHDREO 56%, FAS/WORLD/COFER ~0%). Overwriting the existing imf_<flow>
sources would break thousands of live series ids to buy freshness. These add
first-hand auto-updating data alongside them instead.
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

import pyarrow.compute as pc
import pyarrow.parquet as pq

from ... import blob, config, merge
from ...errors import DefinitiveError, TransientError
from ..base import Result
from ._common import Tally, finalize
from ._owed_mark import ALL, MERGING, OWED, OwedMark
from jobs import ingest_imf_direct as ing

DEDUP = ("series_key", "obs_date")
UA = {"User-Agent": "Econ-Fin Data Library admin@econdatalibrary.com"}


def _flow_version(flow: str) -> "str | None":
    """Published version of one dataflow, or None if the catalogue is unreachable."""
    req = urllib.request.Request(f"{ing.BASE}/dataflow", headers=UA)
    with urllib.request.urlopen(req, timeout=180) as r:
        root = ET.fromstring(r.read())
    for e in root.iter():
        if e.tag.split("}")[-1] == "Dataflow" and (e.get("id") or "").upper() == flow:
            return e.get("version") or ""
    return None


def vintage(flow: str) -> "str | None":
    """Never raises: an undeterminable vintage must not fail the run (update() still
    does the real work and reports honestly)."""
    try:
        v = _flow_version(flow)
    except Exception:                                        # noqa: BLE001
        return None
    return f"{flow}:{v}" if v is not None else None


def _dims(path: str):
    """The key dimensions recorded beside a parquet, or None when that cannot be told."""
    try:
        raw = blob.read_bytes(path + ".dims.json")
        dims = json.loads(raw.decode("utf-8"))["key_dims"] if raw is not None else None
        return list(dims) if isinstance(dims, list) and dims else None
    except Exception:                                        # noqa: BLE001
        return None


def _refuse_moved_dims(flow: str, source_id: str, fresh, stage: str, path: str) -> None:
    """Raise when the pull's keys have other dimensions than the store's (see THE CHANGED SET above). Two checks: the
    recorded names, and the number of parts of EVERY pulled key. The second needs no record of the pull: a pull that
    fell back to period slices records none, and the record of an earlier pull can still lie beside the stage."""
    old, new = _dims(path), _dims(stage)
    if old is None:
        print(f"[imf_direct] {flow}: key dimensions not compared (no record beside the store)", flush=True)
        return
    parts = {n + 1 for n in pc.unique(pc.count_substring(fresh.column("series_key"), ".")).to_pylist()}
    if (new is None or new == old) and parts == {len(old)}:
        return
    raise DefinitiveError(
        f"{source_id}: IMF changed the key dimensions of {flow} (added {sorted(set(new or []) - set(old))}, dropped "
        f"{sorted(set(old) - set(new or old))}; pulled keys have {sorted(parts)} part(s), stored keys {len(old)}) - every "
        f"such key would be new and the catalogued ids would serve the old rows; NOT merged, existing data kept. Needs "
        f"a key repair (ledger R1725), never a merge")


def _measured_merge(path: str, fresh, mark: OwedMark, prior: dict, owed_keys):
    """Merge and return (rows, changed): changed is {key: last changed date}, or None when it cannot be told.
    The mark says "merging" before anything is published; if it cannot be stored, nothing is merged."""
    if not mark.save(MERGING):
        raise TransientError(f"{mark.source}: the owed mark could not be stored - nothing merged, existing data kept")
    try:
        try:
            n_rows, _, changed = merge.merge_and_write(path, fresh, mode="merge", dedup_keys=DEDUP,
                                                       report_changed_keys=True,
                                                       changed_keys_cap=max(fresh.num_rows, 1))
        except ValueError as e:
            if not str(e).startswith("report_changed_keys refused"):
                raise
            print(f"[imf_direct] {mark.source}: {e} - plain merge, every key handed over", flush=True)
            n_rows, _ = merge.merge_and_write(path, fresh, mode="merge", dedup_keys=DEDUP)
            changed = None
    except DefinitiveError:
        mark.restore(prior)                                  # merge refuses before it writes: nothing published
        raise
    all_keys = changed is None or owed_keys is ALL
    owed = ALL if all_keys else set(changed) | owed_keys
    # a failed save leaves "merging", which hands over every key: too much, never too little
    mark.save(OWED if (all_keys or owed) else None, owed)
    return n_rows, changed


def run(flow: str, agency: str, source_id: str, measured: bool = False) -> Result:
    tally = Tally()
    out_dir = config.source_dir(source_id)
    path = os.path.join(out_dir, f"{source_id}.parquet")
    before = blob.row_count(path) if blob.exists(path) else 0
    if measured:                          # before anything can return: what does an earlier pass still owe?
        mark = OwedMark(out_dir, source_id)
        owes, owed_keys, prior = mark.debt(before)

    try:
        ver = _flow_version(flow)
    except Exception as e:                                   # noqa: BLE001
        # The version only keys the sliced-pull resume now (no change signal - see below), so an
        # unreachable dataflow catalogue need not stop the pull: without a token the ingester
        # starts the slices afresh instead of resuming (jobs/ingest_imf_direct.py `reusable`).
        print(f"[imf_direct] {flow}: dataflow catalogue unreachable ({e!r}) - pulling without a "
              f"resume token", flush=True)
        ver = None

    # NO "UNCHANGED VERSION -> SKIP THE PULL" GATE (removed 2026-09-23). IMF does NOT move a
    # dataflow's version when it appends months: EER read 6.0.0 on 2026-08-05 and again on
    # 2026-09-23, while 2026-M07 and M08 had been added (179,736 -> 179,956 obs, NUMBERS.md
    # 2026-09-23). The gate compared against a _version.json written with a plain open() - on a
    # CI runner that file is gone every run, so the 32 heavy-matrix and 15 daily IMF sources
    # always pulled. On the DESKTOP it persists, and it FROZE imf_imts_direct (run_location:
    # local): _version.json 1.0.0 was written 2026-08-18, the 2026-09-14 pass finished the unit
    # in 13 s with no GET, and IMF had meanwhile published 2026-M05 (UPDATE_DATE 2026-08-31,
    # version still 1.0.0) while we hold 2026-04-30 (ledger R1101).
    # The version still keys the sliced-pull resume below; it is no longer a change signal.
    try:
        stage = os.path.join(out_dir, f"_staging_{source_id}.parquet")
        # Floor the pull at half of what is already published. IMF can return a
        # well-formed document carrying ~5% of the data (see the completeness gate
        # in the ingester); merge is never-shrink so such a pull cannot destroy
        # anything, but it WOULD be reported as a successful no-op run — the same
        # class of lie as a relay-derived "no change". Half is loose enough to
        # survive legitimate revisions and withdrawals, tight enough that a
        # collapse becomes a loud structural failure instead of a quiet success.
        # resume_token = the flow version, so a sliced pull interrupted by the unit
        # deadline resumes from the slices it already finished instead of restarting.
        # It does NOT separate releases: the version stays put when months are appended
        # (see above), so a resumed pull can mix slices fetched before and after an IMF
        # append. That is harmless to the store - every slice is a full-history read and
        # the merge dedups (series_key, obs_date) with the newer value winning - but an
        # older slice may miss the newest month until the next pull.
        n = ing.pull(flow, agency, source_id, out_path=stage,
                     min_obs=before // 2, resume_token=ver)
    except urllib.error.HTTPError as e:
        if e.code in (400, 404):
            # Flow id or agency moved. STRUCTURAL — existing rows are kept and the
            # run says so, rather than serving stale data indefinitely in silence.
            tally.structural_unit(f"{flow} HTTP {e.code}")
            return finalize(tally, before, _max_date(path), source=source_id)
        raise TransientError(f"{flow}: HTTP {e.code}") from e
    except Exception as e:                                   # noqa: BLE001
        raise TransientError(f"{flow}: {e!r}") from e

    if not n:
        tally.structural_unit(flow)          # 200 but zero parsed — see the ingester
        return finalize(tally, before, _max_date(path), source=source_id)

    # PUBLISH THROUGH merge/blob, never trust the ingester's local write.
    # jobs/ingest_imf_direct.py writes a plain local parquet with pq.write_table
    # because it is also a standalone CLI. Under AQUEDUCT_BACKEND=r2 that file never
    # reaches R2, so a CI run would report rows merged and publish NOTHING — green,
    # and empty. Re-read what the ingester produced and republish it via
    # merge.merge_and_write, which is atomic, dedups, and is never-shrink.
    fresh = pq.read_table(stage)
    if measured:
        if before:
            _refuse_moved_dims(flow, source_id, fresh, stage, path)
        n_rows, changed = _measured_merge(path, fresh, mark, prior, owed_keys)
    else:
        n_rows, _ = merge.merge_and_write(path, fresh, mode="merge", dedup_keys=DEDUP)
    tbl = blob.read_table(path)
    added = max(0, tbl.num_rows - before)
    if measured and not added and (changed is None or changed):
        tally.revised_unit(flow)          # stored values changed and no row was added: ok, so the CSVs follow
    else:
        tally.added_unit(added, flow)

    cursors = {}
    for k, d in zip(tbl.column("series_key").to_pylist(),
                    tbl.column("obs_date").to_pylist()):
        if d:
            iso = d.isoformat()
            if k not in cursors or iso > cursors[k]:
                cursors[k] = iso

    _carry_dims_sidecar(stage, path)

    try:
        os.remove(stage)          # staging file is scratch, never a second copy
    except OSError:
        pass

    mx = pc.max(tbl.column("obs_date")).as_py()
    res = finalize(tally, tbl.num_rows, mx, source=source_id, series_cursors=cursors)
    if not measured:
        return res
    print(f"[imf_direct] {flow}: {'unknown' if changed is None else format(len(changed), ',')} of {len(cursors):,} "
          f"stored series changed; at least {max(0, tbl.num_rows - fresh.num_rows):,} stored observation(s) are not in "
          f"this pull (kept: the merge never shrinks)", flush=True)
    if changed is None or (owes and owed_keys is ALL):
        res.changed_keys = dict(cursors)
    else:
        res.changed_keys = {**{k: cursors.get(k) for k in owed_keys}, **changed}
    if not res.changed_keys:
        return res
    if res.status == "no_change":         # nothing new, but an earlier pass owes keys: the CSV step must run
        res.status = "ok"
        res.error = f"{res.error}; {len(res.changed_keys):,} key(s) owed by an earlier pass"
    return mark.hand_over(res, ALL if changed is None or owed_keys is ALL else set(res.changed_keys))


def _carry_dims_sidecar(stage: str, path: str) -> bool:
    """Move the key-order sidecar over the staging boundary. The ingester records
    <stage>.dims.json next to the STAGING parquet it was told to write; the publish
    merges rows into the canonical path and deletes the staging parquet, and until
    cycle 11 nothing carried the sidecar — so every _direct source's key order sat
    stranded under a _staging_ name no reader looks at (imf_sdg_direct made it
    visible; DIP/IMTS/PIP/NA_MAIN all had the same strand). Best-effort like the
    write itself: a sidecar problem must never sink a good publish."""
    try:
        data = blob.read_bytes(stage + ".dims.json")
        if data is not None:
            blob.write_bytes_atomic(path + ".dims.json", data)
            return True
    except Exception:                                        # noqa: BLE001
        pass
    return False


def _max_date(path: str):
    try:
        if blob.exists(path):
            return pc.max(blob.read_table(path, columns=["obs_date"])
                          .column("obs_date")).as_py()
    except Exception:                                        # noqa: BLE001
        pass
    return None
