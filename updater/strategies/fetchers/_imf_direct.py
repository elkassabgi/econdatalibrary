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

import dataclasses
import json
import os
import re
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

import pyarrow.compute as pc
import pyarrow.parquet as pq

from ... import blob, config, key_form, merge
from ...errors import DefinitiveError, TransientError
from ..base import LEFT_NOTE, Result
from ._common import Tally, finalize
from ._key_hold import KeyHold, tag_changes, words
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


def vintage(flow: str, source_id: str) -> "str | None":
    """Never raises: an undeterminable vintage must not fail the run (update() still
    does the real work and reports honestly). A source on a key-form hold sends nothing to IMF, not even this
    probe; None means that the strategy calls run(), which says the hold."""
    try:
        if KeyHold(config.source_dir(source_id), source_id).active(ing.pin_signature(source_id)):
            return None
        v = _flow_version(flow)
    except Exception:                                        # noqa: BLE001
        return None
    return f"{flow}:{v}" if v is not None else None


def _dims(path: str, stage: bool = False):
    """The key dimensions recorded beside a parquet, or None when that cannot be told. The record of a STAGE is read
    from the local disk, where the ingester wrote it: through blob, a run on R2 would read what an earlier run left."""
    try:
        if stage:
            with open(path + ".dims.json", "rb") as fh:
                raw = fh.read()
        else:
            raw = blob.read_bytes(path + ".dims.json")
        dims = json.loads(raw.decode("utf-8"))["key_dims"] if raw is not None else None
        return list(dims) if isinstance(dims, list) and dims else None
    except Exception:                                        # noqa: BLE001
        return None


def _refuse_moved_dims(flow: str, source_id: str, fresh, stage: str, path: str) -> None:
    """Raise when the pull's keys have other dimensions than the store's (see THE CHANGED SET above). Two checks: the
    recorded names, and the number of parts of EVERY pulled key. The second needs no record of the pull: a pull that
    fell back to period slices records none."""
    old, new = _dims(path), _dims(stage, stage=True)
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
            n_rows, _, changed = merge.merge_and_write(path, fresh, mode="merge", whole=True, dedup_keys=DEDUP,
                                                       report_changed_keys=True,
                                                       changed_keys_cap=max(fresh.num_rows, 1))
        except ValueError as e:
            if not str(e).startswith("report_changed_keys refused"):
                raise
            print(f"[imf_direct] {mark.source}: {e} - plain merge, every key handed over", flush=True)
            n_rows, _ = merge.merge_and_write(path, fresh, mode="merge", whole=True, dedup_keys=DEDUP)
            changed = None
    except DefinitiveError:
        mark.restore(prior)                                  # merge refuses before it writes: nothing published
        raise
    all_keys = changed is None or owed_keys is ALL
    owed = ALL if all_keys else set(changed) | owed_keys
    # a failed save leaves "merging", which hands over every key: too much, never too little
    mark.save(OWED if (all_keys or owed) else None, owed)
    return n_rows, changed


# THE STAGE IS OUTSIDE THE STORE (2026-12-24). It was <store folder>/_staging_<source>.parquet, and the readers of a
# store take every parquet of the folder: a run that was stopped between the pull and the merge left a second copy of
# the series there. Now it is data/_staging_imf/<source>/, beside clean_full: the same drive, and no reader looks
# there (as cepii_baci and usda do). No working file of a pull ends in .parquet any more. The readers also leave out
# the old working names (econdl/_storefiles.py).
#
# A RUN TRUSTS ONLY ITS OWN STAGE. A *.tmp in the stage folder is a cut write (a document of up to several GB): it is
# deleted before the pull, or each stopped run would add one. Each other file that an earlier run left is SET ASIDE: moved
# to data/_staging_imf/_set_aside/<source>/<time>_<process>/ and named in the result. So a stage, and above all a small
# <stage>.dims.json, that stands there after the pull is of this run: a pull in period slices writes no record of its
# key order, and the record of an earlier pull was then taken for its own. The one thing that a run takes over is the
# finished period slices with their marker, on purpose: the ingester reuses them only for the same flow version.
def _stage_root() -> str:
    return os.path.join(os.path.dirname(os.path.abspath(config.DATA_ROOT)), "_staging_imf")


def _stage_dir(source_id: str) -> str:
    return os.path.join(_stage_root(), source_id)


def _files(folder: str) -> list:
    try:
        return [os.path.join(folder, n) for n in sorted(os.listdir(folder)) if os.path.isfile(os.path.join(folder, n))]
    except FileNotFoundError:
        return []


def _left_files(source_id: str) -> tuple:
    """(files in the stage folder, files in the store) that an earlier run left and that no run may use. In the store
    only the working names of THIS source count, and nothing else is ever touched there: the old stage with all that
    stood beside it, and the old period slices of a run by hand of jobs/ingest_imf_direct.py
    (<source>.parquet.sliceNN.parquet, beside the store folder or in it). A slice of today (.sliceNN.part) is not
    listed there: no reader takes it, and it can belong to a run by hand that is active."""
    ready = re.compile(re.escape(source_id) + r"\.stage\.(slices\.json|slice\d+\.part(\.dims\.json)?)$")
    stage = [p for p in _files(_stage_dir(source_id)) if not ready.match(os.path.basename(p))]
    store = [p for p in _files(config.source_dir(source_id))
             if os.path.basename(p).startswith(f"_staging_{source_id}.parquet")]
    store += [p for folder in (config.source_dir(source_id), config.DATA_ROOT) for p in _files(folder)
              if os.path.basename(p).startswith(f"{source_id}.parquet.slice") and p.endswith(".parquet")]
    return stage, store


def _named(size: dict) -> str:
    big = sorted(size, key=lambda p: -size[p])
    return ", ".join(f"{os.path.basename(p)} {size[p]:,} bytes" for p in big[:6]) + (
        f" and {len(big) - 6} more" if len(big) > 6 else "")


def _drop_cut_writes(source_id: str) -> None:
    """Delete each *.tmp in this source's own stage folder, with a line in the log. One that cannot be deleted stays in
    the list of the left files, and that stops the run. Nothing in the store is deleted here."""
    for p in _files(_stage_dir(source_id)):
        if p.endswith(".tmp"):
            size = os.path.getsize(p)
            try:
                os.remove(p)
            except OSError:
                continue
            print(f"[imf_direct] {source_id}: deleted the cut write of a stopped run: {os.path.basename(p)} "
                  f"{size:,} bytes", flush=True)


def _set_aside(source_id: str) -> list:
    """Move the left files away and return what the result must say: ALL files that wait in the set-aside folder, also
    those of runs before, with their sizes, the largest first. The program never deletes these; a person does.
    A stage file that cannot be moved stops the run: the pull could take it for its own. A file in the store that
    cannot be moved is only named: no pull reads it."""
    _drop_cut_writes(source_id)
    stage, store = _left_files(source_id)
    home, told, stuck, moved = os.path.join(_stage_root(), "_set_aside", source_id), [], [], 0
    if stage or store:
        to = os.path.join(home, f"{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}_{os.getpid()}")
        os.makedirs(to, exist_ok=True)
        for p in stage + store:
            n, new, k = os.path.basename(p), "", 0
            while os.path.lexists(os.path.join(to, n + new)):      # never over a file that is there: rename does that on Linux
                k += 1
                new = f".{k}"
            try:
                os.rename(p, os.path.join(to, n + new))
                moved += 1
            except OSError:
                stuck.append(p)
    waits = {p: os.path.getsize(p) for d, _dirs, names in os.walk(home) for p in (os.path.join(d, n) for n in names)}
    if waits:
        told.append(f"{len(waits)} file(s) of earlier runs, {sum(waits.values()):,} bytes, wait until a person deletes "
                    f"them ({moved} set aside now): {_named(waits)}, in {home}")
    held = {p: os.path.getsize(p) for p in store if p in stuck}
    if held:
        told.append(f"{len(held)} file(s) STILL in the STORE, not movable, no reader takes them: {_named(held)}")
    for t in told:
        print(f"[imf_direct] {source_id}: {t}", flush=True)
    bad = {p: os.path.getsize(p) for p in stage if p in stuck}
    if bad:
        raise TransientError(f"{source_id}: {len(bad)} left file(s) in the stage folder cannot be set aside, so "
                             f"nothing was pulled: {_named(bad)}")
    return told


def with_left_files(source_id: str, run) -> Result:
    """run(), after the files of an earlier run are set aside. They are named in its result, however it ends: one
    segment that begins with LEFT_NOTE and has no "; " in it (health and the mail cut a note there)."""
    try:
        told = _set_aside(source_id)
    except OSError as e:
        raise TransientError(f"{source_id}: the files of an earlier run could not be set aside ({type(e).__name__}), so "
                             f"nothing was pulled") from e
    note = f"{LEFT_NOTE} {', and '.join(told)}" if told else ""
    try:
        res = run()
    except (TransientError, DefinitiveError) as e:
        if note:
            e.args = (f"{e}; {note}",)
        raise
    if note:
        res.error = f"{res.error}; {note}" if res.error else note
    return res


def run(flow: str, agency: str, source_id: str, measured: bool = False) -> Result:
    return with_left_files(source_id, lambda: _run(flow, agency, source_id, measured))


def _run(flow: str, agency: str, source_id: str, measured: bool) -> Result:
    tally = Tally()
    out_dir = config.source_dir(source_id)
    path = os.path.join(out_dir, f"{source_id}.parquet")
    hold, pin = KeyHold(out_dir, source_id), ing.pin_signature(source_id)
    held = hold.active(pin)
    if held:                              # a key-form fault that waits for a person: no request to IMF
        return _held_pass(hold, held, path, measured)
    record = hold.tags()
    before = blob.row_count(path) if blob.exists(path) else 0
    # A retired key form is a copy (jobs/imf_direct_key_dims.json): the floor below must not count it. With the
    # copy of GFS_SOO in it, half of the rows would be about as much as one complete pull.
    copied = _copied_rows(path, source_id) if before else 0
    if measured:                          # before anything can return: what does an earlier pass still owe?
        mark = OwedMark(out_dir, source_id)
        owes, owed_keys, prior = mark.debt(before - copied)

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
        stage = os.path.join(_stage_dir(source_id), f"{source_id}.stage")
        os.makedirs(os.path.dirname(stage), exist_ok=True)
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
        ing.KEY_REPORT.clear()
        n = ing.pull(flow, agency, source_id, out_path=stage,
                     min_obs=(before - copied) // 2, resume_token=ver)
    except urllib.error.HTTPError as e:
        if e.code in (400, 404):
            # Flow id or agency moved. STRUCTURAL — existing rows are kept and the
            # run says so, rather than serving stale data indefinitely in silence.
            tally.structural_unit(f"{flow} HTTP {e.code}")
            return finalize(tally, before, _max_date(path), source=source_id)
        raise TransientError(f"{flow}: HTTP {e.code}") from e
    except ing.KeyFormRefused as e:
        # Not a retry: the same pull gives the same answer until a person decides. Nothing was
        # written, the stored rows stay, and the next passes do not ask IMF again (_key_hold.py).
        raise DefinitiveError(f"{source_id}: {hold.note(hold.place(pin, str(e), refused=True))}") from e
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
    now, changes = _tags(record, fresh, path, before)            # read BEFORE the merge: it needs the stored keys
    if measured:
        if before:
            try:
                _refuse_moved_dims(flow, source_id, fresh, stage, path)
            except DefinitiveError as e:
                raise DefinitiveError(f"{source_id}: {hold.note(hold.place(pin, str(e), refused=True))}") from e
        n_rows, changed = _measured_merge(path, fresh, mark, prior, owed_keys)
    else:
        n_rows, _ = merge.merge_and_write(path, fresh, mode="merge", whole=True, dedup_keys=DEDUP)
    tbl = blob.read_table(path)
    added = max(0, tbl.num_rows - before)
    if measured and not added and (changed is None or changed):
        tally.revised_unit(flow)          # stored values changed and no row was added: ok, so the CSVs follow
    else:
        tally.added_unit(added, flow)

    # a retired key form is a copy: no cursor, no CSV, not in the count
    cursors, copied, unfolded = _public_cursors(tbl, source_id)

    _carry_dims_sidecar(stage, path)

    # The stage folder is scratch, and all in it is of this run now. The slices and their marker go too: a slice that
    # stays must not count as "finished" for the next pull, which reads the same flow version.
    for p in sorted(_files(_stage_dir(source_id)), key=lambda p: not p.endswith(".slices.json")):
        try:
            os.remove(p)
        except OSError as e:
            print(f"[imf_direct] {source_id}: {os.path.basename(p)} stays in the stage folder ({type(e).__name__})",
                  flush=True)
    try:
        os.rmdir(os.path.dirname(stage))
    except OSError:
        pass

    mx = pc.max(tbl.column("obs_date")).as_py()
    res = finalize(tally, tbl.num_rows - copied, mx, source=source_id, series_cursors=cursors)
    # THE KEY FORM, before any other change to `res`: every later way out of this function carries it, and the token
    # of mark.hand_over still goes at the START of the error.
    res = _with_key_form(res, hold, pin, record, now, changes,
                         _key_form_faults(flow, source_id, cursors, fresh, unfolded, record, changes))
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


def _held_pass(hold: KeyHold, held: dict, path: str, measured: bool) -> Result:
    """The same fault again, without a request to IMF. No row was merged, so no CSV can have gone stale - unless the
    pass that placed the hold died before its CSV step was recorded: then the keys
    are handed over again. A measured source knows its debt from the owed mark; the others hand over every key."""
    text = hold.note(held)
    print(f"[imf_direct] {hold.source}: not pulled: {text}", flush=True)
    if held.get("refused"):
        raise DefinitiveError(f"{hold.source}: {text}")
    if measured:
        mark = OwedMark(os.path.dirname(path), hold.source)
        owes, owed_keys, _ = mark.debt(lambda: blob.row_count(path) if blob.exists(path) else 0)
        if not owes or not blob.exists(path):
            return Result(status="partial", error=text, changed_keys={}, merged_rows=0)
        cursors = _public_cursors(blob.read_table(path, columns=["series_key", "obs_date"]), hold.source)[0]
        changed = cursors if owed_keys is ALL else {k: cursors.get(k) for k in owed_keys}
        return mark.hand_over(Result(status="partial", error=text, changed_keys=changed, merged_rows=0), owed_keys)
    changed: dict = {}
    if not hold.recorded(held) and blob.exists(path):
        changed = _public_cursors(blob.read_table(path, columns=["series_key", "obs_date"]), hold.source)[0]
        print(f"[imf_direct] {hold.source}: the CSV step of the held pass is not recorded - {len(changed):,} key(s) "
              f"handed over again", flush=True)
    return Result(status="partial", error=text, changed_keys=changed, merged_rows=0)


def _copied_rows(path: str, source_id: str) -> int:
    """Stored rows under a retired key form. 0, without a read, for a source that has none."""
    retired = ing.retired_key_dims(source_id)
    if not retired:
        return 0
    n = pc.value_counts(blob.read_table(path, columns=["series_key"]).column("series_key").combine_chunks()).to_pylist()
    _, copies = key_form.split_retired([x["values"] for x in n], ing.pinned_key_dims(source_id), retired)
    return sum(x["counts"] for x in n if x["values"] in copies)


def _public_cursors(tbl, source_id: str) -> tuple:
    """({public key: last date}, rows of the retired keys, retired keys not folded yet)."""
    last: dict = {}
    ks = tbl.column("series_key").to_pylist()
    for k, d in zip(ks, tbl.column("obs_date").to_pylist()):
        if d:
            iso = d.isoformat()
            if k not in last or iso > last[k]:
                last[k] = iso
    retired = ing.retired_key_dims(source_id)
    if not retired:
        return last, 0, []
    public, copies = key_form.split_retired(list(last), ing.pinned_key_dims(source_id), retired)
    return ({k: last[k] for k in public}, sum(1 for k in ks if k in copies),
            key_form.unfolded(last, copies))


def _tags(record, fresh, path: str, before: int) -> tuple:
    """(the tags of this pull or None when they are not complete, {present key: tags} that changed)."""
    rep = ing.KEY_REPORT
    now = None if rep.get("tags_incomplete") else rep.get("tags")
    if now is None:
        print("[imf_direct] methodology tags not compared (no pin, or slices of an earlier run)", flush=True)
        return None, {}
    if not now and not record:
        return now, {}
    pulled = {k.partition("~")[0] for k in pc.unique(fresh.column("series_key")).to_pylist()}
    stored = (set(pc.unique(blob.read_table(path, columns=["series_key"]).column("series_key")).to_pylist())
              if before else set())
    return now, tag_changes(record, now, pulled, stored)


def _key_form_faults(flow: str, source_id: str, stored_keys, fresh, unfolded, record, changes) -> list:
    """What is wrong with this source's KEYS after the merge, in words; [] when nothing is.

    The run of 2026-10-28 wrote 343,507 keys that no catalogue id reaches and said `ok` (R1725).
    Row counts and dates cannot show that. So each run compares the keys it pulled with the keys it
    did not: a stored key that this pull left out, while the pull has the same series under another
    form, is a series whose readers stopped getting data.

    And it compares the excluded attributes with the last accepted pull: the id stays the same when IMF
    changes the methodology of a series, so the run is the only place that can say it."""
    faults = []
    twins = key_form.stale_twins(stored_keys, pc.unique(fresh.column("series_key")).to_pylist(),
                                 ing.pinned_key_dims(source_id, flow))
    if twins:
        old, new = min(twins.items())
        faults.append(f"{len(twins):,} stored key(s) stopped getting data because the same series now "
                      f"arrives under another key form (e.g. {old} -> {new})")
    if unfolded:
        faults.append(f"{len(unfolded):,} stored key(s) of the retired form hold data that their public key has not "
                      f"(e.g. {unfolded[0]}); run tools/fold_imf_key_form.py")
    split = {k: t for k, t in changes.items() if len(t) > 1}
    if split:
        faults.append(f"{len(split):,} key(s) have two or more variants, "
                      f"{sum('' not in t for t in split.values()):,} of them without one that keeps the present id "
                      f"(e.g. {min(split)}: {words(split[min(split)])})")
    one = min((k for k in changes if k not in split), default=None)
    if one is not None:
        faults.append(f"{len(changes) - len(split):,} stored series changed an attribute that is not in the key (e.g. "
                      f"{one}: {words((record or {}).get(one, ['']))} -> {words(changes[one])}); the public id is the "
                      f"same, the meaning of its numbers may not be")
    for f in faults:
        print(f"[imf_direct] KEY FORM FAULT {source_id}: {f}", flush=True)
    return faults


def _excluded_note() -> str:
    """The attributes that this pull left out of the keys: name, count, values. "" when there are none."""
    rep, out = ing.KEY_REPORT, []
    for a, c in (rep.get("excluded") or {}).items():
        vals = sorted((rep.get("excluded_values") or {}).get(a, {}).items(), key=lambda x: (-x[1], x[0]))
        out.append(f"{a} on {c:,} of {rep.get('n_series', 0):,} series ("
                   + ", ".join(f"{v or 'empty'} {n:,}" for v, n in vals[:5])
                   + (f", and {len(vals) - 5:,} more values" if len(vals) > 5 else "") + ")")
    return "excluded attribute " + "; ".join(out) if out else ""


def _with_key_form(res: Result, hold: KeyHold, pin: str, record, now, changes: dict, faults: list) -> Result:
    """The pass's Result with what it saw about the key form: the excluded attributes always, and `partial` with the
    fault first when there is one. The rows and the cursors stand: only the claim `ok` does not. The tags of the
    series that changed are NOT recorded: they wait in the hold until a person accepts them."""
    if now is not None:
        hold.save_tags({**(record or {}), **{k: t for k, t in now.items() if k not in changes}})
    err = "; ".join(x for x in (res.error, _excluded_note()) if x)
    if not faults:
        hold.clear()
        return dataclasses.replace(res, error=err or None)
    text = "; ".join(faults)
    return dataclasses.replace(res, status="partial", error="; ".join(
        x for x in (hold.note(hold.place(pin, text, pending=changes)), err) if x))


def _carry_dims_sidecar(stage: str, path: str) -> bool:
    """Move the key-order sidecar over the staging boundary. The ingester records
    <stage>.dims.json next to the STAGING parquet it was told to write; the publish
    merges rows into the canonical path and deletes the staging parquet, and until
    cycle 11 nothing carried the sidecar — so every _direct source's key order sat
    stranded under a _staging_ name no reader looks at (imf_sdg_direct made it
    visible; DIP/IMTS/PIP/NA_MAIN all had the same strand). Best-effort like the
    write itself: a sidecar problem must never sink a good publish."""
    try:
        # A LOCAL read: the stage is local scratch, also where the store is R2 (jobs/ingest_imf_direct.py writes it so).
        # Through blob, a run on R2 would read the record that an earlier run left there.
        with open(stage + ".dims.json", "rb") as fh:
            blob.write_bytes_atomic(path + ".dims.json", fh.read())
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
