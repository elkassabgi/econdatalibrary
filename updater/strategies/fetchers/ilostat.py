"""S1 bulk fetcher — ILOSTAT indicators (rplumber.ilo.org, no key).

ILO publishes 1,947 indicators, one parquet each, plus a table-of-contents CSV describing
every one of them.

THE VINTAGE IS PUBLISHER-SUPPLIED. The TOC carries a `last.update`
timestamp per indicator (e.g. '27/05/2026 10:13:03') and it is populated for 1,947 of 1,947
rows. That beats every HTTP-validator scheme in this tree: it is ILO's own statement of when
each dataset changed, so there is nothing to infer and nothing that can flap. It sidesteps the
defect class that bit fed_board (Last-Modified regenerated per request) and bis (ETags flapping
across replicas) — there is no header to be wrong about.

THE STAMP ALONE IS NOT ENOUGH (measured 2026-12-24). ILO changes tables without moving last.update:
LAC_XEES_CUR_NB_A kept its stamp of 15/05/2026 and had 1,634 rows on 2026-08-07, 1,014 on 2026-11-03 and
924 on 2026-12-24. So the version of an indicator is the stamp AND the TOC's n.records (_version); a move of
either one fetches it again. A sidecar entry from before that date holds the stamp only: it is checked once,
ILO's count against the rows of our file. A value that changes at an equal count and an equal stamp stays
invisible.
A FILE WITH ANOTHER NUMBER OF ROWS THAN ILO'S LIST is asked for ONE more time in a later pass, at least 20 hours after the
first question (ASK_AFTER_H): the list can be new while the file that ILO serves is still the old one, and two passes can run
on one day. Until then its entry carries `rows=<our rows>@<time of the question>` (ASK_AGAIN). The same number again is
accepted. The entry then keeps our rows, ILO's number and the day, e.g. '... n=924 accepted=900@2026-12-26' (ACCEPTED), and
every full pass says how many such tables there are (notes.ACCEPTED_COUNT_NOTE, in the health report). The acceptance ends,
and the table is asked for again, when ILO's stamp or number moves or when our file has another number of rows. A table that
leaves the list keeps its stamp only, so its rows are compared again when it comes back.

THE TOC MUST BE RE-DOWNLOADED, NOT READ FROM CACHE. `ig.read_toc()` uses the file on disk when
one exists and only downloads if it is missing. On a schedule that is a staleness bomb of the
exact stats_nz shape (R159): the gate would compare every indicator against a frozen snapshot
of last.update and conclude, forever, that nothing had changed. So `ig.download_toc()` is
called first, explicitly, every run.

COST. One TOC download per run, then a fetch ONLY for indicators whose last.update or n.records moved.
Steady state is therefore one small CSV. The FIRST run is different and deliberately so: the
sidecar starts empty, so every indicator reads as changed and the wall-clock budget defers most
of them to later runs. That is honest — the alternative, seeding the sidecar from the current
TOC because 1,947 parquets happen to already be on disk, would ASSERT those files match ILO's
current last.update without ever checking, which is how a source ends up frozen and green.

PARSING AND WRITING ARE REUSED from jobs.ingest_ilostat (`process_one` -> build_table ->
parquet), so the fetcher and the first-pass ingest cannot drift. `process_one` writes locally
with pq.write_table and ig.OUT is the same directory as config.source_dir, so the bytes are
already at their store path and blob.publish_file streams them to R2 (only blob knows about
R2 — R36).

HONEST-STATUS: TOC unreachable -> TransientError (partial, retried, data kept). A per-indicator
failure -> transient_unit for that indicator only, so one bad download cannot stop the other
1,946. An indicator that returns ZERO rows while the TOC says it has records -> structural_unit
with its last.update NOT recorded, so it resurfaces on a later pass; an indicator the TOC itself
declares empty (n.records = 0) is NOT an error and is counted as unchanged.

A FILE THAT IS NOT USABLE NEVER REPLACES A GOOD ONE (2026-12-24). process_one judges the new file before the replace
(updater/whole_file_guard.py): no value column, rows without one number, no rows where we hold some, a cut download, or
fewer rows than both ILO's list and our file = FileRefused, the old file stays and the pass is partial with the reason.
A file with fewer rows than ILO's list states, but not fewer than ours, is published, makes the pass partial, and is
asked for one more time (above).

ROTATION (AR-328). The walk resumes just after the bookmark (`_rotation.json`, saved per indicator
before its work), so a budget-capped pass extends coverage instead of re-walking the alphabetical
head. See _resume_order.

A STAMP IS DONE ONLY AFTER THE CSV STEP (_csv_pending.py, 2026-12-23), and a published indicator is written to the
pending file at once. So a pass that is killed, or that lost its CSV step, leaves the list of the indicators whose CSVs
nobody made. A cloud runner starts without the store's files, so a later pass downloads exactly those first and leaves
the bookmark where it is; on a machine that has the stored file the indicator is only reported. One that the budget
does not reach then has no stamp any more and comes round with the rotation. The stamp of an indicator that the TOC
declares empty still waits for the end of update(): there is no CSV behind it.
"""
from __future__ import annotations
import bisect
import datetime as dt
import hashlib
import json
import os

from ... import config, blob, whole_file_guard
from ...errors import DefinitiveError, TransientError
from ...notes import ACCEPTED_COUNT_NOTE
from ...whole_file_guard import FileRefused
from ..base import Result
from ._common import CURSOR_CAP, Deadline, Tally, load_rotation, merge_cursors, rotate_after, save_rotation
from ._csv_pending import CsvPending, csvs_wait
from jobs import ingest_ilostat as ig     # TOC + the production downloader/parser

SOURCE = "ilostat"
SIDECAR = "_toc_vintages.json"
BUDGET_MIN = 25


def _rid(ds) -> str:
    return ds.get("id") or ""


def _observed_newest(changed: dict, today: "dt.date | None" = None) -> "str | None":
    """The newest observation this pass published that is not in the future: the max over the
    per-indicator max dates in `changed` that are <= today, or None.

    WHY (2026-11-16): health's newest_obs for ilostat came ONLY from the series cursors, because
    update() passed `since` (the stored value, never set) to finalize as last_obs. merge_cursors
    stops at CURSOR_CAP (50,000) and ILO holds ~15,800 series per indicator, so each pass recorded
    cursors for its first ~3 indicators and the reading froze: newest_obs = 2026-08-01 on five
    passes 10-20..11-16 while those passes published 508-673 indicators each, and the gate read
    RED-DATA at 107 days. ILO's own UNE_DEAP_SEX_AGE_RT_M then held 2026M10.

    An indicator whose max is a projection (> today) says nothing about how recent the observed
    data is, so it is left out rather than clipped. The orchestrator keeps last_obs_date from
    regressing (orchestrate.py, "last_obs_date must never regress"), so a pass that published only
    older indicators cannot lower it. The cap is not raised (bounded by design)."""
    today_iso = (today or dt.date.today()).isoformat()
    vals = [str(v)[:10] for v in changed.values() if v and str(v)[:10] <= today_iso]
    return max(vals) if vals else None


def _resume_order(rows, after: str) -> list:
    """The TOC rows in id order, starting just after `after` (the last indicator the previous pass
    STARTED) and wrapping round.

    WHY (AR-328, R190/R313). The sidecar skips an indicator only while its last.update stamp is
    unchanged, and ILO re-stamps most of the list between weekly passes. A walk that always began
    at the alphabetical top therefore re-fetched the same head every pass: across all 11 passes
    from 2026-07-30 to 2026-10-14 the first deferred id sat at positions 675-1298 of ~1,960, and
    every indicator after that point was never fetched by any pass. The sidecar persisted fine; the
    head simply never stopped changing.

    A bookmark that is no longer in the TOC (ILO renames indicators, R1137) resumes at the next id
    in order. rotate_after's own fallback, "start at the top", is exactly the defect here.
    """
    order = sorted(rows, key=_rid)
    if after and not any(_rid(r) == after for r in order):
        i = bisect.bisect_right([_rid(r) for r in order], after)
        return order[i:] + order[:i]
    return rotate_after(order, after, key=_rid)


def _toc(fresh: bool):
    """TOC rows. fresh=True forces a re-download — see the module docstring."""
    if fresh:
        try:
            ig.download_toc()
        except Exception:                                    # noqa: BLE001
            pass                                             # fall back to whatever is cached
    try:
        return ig.read_toc() or []
    except Exception:                                        # noqa: BLE001
        return []


def _faults(refused, short) -> str:
    """The first words of the note, or "". They also keep a pass with a fault from reading as a clean deferral."""
    def few(items):
        return "; ".join(items[:5]) + (f"; and {len(items) - 5} more" if len(items) > 5 else "")
    out = [few(refused)] if refused else []
    if short:
        out.append(f"SHORT FILES: {len(short)} indicator(s) with fewer rows than ILO's list states, asked for one more time: "
                   + few(short))
    return ". ".join(out)


def _expected(ds) -> int:
    try:
        return int(float(ds.get("n.records") or 0))
    except (ValueError, TypeError):
        return 0


ASK_AGAIN = " rows="        # in a noted version: the file had this many rows and not ILO's n.records
ACCEPTED = " accepted="     # the same, and the publisher gave the same number a second time: <rows>@<day>


ASK_AFTER_H = 20            # not 24: a daily pass that starts a little earlier still counts
_TIME = "%Y-%m-%dT%H:%MZ"


def _now():
    return dt.datetime.now(dt.timezone.utc)


def _asked(held, version) -> "tuple | None":
    """(rows, time of the next question) when this version waits for its second question, else None. An entry without a time
    is from before 2026-12-25: it is asked now."""
    head, mark, rest = str(held or "").partition(ASK_AGAIN)
    rows, _at, asked = rest.partition("@")
    if not mark or head != version or not rows.isdigit():
        return None
    try:
        first = dt.datetime.strptime(asked, _TIME).replace(tzinfo=dt.timezone.utc)
    except ValueError:
        return int(rows), None
    return int(rows), first + dt.timedelta(hours=ASK_AFTER_H)            # a clock that went back is before it: too early


def _accepted(held, version) -> "tuple | None":
    """(rows, day) when this version of the indicator was accepted with another number of rows than ILO's, else None."""
    head, mark, rest = str(held or "").partition(ACCEPTED)
    rows, _at, day = rest.partition("@")
    return (int(rows), day) if mark and head == version and rows.isdigit() else None


def _accepted_note(sidecar, parts, listed) -> str:
    """The standing line on accepted tables that ILO still lists, and on those that wait for their second question, or "":
    the number of tables first, then a few names."""
    entries = {**sidecar, **{iid: v for iid, (v, _info) in parts.items()}}               # a pending version is the newer one
    got, waits = [], []
    for iid, v in sorted(entries.items()):
        version = str(v).partition(ASK_AGAIN)[0]
        if iid in listed and _asked(v, version):
            rows, after = _asked(v, version)
            waits.append(f"{iid} ({rows} rows, ILO states {version.rpartition(' n=')[2]}, asked again "
                         + (f"after {after.strftime(_TIME)})" if after else "in the next pass)"))
        version = str(v).partition(ACCEPTED)[0]
        if iid in listed and _accepted(v, version):
            rows, day = _accepted(v, version)
            got.append(f"{iid} ({rows} rows, ILO states {version.rpartition(' n=')[2]}, accepted {day})")
    lines = [f"{len(names)} table(s) with another number of rows than ILO's list, {what}: " + ", ".join(names[:3])
             + (f" and {len(names) - 3} more in {SIDECAR}" if len(names) > 3 else "")
             for names, what in ((got, "asked for twice"), (waits, "asked for once")) if names]
    return f"{ACCEPTED_COUNT_NOTE} {' - '.join(lines)}" if lines else ""


def _ask_again(out_dir) -> bool:
    """Is there an indicator whose file did not have the rows of ILO's list and that was not asked for again yet, or one
    whose file no longer has the rows that were accepted?"""
    waiting = {iid: v for iid, (v, _info) in CsvPending(out_dir, SOURCE).load().parts.items()}     # newer than the sidecar
    for iid, v in {**_load(out_dir), **waiting}.items():
        kept = _accepted(v, str(v).partition(ACCEPTED)[0])
        if ASK_AGAIN in str(v) or kept and blob.row_count(os.path.join(out_dir, f"{iid}.parquet")) != kept[0]:
            return True
    return False


def _version(ds) -> str:
    """ILO's last.update and n.records of one TOC row, e.g. '15/05/2026 09:00:00 n=924'. The stamp alone when the TOC
    gives no usable count; '' without a stamp (such an indicator is always fetched)."""
    stamp = ds.get("last.update") or ""
    try:
        return f"{stamp} n={int(float(ds['n.records']))}" if stamp else ""
    except (KeyError, ValueError, TypeError, OverflowError):
        return stamp


def current_vintage(unit):
    """Hash of every indicator's id + ILO's own last.update stamp + ILO's row count (_version).

    Moves when ILO republishes ANY indicator, changes its row count or adds one. One CSV download.
    """
    if csvs_wait(config.source_dir(SOURCE), SOURCE):
        return None                                          # replaced files still wait for their CSVs
    if _ask_again(config.source_dir(SOURCE)):
        return None                                          # once for each such indicator, see the module text
    rows = _toc(fresh=True)
    if not rows:
        return None
    h = hashlib.sha256()
    for ds in sorted(rows, key=lambda r: r.get("id") or ""):
        h.update(f"{ds.get('id')}={_version(ds)};".encode())
    return f"ilostat:{len(rows)}:{h.hexdigest()[:16]}"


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


SPLIT_MAP = "_split_map.json"


def _fetch_split_map(out_dir) -> None:
    """Put the store's _split_map.json on THIS machine before the CSV phase (review R1131). The
    resolver reads it from the local store directory for every `ilostat:<stem>#<part>` id (1,470 of
    the 3,305 catalogued ids); on a runner only the files this pass wrote are local, so every part
    id raised ResolveError. Read through blob (R2 under the r2 backend) and written with a plain
    write - write_bytes_atomic would PUT it back. Absent everywhere: said loudly."""
    path = os.path.join(out_dir, SPLIT_MAP)
    raw = blob.read_bytes(path)
    if raw is None:
        print(f"[ilostat] {SPLIT_MAP} is absent from the store - every '#part' id will fail to "
              f"resolve in the CSV phase (upload the desktop tool's map, R1131)", flush=True)
        return
    try:
        with open(path, "wb") as fh:
            fh.write(raw)
    except OSError as e:
        print(f"[ilostat] could not write {path} locally ({e}) - '#part' ids will not resolve",
              flush=True)


def _owe_from_store(pending, iid, version, tally, reason) -> None:
    """The CSVs of an owed indicator without a new file at ILO are made from the file in our store. No row and no CSV is
    taken away. When that file cannot be read here, the debt stays and the pass is partial and names it."""
    why = pending.keep(iid, version)
    print(f"[ilostat] {iid}: {reason}, and its CSVs are owed - "
          + (f"the debt stays: {why}" if why else "they are made from the stored file, which stays"), flush=True)
    if why:
        tally.transient_unit(f"{iid}: {reason}, its CSVs are owed and {why}")


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)

    rows = _toc(fresh=True)
    if not rows:
        raise TransientError("ilostat: TOC unreachable and no cached copy")
    _fetch_split_map(out_dir)

    sidecar = _load(out_dir)
    pending = CsvPending(out_dir, SOURCE, sidecar, lambda: _save(out_dir, sidecar),
                         lambda iid: os.path.join(out_dir, f"{iid}.parquet"), keep_debt=True)
    again = set(pending.begin())                             # their CSVs are owed, and the files are not here
    # An indicator that ILO took out of its list cannot be asked for again; its mark would keep the probe open for ever.
    listed = {ds.get("id") for ds in rows}
    for iid, v in list(sidecar.items()):
        if iid not in listed and (ASK_AGAIN in str(v) or ACCEPTED in str(v)):
            sidecar[iid] = v.partition(" n=")[0]         # the stamp alone: if it comes back, our rows are compared again
    tally = Tally()
    published = 0
    unchanged = 0
    deferred = 0
    counted = 0                 # stamp-only sidecar entries whose stored rows equal ILO's count
    other_count: list = []      # downloaded now, and the rows are not the number in ILO's list
    now_empty: list = []        # ILO's list says 0 rows, and we hold a file
    cursors: dict = {}          # per-series freshness for health (newest obs, discontinued series)
    # THE CSV PHASE'S CHANGED SET, at the catalogue's grain (review R1131): {indicator stem: max
    # date}. process_one REWRITES the whole <stem>.parquet, so every catalogued id of that stem -
    # 'ilostat:<stem>', each 'ilostat:<stem>#<part>', and the legacy 'ilostat:<flow>:<c1>:<geo>'
    # ids a '<flow>_A' stem holds - may have changed. The series cursors above could never map:
    # they are store keys, capped at CURSOR_CAP (50,000), and every pass read "csv coherence
    # unmet: 50000 changed series_keys have no catalog mapping". Complete: <= ~1,961 stems.
    changed: dict = {}
    refused: list = []          # the reason of each file that was not written
    short: list = []            # written, with fewer rows than ILO's list states: asked for one more time
    whole_file_guard.begin()
    dl = Deadline(minutes=BUDGET_MIN)

    # First: after the list below the budget can be spent in every pass, and these would never get their turn.
    for iid in sorted(pending.unmade.keys() - listed):
        if dl.spent():
            deferred += 1
            tally.deferred_unit(iid)
            continue
        _owe_from_store(pending, iid, "", tally, "ILO's list does not have it any more")

    for ds in sorted(_resume_order(rows, load_rotation(out_dir)), key=lambda r: _rid(r) not in again):
        iid = ds.get("id")
        if not iid:
            continue
        stamp, version = ds.get("last.update") or "", _version(ds)
        stored = os.path.join(out_dir, f"{iid}.parquet")
        held = pending.held(iid)
        kept = _accepted(held, version)
        if version and blob.exists(stored) and (blob.row_count(stored) == kept[0] if kept else held == version):
            unchanged += 1
            continue

        asked = _asked(held, version)
        if asked and asked[1] and _now() < asked[1] and blob.exists(stored) and blob.row_count(stored) == asked[0]:
            unchanged += 1                                   # too early for the second question
            if asked[0] < _expected(ds):
                short.append(f"{iid} ({asked[0]:,} of {_expected(ds):,}, asked again after {asked[1].strftime(_TIME)})")
            continue

        if dl.spent():
            deferred += 1
            tally.deferred_unit(iid)                         # deferral, not a verdict (R303)
            continue

        # AN ENTRY FROM BEFORE THE COUNT WAS KEPT holds the stamp only. There is no earlier count of ILO to compare
        # with, so our own rows stand in for it, once. Equal: the entry gets the count and nothing is downloaded.
        # Not equal, or a footer that cannot be read (0): the indicator is downloaded below. It is after the budget
        # check because each one reads a footer from the store.
        if stamp and held == stamp and blob.exists(stored) and 0 < _expected(ds) == blob.row_count(stored):
            if iid in pending.parts:
                pending.parts[iid] = (version, pending.parts[iid][1])
            else:
                sidecar[iid] = version
            unchanged += 1
            counted += 1
            continue

        # BOOKMARK, once per indicator, AFTER the deferral branch (a deferred id is never the bookmark)
        # and BEFORE the work (R273, the ecb / insee_melodi / abs placement). Saved after the work, an
        # indicator that never completes - the process dies in it, or publish_file raises out of
        # update() - would leave the bookmark just before it, and every later pass would start on it
        # and die there (review AR-329). Saved before, the next pass starts after it; the indicator
        # keeps no sidecar stamp and is worked again when the rotation comes round. An `again` indicator is out of
        # its turn and moves no bookmark; it left the pending file above, so one that never completes is not first
        # a second time.
        if iid not in again:
            save_rotation(out_dir, iid)
        owed = pending.parts.get(iid)
        pending.forget([iid])                                # process_one writes over the file in place
        try:
            _id, n_rows, _nser, _exp, status, _mn, _mx, _b, _s = ig.process_one(ds)
        except FileRefused as e:
            refused.append(str(e))                           # no stamp: it is asked again
            print(f"[ilostat] {iid}: {e}", flush=True)
            if owed:                                         # the old file stays, and its CSVs are still owed
                pending.replaced(iid, *owed)
                pending.owed.add(iid)
                pending.save()
            continue
        except Exception:                                    # noqa: BLE001
            tally.transient_unit(iid)
            continue

        if not n_rows:
            if _expected(ds) > 0:
                # ILO says this indicator HAS records and we parsed none — a real break.
                # The version is NOT recorded, so it resurfaces next run.
                tally.structural_unit(f"{iid}: {_expected(ds)} records expected, parsed 0")
            else:
                unchanged += 1        # the TOC itself declares it empty; not an error
                if blob.exists(stored):
                    now_empty.append(iid)                    # the file stays: nothing is deleted without a decision
                if iid in pending.unmade:
                    # Its last file never got its CSVs, and no new file will bring them. The version is not noted here:
                    # a later pass notes it when the CSV step has ended.
                    _owe_from_store(pending, iid, version, tally, "ILO's list says 0 rows")
                elif version:
                    sidecar[iid] = version
            continue

        blob.publish_file(stored)
        changed[iid] = str(_mx) if _mx else None
        # Bounded accumulation: ILOSTAT holds ~30.8M store series across 1,947 indicators, and
        # every cursor costs one SQLite lookup plus one state.db row. They feed health's
        # freshness reading only; the CSV phase reads `changed` (above).
        merge_cursors(cursors, stored)
        published += n_rows
        tally.added_unit(n_rows, iid)
        # Another number of rows than in ILO's list: asked for one more time (ASK_AGAIN). The same number again is accepted
        # (ACCEPTED): a table of which the parser drops a row would otherwise be downloaded in every pass.
        first = False
        if version != stamp and n_rows != _expected(ds):
            other_count.append(f"{iid} {n_rows}/{_expected(ds)}")
            early = bool(asked and asked[0] == n_rows and asked[1] and _now() < asked[1])     # our file had changed
            first = not asked or asked[0] != n_rows or early
            version = held if early else version + (f"{ASK_AGAIN}{n_rows}@{_now().strftime(_TIME)}" if first else
                                                    f"{ACCEPTED}{n_rows}@{_now().date().isoformat()}")
        pending.replaced(iid, version, changed[iid])         # ONLY after publishing
        pending.save()                                       # now, or a kill loses what this pass must report
        if status == "short" and first:
            short.append(f"{iid} ({n_rows:,} of {_exp:,})")

    if pending.unmade:
        print(f"[ilostat] {len(pending.unmade)} indicator(s) still wait for a new file, and their CSVs are owed until "
              f"then: {', '.join(sorted(pending.unmade))}", flush=True)
    for iid in sorted(pending.owed):
        changed[iid] = pending.parts[iid][1]
        merge_cursors(cursors, os.path.join(out_dir, f"{iid}.parquet"))
        tally.revised_unit(iid)
    if unchanged:
        print(f"[ilostat] {unchanged}/{len(rows)} indicator(s) unchanged — skipped", flush=True)
    if counted:
        print(f"[ilostat] {counted} indicator(s) had a stamp without a row count; their stored rows equal ILO's "
              f"n.records", flush=True)
    if other_count:
        print(f"[ilostat] {len(other_count)} downloaded indicator(s) hold another number of rows than ILO's "
              f"n.records (rows/n.records): {other_count[:20]}. Asked for one more time, then accepted", flush=True)
    if now_empty:
        print(f"[ilostat] {len(now_empty)} indicator(s) have 0 rows in ILO's list and a file in our store, which "
              f"stays: {now_empty[:20]}", flush=True)
    if len(cursors) >= CURSOR_CAP:
        print(f"[ilostat] cursor set hit the {CURSOR_CAP:,} cap — freshness cursors only; the "
              f"CSV phase reads the {len(changed):,} changed indicator(s)", flush=True)
    if deferred:
        print(f"[ilostat] budget {BUDGET_MIN} min spent — {deferred} indicator(s) deferred "
              f"to a later pass", flush=True)
    whole_file_guard.totals(SOURCE)
    faults = _faults(refused, short)
    _save(out_dir, sidecar)
    if published == 0:
        published = sum(blob.row_count(os.path.join(out_dir, f))
                        for f in blob.list_parquets(out_dir))
    # With indicators to report, a structural break of another one gives `partial` WITH the changed set (review R1131).
    try:
        res = pending.result(tally, published, _observed_newest(changed) or since or None, series_cursors=cursors or None)
    except DefinitiveError as e:
        if not faults:
            raise
        raise DefinitiveError(f"{faults}. {e}") from e
    if faults:
        res.status = "partial"
        res.error = faults + (f". {res.error}" if res.error else "")
    note = _accepted_note(sidecar, pending.parts, listed)
    if note:
        res.error = f"{res.error}; {note}" if res.error else note
    res.changed_keys = changed
    return res
