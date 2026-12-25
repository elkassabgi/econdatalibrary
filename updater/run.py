"""CLI runner for the Aqueduct orchestrator + the R2 state round-trip.

  python -m updater.run --dry                      # show what's due, do nothing
  python -m updater.run --source bcrp              # update one source
  python -m updater.run --strategy extend_by_date  # all S2 sources
  python -m updater.run --cadence daily            # everything on the daily cadence
  python -m updater.run --source treasury --force  # force a run regardless of cadence
  python -m updater.run --pull-state               # R2 state.db.zst -> local state.db (+ record ETag)
  python -m updater.run --push-state               # VACUUM INTO + zstd + CAS upload (+ dated backup)

State round-trip (UPDATER_BUILD_PLAN.md §1.2; decision O-8: single file +
VACUUM INTO + zstd, no table split): between CI runs the source of truth for
data/_aqueduct/state.db is R2 at ``_aqueduct/state.db.zst``. ``--pull-state``
records the downloaded object's ETag in ``data/_aqueduct/.state_etag``;
``--push-state`` HEADs the remote object first and ABORTS with exit 2 if that
ETag changed — another writer won, and a blind PUT would silently destroy its
state. The upload itself is conditional on that same ETag (If-Match, or
If-None-Match '*' for the first seed), so a writer that saves while this push
is compressing is refused by R2 at the write, the same way (R1197). This
compare-and-swap is the actual cross-writer guard: the ``leases``
table lives INSIDE state.db, so two writers each holding their own downloaded
copy can never arbitrate through it. The GitHub Actions concurrency group is
the serializer; the CAS here is the backstop that turns a lost race into a
loud red run instead of silent state corruption. Every successful push also
writes a backup under ``_aqueduct/backups/`` at a key of its own, stamped with
the UTC date AND time of day (``state-<YYYYMMDD>T<HHMMSS>Z-<runid>.db.zst``).
Before R1650 the stamp was the date alone, so every desktop push of one UTC day
wrote ``state-<YYYYMMDD>-local.db.zst`` and the later push REPLACED the earlier
push's backup: a writer whose state another push overwrote did NOT always have
its own backup to restore from.
"""
from __future__ import annotations
import argparse
import datetime
import hashlib
import io
import os
import sqlite3
import sys
import uuid

from . import blob as blobmod
from . import config
from . import unrecorded
from .error_text import no_request_query

# R2 object keys for the state round-trip. The state ALWAYS lives in R2
# regardless of AQUEDUCT_BACKEND — these flags exist precisely so a run on any
# machine (CI runner, laptop drain) round-trips the same authoritative copy.
STATE_KEY = "_aqueduct/state.db.zst"
BACKUP_PREFIX = "_aqueduct/backups/"
BACKUP_KEY_FMT = BACKUP_PREFIX + "state-{stamp}-{runid}.db.zst"
# THE STAMP CARRIES THE TIME OF DAY, NOT ONLY THE DATE (ledger R1650). With a date alone every desktop
# push of one UTC day wrote the SAME key, `state-<YYYYMMDD>-local.db.zst`, so the second push replaced
# the first push's backup: on 2026-10-21 a 14:13Z operator push overwrote the 01:55Z local heavy pass's
# restore point. A cloud re-run attempt keeps its GITHUB_RUN_ID, so it would have had the same defect (no
# re-run attempt was seen in 240 runs to 2026-10-21). One format for every writer:
#   new  state-20261021T141300Z-local.db.zst   state-20261021T060512Z-39591300199.db.zst
#   old  state-20261021-local.db.zst           state-20261021-39591300199.db.zst
# WHAT THE LEXICAL ORDER (the retention's order) IS, AND IS NOT:
#   * chronological across days, and among new-form keys (the stamp is fixed-width UTC to the second);
#   * NOT chronological among old-form keys of one day: they tie on the date and break the tie on the
#     runid text, so `-local` sorts last whatever its time (2026-10-18: -39136217439 at 15:16Z,
#     -39161839205 at 22:53Z, then -local at 01:20Z);
#   * an old-form key sorts before every new-form key of its day ('-' < 'T'), even one written later by
#     a writer still on old code (the desktop checkout until it is pulled).
# Seconds are enough: a successful push needs the ETag the previous successful push of this lineage left
# (the conditional PUT below), and VACUUM INTO + zstd-9 take minutes.
BACKUP_STAMP_FMT = "%Y%m%dT%H%M%SZ"
BACKUP_KEEP = 7
ETAG_PATH = os.path.join(config.STATE_DIR, ".state_etag")
# What --push-state tells a later workflow step when the compare-and-swap refuses because another
# writer saved after this machine's pull: `steps.push_state.outputs.refused == 'another_writer'`.
# updater-daily.yml hands it to the daily mail as PUSH_STATE_REFUSED.
REFUSED_OUTPUT = "refused"
REFUSED_ANOTHER_WRITER = "another_writer"


def _zstd():
    """Import zstandard lazily so plain local runs never require it."""
    try:
        import zstandard
    except ImportError:
        print("[state] ERROR: --pull-state/--push-state need the 'zstandard' package "
              "(pip install zstandard).", file=sys.stderr)
        sys.exit(1)
    return zstandard


def _stored_etag() -> str | None:
    if not os.path.exists(ETAG_PATH):
        return None
    with open(ETAG_PATH, encoding="utf-8") as f:
        return f.read().strip() or None


def _record_etag(etag: str) -> None:
    os.makedirs(config.STATE_DIR, exist_ok=True)
    with open(ETAG_PATH, "w", encoding="utf-8") as f:
        f.write(etag)


def _step_output(name: str, value: str) -> None:
    """Give a later step of the same workflow job one value of this step.

    GitHub Actions names a file in GITHUB_OUTPUT; a line `name=value` in it becomes
    `steps.<id>.outputs.<name>`, also when the step then exits non-zero. Outside a workflow
    the variable is not set and this does nothing. It never raises: a note for the daily
    mail must not change what a state step does or how it exits."""
    path = os.environ.get("GITHUB_OUTPUT")
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"{name}={value}\n")
    except OSError as e:
        print(f"[state] could not write the step output {name} ({type(e).__name__})", file=sys.stderr)


def _utcnow() -> datetime.datetime:
    """The clock the backup key reads (one place, so a test can pin it)."""
    return datetime.datetime.now(datetime.timezone.utc)


def backup_key(now: datetime.datetime, runid: str) -> str:
    """The dated backup key for a push at `now` (UTC) by `runid` (GITHUB_RUN_ID, or 'local')."""
    return BACKUP_KEY_FMT.format(stamp=now.astimezone(datetime.timezone.utc).strftime(BACKUP_STAMP_FMT),
                                 runid=runid)


def backups_to_prune(keys: list[str], just_written: str, keep: int = BACKUP_KEEP) -> list[str]:
    """The backup keys retention deletes: all but the `keep` newest, never the one this push wrote.

    Newest = last in lexical order: chronological across days and among new-form keys, with the
    old-form same-day exceptions listed at BACKUP_STAMP_FMT. `just_written` is excluded whatever its
    position, so a clock behind another writer's cannot make a push delete the restore point it has just
    made; then one more than `keep` backups remain."""
    ordered = sorted(k for k in keys if k.startswith(BACKUP_PREFIX))
    return [k for k in ordered[:-keep] if k != just_written]


def _live_pids() -> set[int]:
    """PIDs currently running, or an empty set if we cannot enumerate them."""
    import subprocess
    try:
        if os.name == "nt":
            out = subprocess.run(["tasklist", "/FO", "CSV", "/NH"],
                                 capture_output=True, text=True, encoding="utf-8",
                                 errors="replace", timeout=30).stdout
            return {int(p[1].strip('"')) for p in
                    (ln.split(",") for ln in out.splitlines() if "," in ln)
                    if p[1].strip('"').isdigit()}
        out = subprocess.run(["ps", "-e", "-o", "pid="], capture_output=True,
                             text=True, timeout=30).stdout
        return {int(t) for t in out.split() if t.isdigit()}
    except Exception:                                        # noqa: BLE001
        return set()


def _state_db_holders() -> list[str]:
    """Name the likely holders of state.db: leases whose owner PID is still alive.

    A lease is `orch-<pid>`; one that is past its expiry while its owner still
    runs is a runaway, and a runaway is what blocks the replace (R406).
    """
    lines: list[str] = []
    try:
        con = sqlite3.connect(f"file:{config.STATE_DB}?mode=ro", uri=True, timeout=10)  # plain-open: the updater's state.db, read-only
        rows = list(con.execute("select key, owner, expires_utc from leases"))
        con.close()
    except Exception as e:                                   # noqa: BLE001
        return [f"(could not read leases: {str(e)[:80]})"]
    live = _live_pids()
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    for key, owner, expires in rows:
        pid = None
        if isinstance(owner, str) and owner.startswith("orch-"):
            tail = owner[5:]
            pid = int(tail) if tail.isdigit() else None
        if pid is not None and pid in live:
            state = "EXPIRED but owner ALIVE - RUNAWAY" if (
                expires or "") < now else "held, not yet expired"
            lines.append(f"pid {pid} holds lease {key} (expires {expires}) - {state}")
    if not lines:
        lines.append("no live lease owner found; check for any other process with "
                     "state.db open (orphaned `updater.run`, a reader tool, a shell)")
    return lines


def _cut_over(step: str) -> bool:
    """After T0 the cloud state copy is frozen: pulling it would overwrite the live state, pushing it
    would write the retired copy. Refused here too, for any caller that bypasses main()."""
    from core.cutover import is_cut_over                                      # noqa: PLC0415
    if is_cut_over():
        print(f"[{step}] REFUSED after T0: econ is self-hosted and its state lives only locally", file=sys.stderr)
        return True
    return False


def pull_state() -> int:
    """Download R2 state.db.zst -> data/_aqueduct/state.db; record the ETag."""
    if _cut_over("pull-state"):
        return 2
    zstandard = _zstd()
    r2 = blobmod.R2Blob()
    print(f"[pull-state] GET r2://{r2.bucket}/{STATE_KEY}")
    etag_before = r2.etag(STATE_KEY)
    data = r2.get(STATE_KEY)
    if data is None:
        print(f"[pull-state] ERROR: r2://{r2.bucket}/{STATE_KEY} does not exist. "
              f"Seed it once from the machine holding the authoritative "
              f"{config.STATE_DB} via: python -m updater.run --push-state",
              file=sys.stderr)
        return 1
    # Re-HEAD after the GET: if the ETag moved mid-download we would otherwise
    # record a NEWER etag against OLDER bytes and a later --push-state would
    # pass CAS while silently reverting the other writer's state.
    etag_after = r2.etag(STATE_KEY)
    if etag_before != etag_after or etag_after is None:
        print(f"[pull-state] ERROR: remote object changed during download "
              f"(etag {etag_before} -> {etag_after}); another writer is active. "
              f"Re-run --pull-state.", file=sys.stderr)
        return 1

    os.makedirs(config.STATE_DIR, exist_ok=True)
    # STREAM IT (2026-11-05). This used to decompress() into one bytes object - 15,820,623,872 B on
    # 2026-11-04 next to the 0.95 GB download, on a 16 GB runner. Seven heavy jobs from 11-01 to 11-04
    # lost their runner in this step ("The hosted runner lost communication"); memory is the likely
    # cause, not proven - no log survives from those runners. Decompress straight into the temp file
    # instead, BEFORE the WAL set-aside below, so a bad object fails here and leaves the local
    # state.db where it was.
    #
    # copy_stream does NOT reject a truncated frame the way decompress() did (measured with
    # zstandard 0.25.0, review AR-429 r2: half a frame and frame-minus-1-byte both returned short
    # output with no error). So check the bytes written against the size in the frame header, and
    # refuse a frame with no recorded size: push_state always writes it.
    tmp = f"{config.STATE_DB}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        try:
            want = zstandard.frame_content_size(data)
        except zstandard.ZstdError as e:
            print(f"[pull-state] ERROR: r2://{r2.bucket}/{STATE_KEY} is not a zstd frame: {e}",
                  file=sys.stderr)
            return 1
        if want is None or want < 0:
            print(f"[pull-state] ERROR: r2://{r2.bucket}/{STATE_KEY} has no content size in its "
                  f"frame header, so a short download cannot be detected. Refusing it.",
                  file=sys.stderr)
            return 1
        try:
            with open(tmp, "wb") as f:
                zstandard.ZstdDecompressor().copy_stream(io.BytesIO(data), f)
        except zstandard.ZstdError as e:
            print(f"[pull-state] ERROR: r2://{r2.bucket}/{STATE_KEY} did not decompress: {e}. "
                  f"Local state left as it was.", file=sys.stderr)
            return 1
        raw_len = os.path.getsize(tmp)
        if raw_len != want:
            print(f"[pull-state] ERROR: decompressed {raw_len:,} B but the frame header says "
                  f"{want:,} B - the object is truncated or damaged. Local state left as it was.",
                  file=sys.stderr)
            return 1

        # R407. os.replace swaps the .db but leaves -wal/-shm beside it, so a WAL
        # belonging to the OLD database gets replayed against the freshly downloaded
        # one: `PRAGMA integrity_check` came back "Rowid out of order" and every
        # push-state then died on `VACUUM INTO`. Worse, that WAL can hold local runs
        # that were never pushed, so deleting it blind DESTROYS work. Back the pair
        # up first, then clear them, and say so.
        wal, shm = config.STATE_DB + "-wal", config.STATE_DB + "-shm"
        if os.path.exists(wal):
            stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            keep = os.path.join(config.STATE_DIR, "_superseded")
            os.makedirs(keep, exist_ok=True)
            print(f"[pull-state] WARNING: a write-ahead log is present ({os.path.getsize(wal):,} B). "
                  f"It belongs to the LOCAL database being replaced and may hold runs that were "
                  f"never pushed. Backing the local state up to {keep} before overwriting.",
                  file=sys.stderr)
            for src in (config.STATE_DB, wal, shm):
                if os.path.exists(src):
                    try:
                        os.replace(src, os.path.join(keep, os.path.basename(src) + "." + stamp))
                    except OSError as e:
                        print(f"[pull-state] ERROR: could not set aside {src}: {e}", file=sys.stderr)
                        return 1

        try:
            os.replace(tmp, config.STATE_DB)  # atomic publish of the local copy
        except PermissionError:
            # Windows only: SQLite opens without FILE_SHARE_DELETE, so ANY live
            # connection to state.db makes the replace fail. R406 - two orphaned
            # manual updater.run processes held it for 30 h and every local-heavy
            # launch aborted here, silently skipping all 18 heavy sources. A bare
            # traceback hid that in a 5-minute retry loop, so name the holder.
            print(f"[pull-state] ERROR: cannot replace {config.STATE_DB} - another "
                  f"process holds it open.", file=sys.stderr)
            for line in _state_db_holders():
                print(f"[pull-state]   {line}", file=sys.stderr)
            print("[pull-state] End those processes (an expired lease whose owner is "
                  "still running is a runaway) and re-run --pull-state.",
                  file=sys.stderr)
            return 1
    finally:
        # ONE cleanup for the whole life of tmp (a ~15.8 GB file): every return and every
        # exception above, including an interrupt inside the WAL set-aside, lands here.
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass
    _record_etag(etag_after)
    unrecorded.state_replaced()
    print(f"[pull-state] ok: {len(data):,} B compressed -> {raw_len:,} B at "
          f"{config.STATE_DB} (etag {etag_after})")
    return 0


# Compressed bytes above which the remote state store counts as authoritative and
# is protected from being overwritten by a shrunken local copy (R407). The real
# store is ~10 MB compressed; test fixtures and genuine first seeds are a few KB.
_SUBSTANTIAL_REMOTE = 200_000


def _refuse_another_writer(remote: str | None, stored: str | None) -> int:
    """The compare-and-swap refusal: nothing is written, the recorded ETag stays, exit 2.

    One text for both places that refuse - the compare before the VACUUM and the conditional PUT after
    it (R1197) - so the log and the daily mail read the same whichever of the two caught the race."""
    print("[push-state] ABORT: compare-and-swap failed — another writer won.",
          file=sys.stderr)
    print(f"  remote ETag now : {remote or '<object absent>'}", file=sys.stderr)
    print(f"  ETag we pulled  : {stored or '<never pulled>'}  ({ETAG_PATH})",
          file=sys.stderr)
    print("  The remote state.db changed since --pull-state (or was never pulled "
          "on this machine). NOT overwriting — that would silently destroy the "
          "other writer's state. Re-run the whole job starting from --pull-state.",
          file=sys.stderr)
    # THE REFUSAL ITSELF IS UNCHANGED. This only names it for the daily mail (updater/send_digest.py),
    # which otherwise knows no more than "the push step failed". Named only in the plain case: this
    # machine pulled an object, and a different object is there now, so another writer saved after
    # the pull. A missing remote object, or a machine that never pulled, is refused the same way and
    # is not named.
    if stored and remote:
        _step_output(REFUSED_OUTPUT, REFUSED_ANOTHER_WRITER)
    return 2


def push_state() -> int:
    """VACUUM INTO + zstd-compress state.db, compare-and-swap upload to R2.

    Exit codes: 0 = pushed (+ dated backup); 2 = CAS refusal (another writer
    won — state NOT overwritten); 1 = other error.
    """
    if _cut_over("push-state"):
        return 2
    zstandard = _zstd()
    if not os.path.exists(config.STATE_DB):
        print(f"[push-state] ERROR: {config.STATE_DB} does not exist; nothing to push.",
              file=sys.stderr)
        return 1
    r2 = blobmod.R2Blob()

    # --- Compare-and-swap gate (plan §1.2): never blind last-writer-wins. ---
    # This early compare only saves the VACUUM + zstd when the race is already lost. The SWAP itself is
    # the conditional PUT further down (R1197): a writer that saves between here and that PUT is caught
    # there, by R2, at the moment of the write.
    stored = _stored_etag()
    remote = r2.etag(STATE_KEY)
    if remote != stored:
        # Both-absent (no remote object, no recorded etag) is the ONE allowed
        # mismatch-free seed case and compares equal above. Everything else stops here.
        return _refuse_another_writer(remote, stored)
    if remote is None:
        print(f"[push-state] seeding: r2://{r2.bucket}/{STATE_KEY} does not exist yet; "
              f"this push creates it.")

    # --- R407 SHRINK GUARD. CAS only proves nobody else moved the remote; it does
    # --- NOT prove the local copy is still the state we pulled. If state.db has
    # --- been replaced by an empty database (a lost/moved file makes SQLite mint a
    # --- fresh 4 KB one), CAS passes and this push WIPES the authoritative store.
    # --- Refuse on an implausible local state; --allow-shrink is the escape hatch.
    # The guard's real question is "am I about to destroy something SUBSTANTIAL?",
    # and only the remote can answer it. The first version asked "is the local file
    # small?" instead, which refused every legitimate seed (a fresh machine's
    # state.db has no source_state table at all) and turned the `tests` workflow
    # red. Gate on the size of what would be overwritten: a trivial remote is not
    # worth protecting, a real one is.
    _remote_bytes = r2.size(STATE_KEY) or 0
    if _remote_bytes >= _SUBSTANTIAL_REMOTE and not os.environ.get("AQUEDUCT_ALLOW_SHRINK"):
        local_bytes = os.path.getsize(config.STATE_DB) if os.path.exists(config.STATE_DB) else 0
        try:
            _c = sqlite3.connect(f"file:{config.STATE_DB}?mode=ro", uri=True, timeout=30)  # plain-open: the updater's state.db, read-only
            n_src = _c.execute("SELECT COUNT(*) FROM source_state").fetchone()[0]
            n_run = _c.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
            _c.close()
        except Exception as e:                                   # noqa: BLE001
            print(f"[push-state] REFUSING: cannot read {config.STATE_DB} to sanity-check "
                  f"it before pushing ({type(e).__name__}: {str(e)[:100]}).", file=sys.stderr)
            return 3
        if local_bytes < 1_000_000 or n_src < 50:
            print(f"[push-state] REFUSING to push an implausibly small state: "
                  f"{local_bytes:,} B, {n_src} source_state rows, {n_run} runs. "
                  f"The authoritative remote is not going to be overwritten with this. "
                  f"Restore the real state.db (see {os.path.join(config.STATE_DIR, '_superseded')} "
                  f"and --pull-state) and re-run. Set AQUEDUCT_ALLOW_SHRINK=1 only if you "
                  f"genuinely intend to shrink the state store.", file=sys.stderr)
            return 3
        print(f"[push-state] sanity ok: local {local_bytes:,} B / {n_src} sources / "
              f"{n_run} runs")

    # --- VACUUM INTO a temp copy: compact + a consistent snapshot even if some ---
    # --- other local process still holds the db open.                          ---
    tmp_db = os.path.join(config.STATE_DIR,
                          f"state.vacuum.{os.getpid()}.{uuid.uuid4().hex[:8]}.db")
    try:
        con = sqlite3.connect(config.STATE_DB)  # plain-open: the updater's state.db
        try:
            con.execute("VACUUM INTO ?", (tmp_db,))
        finally:
            con.close()
        # STREAM IT (2026-11-05). This used to f.read() the whole vacuumed copy (15,820,623,872 B on
        # 2026-11-04) and compress it as one bytes object: ~16 GB resident on a 16 GB runner. Only the
        # compressed bytes (~0.95 GB) are held now. size= writes the content size into the frame
        # header, as one-shot compress() did, so readers that call decompress() still work.
        raw_len = os.path.getsize(tmp_db)
        out = io.BytesIO()
        with open(tmp_db, "rb") as f:
            # Level 9: the db compresses once per run but transfers twice
            # (state + backup) — worth the extra CPU for the smaller round-trip.
            zstandard.ZstdCompressor(level=9).copy_stream(f, out, size=raw_len)
        comp = out.getvalue()
        del out
    finally:
        if os.path.exists(tmp_db):
            try:
                os.remove(tmp_db)
            except OSError:
                pass

    print(f"[push-state] {raw_len:,} B vacuumed -> {len(comp):,} B zstd")

    # THE SWAP (R1197). Conditional on the ETag compared above: If-Match it while an object existed,
    # If-None-Match '*' for the seed. The compare above ran minutes ago (VACUUM INTO + zstd-9 take ~5 min
    # on CI and ~7.5 min on the workstation); a plain PUT here silently overwrote any writer that saved in
    # between. R2 evaluates the condition atomically with the write, so a lost race is refused here
    # exactly like the compare above: nothing written, no backup, the recorded ETag left as it was.
    #
    # `ours` is the ETag R2 gives these exact bytes: the MD5 of the body, for a single-part PUT (the same
    # fact r2_util.r2_holds_csv relies on). It tells OUR object from another writer's in the two places a
    # HEAD has to be read after the PUT.
    ours = hashlib.md5(comp).hexdigest()
    if remote is None:
        new_etag = r2.put_if(STATE_KEY, comp, if_none_match=True)
    else:
        new_etag = r2.put_if(STATE_KEY, comp, if_match=remote)
    if new_etag is None:
        try:
            now = r2.etag(STATE_KEY)
        except Exception as e:                                   # noqa: BLE001 - the refusal must stand
            print(f"[push-state] (could not re-read the remote ETag: {type(e).__name__})", file=sys.stderr)
            now = None
        if now != ours:
            print("[push-state] the conditional PUT was refused (412): the remote state changed while "
                  "this push was compressing.", file=sys.stderr)
            return _refuse_another_writer(now, stored)
        # botocore re-sends a PUT after a read timeout or a reset connection, also when the first attempt
        # had committed; the re-send then carries the old condition and R2 answers 412 over OUR object.
        # The remote holds exactly these bytes, so this push succeeded - say so, and finish it.
        print("[push-state] the conditional PUT answered 412, but the remote holds exactly the bytes this "
              "push sent (an earlier attempt of the same PUT landed): pushed.", file=sys.stderr)
        new_etag = now
    if not new_etag:  # a PUT response without an ETag: fall back to asking, as before
        new_etag = r2.etag(STATE_KEY)
        if new_etag is not None and new_etag != ours:
            # Someone saved between our PUT and this HEAD; recording THEIR ETag as ours would let the
            # next push in this job pass the compare and overwrite them.
            print(f"[push-state] ERROR: the PUT response had no ETag and the remote now holds another "
                  f"object (etag {new_etag}, ours {ours}); not recording it. Re-run from --pull-state.",
                  file=sys.stderr)
            return 1
    if new_etag is None:  # cannot happen after a successful PUT; stay loud anyway
        print("[push-state] ERROR: uploaded object has no ETag on re-HEAD.",
              file=sys.stderr)
        return 1
    _record_etag(new_etag)  # a second push in the same job must pass its own CAS

    # A NEW KEY PER PUSH (R1650): the stamp carries the time of day, so a second push on the same UTC
    # day writes its own backup beside the first instead of replacing it.
    written = backup_key(_utcnow(), os.environ.get("GITHUB_RUN_ID", "local"))
    r2.put_atomic(written, comp)
    print(f"[push-state] ok: r2://{r2.bucket}/{STATE_KEY} (etag {new_etag}) "
          f"+ backup {written}")

    try:
        unrecorded.state_saved(r2)
    except Exception as e:                                       # noqa: BLE001 - a note too many only makes CSVs again
        print(f"[push-state] the notes of paid passes could not be removed ({type(e).__name__})", file=sys.stderr)

    # RETENTION (cost plan 2026-08-18): nothing ever deleted the backups and
    # 275 had accumulated. Newest 7 has covered every restore this store has
    # ever needed. Measured 2026-10-21 on real listings: 7 keys spanned about
    # 1.5 to 2 days (about 4 cloud pushes and 1 desktop push per day). Since
    # R1650 an extra same-day desktop push keeps its own key instead of
    # replacing one, so the span can shrink a little more on such days.
    # Prune failures never fail the push — the push itself already succeeded.
    try:
        listed = r2.list_keys(BACKUP_PREFIX)
        prune = backups_to_prune(listed, written)
        for old in prune:
            r2.delete(old)
        if prune:
            kept = len(set(listed) | {written}) - len(set(prune))
            print(f"[push-state] backup retention: pruned {len(prune)} old "
                  f"backup(s), kept {kept}")
    except Exception as e:  # noqa: BLE001
        print(f"[push-state] backup retention skipped ({type(e).__name__}: "
              f"{str(e)[:80]}) — push itself succeeded", file=sys.stderr)
    return 0


def _selfhost_preflight(a) -> bool:
    """After T0 (the machine-wide CUTOVER flag, core/cutover.py) the updater runs self-hosted only
    (docs/ECON_SELF_HOSTING_PLAN.md, change 4). Returns True when it does; before T0, False and nothing
    changes. Refuses (SystemExit, exit 2) rather than guessing:
      * --pull-state: it would overwrite the live local state.db with the frozen T0 copy in R2 - and it is
        a READ, so the R2 write guard would not stop it;
      * --push-state: there is no cloud state to push to any more;
      * any backend but 'selfhost' (series CSVs must land in the blob store the origin serves);
      * a state dir, or a store root, other than the fixed machine-wide ones - so a run from any of the
        worktrees can never become a second writer next to the real one.
    The run itself then holds the single-writer lock (core.catalog_path.writer_lock) throughout."""
    from core.cutover import is_cut_over                                      # noqa: PLC0415
    if not is_cut_over():
        return False
    from core.catalog_path import LIVE_STATE_DIR, LIVE_STORE_ROOT             # noqa: PLC0415

    def refuse(why: str):
        print(f"[run] REFUSED after T0 (econ is self-hosted): {why}", file=sys.stderr)
        sys.exit(2)

    if a.pull_state:
        refuse("--pull-state would overwrite the live state.db with the frozen T0 copy in R2")
    if a.push_state:
        refuse("--push-state: the state lives only at " + LIVE_STATE_DIR + "; there is no cloud copy to push")
    backend = os.environ.get("AQUEDUCT_BACKEND", "local").strip().lower()
    if backend != "selfhost":
        refuse(f"AQUEDUCT_BACKEND is {backend!r}; set AQUEDUCT_BACKEND=selfhost")
    # EVERY place the updater reads or writes, against the one canonical value (review R1176: checking
    # two of them let AQUEDUCT_DATA_ROOT / ECONDL_CATALOG / ECONDL_DATA / AQUEDUCT_REGISTRY point a run
    # elsewhere, and econdl's defaults follow the CODE's location, not ECONDL_ROOT).
    from core.catalog_path import BUILD_PATH                                  # noqa: PLC0415
    code_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    data = os.path.join(LIVE_STORE_ROOT, "data", "clean_full")
    places = [
        ("the code's own checkout", code_root, LIVE_STORE_ROOT),
        ("config.ROOT (ECONDL_ROOT)", config.ROOT, LIVE_STORE_ROOT),
        ("config.STATE_DIR (AQUEDUCT_STATE_DIR)", config.STATE_DIR, LIVE_STATE_DIR),
        ("config.DATA_ROOT (AQUEDUCT_DATA_ROOT)", config.DATA_ROOT, data),
        ("config.REGISTRY (AQUEDUCT_REGISTRY)", config.REGISTRY, os.path.join(LIVE_STORE_ROOT, "updater", "registry.yaml")),
        ("ECONDL_CATALOG", os.environ.get("ECONDL_CATALOG") or BUILD_PATH, BUILD_PATH),
        ("ECONDL_DATA", os.environ.get("ECONDL_DATA") or data, data),
    ]
    # What econdl ITSELF resolves (AR-153): its defaults follow the location of the econdl that is imported,
    # so a pip-installed copy ahead of the checkout's would name its own data folder. Imported the way the
    # run imports it - core.derive_csv puts this checkout's clients/python first on sys.path.
    import core.derive_csv  # noqa: F401, PLC0415
    from econdl import _catalog as econdl_catalog, _resolve as econdl_resolve  # noqa: PLC0415
    try:
        econdl_db = econdl_catalog.default_db()
    except RuntimeError as e:                 # econdl's own refusal (an $ECONDL_CATALOG override): listed, not raised
        econdl_db = f"<refused by econdl: {e}>"
    places += [
        (f"econdl's catalogue ({econdl_catalog.__file__} default_db())", econdl_db, BUILD_PATH),
        (f"econdl's data root ({econdl_resolve.__file__} default_data_root())", econdl_resolve.default_data_root(),
         data),
    ]
    same = lambda x, y: os.path.normcase(os.path.abspath(x)) == os.path.normcase(os.path.abspath(y))  # noqa: E731
    wrong = [f"{name} is {actual}, must be {want}" for name, actual, want in places if not same(actual, want)]
    if wrong:
        refuse("; ".join(wrong) + f" - run the updater from {LIVE_STORE_ROOT} with no path overrides")
    return True


def _count_catalogue(pass_id: str) -> None:
    """logs/catalogue_count.last.json: how many series the live catalogue holds, for the daily mail (T0 plan (i)8, W5: the mail
    itself never counts it). Called at the end of a desktop pass, inside its writer lock. A failure is said, never fatal."""
    import datetime as dt                                                   # noqa: PLC0415
    import json                                                             # noqa: PLC0415
    from core import catalog_path                                           # noqa: PLC0415
    path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "logs", "catalogue_count.last.json")
    try:
        con = catalog_path.connect()                                        # read-only
        try:
            n = con.execute("SELECT COUNT(*) FROM series").fetchone()[0]
        finally:
            con.close()
        with open(path + ".tmp", "w", encoding="ascii") as fh:
            json.dump({"utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "series": n,
                       "pass": pass_id}, fh)
        os.replace(path + ".tmp", path)
        print(f"[run] the catalogue holds {n:,} series")
    except Exception as e:                                                  # noqa: BLE001
        print(f"[run] WARNING: the series of the catalogue were not counted ({type(e).__name__}: {e})")


def paused_in_scope(entries, sources, strategies, cadences, live_only: bool, allowed=()) -> dict:
    """{source_id: reason} of the registry `paused:` sources that this command would run and `allowed` does not name.
    A schedule names none (live: false, off the matrix, off tools/_list_local_sources.py); a start by hand can:
    --source (the daily dispatch's `source` input too) overrides `live`, and without AQUEDUCT_LIVE_ONLY a run with
    no --source takes every entry. The same filters as orchestrate.run_once."""
    return {e["source_id"]: str(e["paused"]) for e in entries or [] if "paused" in e
            and (e["source_id"] in sources if sources else not live_only)
            and (not strategies or e.get("strategy") in strategies)
            and (not cadences or e.get("cadence") in cadences)
            and e["source_id"] not in (allowed or ())}


def main():
    """The updater. After T0 each run for a desktop pass keeps its own line with its exit code (updater/pass_runs.py): the
    launcher's record holds the last process of a pass only."""
    from . import pass_runs                                                 # noqa: PLC0415
    line = pass_runs.Run()
    try:
        _main(line)
    except BaseException as e:
        line.end(pass_runs.exit_code(e) if isinstance(e, SystemExit) else 1)
        raise
    line.end(0)


def _main(line):
    ap = argparse.ArgumentParser(description="Aqueduct continuous-update runner")
    ap.add_argument("--source", action="append", help="limit to source_id (repeatable)")
    ap.add_argument("--strategy", action="append", help="limit to strategy (repeatable)")
    ap.add_argument("--cadence", action="append", help="limit to cadence (repeatable)")
    ap.add_argument("--force", action="store_true", help="ignore cadence + change-detection")
    ap.add_argument("--dry", "--dry-run", dest="dry", action="store_true",
                    help="report what's due, make no changes")
    ap.add_argument("--scheduled", action="store_true",
                    help="this is the scheduled desktop pass (run_local_heavy.ps1 without -Only): "
                         "registry desktop_lane: skip sources are skipped and announced; "
                         "desktop_lane: last sources are ordered last")
    ap.add_argument("--desktop-pass", choices=("small", "second", "big"),
                    help="this is a pass of the self-hosted computer after T0 (updater/pass_plan.py): its own order, due "
                         "rule and record; refused before T0")
    ap.add_argument("--pass-day", metavar="YYYY-MM-DD", help="with --desktop-pass: the local date the pass started for")
    ap.add_argument("--allow-paused", action="append", metavar="SOURCE_ID",
                    help="run this registry paused: source all the same (repeatable; read its entry first)")
    ap.add_argument("--pull-state", action="store_true",
                    help="download R2 _aqueduct/state.db.zst to local state.db, "
                         "record its ETag, then exit")
    ap.add_argument("--push-state", action="store_true",
                    help="VACUUM+zstd local state.db, compare-and-swap upload to R2 "
                         "plus dated backup, then exit (exit 2 = another writer won)")
    a = ap.parse_args()

    # STAMP THE STACK. Dev and CI are not on the same major pandas: this workstation runs 2.3.3
    # and the runner resolves `pandas>=2.2` (uncapped, deliberately — see requirements-updater.txt)
    # to pandas-3.0.5-cp311. That is not academic. pandas 3.0 parses datetimes to non-nanosecond
    # resolution by default, which is why SEC's "15-NOV-0006" survived coercion on the runner,
    # produced a timestamp[us] column, and made sec_edgar fail every run it ever had while the
    # same input returned NaT on the laptop the fetcher was written on.
    #
    # That difference at least RAISED. The dangerous ones are quiet — dtype defaults, NA handling,
    # pandas 3.0's str-by-default — and would read as data rather than as a failure. One line in
    # every log makes a behaviour change attributable to the stack instead of to the publisher.
    try:
        import pandas as _pd
        import pyarrow as _pa
        print(f"[run] python {sys.version.split()[0]}  pandas {_pd.__version__}  "
              f"pyarrow {_pa.__version__}", flush=True)
    except Exception:                                              # noqa: BLE001
        pass          # a version banner must never be the reason a run does not start

    from core import cutover                                                # noqa: PLC0415
    if a.desktop_pass and not a.dry and cutover.is_cut_over():
        line.begin(a.desktop_pass, a.pass_day)              # before the preflight, so a refused start has its line too
    selfhosted = _selfhost_preflight(a)

    if a.pull_state and a.push_state:
        ap.error("--pull-state and --push-state are separate steps; pass one at a time")
    if a.pull_state:
        sys.exit(pull_state())
    if a.push_state:
        sys.exit(push_state())

    if a.desktop_pass and not selfhosted:
        # it drops the leases of other updaters, which is safe only while the writer lock of after T0 keeps them out
        ap.error("--desktop-pass is for the self-hosted computer after T0")
    if a.pass_day and not a.desktop_pass:
        ap.error("--pass-day needs --desktop-pass")

    # Imported here, not at module top: the state steps must work (and fail
    # loudly on their own terms) without loading the full strategy stack.
    from . import orchestrate

    # A PAUSED SOURCE ASKS ITS PUBLISHER NOTHING, by hand either (a --dry run probes it too): refused before any
    # request, all or nothing, so a list with one paused id does not run in part. The override NAMES the source.
    from . import registry                                                  # noqa: PLC0415
    live_only = os.environ.get("AQUEDUCT_LIVE_ONLY", "").strip() in ("1", "true", "yes")
    held = paused_in_scope(registry.load().get("sources"), a.source, a.strategy, a.cadence, live_only, a.allow_paused)
    if held:
        print(f"[run] REFUSED, nothing ran: {len(held)} paused source(s) in this command:", file=sys.stderr)
        for sid, why in sorted(held.items()):
            print(f"[run]   {sid}: {why}", file=sys.stderr)
        print("[run] Leave them out (--source with the others, or AQUEDUCT_LIVE_ONLY=1), or name each one with "
              "--allow-paused <source_id>.", file=sys.stderr, flush=True)
        sys.exit(2)

    if selfhosted:
        # waited for, up to an hour: another writer (the statcan lane, the swap, a tool) holds it for minutes, and a
        # pass that stops at once has asked no publisher (T0 plan B36, review round 4, M1)
        from core.catalog_path import waiting_writer_lock                   # noqa: PLC0415
        with waiting_writer_lock():
            try:
                res = orchestrate.run_once(sources=a.source, strategies=a.strategy, cadences=a.cadence,
                                           force=a.force, dry=a.dry, scheduled=a.scheduled,
                                           desktop_pass=a.desktop_pass, pass_day=a.pass_day)
                if not a.dry:       # a credit line still owed: after all sources, and no fault here can end the run
                    try:
                        from .strategies.fetchers.cepii_baci import write_owed_texts    # noqa: PLC0415
                        write_owed_texts()
                    except Exception as e:                                              # noqa: BLE001
                        why = no_request_query(f"{type(e).__name__}: {e}")
                        print(f"[run] cepii_baci texts: not tried - {why}", flush=True)
            finally:
                if a.desktop_pass:
                    _count_catalogue(f"{a.desktop_pass} {a.pass_day or ''}".strip())
    else:
        res = orchestrate.run_once(sources=a.source, strategies=a.strategy, cadences=a.cadence,
                                   force=a.force, dry=a.dry, scheduled=a.scheduled)
    print(f"\n=== {len(res)} unit(s) processed ===")
    for k, s in res:
        print(f"  {s:16} {k}")


if __name__ == "__main__":
    main()
