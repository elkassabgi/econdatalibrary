"""A publisher version is done only after the CSV step of the pass that stored it (ons_uk, eia, fed_board, ilostat,
noaa, efw).

WHY. These fetchers replace whole store files and note the publisher's version (stamp, hash, validator) of each part,
so that a later pass skips it. Noted before the CSV step, a pass that died between the two left new values in the store,
an old CSV for the users, and nobody who owed that CSV.

HOW. A replaced part goes into _csv_pending.json beside the store, not into the version file. The pass hands the
orchestrator a receipt (Result.build_receipt). run_once writes that receipt to state.db after its CSV bookings, and not
when the CSV step was lost (orchestrate._csv_step_lost). A later pass reads state.db: receipt there = the versions move
to the version file; not there = the parts are reported again. A state that was never pushed, or that is older, does not
hold the receipt. Too much is reported in doubt, never too little: a CSV made again from the same store is identical.

A PART IS REPORTED AGAIN ONLY FROM A FILE THAT IS THE STORED ONE. The CSV step reads the file on THIS machine. A cloud
runner starts without it, and another machine can hold an older one: that would make an old CSV and settle the debt. Such
a part is taken out of the pending file AND out of the version file, so the fetcher downloads it again.

A PART THAT IS TAKEN OUT IS STILL OWED (`keep_debt`, ilostat). Taken out, it waits for a new file, and the new file brings
its CSVs. When the publisher has no new file (0 rows, or not in its list any more) nothing would ever make them. So its name
goes to "unmade" and stays there until a new file replaces it, or until keep() reports it from the stored file.

The file: {"receipt": id | null, "datasets": {part: [version, info]}, "unmade": {part: info}}. `info` is the fetcher's own
(JSON); "unmade" is there only when it holds something."""
from __future__ import annotations

import json
import os
import sqlite3
import uuid

from ... import blob, config, unrecorded
from ...errors import DefinitiveError, TransientError
from ..base import Result
from ._common import finalize

FILE = "_csv_pending.json"


def not_the_stored_file(path: str) -> str:
    """'' when the CSV step of this machine reads the same bytes as the store, else the reason."""
    if not os.path.exists(path):
        return "its file is not on this machine"
    r2 = blob._r2_routed()
    if r2 is None:
        return ""                                                        # the local file IS the store
    from core.derive_csv import _compare_one                             # noqa: PLC0415
    c = _compare_one(r2.client, r2.bucket, path, config.DATA_ROOT)
    return "" if c["verdict"] == "equal" else f"its file here is not shown to equal the stored one: {c['verdict']}"


def _bring_here(path: str) -> str:
    """Put the stored file at `path` on this machine. '' when it is there and is the stored one, else the reason."""
    why = not_the_stored_file(path)
    if not why:
        return ""
    try:
        got = blob.local_copy(path)
        if got is None:
            return "the store has no file of it"
        if got[1]:
            try:
                os.replace(got[0], path)
            except BaseException:
                blob._remove_quietly(got[0])
                raise
    except Exception as e:                                               # noqa: BLE001
        return f"the stored file could not be read ({type(e).__name__})"
    return not_the_stored_file(path)


class CsvPending:
    """`versions`: the fetcher's {part: version} of finished parts, changed in place; `save_versions` stores it;
    `path_of(part)` is the part's store file. noaa and efw keep no such file and pass none of the three.
    `keep_debt`: forget() keeps the name in `unmade`. Only for a fetcher that calls keep() for a part without a new file."""

    def __init__(self, out_dir: str, source: str, versions: "dict | None" = None, save_versions=None, path_of=None,
                 keep_debt: bool = False):
        self.keep_debt = keep_debt
        self.unmade: dict = {}                 # {part: info}: its CSVs are owed, and no version of it is known
        self.path, self.source = os.path.join(out_dir, FILE), source
        unrecorded.own_mark()                  # this file holds the debt: no second note of it
        self.versions, self.save_versions, self.path_of = versions, save_versions, path_of
        self.parts: dict = {}                  # {part: (version, info)}: stored, CSV step not known to be finished
        self.owed: set = set()                 # those of an earlier pass, not replaced again in this one
        self.receipt = None

    def load(self) -> "CsvPending":
        """A file that cannot be read, or is not of this form, raises: read as "nothing pending" it would drop CSVs."""
        try:
            raw = blob.read_bytes(self.path)
            p = {"receipt": None, "datasets": {}} if raw is None else json.loads(raw.decode("utf-8"))
            self.receipt, self.parts = p["receipt"], {k: (v, i) for k, (v, i) in p["datasets"].items()}
            self.unmade = dict(p.get("unmade") or {})
        except Exception as e:                                           # noqa: BLE001
            raise TransientError(f"{self.source}: {FILE} is not readable ({e!r}); existing data kept. If its content is "
                                 f"damaged, the last rule of docs/runbook/{self.source}.md says what to do") from e
        return self

    def save(self, receipt=None) -> None:
        p = {"receipt": receipt, "datasets": self.parts, **({"unmade": self.unmade} if self.unmade else {})}
        blob.write_bytes_atomic(self.path, json.dumps(p, indent=2, sort_keys=True).encode("utf-8"))
        self.receipt = receipt

    def settled(self) -> bool:
        """True when nothing is pending, or when state.db holds the receipt of the pass that reported all of it. No
        state.db, or one that cannot be read, is "no"."""
        if not self.parts:
            return True
        if not self.receipt or not os.path.exists(config.STATE_DB):
            return False
        try:
            con = sqlite3.connect(f"file:{config.STATE_DB}?mode=ro", uri=True, timeout=5)
            try:
                got = con.execute("SELECT receipt FROM build_receipt WHERE source_id=? AND unit_id='_all'",
                                  (self.source,)).fetchone()
            finally:
                con.close()
        except sqlite3.Error:
            return False
        return bool(got) and got[0] == self.receipt

    def begin(self, settle=None) -> list:
        """First step of a pass. Settles what is finished (settle(parts) notes it; default: into `versions`), then takes
        out what cannot be reported from this machine. Returns the parts taken out: the fetcher must get them again."""
        self.load()
        if self.parts and self.settled():
            (settle or self._note)(self.parts)                           # first: a kill between the two repeats this
            self.parts = {}
            self.save()
        elif self.receipt:
            self.save()                                                  # that receipt must not count at a later pass
        self.owed = set(self.parts)
        gone = {}
        for part in sorted(self.parts) if self.path_of else ():
            why = not_the_stored_file(self.path_of(part))
            if why:
                gone[part] = why
                print(f"[{self.source}] {part}: its CSVs are owed, and {why} - it is downloaded again", flush=True)
        self.forget(gone)
        return sorted(gone)

    def _note(self, parts: dict) -> None:
        self.versions.update({k: v for k, (v, _i) in parts.items()})
        self.save_versions()

    def held(self, part):
        """The version that the store holds. A pending one wins: the version file still names the one before it."""
        return self.parts[part][0] if part in self.parts else (self.versions or {}).get(part)

    def forget(self, parts) -> None:
        """Before a pending part is replaced in place, or when its file is not here: no version is known any more, so it
        is downloaded until that succeeds. The version file first: a kill between the two only repeats this."""
        parts = [k for k in parts if k in self.parts]
        if not parts:
            return
        if self.versions is not None:
            for k in parts:
                self.versions.pop(k, None)
            self.save_versions()
        for k in parts:
            _version, info = self.parts.pop(k)
            if self.keep_debt:
                self.unmade[k] = info
            self.owed.discard(k)
        self.save()

    def keep(self, part, version) -> str:
        """The publisher has no new file for an `unmade` part, so its CSVs come from the stored one. '' when this pass
        reports it (the caller goes through `owed` after this), else the reason why it stays unmade."""
        why = _bring_here(self.path_of(part))
        if not why:
            self.parts[part] = (version, self.unmade.pop(part))
            self.owed.add(part)
            self.save()
        return why

    def replaced(self, part, version, info=None) -> None:
        """The store holds a new file of this part. Call it only after a clean publish."""
        self.parts[part] = (version, info)
        self.unmade.pop(part, None)
        self.owed.discard(part)

    def result(self, tally, total_rows, last_obs, *, series_cursors=None, merged_rows=None) -> Result:
        """finalize() with a new receipt for all that is pending. The caller has reported EVERY pending part.

        A structural break of one part must not take away the report of the others: finalize raises, no CSV would be
        made, and each later pass would raise again. So with something pending the pass is `partial` and carries the
        break as its error; a later pass, with nothing pending, raises it."""
        receipt = f"{self.source}-csv:{uuid.uuid4().hex}" if self.parts else None
        if receipt:
            self.save(receipt)
        try:
            res = finalize(tally, total_rows, last_obs, source=self.source, series_cursors=series_cursors,
                           merged_rows=merged_rows)
        except DefinitiveError as e:
            if not receipt:
                raise
            print(f"[{self.source}] structural break with {len(self.parts):,} stored part(s) to report - partial, so "
                  f"their CSVs are made: {str(e)[:160]}", flush=True)
            res = Result(status="partial", obs=total_rows, last_obs_date=last_obs, new_vintage="date-tail",
                         series_cursors=series_cursors, merged_rows=merged_rows, error=str(e))
        res.build_receipt = receipt
        return res


def csvs_wait(out_dir: str, source: str) -> bool:
    """For current_vintage: True while a pending part has no finished CSV step, so the unit must not be skipped."""
    try:
        p = CsvPending(out_dir, source).load()
        return bool(p.unmade) or not p.settled()
    except TransientError:
        return True                                                      # update() raises it, and the unit says why
