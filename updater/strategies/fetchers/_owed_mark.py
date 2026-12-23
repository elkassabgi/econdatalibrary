"""The owed mark of a fetcher that reports only the keys its merge CHANGED (Result.changed_keys).

WHY. A fetcher that reports every key on every pass repairs a lost CSV step by itself: the next pass reports the key
again. A merge-measured report does not: the store already holds the new value, so the next merge finds no change and
the key is never reported again (ledger R1882, R1892). So the changed keys need a durable home from the merge until
the orchestrator has recorded the pass. That home is one JSON file beside the store, written THROUGH BLOB, because
the debt belongs to the store (imf_imts_direct and _unctad keep the same kind of mark; theirs does not name the
keys, so it hands every key over. This one names them).

FORMS (key `form`):
  {}         nothing is owed.
  "merging"  written BEFORE the merge publishes, by a save that must succeed. The changed keys are not known yet, so
             a pass that finds it owes EVERY stored key.
  "owed"     after the merge: `keys` are the changed keys (None = every key).
  "handed"   a Result carries the keys; its error starts with `token`. Settled only when a later pass finds the token
             in unit_state.last_error, which the orchestrator writes after its CSV step, without a note that says
             that the step was abandoned or crashed. Otherwise the same keys are handed over again.
Too much is handed over in doubt, never too little: a CSV derived again from the same store is identical.

AN ABSENT MARK beside a store (the first pass of this code) is settled by evidence too. The code before it reported
EVERY key, and what its CSV step did not reach went to csv_retry_queue, which is durable. So nothing is owed if the
unit's last recorded pass is `ok`, its CSV step was not abandoned, and the store still holds exactly the rows that
pass recorded. In every other case (a `no_change` pass may have merged a revision that nothing derived) every key is
owed once. STATED RESIDUAL: a pass killed after it merged ONLY revisions leaves the row count equal, and is not seen.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import secrets
import sqlite3

from ... import blob, config
from ...errors import DefinitiveError, TransientError

MERGING, OWED, HANDED = "merging", "owed", "handed"
# orchestrate's own words for a CSV step that did not do its work (tests/test_owed_mark.py pins them to that file).
LOST_NOTES = ("csv phase exceeded its", "csv_derive crashed")
ALL = None                                       # "every stored key"
# Above this many keys the mark says "every key" instead of naming them. imf_pip_direct stores 3,126,127 series behind
# 8,876 catalogued tables (docs/runbook/imf_pip_direct.md): naming them would write a file of more than 100 MB twice a
# pass, and at table grain every key costs about the same derive. CHOSEN, not measured; it can only over-report.
MAX_NAMED = 500_000


def _utc() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _lost(err) -> bool:
    return any(n in (err or "") for n in LOST_NOTES)


class OwedMark:
    def __init__(self, out_dir: str, source: str, filename: str = "_owed_keys.json"):
        self.path, self.source, self.filename = os.path.join(out_dir, filename), source, filename

    # ---- the file ------------------------------------------------------------------------------------------
    def load(self):
        """The mark, {} for nothing owed, None when absent. A read that raises is a TransientError and content that
        is not a mark is a DefinitiveError: neither may read as "nothing owed"."""
        try:
            raw = blob.read_bytes(self.path)
        except Exception as e:                                   # noqa: BLE001
            raise TransientError(f"{self.source}: owed mark {self.filename} unreadable: {e!r}") from e
        if raw is None:
            return None
        try:
            m = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            m = None
        if m == {}:
            return m
        keys = m.get("keys") if isinstance(m, dict) else 0
        ok = (isinstance(m, dict) and m.get("source") == self.source and m.get("form") in (MERGING, OWED, HANDED)
              and (keys is None or (isinstance(keys, list) and all(isinstance(k, str) for k in keys)))
              and (m["form"] != HANDED or (isinstance(m.get("token"), str) and m["token"])))
        if not ok:
            raise DefinitiveError(
                f"{self.source}: owed mark {self.filename} is present but is not a mark; existing data kept. RECOVERY "
                f'(operator): overwrite it through blob with {{"source": "{self.source}", "form": "owed", "keys": '
                f'null}} - the next pass that merges then hands every stored key to the CSV step. An explicit {{}} '
                f"would drop the keys it owes.")
        return m

    def save(self, form: "str | None", keys=ALL, token: "str | None" = None) -> bool:
        if keys is not ALL and len(keys) > MAX_NAMED:
            keys = ALL
        m = {} if form is None else {"source": self.source, "form": form, "utc": _utc(),
                                     "keys": None if keys is ALL else sorted(keys)}
        if token:
            m["token"] = token
        return self.restore(m)

    def restore(self, m: dict) -> bool:
        try:
            blob.write_bytes_atomic(self.path, json.dumps(m, sort_keys=True).encode("utf-8"))
            return True
        except Exception as e:                                   # noqa: BLE001
            print(f"[{self.source}] owed mark NOT saved ({e!r})", flush=True)
            return False

    # ---- what an earlier pass owes -------------------------------------------------------------------------
    def _unit_row(self):
        """(status, obs_count, last_error) of the unit, None when there is no row, or the string why it cannot be
        told. No state.db at all means that the update runs outside the orchestrator, which creates it first."""
        if not os.path.exists(config.STATE_DB):
            return "no state.db"
        try:
            con = sqlite3.connect(f"file:{config.STATE_DB}?mode=ro", uri=True, timeout=5)
            try:
                rows = con.execute("SELECT status, obs_count, last_error FROM unit_state WHERE source_id=?",
                                   (self.source,)).fetchall()
            finally:
                con.close()
        except Exception as e:                                   # noqa: BLE001
            return f"state not readable ({type(e).__name__})"
        return rows[0] if len(rows) == 1 else (None if not rows else f"{len(rows)} units")

    def debt(self, store_rows):
        """(owes, keys, mark): what earlier passes still owe, and the mark to restore if this pass publishes nothing.
        `store_rows`: the rows the store holds, or a function that counts them (asked only when no mark exists).
        `keys` is a set of store keys or ALL. A debt found to be settled is written down at once."""
        m = self.load()
        row = self._unit_row()
        if m is None:
            store_rows = store_rows() if callable(store_rows) else store_rows
            if not store_rows:
                return False, set(), {}
            if isinstance(row, tuple) and row[0] == "ok" and row[1] == store_rows and not _lost(row[2]):
                print(f"[{self.source}] no owed mark: the last recorded pass is ok over the same {store_rows:,} rows, "
                      f"and it reported every key - nothing is owed", flush=True)
                self.save(None)
                return False, set(), {}
            why = row if isinstance(row, str) else ("no unit row" if row is None else f"status {row[0]}, "
                                                    f"{row[1]} rows recorded, {store_rows} stored")
            print(f"[{self.source}] no owed mark beside a store ({why}) - every stored key is handed over once",
                  flush=True)
            return True, ALL, {"source": self.source, "form": OWED, "utc": _utc(), "keys": None}
        if not m:
            return False, set(), {}
        if m["form"] == HANDED:
            if row == "no state.db":
                how = "not run under the orchestrator: the hand-over went to its caller"
            elif isinstance(row, tuple) and m["token"] in (row[2] or "") and not _lost(row[2]):
                how = "recorded by the orchestrator after its CSV step"
            else:
                how = None
            if how:
                print(f"[{self.source}] owed mark settled ({how})", flush=True)
                self.save(None)
                return False, set(), {}
        keys = ALL if m["form"] == MERGING or m.get("keys") is None else set(m["keys"])
        print(f"[{self.source}] owed mark '{m['form']}' of {m.get('utc')} is not settled - "
              f"{'every stored' if keys is ALL else f'{len(keys):,}'} key(s) handed over again", flush=True)
        return True, keys, m

    def hand_over(self, res, keys):
        """The mark's last form: `res` carries `keys`; the token goes at the START of its error."""
        token = f"hand-over {_utc()}-{secrets.token_hex(6)}"
        self.save(HANDED, keys, token)                           # a failed save leaves "owed": handed over again
        res.error = f"{token}: {res.error or ''}"
        return res
