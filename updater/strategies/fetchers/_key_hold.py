"""Two small files beside an imf_*_direct store: which methodology tag each series had, and "do not pull again yet".

THE TAGS (`_key_tags.json`). An attribute without a slot in the pinned key is left out of the key. That keeps the
public id, but it could hide a real change: when IMF puts METHODOLOGY="GFSM14" on a series that had none, the same id
goes on with numbers of another methodology. So each clean pull records which present keys carry which tag, and the
next pull is compared with that record. {present key: [tag, ...]}; "" is the variant without a tag; a key that only
has the variant without a tag is not listed.

THE HOLD (`_key_form_hold.json`). A key-form fault does not go away by a retry: the same pull gives the same answer
until a person decides. But `partial` never moves last_success_utc, so after the cadence ends the source is due at
EVERY pass (strategies/base.Strategy.is_due), and each of them would pull the whole flow from IMF again (4.9 GB for
GFS_SOO). So a pass that finds such a fault writes a hold. While it stands, a pass says the fault again and sends no
request. The hold ends when a person accepts it (tools/key_form_hold.py), when the pin changes, when the fold tool
has run, or after HOLD_DAYS. A hold that cannot be saved is printed; the only harm is one more pull.

Both are written through blob, because they belong to the store and a CI runner keeps no files.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3

from ... import blob, config
from ...errors import DefinitiveError, TransientError
from ._owed_mark import LOST_NOTES

HOLD, TAGS = "_key_form_hold.json", "_key_tags.json"
HOLD_DAYS = 30                 # CHOSEN: a year has at most about 12 such pulls, and a change at IMF is seen within a month


def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


class KeyHold:
    def __init__(self, out_dir: str, source: str):
        self.source = source
        self.hold_path, self.tags_path = os.path.join(out_dir, HOLD), os.path.join(out_dir, TAGS)

    def _load(self, path: str):
        """The file's object, or None when it is absent. Unreadable or damaged is an error, never "absent": this
        runs before the pull, so an error costs no request."""
        try:
            raw = blob.read_bytes(path)
        except Exception as e:                                   # noqa: BLE001
            raise TransientError(f"{self.source}: {os.path.basename(path)} unreadable: {e!r}") from e
        if raw is None:
            return None
        try:
            m = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            m = None
        if not isinstance(m, dict):
            raise DefinitiveError(f"{self.source}: {os.path.basename(path)} is damaged; existing data kept, nothing "
                                  f"pulled. RECOVERY (a person): write {{}} to it through blob. For the hold that means "
                                  f"no hold; for the tags it means that the next pull reports every tag again.")
        return m

    def _save(self, path: str, m: dict) -> bool:
        try:
            blob.write_bytes_atomic(path, json.dumps(m, sort_keys=True).encode("utf-8"))
            return True
        except Exception as e:                                   # noqa: BLE001
            print(f"[{self.source}] {os.path.basename(path)} NOT saved ({e!r})", flush=True)
            return False

    # ---- the tags --------------------------------------------------------------------------------------------
    def tags(self) -> "dict | None":
        """{present key: [tag, ...]} of the last accepted pull; None when no pull was recorded."""
        m = self._load(self.tags_path)
        return None if m is None else dict(m.get("tags") or {})

    def save_tags(self, tags: dict) -> bool:
        return self._save(self.tags_path, {"source": self.source, "utc": _now().isoformat(timespec="seconds"),
                                           "tags": {k: v for k, v in tags.items() if v != [""]}})

    # ---- the hold --------------------------------------------------------------------------------------------
    def hold(self) -> dict:
        return self._load(self.hold_path) or {}

    def active(self, pin: str) -> "dict | None":
        """The hold that stops this pass, or None."""
        m = self.hold()
        if not m or m.get("pin") != pin:
            return None
        try:
            until = dt.datetime.fromisoformat(m["until"])
        except (KeyError, TypeError, ValueError):
            return None
        return m if _now() < until else None

    def place(self, pin: str, text: str, *, refused: bool = False, pending: "dict | None" = None) -> str:
        """Save the hold and return its time, which the pass must put in its error (see recorded)."""
        now = _now()
        utc = now.isoformat(timespec="seconds")
        self._save(self.hold_path, {
            "source": self.source, "pin": pin, "refused": refused, "text": text, "pending_tags": pending or {},
            "utc": utc, "until": (now + dt.timedelta(days=HOLD_DAYS)).isoformat(timespec="seconds")})
        return utc

    def recorded(self, m: dict) -> bool:
        """Did the orchestrator record the pass that placed this hold, AFTER its CSV step? The error of such a pass
        carries the hold's time. False (also when the state cannot be read) means: hand every key over again. A
        pass that died between the merge and its CSV step would else leave old CSV files until the hold ends."""
        if not os.path.exists(config.STATE_DB):
            return True                                          # not run under the orchestrator, which creates it first
        try:
            con = sqlite3.connect(f"file:{config.STATE_DB}?mode=ro", uri=True, timeout=5)
            try:
                errs = [e or "" for (e,) in con.execute("SELECT last_error FROM unit_state WHERE source_id=?",
                                                        (self.source,))]
            finally:
                con.close()
        except sqlite3.Error:
            return False
        return bool(errs) and all(m["utc"] in e and not any(n in e for n in LOST_NOTES) for e in errs)

    def clear(self) -> bool:
        return True if not self.hold() else self._save(self.hold_path, {})

    def accept(self) -> dict:
        """A person accepts the fault: the new tags become the record, then the hold goes. In this order: a stop
        between the two leaves the hold, and a second accept does the same work again."""
        m = self.hold()
        if not m:
            return {}
        if m.get("pending_tags"):
            if not self.save_tags({**(self.tags() or {}), **m["pending_tags"]}):
                raise TransientError(f"{self.source}: the tags could not be saved - the hold stays")
        if not self.clear():
            raise TransientError(f"{self.source}: the hold could not be cleared")
        return m


def tag_changes(record: "dict | None", now: dict, pulled, stored) -> dict:
    """{present key: its tags in this pull} for the series whose set of tags is not the recorded one.

    `now` is the pull's tags, `pulled` all present keys it carried, `stored` the present keys in the store before the
    merge. A series that is new in the store has no earlier meaning, so its tag is no change - unless it comes in two
    or more variants. Without a record (the first pull of this code) only those variants are reported."""
    out = {}
    for k in {*now, *(record or {})}:
        if k not in now and k not in pulled:
            continue                                             # withdrawn, or without data: the record stays
        t = now.get(k, [""])
        if record is None:
            if len(t) > 1:
                out[k] = t
        elif t != record.get(k, [""]) and (k in stored or k in record or len(t) > 1):
            out[k] = t
    return out


def words(tags) -> str:
    return " and ".join(t or "no tag" for t in tags)
