"""Which items of a source were asked in WHOLE, when, and at which date of the publisher (2026-12-24).

A loader that asks only the newest periods never gets a correction of an old value. So an item is asked in whole when the
publisher's own date of it moved (`mark`), and at a fixed rhythm (`days`) for a publisher that gives no date.
The record stands next to the data. A record that cannot be read is never replaced by an empty one: `fault` says so, no item
is due, and the caller books it as a failure of the pass."""
from __future__ import annotations

import datetime as dt
import json
import os

from ... import blob

FILE = "_whole_asked.json"               # {item: {"utc": time of the request, "mark": the publisher's date or null}}


class WholeRecord:
    def __init__(self, out_dir: str, days: float):
        self.path, self.days, self.fault, self.items = os.path.join(out_dir, FILE), days, None, {}
        try:
            raw = blob.read_bytes(self.path)
            got = json.loads(raw.decode("utf-8")) if raw is not None else {}
            if not isinstance(got, dict) or not all(isinstance(v, dict) for v in got.values()):
                raise ValueError("not a list of items")
            self.items = got
        except Exception as e:                                       # noqa: BLE001
            self.fault = f"{FILE} not readable ({type(e).__name__}): nothing asked in whole"

    def due(self, item: str, mark: str | None = None) -> bool:
        """Never asked in whole, asked `days` ago or more, or the publisher's date is another one now."""
        if self.fault:
            return False
        have = self.items.get(item) or {}
        try:
            age = dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(have["utc"].replace("Z", "+00:00"))
        except (KeyError, ValueError, AttributeError, TypeError):
            return True
        if not dt.timedelta(hours=-1) <= age < dt.timedelta(days=self.days):
            return True
        return mark is not None and mark != have.get("mark")

    def take(self, items, n: int, retry_days: float = 7) -> set:
        """The `n` items to ask in whole in this pass: those that are due, the ones that were not tried for the longest
        time first. The try is written BEFORE the requests, and book() takes it away. An item that never comes whole gets
        its next turn after `retry_days`, so it does not keep its place; the caller names it at each turn."""
        def tried(i):
            return str((self.items.get(i) or {}).get("tried") or "")
        at = dt.datetime.now(dt.timezone.utc)
        now, old = (t.strftime("%Y-%m-%dT%H:%M:%SZ") for t in (at, at - dt.timedelta(days=retry_days)))
        got = sorted((i for i in items if self.due(i) and not old < tried(i) <= now), key=tried)[:n]
        if got:
            for i in got:
                self.items[i] = {**(self.items.get(i) or {}), "tried": now}
            self._save()
        return set(got)

    def book(self, items, mark: str | None = None, **more) -> None:
        """Only after the merge of the whole answer. `items`: names."""
        if self.fault or not items:
            return
        now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for i in items:
            self.items[i] = {"utc": now, "mark": mark, **more}
        self._save()

    def _save(self) -> None:
        blob.write_bytes_atomic(self.path, json.dumps(self.items, sort_keys=True, indent=0).encode("utf-8"))
