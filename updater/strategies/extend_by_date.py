"""S2 — extend_by_date.

For API sources that accept a server-side date filter. Change-detection is cheap
("always fetch the small tail"), and the per-source fetcher pulls only
observations newer than the stored last_obs_date, merging them into the existing
series. This is the strategy that fixes the skip-if-series-exists freeze: existing
series get EXTENDED with new dates rather than skipped.
"""
from __future__ import annotations

from . import register
from .base import Strategy, Unit, Result, checks_releases
from .fetchers import get as get_fetcher


@register("extend_by_date")
class ExtendByDate(Strategy):
    def detect_change(self, unit: Unit, unit_state: dict | None) -> str | None:
        # Date-tail sources are cheap to poll; always attempt the tail. The fetcher
        # itself returns no_change (0 new rows) when upstream hasn't moved.
        return "date-tail"

    def release_check(self, unit: Unit, unit_state: dict | None, now=None) -> tuple:
        return self._release_check(get_fetcher(unit.source_id), unit, unit_state, now)

    def run(self, unit: Unit, since: str | None) -> Result:
        f = get_fetcher(unit.source_id)
        if not checks_releases(f):
            return f.update(unit, since)
        # The release is read BEFORE the pull: one that lands during the pull must still read as new next time. A question
        # that fails costs the stamp, not the pass.
        try:
            self._cur = f.current_vintage(unit)
        except Exception as e:  # noqa: BLE001
            print(f"[{unit.source_id}] the question for the release failed ({type(e).__name__}); nothing is stamped", flush=True)
            self._cur = None
        return self._carry_probe(f.update(unit, since), f)
