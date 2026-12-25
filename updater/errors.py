"""Failure contract shared by every strategy adapter.

Distinguishing transient from definitive failure is the single most important
correctness rule in the whole system: a timeout / 5xx / dropped connection must
NEVER be recorded as 'no data' or 'done'. That conflation is the exact bug that
silently froze sources before (and that the relay aggregator TransientError fix cured).
"""


import sys

from .error_text import no_request_query


def raise_if_unit_timeout(e: "Exception | None" = None) -> None:
    """The orchestrator's hard limit must end the pass, never read as the failure of one sub-unit. Its alarm fires once,
    so code that catches it runs on without a limit. Call this first in an `except Exception` that goes on with the next
    sub-unit; without `e` it asks only whether the limit fired and was swallowed (by a library's own except)."""
    orch = sys.modules.get("updater.orchestrate")
    if orch is None:
        return
    kind = getattr(orch, "UnitTimeout", None)
    if kind is not None and isinstance(e, kind):
        raise e
    if kind is not None and getattr(orch, "UNIT_TIMEOUT_FIRED", False):
        raise kind("the unit's hard limit fired and was swallowed; the pass stops here") from e


class UpdaterError(Exception):
    """Every text argument passes updater/error_text.no_request_query."""

    def __init__(self, *args):
        super().__init__(*(no_request_query(a) if isinstance(a, str) else a for a in args))


class TransientError(UpdaterError):
    """Timeout / 5xx / 429 / network drop / connection reset.

    Discard any partial in-memory rows, leave the unit's existing published data
    UNTOUCHED, mark the unit `transient_fail`, and retry on the next run with
    backoff. Never treat as no-data or done — coverage stays complete because the
    unit is re-queued.
    """


class DefinitiveError(UpdaterError):
    """Hard 4xx (not 404/429), hard caps (offset ceilings, series caps), BadZip,
    structural no-table, or a write that would shrink/empty good data.

    Keep the max obtainable slice, mark the unit `partial` with a reason, surface
    it to monitoring, and do NOT blind-retry. Distinct from `ok` so partial
    coverage is visible and re-attemptable, never silently frozen.
    """


class StoreFileUnreadable(DefinitiveError):
    """A file of our own store is there and cannot be read (a loss of power, a bad disk). It is not an empty file: a guard
    that compares with the stored rows must refuse, and a person puts the file back."""
