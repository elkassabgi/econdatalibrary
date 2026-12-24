"""WHO SDG health indicators — from WHO's OWN Global Health Observatory API (ghoapi.azureedge.net).

Migrated off the relay mirror 2026-08-02: the relay aggregator is banned (CLAUDE.md §0, ledger R251)
and every source now comes from its publisher. Behaviour lives in _who_base.py, including the
key grammar and the proof that it reconstructs our published ids exactly.

EMPTY AT WHO ON 2026-12-23: six indicators that we publish are in WHO's list and have 0 rows. Our rows stay.
SDGODA is ended (_ended_tables.py): SDGODA01 follows it in current US$, which is another measure.
The other five are NOT proved withdrawn: SDGAIRBOD (empty since 2026-08-02 or before; WHO loaded new air pollution
data on 2026-11-30), SDGCODCOMPLETENESS, SDGCONFLICT, SDGSHP, SDG_SH_DTH_RNCOM (they had rows on 2026-11-20).
Each pass names them and is partial. ASK WHO'S API AGAIN ON 2027-01-06, and decide then. No other WHO code has the
same measure, so none of them may be mapped to a new code.
"""
from . import _who_base as _base

SOURCE, PREFIX = "who_sdg", "WHO_SDG"


def current_vintage(unit):
    return _base.current_vintage(unit, SOURCE)


def update(unit, since):
    return _base.run(SOURCE, PREFIX)
