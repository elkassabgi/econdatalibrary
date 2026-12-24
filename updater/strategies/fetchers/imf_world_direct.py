"""IMF World Revenue Longitudinal Database — DIRECT from api.imf.org (flow WORLD, agency IMF.FAD).

Thin wrapper: the registry resolves fetchers/<source_id>.py, so each IMF dataset
needs its own module. All behaviour lives in _imf_direct.py — see that file for why
these are NEW source ids rather than replacements for the relay-era imf_world.
"""
from . import _imf_direct as _base

FLOW, AGENCY, SOURCE = "WORLD", "IMF.FAD", "imf_world_direct"


def current_vintage(unit):
    return _base.vintage(FLOW, SOURCE)


def update(unit, us):
    return _base.run(FLOW, AGENCY, SOURCE)
