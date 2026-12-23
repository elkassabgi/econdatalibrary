"""Did a publisher (or our own ingester) change the FORM of a source's keys?

THE FAULT (ledger R1725). A key gets one more slot, or a slot gets a value. The store then holds each
series twice: the old key, which the catalogue names and nobody writes any more, and the new key, which
gets every new row and which no catalogue id reaches. Row counts grow, the run is green, and each user
gets the old data. Dates and row counts cannot show it; only a comparison of the KEYS can.

A STALE TWIN is a key that this pull did not carry, while the pull carries exactly one other key that is
the same series in another form. Three forms are recognised:
  slot      the same non-empty parts in the same order (`A..B` against `A.B`: a slot appeared or went)
  attribute the same key when the slots that hold a publisher ATTRIBUTE are left out (`A.GFSM14.B`
            against `A..B`: the attribute got, lost or changed its value)
  variant   the same key before a `~` qualifier (jobs/ingest_imf_direct.qualified_key)
A form that two fresh keys share proves nothing and is not reported.

Pure functions: no store, no network, no imports from the updater.
"""
from __future__ import annotations

# SDMX attributes that IMF puts on a series and that our pinned keys hold in a slot. METHODOLOGY is
# declared as an Attribute, not a Dimension, in IMF's structure DSD_GFS 17.0.0 (read 2026-12-23).
ATTRIBUTE_SLOTS = frozenset({"METHODOLOGY", "IFS_FLAG"})


def split_key(key: str) -> tuple:
    """(prefix up to the last ':', dotted parts, qualifier after '~')."""
    body, _, qual = key.partition("~")
    head, sep, tail = body.rpartition(":")
    return head + sep, tail.split("."), qual


def slot_form(key: str) -> str:
    """The key without its empty slots."""
    head, parts, _ = split_key(key)
    return head + ".".join(p for p in parts if p)


def attribute_form(key: str, dims) -> "str | None":
    """The key without its attribute slots, or None when it has none or has another slot count."""
    head, parts, _ = split_key(key)
    if not dims or len(parts) != len(dims) or not ATTRIBUTE_SLOTS & set(dims):
        return None
    return head + ".".join(p for p, d in zip(parts, dims) if d not in ATTRIBUTE_SLOTS)


def punctuation_form(key: str) -> str:
    """Letters and digits only, lower case: the rule of orchestrate._norm_id."""
    return "".join(ch for ch in key if ch.isalnum()).lower()


def single_owner(keys, form) -> dict:
    """{form: the ONE key that has it}; a form that two keys share is left out."""
    out: dict = {}
    for k in keys:
        f = form(k)
        if f is not None:
            out[f] = None if f in out else k
    return {f: k for f, k in out.items() if k is not None}


def stale_twins(stored_keys, fresh_keys, dims=None) -> dict:
    """{stored key that the pull did not carry: the fresh key that is the same series}."""
    fresh = set(fresh_keys)
    stale = [k for k in set(stored_keys) - fresh]
    if not stale:
        return {}
    by_slot = single_owner(fresh, slot_form)
    by_attr = single_owner(fresh, lambda k: attribute_form(k, dims))
    out = {}
    for s in stale:
        t = by_slot.get(slot_form(s))
        if t is None:
            a = attribute_form(s, dims)
            t = by_attr.get(a) if a is not None else None
        if t is not None:
            out[s] = t
    return out
