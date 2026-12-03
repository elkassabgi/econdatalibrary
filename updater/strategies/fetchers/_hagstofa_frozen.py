"""hagstofa FROZEN - stored tables the publisher NO LONGER SERVES at their stored path, kept frozen and served
as they are (hagstofa PLAN_v2 section 3(b), reviews VERDICT F8 and VERDICT 2 K5). Read by hagstofa.update(): a
listed table is not fetched, is logged "frozen: <evidence>" on every pass that reaches it, and is never booked
structural, transient or deferred. Imported, not read from a file at run time: an unreadable or inadmissible list
stops the fetcher at import (fail closed, as _hagstofa_quarantine does).

WHY A LIST, NOT A RULE. A stored table that answers 400/404 is decided by a search of both table trees
(hagstofa._missing_verdict): absent from both = WITHDRAWN (frozen by rule), found elsewhere = MOVED. Two cases the
rule cannot settle, and both kept hagstofa `partial` on every pass:
  - the publisher RE-USED the leaf name for a DIFFERENT table at another path (LIF01131: the stored table is
    "At-risk-of-poverty rate among individuals 25 years and older ..."; the leaf now names "Number, size and type
    of Icelandic households 2004-2026" under 2_heimili). A title heuristic alone must never freeze a table that
    really moved (VERDICT F8), so a person decides, with evidence, here;
  - the English site DROPPED the table while the Icelandic site still serves it at the same path (SJA04901,
    R1112): never fetched from the Icelandic site, whose value codes are positions in another order (R1119/R1120).

ADMISSION RULE (K5). FROZEN makes a table "never structural and never held", so it could make `ok` true while
data stops updating. It must NEVER be where a quarantined or a mixed-scheme table is parked to reach the exit
test. An entry is admitted ONLY when the publisher no longer serves that table at that path, and its reason is one
of ADMITTED_REASONS, with an evidence line. Enforced in code:
  - at import (check_admission): an entry on QUARANTINE, an entry whose reason is not admitted, an entry with no
    evidence, or a key that is not a full table prefix ('ICE:<db>:...:<leaf>.px') raises - the fetcher does not
    load;
  - at run time (hagstofa.update): an entry whose STORED rows hold a second key scheme
    (hagstofa._second_key_scheme) is refused - booked structural and named, never frozen.
An entry is added or removed only in a reviewed PR, with the measurement that justifies it.
"""

# reason -> what the evidence line must show
ADMITTED_REASONS = {
    "LEAF_REUSED": "the stored path answers 400/404 and the leaf now names a different table elsewhere "
                   "(catalogue title vs live title)",
    "DROPPED_EN": "the English site answers 400/404 at the stored path; only the Icelandic site, whose value "
                  "codes are positions in another order (R1119), still serves it",
    "WITHDRAWN": "absent from both language trees, read in full",
    "MOVED_OLD_PATH": "the table moved and its NEW path has landed additively under its own id (PLAN_v2 3(a)); "
                      "the old path is kept frozen and served until it is retired",
}

FROZEN: dict[str, tuple[str, str]] = {
    "ICE:Samfelag:lifskjor:3_fjarhagsstada:1_einstaklingar:LIF01131.px": (
        "LEAF_REUSED",
        "probe 2026-12-03 (hagstofa_plan_20261203/probe g4, g5, g1): 1_einstaklingar/LIF01131.px answers 400; the "
        "leaf LIF01131.px is now 2_heimili/LIF01131.px 'Number, size and type of Icelandic households 2004-2026', "
        "the catalogue title is 'At-risk-of-poverty rate among individuals 25 years and older by sex an...'"),
    "ICE:Atvinnuvegir:sjavarutvegur:utf:SJA04901.px": (
        "DROPPED_EN",
        "review R1112 / 50-queue 2026-10-22: SJA04901 answers 400 on pxen and 200 on pxis at the same path; "
        "pxis value codes are positions in another order (R1119), so it is never fetched there (R1120)"),
}


def check_admission(frozen: dict, quarantine: dict) -> None:
    """Raise ValueError naming every inadmissible entry (see the module docstring). Called at import."""
    bad = []
    for prefix, entry in frozen.items():
        parts = str(prefix).split(":")
        if (len(parts) < 3 or parts[0] != "ICE" or not parts[-1].endswith(".px")
                or any(p.endswith(".px") for p in parts[:-1]) or any(not p for p in parts)):
            bad.append(f"{prefix!r}: not a full table prefix 'ICE:<db>:...:<leaf>.px'")
            continue
        if prefix in quarantine:
            bad.append(f"{prefix}: on the QUARANTINE list - a quarantined table is repaired or released, never "
                       f"frozen (K5)")
        if not (isinstance(entry, tuple) and len(entry) == 2):
            bad.append(f"{prefix}: entry must be (reason, evidence)")
            continue
        reason, evidence = entry
        if reason not in ADMITTED_REASONS:
            bad.append(f"{prefix}: reason {reason!r} is not admitted ({sorted(ADMITTED_REASONS)}): only a table "
                       f"the publisher no longer serves at its path may be frozen")
        if not (isinstance(evidence, str) and len(evidence.strip()) >= 20):
            bad.append(f"{prefix}: no evidence line")
    if bad:
        raise ValueError("hagstofa FROZEN list refused: " + "; ".join(bad))
