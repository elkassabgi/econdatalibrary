"""hagstofa QUARANTINE - tables whose STORED rows already hold measured damage that no fetch-time guard
can see (review AR-379, ledger R1673). Read by hagstofa._guard_changed: a table listed here never enters the
changed set (fail closed) and is named in the note, like the scheme holds.

WHY A LIST. The fetcher compares a fetch with the STORE. Damage merged before the shift and re-code guards
existed (R1124, R1130, R1140) sits in the store itself, so every later merge into such a table would publish
it through Route B's changed set. It shows only when the store is compared with the SERVED copy, which the
fetcher never reads. The entries come from the re-derive planner's E3 set of 37 (instrument 3: store vs served revised
cells, 2026-10-24 pin 20261024T032144Z, R2 store copy md5 == ETag): OFFSET = revised values equal to a
neighbour's served value (SKO02102: 1,143 of 1,143 at school code -1, the R1124 renumbering); RESCALE = a
uniform store/served ratio (UMH31220, UMH31230: median exactly 2.000 at 2023-12-31); SPLICE = a large median
change confined to the boundary period; JUMP = series opening with a >3x break from their served history.
SPLICE and JUMP are the planner's thresholds and may hold some ordinary revisions: holding one costs a stale
CSV, publishing a damaged one costs wrong data.

An entry is REMOVED only by a review that clears the table (or after its clean re-pull, R22), in the same PR
as the evidence. Never add or remove one without the measurement that justifies it.

REMOVED 2026-12-24, five tables: THJ05151, THJ05171, THJ05251, THJ05271, UTA04010. Each was loaded whole from the
publisher again and compared with the stored rows (R2 store of the same day): every series, date and value is equal,
with no row on one side only (2,828, 2,408, 2,688, 2,296 and 18,252 rows). What was flagged is what the publisher shows.

REMOVED 2026-12-24, 29 tables, after a clean re-pull of each (R22): tools/rekey_hagstofa_tables.py replaced the table whole with
the publisher's release on 2026-12-24 (294,742 rows; each write read back: the stored rows are exactly the release's).
Three entries stay: SJA01101, SJA01102 and UTA06203, of which the store holds a small part.
"""

QUARANTINE: dict[str, str] = {
    'ICE:Atvinnuvegir:sjavarutvegur:aflatolur:afli_manudir:SJA01101.px':
        'E3 2026-10-24: 894 revised cells vs served; SPLICE 25.1% / 889',
    'ICE:Atvinnuvegir:sjavarutvegur:aflatolur:afli_manudir:SJA01102.px':
        'E3 2026-10-24: 731 revised cells vs served; SPLICE 20.4% / 730',
    'ICE:Efnahagur:utanrikisverslun:1_voruvidskipti:01_voruskipti:UTA06203.px':
        'E3 2026-10-24: 9 revised cells vs served; SPLICE 6.0% / 6',
}
