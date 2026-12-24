"""tools/rekey_hagstofa_tables.py --keep-ended: when Statistics Iceland re-shapes a table, the new series go under the
table's id and the old series stay, unchanged, as ended series beside them. No stored row is lost.

Same planted store and publisher stub as test_rekey_hagstofa_tables.py (everything else is the real code).
"""
from __future__ import annotations

import datetime as dt
import io
import json

import pytest

pq = pytest.importorskip("pyarrow.parquet")

from tests.test_rekey_hagstofa_tables import (  # noqa: F401 - `world` is a fixture
    CTRL, LAB_KEY, NEW_EIN, NEW_KYN, OLD_EIN, OLD_YEARS, PQ_KEY, PRE, TABLE, END, H, Pub, T, _apply, _lost_world, _rows_of,
    labels_doc, new_vars, stored_rows, world)

ENDED = PRE[:-3] + "-ended.px"


def _dry(world, *more, pub=None):
    rc, out = world.run(pub or Pub(new_vars()), "--table", TABLE, "--keep-ended", TABLE, *more)
    return rc, out, world.receipt()


def _of(world, prefix, body=None):
    return _rows_of(body or world.s3.obj[PQ_KEY], lambda k: H._table_of(k) == prefix)


def _as_ended(rows):
    return sorted((ENDED + k[len(PRE):], d, v) for k, d, v in rows)


def test_the_ended_prefix_is_a_table_of_its_own_for_the_fetcher():
    assert H._table_of(ENDED + ":Kyn=0") == ENDED != PRE


def test_a_lost_series_stays_complete_under_the_ended_id_and_the_table_holds_the_release_alone(world):
    _lost_world(world)
    rc, out, r = _dry(world)
    assert rc == T.OK, out
    assert r["identity"] == "LOST" and r["ended"]["catalog_id"] == f"hagstofa:{ENDED}"
    assert (r["ended"]["series"], r["ended"]["rows"]) == (3, 3 * len(OLD_YEARS)), r["ended"]
    old = _of(world, PRE)
    rc, out = _apply(world, r, "--keep-ended", TABLE)
    assert rc == T.OK, out
    assert _of(world, ENDED) == _as_ended([x for x in old if "Eining=2" in x[0]])
    assert not [k for k, _d, _v in _of(world, PRE) if "Eining=2" in k]
    assert _of(world, CTRL) == _of(world, CTRL, world.before[PQ_KEY])
    lab = json.loads(world.s3.obj[LAB_KEY])
    assert lab[ENDED] == json.loads(world.before[LAB_KEY])[PRE], "the old codes keep their labels"
    assert lab[PRE]["Kyn"]["Alls"] == "Total"


def test_no_stored_row_is_lost_when_the_release_starts_later(world):
    """12 of the 70 re-shaped tables start later in the release: their matched series are kept complete too."""
    world.plant()
    pub = Pub(new_vars(years=[str(y) for y in range(2015, 2027)]))
    rc, out, r = _dry(world, pub=pub)
    assert rc == T.OK, out
    old = _of(world, PRE)
    rc, out = _apply(world, r, "--keep-ended", TABLE, pub=pub)
    assert rc == T.OK, out
    assert _of(world, ENDED) == _as_ended(old)


def test_a_table_with_no_labels_entry_is_never_kept_as_ended(world):
    """Its old codes have no meaning that anybody can read (8 of the re-shaped tables)."""
    world.plant(labels=labels_doc(entry=False))
    rc, out, r = _dry(world)
    assert rc == T.REFUSED and "nobody can say what the codes" in out, out
    rc, out = _apply(world, r, "--keep-ended", TABLE)
    assert rc == T.REFUSED and world.s3.obj == world.before


def test_ended_series_with_a_code_the_entry_does_not_name_are_refused(world):
    """The entry exists and names Eining 0 and 1. The three old series of Eining=2 have no readable meaning."""
    extra = [(f"{PRE}:Kyn={k}:Eining=2", END(y), 5.0) for y in OLD_YEARS for k in "012"]
    world.plant(rows=stored_rows(extra_old=extra), labels=labels_doc())
    rc, out, r = _dry(world)
    assert r["ended"]["labels_entry"] and r["ended"]["series"] == 3
    assert r["ended"]["series_with_a_code_the_entry_does_not_name"] == 3
    assert rc == T.REFUSED and "3 of 3 ended series have a code" in out and "Eining=2" in out, out
    rc, out = _apply(world, r, "--keep-ended", TABLE)
    assert rc == T.REFUSED and world.s3.obj == world.before


def test_a_matched_series_with_a_code_the_entry_does_not_name_is_counted_too(world):
    """Kyn=Alls is matched by its key and the release starts later, so its old rows would be kept as ended."""
    world.plant(rows=stored_rows(kyn=NEW_KYN, ein=NEW_EIN),
                labels=labels_doc(kyn={k: v for k, v in NEW_KYN.items() if k != "Alls"}, ein=NEW_EIN))
    rc, out, r = _dry(world, pub=Pub(new_vars(years=[str(y) for y in range(2015, 2027)])))
    assert r["groups"]["old_only"] == 0 and r["ended"]["series"] == 6, r["groups"]
    assert r["ended"]["series_with_a_code_the_entry_does_not_name"] == 2
    assert rc == T.REFUSED and "2 of 6 ended series have a code" in out, out


def test_named_series_are_not_counted(world):
    _lost_world(world)
    rc, out, r = _dry(world)
    assert rc == T.OK and r["ended"]["series_with_a_code_the_entry_does_not_name"] == 0, out


def test_a_second_reshape_takes_the_next_free_ended_id(world):
    _lost_world(world)
    rows = stored_rows(extra_old=[(f"{PRE}:Kyn=0:Eining=2", END(2020), 5.0), (f"{ENDED}:Kyn=0", END(2010), 7.0)])
    world.plant(rows=rows, labels=labels_doc(ein=dict(OLD_EIN, **{"2": "P90/P10"})))
    _rc, _out, r = _dry(world)
    assert r["ended"]["prefix"] == PRE[:-3] + "-ended2.px"
    rc, out = _apply(world, r, "--keep-ended", TABLE)
    assert rc == T.OK, out
    assert _of(world, ENDED) == [(f"{ENDED}:Kyn=0", END(2010), 7.0)]


def test_a_changed_value_still_needs_its_own_flag(world):
    _lost_world(world)
    ein = dict(OLD_EIN, **{"2": "P90/P10"})
    rows = stored_rows(extra_old=[(f"{PRE}:Kyn=0:Eining=2", END(2020), 5.0)])
    rows[0] = (rows[0][0], rows[0][1], rows[0][2] + 1.0)
    world.plant(rows=rows, labels=labels_doc(ein=ein))
    rc, out, r = _dry(world)
    assert rc == T.REFUSED and "--allow-value-change" in out
    assert not [w for w in r["apply_refusals"] if "LOST" in w or "history" in w]


def test_a_table_the_release_carries_in_full_refuses_the_flag(world):
    world.plant()
    rc, out, r = _dry(world)
    assert rc == T.REFUSED and "nothing to keep as ended" in out and r["ended"] is None


def test_the_flag_must_name_this_table(world):
    _lost_world(world)
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--keep-ended", "Samfelag/x/OTHER.px")
    assert rc == T.REFUSED and "--keep-ended names" in out


def test_a_receipt_without_the_flag_does_not_allow_the_flag_on_apply(world):
    """The sha256 the reader approved must bind what happens to the old series."""
    _lost_world(world)
    _rc, _out, r = world.dry()
    assert "ended" not in r and "other_rows_after" not in r
    rc, out = _apply(world, r, "--keep-ended", TABLE)
    assert rc == T.REFUSED and "--expect-receipt-sha256" in out
    assert world.s3.obj == world.before


def _killed(world):
    _lost_world(world)
    _rc, _o, r = _dry(world)
    world.s3.raise_put = {LAB_KEY: KeyboardInterrupt()}
    with pytest.raises(KeyboardInterrupt):
        _apply(world, r, "--keep-ended", TABLE)
    world.s3.raise_put = {}
    return str(sorted(p for p in (world.tmp / "out").glob("*.json") if not p.name.endswith(".keys.json"))[-1])


def test_restore_undoes_a_killed_run(world):
    rp = _killed(world)
    assert _of(world, ENDED), "the parquet PUT had landed"
    rc, out = world.run(Pub(new_vars()), "--restore", rp)
    assert rc == T.OK, out
    assert world.s3.obj[PQ_KEY] == world.before[PQ_KEY]
    assert json.loads(world.s3.obj[LAB_KEY]) == json.loads(world.before[LAB_KEY])


def test_a_labels_write_that_fails_twice_leaves_the_store_as_before(world):
    _lost_world(world)
    _rc, _o, r = _dry(world)
    world.s3.fail_put = {LAB_KEY: 2}
    rc, out = _apply(world, r, "--keep-ended", TABLE)
    assert rc == T.DEFECT and "the store is as before" in out, out
    assert world.s3.obj[PQ_KEY] == world.before[PQ_KEY]
    assert json.loads(world.s3.obj[LAB_KEY]) == json.loads(world.before[LAB_KEY])


def test_verify_passes_and_catches_a_lost_ended_series(world):
    _lost_world(world)
    _rc, _o, r = _dry(world)
    rc, out = _apply(world, r, "--keep-ended", TABLE)
    assert rc == T.OK, out
    rp = str(sorted(p for p in (world.tmp / "out").glob("*.json") if not p.name.endswith(".keys.json"))[-1])
    assert world.run(Pub(new_vars()), "--verify", rp)[0] == T.OK
    t = T.read_parquet(world.s3.obj[PQ_KEY])
    keep = T.pc.invert(T.target_mask(t, ENDED))
    b = io.BytesIO()
    pq.write_table(t.filter(keep), b)
    world.s3.obj[PQ_KEY] = b.getvalue()
    rc, out = world.run(Pub(new_vars()), "--verify", rp)
    assert rc == T.DEFECT and "the ended series" in out


# ==== --by-values: the series that labels cannot match ===============================================================
def test_a_table_with_no_labels_entry_is_matched_by_its_rows(world):
    """UNPROVEN in the dry run of 2026-12-07: no labels entry. Every stored row is in one release series."""
    world.plant(labels=labels_doc(entry=False))
    rc, out, r = world.dry()
    assert rc == T.REFUSED and r["identity"] == "LOST" and "matched_by_value" not in r["groups"]
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--by-values", TABLE)
    r = world.receipt()
    assert rc == T.OK, out
    assert r["identity"] == "SAME" and r["groups"]["matched_by_value"] == 6 and r["groups"]["old_only"] == 0
    assert r["values_on_shared_dates"]["differ"] == 0 and r["matched_unmatched_rows"]["rows"] == 0
    rc, out = _apply(world, r, "--by-values", TABLE)
    assert rc == T.OK, out
    assert not [k for k, _d, _v in _of(world, PRE) if "Kyn=0" in k]


def _series(*values):
    return {dt.date(2000 + i, 12, 31): v for i, v in enumerate(values)}


def test_a_value_pair_needs_every_row_and_one_candidate_on_both_sides():
    ten = [float(i) for i in range(1, 11)]
    s, more = _series(*ten), _series(*ten, 11.0)
    vp = lambda old, new: T.value_pairs(set(old), set(new), old, new)  # noqa: E731
    assert vp({"o": s}, {"n": more, "x": _series(9.0, 9.0)}) == {"o": "n"}
    assert vp({"o": s}, {"n": _series(*ten[:-1], 10.1)}) == {}, "one revised value is no proof"
    assert vp({"o": s}, {"n": _series(*ten[:-1])}) == {}, "one missing row is no proof"
    assert vp({"o": s}, {"n": more, "m": s}) == {}, "two release series hold the rows"
    assert vp({"o": s, "p": s}, {"n": more}) == {}, "two stored series want one release series"
    assert vp({"o": _series(*[0.0] * 12)}, {"n": _series(*[0.0] * 15)}) == {}, "a flat series"
    assert vp({"o": _series(*ten[:-1])}, {"n": more}) == {}, "nine dates are too few"


def _k(prefix="P.px", **codes):
    return ":".join([prefix] + [f"{d}={c}" for d, c in codes.items()])


def test_one_mapping_of_the_codes_must_explain_all_matches():
    good = {_k(Kyn="0", Ein="0"): _k(Sex="Alls", Unit="Gini"), _k(Kyn="1", Ein="0"): _k(Sex="Karlar", Unit="Gini"),
            _k(Kyn="0", Ein="1"): _k(Sex="Alls", Unit="S80")}
    m, why = T.code_mapping(good, {}, "P.px")
    assert why is None and m == {"Ein": {"to": "Unit", "codes": {"0": "Gini", "1": "S80"}},
                                 "Kyn": {"to": "Sex", "codes": {"0": "Alls", "1": "Karlar"}}}
    # men, unit 1: its true series left the release and the women's one holds the same rows
    m, why = T.code_mapping({**good, _k(Kyn="1", Ein="1"): _k(Sex="Konur", Unit="S80")}, {}, "P.px")
    assert m is None and "contradict" in why
    # two old codes on one new code
    m, why = T.code_mapping({_k(Kyn="0"): _k(Sex="Alls"), _k(Kyn="1"): _k(Sex="Alls")}, {}, "P.px")
    assert m is None


def test_the_matches_by_label_are_part_of_the_group():
    value = {_k(Kyn="1", Ein="1"): _k(Kyn="Konur", Ein="S80")}
    label = {_k(Kyn="1", Ein="0"): _k(Kyn="Karlar", Ein="Gini")}
    assert T.code_mapping(value, label, "P.px")[0] is None, "label says 1 = Karlar, the rows say 1 = Konur"
    same = {_k(Kyn="1", Ein="0"): _k(Kyn="1", Ein="Gini")}
    assert T.code_mapping(value, same, "P.px")[0] is None, "a label match that keeps its code counts too"
    assert T.code_mapping(value, {}, "P.px")[1] is None


def test_a_dimension_name_that_both_sides_have_keeps_its_meaning():
    crossed = {_k(Kyn="0", Ein="0"): _k(Kyn="Gini", Ein="Alls"), _k(Kyn="1", Ein="0"): _k(Kyn="Gini", Ein="Karlar")}
    assert T.code_mapping(crossed, {}, "P.px")[0] is None


def test_other_dimensions_give_no_match():
    m, why = T.code_mapping({_k(Kyn="0", Ein="0"): _k(Sex="Alls")}, {}, "P.px")
    assert m is None and "2 stored dimension(s) against 1" in why


def test_one_contradiction_refuses_every_value_match_of_the_table(world, monkeypatch):
    world.plant(labels=labels_doc(entry=False))
    real = T.value_pairs

    def crossed(old_only, free, stored, fresh):
        got = real(old_only, free, stored, fresh)
        a, b = sorted(got)[:2]
        got[a], got[b] = got[b], got[a]
        return got
    monkeypatch.setattr(T, "value_pairs", crossed)
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--by-values", TABLE)
    r = world.receipt()
    assert rc == T.REFUSED and "ALL REFUSED" in out
    assert r["groups"]["matched_by_value"] == 0 and r["groups"]["old_only"] == 6
    assert r["by_values"]["found"] == 6 and r["by_values"]["pairs"] == {}


def test_the_receipt_holds_every_pair_and_the_mapping(world):
    world.plant(labels=labels_doc(entry=False))
    world.run(Pub(new_vars()), "--table", TABLE, "--by-values", TABLE)
    bv = world.receipt()["by_values"]
    assert len(bv["pairs"]) == 6 and bv["pairs"][f"{PRE}:Kyn=1:Eining=0"] == f"{PRE}:Kyn=Karlar:Eining=Gini"
    assert bv["mapping"]["Kyn"] == {"to": "Kyn", "codes": {"0": "Alls", "1": "Karlar", "2": "Konur"}}


def test_a_quarantined_table_is_never_kept_as_ended(world, monkeypatch):
    _lost_world(world)
    monkeypatch.setattr(H, "QUARANTINE", {PRE: "OFFSET 9 of 9 at code -1 (test)"})
    rc, out, r = _dry(world)
    assert rc == T.REFUSED and "on the quarantine list" in out and "OFFSET 9 of 9" in out
    rc, out = _apply(world, r, "--keep-ended", TABLE)
    assert rc != T.OK and world.s3.obj[PQ_KEY] == world.before[PQ_KEY]


def test_the_values_flag_and_the_ended_flag_work_together(world):
    """What the rows prove goes to the new series; only the rest is kept as ended."""
    extra = [(f"{PRE}:Kyn=0:Eining=2", END(y), 5.0) for y in OLD_YEARS]
    # a labels entry whose names for Kyn are not the release's: no match by label, but the old codes can be read
    lab = labels_doc(kyn={"0": "Both", "1": "Men", "2": "Women"}, ein=dict(OLD_EIN, **{"2": "P90/P10"}))
    world.plant(rows=stored_rows(extra_old=extra), labels=lab)
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--by-values", TABLE, "--keep-ended", TABLE)
    r = world.receipt()
    assert rc == T.OK, out
    assert r["groups"]["matched_by_value"] == 6 and r["ended"]["series"] == 1
