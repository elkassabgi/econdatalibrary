"""tools/rekey_hagstofa_tables.py --keep-ended: when Statistics Iceland re-shapes a table, the new series go under the
table's id and the old series stay, unchanged, as ended series beside them. No stored row is lost.

Same planted store and publisher stub as test_rekey_hagstofa_tables.py (everything else is the real code).
"""
from __future__ import annotations

import io
import json

import pytest

pq = pytest.importorskip("pyarrow.parquet")

from tests.test_rekey_hagstofa_tables import (  # noqa: F401 - `world` is a fixture
    CTRL, LAB_KEY, OLD_EIN, OLD_YEARS, PQ_KEY, PRE, TABLE, END, H, Pub, T, _apply, _lost_world, _rows_of,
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


def test_a_table_with_no_labels_entry_keeps_every_series(world):
    world.plant(labels=labels_doc(entry=False))
    rc, out, r = _dry(world)
    assert rc == T.OK, out
    old = _of(world, PRE)
    rc, out = _apply(world, r, "--keep-ended", TABLE)
    assert rc == T.OK, out
    assert _of(world, ENDED) == _as_ended(old)
    assert ENDED not in json.loads(world.s3.obj[LAB_KEY])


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
