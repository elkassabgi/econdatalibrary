"""A part that the publisher ended is carried by a dated claim; every other CSV debt keeps its source red.

ilostat:HOW_TEMP_SEX_AGE_JBT_NB_Q#JBT_TIME_X stayed in csv_desktop_owed from 2026-11: ILO's complete file no
longer has the category, so the desktop derive that the gate asks for finds no rows and nothing can pay the
row. The claim (registry `csv_ended`) names the exact id, the date and the measurement, and lapses.
"""
from __future__ import annotations

import datetime as dt

import pytest

from updater import health, registry
from updater.state import StateStore

SID = "zzsrc"
ENDED, OTHER = "zzsrc:A#X", "zzsrc:A#Y"
ZERO = "derive failed for an id (ResolveError: zzsrc:A#X: zero rows matched in A.parquet)"
METHOD = "the publisher's complete file, read on this date, has 100 rows, equal to its own count, and no code X"


def _iso(days_ago):
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days_ago)).date().isoformat()


def _entry(**kw):
    return {"source_id": SID, "live": True, "strategy": "bulk_snapshot_if_changed", "cadence": "monthly",
            "csv_misses": "desktop_owed", **kw}


def _claim(checked, series_id=ENDED):
    return [{"series_id": series_id, "checked": checked, "method": METHOD}]


@pytest.fixture
def assess(tmp_path, monkeypatch):
    def go(entry, debts):
        monkeypatch.setattr(registry, "load", lambda *a, **k: {"sources": [entry]})
        st = StateStore(path=str(tmp_path / "state.db"))
        now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        st.upsert_unit(SID, "_all", strategy="bulk_snapshot_if_changed", status="ok", last_obs_date=_iso(3),
                       last_attempt_utc=now, last_success_utc=now)
        st.note_csv_desktop_owed(SID, debts)
        try:
            return next(r for r in health.assess(st)["sources"] if r["source"] == SID)
        finally:
            st.db.close()
    return go


def test_a_live_claim_carries_the_ended_part_and_shows_it(assess):
    row = assess(_entry(csv_ended=_claim(_iso(1))), [(ENDED, None, ZERO)])
    assert row["health"] == "OK", row["attention"]
    assert row["csv_ended"] == [ENDED], "an excused id is never silent"


@pytest.mark.parametrize("entry, debts", [
    pytest.param(_entry(), [(ENDED, None, ZERO)], id="no-claim"),
    pytest.param(_entry(csv_ended=_claim(_iso(181))), [(ENDED, None, ZERO)], id="lapsed"),
    pytest.param(_entry(csv_ended=_claim(_iso(-2))), [(ENDED, None, ZERO)], id="dated-in-the-future"),
    pytest.param(_entry(csv_ended=_claim(None)), [(ENDED, None, ZERO)], id="no-date"),
    pytest.param(_entry(csv_ended=_claim(_iso(1))), [(OTHER, None, ZERO)], id="another-id"),
    pytest.param(_entry(csv_ended=_claim(_iso(1))), [(ENDED, None, "csv fence tripped")], id="another-reason"),
    pytest.param(_entry(csv_ended=_claim(_iso(1))), [(ENDED, None, ZERO), (OTHER, None, ZERO)], id="one-more-debt"),
])
def test_every_other_debt_keeps_the_source_red(assess, entry, debts):
    row = assess(entry, debts)
    assert row["health"] == "ATTENTION"
    assert "OWED to the desktop derive" in " ".join(row["attention"])


@pytest.mark.parametrize("bad", [
    [], "zzsrc:A#X", [{"series_id": ENDED, "checked": "2026-12-23"}], _claim("yesterday"),
    _claim("2026-12-23", "other:A#X"), [{"series_id": ENDED, "checked": "2026-12-23", "method": "seen"}],
])
def test_a_claim_without_its_measurement_is_refused_by_the_validator(bad):
    assert any("csv_ended" in p for p in registry.validate({"sources": [_entry(csv_ended=bad)]}))


def test_the_registry_in_this_checkout_is_valid_and_holds_the_ilostat_claim():
    reg = registry.load()
    assert not [p for p in registry.validate(reg) if "csv_ended" in p]
    e = next(e for e in reg["sources"] if e["source_id"] == "ilostat")
    assert [c["series_id"] for c in e["csv_ended"]] == ["ilostat:HOW_TEMP_SEX_AGE_JBT_NB_Q#JBT_TIME_X"]
