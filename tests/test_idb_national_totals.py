"""idb: one public id holds one value per date, the national total, never the total mixed with its parts.

The id is <package>:<indicator>:<country>. The publisher's files also hold the indicator by sex, area, age and so
on; the reader dropped those columns, so 11,339 series served several different values on one date (R669, R801).
The fields and the row shape below are those of the publisher's own files (read 2026-12-23). The real update()
runs; only the CKAN calls are faked and the store is a folder.
"""
from __future__ import annotations

import datetime as dt
import json

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from jobs import ingest_idb as ig  # noqa: E402
from updater.strategies.fetchers import idb as F  # noqa: E402

SLUG = "social-indicators-of-latin-america-and-the-caribbean"
RID = "d53e93d8-0000-0000-0000-000000000000"
KEY = f"IDB:{SLUG}:lexp:BRA"
DIMS = ig.BREAKDOWNS
FIELDS = [{"id": "_id", "type": "int"}, {"id": "year", "type": "int"}] + [
    {"id": c, "type": "text"} for c in ("idgeo", "isoalpha3", "source", "indicator", *DIMS)] + [
    {"id": "value", "type": "float8"}, {"id": "se", "type": "float8"}, {"id": "sample", "type": "float8"}]
D20, D21, D22 = (dt.date(y, 12, 31) for y in (2020, 2021, 2022))


def _row(year, value, iso="BRA", idgeo="country", **parts):
    return {"_id": 1, "year": year, "idgeo": idgeo, "isoalpha3": iso, "source": "BRA-PNADC", "indicator": "lexp",
            **{d: "Total" for d in DIMS}, "value": value, "se": 0.1, "sample": 10.0, **parts}


ROWS = [_row(2020, 70.0, sex="man"), _row(2020, 75.0), _row(2020, 80.0, sex="woman"), _row(2020, 61.0, area="rural"),
        _row(2020, 33.0, idgeo="level1_ipums"),                       # a region, with "Total" everywhere else
        _row(2021, 76.0, disability=None),                            # an empty breakdown is not a part
        _row(2022, 71.0, sex="man"), _row(2022, 81.0, sex="woman")]   # no total


def _pairs(rows):
    keep, refused = ig.national_totals(rows, FIELDS)
    return {(r["isoalpha3"], r["year"]): r["value"] for r in keep}, refused


def test_only_the_national_total_is_kept():
    keep, refused = _pairs(ROWS)
    assert keep == {("BRA", 2020): 75.0, ("BRA", 2021): 76.0}
    assert refused == [("lexp", "BRA", 2022, "no national total")]


def test_two_different_totals_are_refused_and_never_chosen():
    keep, refused = _pairs([_row(2017, 77.17), _row(2017, 0.0), _row(2018, 5.0)])
    assert keep == {("BRA", 2018): 5.0}
    assert refused == [("lexp", "BRA", 2017, "different totals")]


def test_one_value_printed_with_two_precisions_is_one_value():
    keep, refused = _pairs([_row(2010, 0.0042993), _row(2010, 0.0042993000149726)])
    assert keep == {("BRA", 2010): 0.0042993000149726} and refused == []
    assert _pairs([_row(2010, 13043.91664), _row(2010, 13809.41796875)])[0] == {}


def test_zero_twice_is_one_value_and_an_empty_value_is_no_row():
    assert _pairs([_row(2010, 0.0), _row(2010, 0.0)]) == ({("BRA", 2010): 0.0}, [])
    assert _pairs([_row(2010, None), _row(2011, None, sex="man")]) == ({}, [])


def test_a_file_without_breakdown_columns_is_left_as_it_is():
    rows = [{"year": 2020, "x": 1.0}, {"year": 2020, "x": 2.0}]
    assert ig.national_totals(rows, [{"id": "year"}, {"id": "x"}]) == (rows, [])


@pytest.fixture
def world(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(F.config, "source_dir", lambda s: str(tmp_path))
    state = {"rows": ROWS, "total": None, "slug": SLUG, "asked": 0}

    def get_json(url, params=None, **kw):
        if url.endswith("current_package_list_with_resources"):
            res = {"id": RID, "datastore_active": True, "last_modified": "2026-09-05", "name": "Life expectancy"}
            return {"result": [{"name": state["slug"], "resources": [res]}]}
        return {"result": {"total": state["total"] or len(state["rows"]), "fields": FIELDS}}

    def fetch(rid, total):
        state["asked"] += 1
        return state["rows"]
    monkeypatch.setattr(F.ig, "get_json", get_json)
    monkeypatch.setattr(F.ig, "fetch_resource_all_rows", fetch)

    def path():
        return tmp_path / f"{state['slug']}__{RID[:8]}.parquet"

    def store(rows):
        pq.write_table(pa.table({"series_key": [r[0] for r in rows], "obs_date": pa.array([r[1] for r in rows]),
                                 "value": [r[2] for r in rows]}), path())
        (tmp_path / F.SIDECAR).write_text(json.dumps({RID: "2026-09-05"}), encoding="utf-8")

    def read():
        t = pq.read_table(path())
        return sorted(zip(t.column("series_key").to_pylist(), t.column("obs_date").to_pylist(),
                          t.column("value").to_pylist()))
    state.update(path=path, store=store, read=read, dir=tmp_path)
    return state


MIXED = [(KEY, D20, 70.0), (KEY, D20, 75.0), (KEY, D20, 80.0), (KEY, D20, 61.0), (KEY, D21, 76.0),
         (KEY, D22, 71.0), (KEY, D22, 81.0)]


def test_a_stored_file_that_mixes_parts_is_replaced_although_nothing_changed_upstream(world):
    world["store"](MIXED)
    res = F.update(None, None)
    assert world["read"]() == [(KEY, D20, 75.0), (KEY, D21, 76.0)]
    assert res.status in ("ok", "no_change"), res.error
    said = json.loads((world["dir"] / F.REFUSED).read_text(encoding="utf-8"))
    assert said == {RID: {KEY: {"2022-12-31": "no national total"}}}
    F.update(None, None)
    assert world["asked"] == 1, "the new sidecar entry holds: the file is fetched again once"


def test_the_old_file_is_copied_before_it_is_replaced_and_the_first_copy_stays(world):
    world["store"](MIXED)
    old = world["path"]().read_bytes()
    F.update(None, None)
    keep = world["dir"] / F.BEFORE / (world["path"]().name + ".bak")
    assert keep.read_bytes() == old and world["path"]().read_bytes() != old
    world["store"]([(KEY, D20, 1.0), (KEY, D20, 2.0)])
    F.update(None, None)
    assert keep.read_bytes() == old


def test_without_a_proven_copy_nothing_is_replaced(world, monkeypatch):
    world["store"](MIXED)
    real = F.blob.write_bytes_atomic
    monkeypatch.setattr(F.blob, "write_bytes_atomic",
                        lambda p, b: real(p, b[:-1] if p.endswith(".bak") else b))
    res = F.update(None, None)
    assert world["read"]() == sorted(MIXED)
    assert res.status == "partial" and "no proven copy" in res.error
    monkeypatch.setattr(F.blob, "write_bytes_atomic", real)
    old = world["path"]().read_bytes()
    F.update(None, None)
    keep = world["dir"] / F.BEFORE / (world["path"]().name + ".bak")
    assert keep.read_bytes() == old, "the damaged copy is written again, not trusted"
    assert world["read"]() == [(KEY, D20, 75.0), (KEY, D21, 76.0)]


def test_a_stored_file_whose_indicator_has_no_total_is_emptied_and_its_ids_are_named(world, capsys):
    """hale and lexp exist only by age. Marked done with the old rows, the file would contradict itself for ever."""
    world["rows"] = [_row(2022, 71.0, sex="man"), _row(2022, 81.0, sex="woman")]
    world["store"]([(KEY, D22, 71.0), (KEY, D22, 81.0)])
    F.update(None, None)
    assert world["read"]() == []
    out = capsys.readouterr().out
    assert "Withhold these ids" in out and KEY in out
    assert (world["dir"] / F.BEFORE / (world["path"]().name + ".bak")).exists()


@pytest.mark.parametrize("total", [0, ig.MAX_RESOURCE_ROWS + 1])
def test_a_mixed_file_that_cannot_be_read_again_is_never_marked_done(world, monkeypatch, total):
    world["store"](MIXED)
    real = F.ig.get_json

    def get_json(url, params=None, **kw):
        got = real(url, params=params, **kw)
        if "total" in str(got.get("result", ""))[:12] and isinstance(got["result"], dict):
            got["result"]["total"] = total
        return got
    monkeypatch.setattr(F.ig, "get_json", get_json)
    res = F.update(None, None)
    assert world["read"]() == sorted(MIXED) and res.status == "partial" and "an operator must act" in res.error
    assert json.loads((world["dir"] / F.SIDECAR).read_text(encoding="utf-8")) == {RID: "2026-09-05"}


def test_after_the_replacement_a_new_fetch_merges(world):
    world["store"]([(KEY, dt.date(2019, 12, 31), 74.0), (KEY, D20, 74.9)])
    (world["dir"] / F.SIDECAR).write_text(json.dumps({RID: "2026-01-01" + F.SCHEME}), encoding="utf-8")
    F.update(None, None)
    assert world["read"]() == [(KEY, dt.date(2019, 12, 31), 74.0), (KEY, D20, 75.0), (KEY, D21, 76.0)]


def test_a_series_the_publisher_no_longer_has_is_named(world):
    world["store"](MIXED + [(f"IDB:{SLUG}:lexp:ARG", D20, 77.0)])
    F.update(None, None)
    assert {k for k, _, _ in world["read"]()} == {KEY}
    said = json.loads((world["dir"] / F.REFUSED).read_text(encoding="utf-8"))[RID]
    assert said[f"IDB:{SLUG}:lexp:ARG"] == {"all": "no longer published"}


def test_the_totals_file_gives_only_the_indicators_with_no_file_of_their_own(world, monkeypatch):
    """Both files give the same public id, and their values differ (another date of reading)."""
    monkeypatch.setattr(F.ig, "TOTALS_FILE", RID)
    monkeypatch.setattr(F.ig, "TOTALS_FILE_ONLY", frozenset({"tasa_industria"}))
    world["rows"] = [_row(2020, 75.1), _row(2020, 0.2, indicator="tasa_industria")]
    other = f"IDB:{SLUG}:tasa_industria:BRA"
    world["store"]([(KEY, D20, 75.1), (KEY, D21, 76.1), (other, D20, 0.2)])
    F.update(None, None)
    assert world["read"]() == [(other, D20, 0.2)]
    assert not json.loads((world["dir"] / F.REFUSED).read_text(encoding="utf-8")), "served elsewhere, not refused"


def test_the_list_for_the_totals_file():
    assert len(ig.TOTALS_FILE_ONLY) == 47 and "tasa_industria" in ig.TOTALS_FILE_ONLY
    assert "lexp" not in ig.TOTALS_FILE_ONLY


def test_a_stored_date_that_is_gone_without_a_reason_keeps_the_stored_file(world):
    old = MIXED + [(KEY, dt.date(2019, 12, 31), 77.0)]
    world["store"](old)
    res = F.update(None, None)
    assert world["read"]() == sorted(old)
    assert res.status == "partial" and "1 of 4 stored series-dates" in res.error


def test_a_short_read_is_never_published(world):
    world["store"](MIXED)
    world["total"] = len(ROWS) + 1
    res = F.update(None, None)
    assert world["read"]() == sorted(MIXED) and res.status == "partial"


def test_a_file_with_no_total_at_all_is_not_published_and_is_named(world):
    world["rows"] = [_row(2022, 71.0, sex="man"), _row(2022, 81.0, sex="woman")]
    F.update(None, None)
    assert not world["path"]().exists()
    assert json.loads((world["dir"] / F.REFUSED).read_text(encoding="utf-8"))[RID][KEY] == {
        "2022-12-31": "no national total"}


def test_negative_control_another_package_is_read_as_before(world):
    world["slug"] = "another-package"
    F.update(None, None)
    assert {v for _, _, v in world["read"]()} == {33.0, 76.0, 81.0}, "last row of each date, the old rule"
    assert json.loads((world["dir"] / F.SIDECAR).read_text(encoding="utf-8")) == {RID: "2026-09-05"}
