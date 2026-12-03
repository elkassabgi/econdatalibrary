"""A key dimension the default layout leaves off its axes is APPENDED to the key (R814/R817).

US.TradeFoodProcCat_Cat_RCA and US.TradeFoodProcCat_Proc_RCA vary along `Flow` (01 Imports,
02 Exports), which is on no axis of their default layout, so an axis-only key put both flows on
one (series_key, obs_date) and `pull_rows` refused every pull. `_UNAXED_KEY_DIMS` names Flow for
exactly these two datasets; every other dataset's key must stay byte-for-byte what it was
(a fleet-wide rule would re-key healthy sources - R816/R823).
"""
from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from jobs import ingest_unctad_ds as ing  # noqa: E402


def _meta(name, row, col, page, measure="6046"):
    return {
        "name": name,
        "defaults": {
            "rowAxe": row, "colAxe": col, "pageAxe": page,
            "observations": [{"measures": [{"code": measure, "magnitude": 1, "label": "RCA"}]}],
        },
    }


CAT = _meta("US.TradeFoodProcCat_Cat_RCA",
            [{"name": "ProcessFoodCategories", "field": "ProcessFoodCategory"}],
            [{"name": "Years", "field": "Year", "isTime": True}],
            [{"name": "Economies", "field": "Economy"}])
PROC = _meta("US.TradeFoodProcCat_Proc_RCA",
             [{"name": "Economies", "field": "Economy"}],
             [{"name": "Years", "field": "Year", "isTime": True}],
             [{"name": "ProcessFoodCategories", "field": "ProcessFoodCategory"}])
CONTROL = _meta("US.Cpi_A",
                [{"name": "CpiItems", "field": "CpiItem"}],
                [{"name": "Years", "field": "Year", "isTime": True}],
                [{"name": "Economies", "field": "Economy"}], measure="1900")


def test_flow_is_appended_after_the_axis_dims_for_both_listed_datasets():
    assert ing.dataset_layout(CAT)[0] == ["ProcessFoodCategory", "Economy", "Flow"]
    assert ing.dataset_layout(PROC)[0] == ["Economy", "ProcessFoodCategory", "Flow"]


def test_an_unlisted_dataset_keeps_its_axis_only_key():
    """Negative control: the change must not touch any other source's ids."""
    assert ing.dataset_layout(CONTROL)[0] == ["CpiItem", "Economy"]
    assert [d["field"] for d in ing.key_dims(CONTROL)] == ["CpiItem", "Economy"]


def test_an_extra_already_on_an_axis_is_not_doubled():
    m = _meta("US.TradeFoodProcCat_Cat_RCA",
              [{"name": "ProcessFoodCategories", "field": "ProcessFoodCategory"}],
              [{"name": "Years", "field": "Year", "isTime": True}],
              [{"name": "Flows", "field": "Flow"}])
    assert ing.dataset_layout(m)[0] == ["ProcessFoodCategory", "Flow"]


def test_key_dims_carries_the_label_table_for_the_extra():
    by_field = {d["field"]: d["name"] for d in ing.key_dims(CAT)}
    assert by_field["Flow"] == "Flows"
    assert by_field["Economy"] == "Economies"


def test_the_time_axis_and_measures_are_unchanged():
    _k, tfield, is_year, period_axis, measures = ing.dataset_layout(CAT)
    assert (tfield, is_year, period_axis, measures) == ("Year", True, False, ["6046"])


def test_pull_rows_selects_flow_and_both_flows_survive_as_distinct_series(monkeypatch):
    """End to end through the real pull_rows: the $select now names Flow, the two flows of one
    category/economy/year become two series, and the collapse guard (which refused every pull
    before) passes. With Flow removed from the list the same rows must be refused."""
    seen = {}

    def _fake_facts(ds_name, select, cid, key, meta, tdim, progress=None):
        seen["select"] = select
        head = "ProcessFoodCategory_Code,Economy_Code,Flow_Code,Year,M6046_Value"
        body = ["A01,012,01,1995,1.5", "A01,012,02,1995,0.7",
                "A01,012,01,1996,1.6", "A01,012,02,1996,0.8"]
        return ["\n".join([head] + body)]

    monkeypatch.setattr(ing, "facts_csv_chunked", _fake_facts)
    k, d, v = ing.pull_rows(CAT["name"], "cid", "key", CAT)
    assert "Flow/Code" in seen["select"]
    assert sorted(set(k)) == ["A01.012.01.M6046", "A01.012.02.M6046"]
    assert len(set(zip(k, d))) == 4

    # Negative control: without the extra, the identical rows collapse and are refused.
    monkeypatch.setattr(ing, "_UNAXED_KEY_DIMS", {})
    try:
        ing.pull_rows(CAT["name"], "cid", "key", CAT)
    except ing.UnsupportedLayout as e:
        assert "does not identify a row" in str(e)
    else:
        raise AssertionError("an axis-only key over two flows must be refused")


def test_the_titler_reads_the_same_ordering():
    """tools/title_unctad_from_api.titles_for maps each key field to a label table through
    key_dims; Flow must map to its own table, not to None."""
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "title_unctad_from_api", os.path.join(ROOT, "tools", "title_unctad_from_api.py"))
    src = open(spec.origin, encoding="utf-8").read()
    assert "iu.key_dims(meta)" in src
