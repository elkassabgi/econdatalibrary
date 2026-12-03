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
# The real Proc layout has the same axes as Cat (review VERDICT_PLAN F8): ProcessFoodCategory on
# the row axis, Economy on the page axis.
PROC = _meta("US.TradeFoodProcCat_Proc_RCA",
             [{"name": "ProcessFoodCategories", "field": "ProcessFoodCategory"}],
             [{"name": "Years", "field": "Year", "isTime": True}],
             [{"name": "Economies", "field": "Economy"}])
CONTROL = _meta("US.Cpi_A",
                [{"name": "CpiItems", "field": "CpiItem"}],
                [{"name": "Years", "field": "Year", "isTime": True}],
                [{"name": "Economies", "field": "Economy"}], measure="1900")


def test_flow_is_appended_after_the_axis_dims_for_both_listed_datasets():
    assert ing.dataset_layout(CAT)[0] == ["ProcessFoodCategory", "Economy", "Flow"]
    assert ing.dataset_layout(PROC)[0] == ["ProcessFoodCategory", "Economy", "Flow"]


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


def _run_plain_update(monkeypatch, tmp_path, new_keys, store_shape):
    """Drive the real NON-windowed _unctad update with a fake job; returns (merged?, outcome)."""
    import datetime as dt
    from updater import blob, config, merge
    from updater.strategies.fetchers import _unctad as u

    class _Job:
        UnsupportedLayout = ing.UnsupportedLayout

        def creds(self):
            return "cid", "key"

        def report_metadata(self, ds):
            return {"name": ds, "version": "1", "lastUpdated": "x"}

        def pull_rows(self, ds, cid, key, meta):
            d = dt.date(1995, 12, 31)
            return list(new_keys), [d] * len(new_keys), [1.0] * len(new_keys)

    merged = []
    monkeypatch.setattr(u, "_job", lambda: _Job())
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(blob, "row_count", lambda p: 100)
    monkeypatch.setattr(u, "_store_shape", lambda p: store_shape)
    monkeypatch.setattr(merge, "merge_and_write", lambda *a, **k: merged.append(1))
    _cv, update = u.make("US.TradeFoodProcCat_Cat_RCA", "unctad_tradefoodproccatcatrca")
    try:
        out = update(None, None)
    except Exception as e:                                   # finalize raises on a structural unit
        out = e
    return bool(merged), out


def test_the_plain_update_REFUSES_a_changed_key_shape(monkeypatch, tmp_path):
    """Review F1: without this, the first nightly run after the key change merges 4-part keys beside
    the stored 3-part ones, books ok and stamps the release - a mixed store for ever."""
    merged, out = _run_plain_update(monkeypatch, tmp_path,
                                    ["A01.012.01.M6046", "A01.012.02.M6046"], [3])
    assert not merged
    assert "operator re-key" in str(getattr(out, "note", "") or out), out


def test_the_plain_update_still_merges_when_the_shape_matches(monkeypatch, tmp_path):
    """Negative control: same shape as the store -> the merge runs (the check must not block
    ordinary releases)."""
    merged, _out = _run_plain_update(monkeypatch, tmp_path,
                                     ["A01.012.01.M6046", "A01.012.02.M6046"], [4])
    assert merged


def test_the_footer_path_does_not_refuse_an_unchanged_store_with_dotted_codes(monkeypatch, tmp_path):
    """Review VERDICT_CODE F1, through the REAL _store_shape footer reader: a store whose codes
    sometimes contain a dot has footer shape [3] while its keys are [2, 3]. An unchanged release of
    the same keys must merge, not be refused as a re-key."""
    import datetime as dt
    import pyarrow as pa
    import pyarrow.parquet as pq
    from updater import config, merge
    from updater.strategies.fetchers import _unctad as u

    keys = ["020100.01.M7110", "030000.M7110", "090100.01.M7110"]
    pq.write_table(pa.table({"series_key": keys,
                             "obs_date": pa.array([dt.date(2000, 12, 31)] * 3, pa.date32()),
                             "value": [1.0, 2.0, 3.0]}), tmp_path / "unctad_x.parquet")
    assert u._store_shape(str(tmp_path / "unctad_x.parquet")) == [3]   # footer misses the 2-part key

    class _Job:
        UnsupportedLayout = ing.UnsupportedLayout

        def creds(self):
            return "c", "k"

        def report_metadata(self, ds):
            return {"name": ds, "version": "1", "lastUpdated": "x"}

        def pull_rows(self, ds, c, k, m):
            return list(keys), [dt.date(2001, 12, 31)] * 3, [1.0] * 3

    merged = []
    monkeypatch.setattr(u, "_job", lambda: _Job())
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(merge, "merge_and_write", lambda *a, **k: merged.append(1))
    _cv, update = u.make("US.X", "unctad_x")
    try:
        update(None, None)
    except Exception:                                        # later steps may fail on the fake; irrelevant
        pass
    assert merged, "an unchanged store with dotted codes must not be refused as a re-key"


def test_the_footer_path_still_refuses_a_real_re_key(monkeypatch, tmp_path):
    """Negative control through the same real footer reader: a 3-part store and a 4-part release."""
    import datetime as dt
    import pyarrow as pa
    import pyarrow.parquet as pq
    from updater import config, merge
    from updater.strategies.fetchers import _unctad as u

    pq.write_table(pa.table({"series_key": ["A01.012.M6046", "A02.012.M6046"],
                             "obs_date": pa.array([dt.date(2000, 12, 31)] * 2, pa.date32()),
                             "value": [1.0, 2.0]}), tmp_path / "unctad_y.parquet")

    class _Job:
        UnsupportedLayout = ing.UnsupportedLayout

        def creds(self):
            return "c", "k"

        def report_metadata(self, ds):
            return {"name": ds, "version": "1", "lastUpdated": "x"}

        def pull_rows(self, ds, c, k, m):
            return ["A01.012.01.M6046", "A01.012.02.M6046"], [dt.date(2001, 12, 31)] * 2, [1.0, 2.0]

    merged = []
    monkeypatch.setattr(u, "_job", lambda: _Job())
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(merge, "merge_and_write", lambda *a, **k: merged.append(1))
    _cv, update = u.make("US.Y", "unctad_y")
    try:
        out = update(None, None)
    except Exception as e:
        out = e
    assert not merged
    assert "operator re-key" in str(getattr(out, "note", "") or out), out


def test_the_titler_reads_the_same_ordering():
    """tools/title_unctad_from_api.titles_for maps each key field to a label table through
    key_dims; Flow must map to its own table, not to None."""
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "title_unctad_from_api", os.path.join(ROOT, "tools", "title_unctad_from_api.py"))
    src = open(spec.origin, encoding="utf-8").read()
    assert "iu.key_dims(meta)" in src
