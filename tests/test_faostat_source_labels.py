"""FAO bulk files: a Source label that FAO split (fao_gf, release of 2026-11-06), and the stop for the next one.

In that release our forest series went on as "FAO TIER 1 (biomass)". The old label "FAO TIER 1" stayed for the net emissions
72332 with other values, and is gone for the area 5110. Hermetic: FAO's index, its file and the catalogue are planted."""
from __future__ import annotations

import csv
import glob
import io
import json
import os
import sys
import zipfile

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from updater.errors import DefinitiveError  # noqa: E402
from updater.strategies.fetchers import _faostat as F  # noqa: E402

T1, BIO, LITTER, UN = "FAO TIER 1", "FAO TIER 1 (biomass)", "FAO TIER 1 (biomass+litter+deadwood)", "UNFCCC"
COLS = ["Area Code", "Item Code", "Element Code", "Year Code", "Year", "Source", "Value"]
AREA, NET = ("5110", "6751", "105"), ("72332", "6751", "105")
FILE = [(AREA, 2025, BIO, 3689), (NET, 2025, BIO, 1), (NET, 2025, LITTER, 2), (NET, 2025, T1, 5)]        # as in FAO's file
GOOD = {("5110.6751.105", 2025): 3689.0, ("72332.6751.105", 2025): 1.0}
MAPS = sorted(glob.glob(os.path.join(os.path.dirname(F.__file__), "_faostat_maps", "*.json")))


@pytest.fixture
def run(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(F.config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(F, "_entry", lambda code: {"DatasetCode": code, "DateUpdate": "2026-11-06", "FileSize": "1KB",
                                                   "FileLocation": "planted"})
    load = F.load

    def go(rows, known=(AREA, NET), columns=COLS, source="fao_gf"):
        """rows: [((element, item, area), year, label, value)], through the REAL map of the source."""
        m = load(source)
        buf = io.StringIO()
        w = csv.DictWriter(buf, columns, extrasaction="ignore")
        w.writeheader()
        for (element, item, area), year, label, value in rows:
            w.writerow(dict(zip(COLS, [area, item, element, year, year, label, value])))
        z = io.BytesIO()
        with zipfile.ZipFile(z, "w") as f:
            f.writestr("X_E_All_Data_(Normalized).csv", buf.getvalue())
        ids = {f"{m['key_prefix']}:" + ".".join({"Element Code": e, "Item Code": i, "Area Code": a}[c] for c in m["key_columns"])
               for e, i, a in known}
        monkeypatch.setattr(F, "_get", lambda *a, **k: z.getvalue())
        monkeypatch.setattr(F, "_catalog_ids", lambda s: ids)
        go.note = F.run(source).error
        t = pq.read_table(str(tmp_path / f"{source}.parquet")).to_pylist()
        return {(r["series_key"].split(":")[1], r["obs_date"].year): r["value"] for r in t}
    return go


def refused(run, tmp_path, match, *a, **k):
    with pytest.raises(DefinitiveError, match=match):
        run(*a, **k)
    assert not list(tmp_path.glob("*.parquet"))


@pytest.mark.parametrize("rows", [FILE, FILE[::-1]])
def test_fao_gf_takes_the_biomass_label_for_both_elements(run, rows):
    assert run(rows) == GOOD


def test_a_file_without_the_biomass_label_is_refused(run, tmp_path):
    """Before the split: only the old label. It must not take the place of the biomass one."""
    refused(run, tmp_path, "GF", [(NET, 2025, T1, 5)])


def test_one_element_without_its_label_is_refused(run, tmp_path):
    refused(run, tmp_path, "kept no row of element 72332", [FILE[0], (NET, 2025, T1, 5)])


@pytest.mark.parametrize("label", ["FAO TIER 2", "FAO TIER 1 (soil)", UN, ""])
def test_a_new_label_beside_the_right_one_is_refused(run, tmp_path, label):
    refused(run, tmp_path, r"new label for 72332\.6751", FILE + [(NET, 2024, label, 9)])


def test_a_label_known_for_one_element_is_new_for_another(run, tmp_path):
    refused(run, tmp_path, r"new label for 5110\.6751", FILE + [(AREA, 2024, T1, 9)])


def test_a_new_label_for_an_item_that_we_do_not_publish_stops_nothing(run):
    assert run(FILE + [(("72332", "9999", "105"), 2025, "FAO TIER 2", 9)]) == GOOD


@pytest.mark.parametrize("source", ["fao_ga", "fao_ge", "fao_gr", "fao_gt", "fao_gy"])
def test_the_other_filtered_sources_keep_their_label_and_stop_at_a_split(run, tmp_path, source):
    """Three of them have the element at the end of the key and not at the start."""
    rows = [(AREA, 2025, T1, 7), (AREA, 2025, UN, 8)]
    refused(run, tmp_path, r"new label for 5110\.6751", rows + [(AREA, 2025, BIO, 9)], known=[AREA], source=source)
    assert list(run(rows, known=[AREA], source=source).values()) == [7.0]


def test_an_area_with_only_other_labels_keeps_its_rows_and_is_named(run, capsys):
    """As the 7 areas of 72332: no biomass row at FAO. It stops nothing, its rows stay, and the pass says it."""
    alone = ("72332", "6751", "65")
    assert run(FILE + [(alone, 2020, BIO, 4)], known=(AREA, NET, alone)) == {**GOOD, ("72332.6751.65", 2020): 4.0}
    assert "not renewed" not in run.note
    capsys.readouterr()
    assert run(FILE + [(alone, 2025, T1, 9), (alone, 2025, LITTER, 9)], known=(AREA, NET, alone)) == {**GOOD, ("72332.6751.65", 2020): 4.0}
    assert "1 series not renewed" in run.note
    assert "these 1 series: FAO_GF:72332.6751.65" in capsys.readouterr().out


def test_a_filter_column_that_is_gone_is_refused(run, tmp_path):
    refused(run, tmp_path, "Source", FILE, columns=[c for c in COLS if c != "Source"])


def test_each_map_with_a_filter_names_the_labels_it_knows():
    n = 0
    for path in MAPS:
        with open(path, encoding="utf-8") as fh:
            m = json.load(fh)
        if m.get("row_filters"):
            n += 1
            want = " / ".join(m["row_filters"].values())
            assert m["known_labels"]["*"] and all(want in v for v in m["known_labels"].values()), path
            assert {"Element Code", "Item Code"} <= set(m["key_columns"]), path
    assert n >= 6
