"""A '#part' id keeps serving its category when ILO renames the category's code.

THE DEFECT (gate rows of 2026-12). ILO renamed the occupation code OCU_SKILL_L3-4 to OCU_SKILL_L34. The
catalogue id keeps the old code, the resolver matched it literally, and the new file has no such value:
"zero rows matched". Each refreshed indicator then became a desktop debt that no derive could pay, because
the desktop derive uses the same resolver, and the public series stopped at the last release before the
rename. Codes, labels and row counts were read from ILO's own files on 2026-12-23.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from econdl import _resolve as R  # noqa: E402

STEM = "EES_TEES_ECO_OCU_NB_A"
OLD, NEW = "OCU_SKILL_L3-4", "OCU_SKILL_L34"


def _store(tmp_path, rows, dim="classif2"):
    """rows: [(classif1, classif2, value)]"""
    d = tmp_path / "ilostat"
    d.mkdir()
    n = len(rows)
    pq.write_table(pa.table({
        "series_key": pa.array([f"ilostat:EES:AAA:{a}:{b}:SRC" for a, b, _ in rows], pa.string()),
        "obs_date": pa.array([dt.date(2025, 12, 31)] * n, pa.date32()),
        "value": pa.array([v for _, _, v in rows], pa.float64()),
        "classif1": pa.array([a for a, _, _ in rows], pa.string()),
        "classif2": pa.array([b for _, b, _ in rows], pa.string()),
    }), str(d / f"{STEM}.parquet"))
    (d / "_split_map.json").write_text(json.dumps({STEM: {"dim": dim, "parts": 4}}), encoding="utf-8")
    return str(tmp_path)


def _values(root, part):
    res = R.resolve(f"ilostat:{STEM}#{part}", root=root)
    return sorted(R.read_native(res).column("value").to_pylist())


def test_the_old_id_serves_the_renamed_code(tmp_path):
    root = _store(tmp_path, [("ECO_T", "OCU_SKILL_L1", 1.0), ("ECO_T", "OCU_SKILL_L2", 2.0),
                             ("ECO_T", NEW, 34.0), ("ECO_A", NEW, 35.0)])
    assert _values(root, OLD) == [34.0, 35.0]


def test_a_file_from_before_the_rename_still_resolves(tmp_path):
    root = _store(tmp_path, [("ECO_T", "OCU_SKILL_L1", 1.0), ("ECO_T", OLD, 34.0)])
    assert _values(root, OLD) == [34.0]


def test_a_file_that_holds_both_codes_is_never_joined(tmp_path):
    root = _store(tmp_path, [("ECO_T", OLD, 34.0), ("ECO_T", NEW, 99.0)])
    assert _values(root, OLD) == [34.0]


def test_a_pair_split_follows_the_rename_in_its_own_column(tmp_path):
    root = _store(tmp_path, [("ECO_T", NEW, 34.0), ("ECO_A", NEW, 35.0), ("ECO_T", "OCU_SKILL_L1", 1.0)],
                  dim="classif1+classif2")
    assert _values(root, f"ECO_T~{OLD}") == [34.0]


def test_negative_control_a_code_with_no_recorded_rename_still_matches_nothing(tmp_path):
    """A category that ILO stopped publishing is not replaced by another one."""
    root = _store(tmp_path, [("AGE_T", "JBT_TIME_FULL", 1.0), ("AGE_T", "JBT_TIME_TOTAL", 2.0)])
    try:
        got = _values(root, "JBT_TIME_X")
    except R.ResolveError as e:
        assert "zero rows matched" in str(e)
    else:
        pytest.fail(f"expected 'zero rows matched', got {got}")
