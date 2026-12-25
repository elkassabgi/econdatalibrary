"""merge_and_write_bounded got three options for the unctad giants on 2026-12-24 (a list of new files, key_cuts, fold_key).
Every other caller must get what it got before: the statements, the settings with the memory limit, the batch size, the
file, the return values, the change report and the refusals. The callers are found in the code, so a new one fails here
until it is written down.

The statements of 780b71eda are pinned below. The comparison of the FILES with that code needs its merge.py:
    git show 780b71eda:updater/merge.py > F:/x/merge_base.py ; set ECON_MERGE_BASE to that path
Without ECON_MERGE_BASE those cases are skipped (CI has no history); the proof run is in the pull request."""
import ast
import datetime as dt
import importlib.util
import os
import random
import re
import subprocess
import sys

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
from updater import merge  # noqa: E402

BASE = os.environ.get("ECON_MERGE_BASE")
NEW_OPTIONS = {"key_cuts", "fold_key"}
SK, MEL = ("series_key", "obs_date"), ("flow", "series_key", "obs_date")

# caller -> (how it gives the new rows, the options it passes). eurostat and oecd come through _giant.run_giant.
FORMS = {
    "_giant report (eurostat, oecd)": ("table", SK, dict(min_ratio=0.97, report_changed_keys=True)),
    "_giant plain (eurostat, oecd)": ("table", SK, dict(min_ratio=0.97)),
    "insee_melodi": ("path", MEL, dict(dedup_keys=MEL)),
    "insee_melodi, stored copy": ("path+copy", MEL, dict(dedup_keys=MEL)),
    "statcan_lane report": ("path+copy", SK, dict(dedup_keys=SK, report_changed_keys=True, changed_keys_cap=10_000,
                                                  memory_limit="16GB")),
    "statcan_lane plain": ("path+copy", SK, dict(dedup_keys=SK, memory_limit="16GB")),
    # The one file of the World Bank (part 6b). Looked at for the new options, none is needed: it is ONE file, so its last row
    # wins as before; one sort of about 9 million rows needs no key_cuts (the whole pass had a peak of 1.8 GB); it folds the
    # changed series to indicators itself, after the merge. A row that the file does not have stays in the store.
    "worldbank_wdi": ("path+copy", SK, dict(dedup_keys=SK, report_changed_keys=True, changed_keys_cap=10_000)),
}


def _callers():
    """{file: [names of the options of each call]} of every call of merge_and_write_bounded outside merge.py and tests."""
    files = subprocess.run(["git", "grep", "-l", "merge_and_write_bounded", "--", "*.py"], cwd=ROOT, capture_output=True,
                           text=True, check=True).stdout.split()
    out = {}
    for f in files:
        if f.startswith("tests/") or f == "updater/merge.py":
            continue
        for n in ast.walk(ast.parse(open(os.path.join(ROOT, f), encoding="utf-8-sig").read())):
            if isinstance(n, ast.Call) and getattr(n.func, "attr", getattr(n.func, "id", "")) == "merge_and_write_bounded":
                out.setdefault(f, []).append({k.arg for k in n.keywords})
    return out


def test_the_callers_are_these_and_only_unctad_uses_the_new_options():
    got = _callers()
    assert sorted(got) == ["jobs/statcan_lane.py", "updater/strategies/fetchers/_giant.py",
                           "updater/strategies/fetchers/_unctad.py", "updater/strategies/fetchers/insee_melodi.py",
                           "updater/strategies/fetchers/worldbank_wdi.py"]
    assert [f for f, calls in got.items() if any(c & NEW_OPTIONS for c in calls)] == [
        "updater/strategies/fetchers/_unctad.py"]
    using = [os.path.basename(p) for p in ("eurostat.py", "oecd.py") if "bounded_merge=True" in open(
        os.path.join(ROOT, "updater", "strategies", "fetchers", p), encoding="utf-8").read()]
    assert using == ["eurostat.py", "oecd.py"]


# ------------------------------------------------------------------------------------------------- one recorded merge

def _table(rng, n, keys, years):
    # nearly every (key, date) once, five of them twice: more would be a shrink, and that is refused
    pairs = [(f"{a}.{b}", dt.date(y, 12, 31)) for a in "BACZ" for b in range(50) for y in years]
    # and always the three rows with an empty key or an empty date
    pairs = rng.sample(pairs, n - 8) + [(None, dt.date(years[0], 12, 31)), ("A.1", None), (None, None)]
    pairs += rng.sample(pairs, 5)
    rng.shuffle(pairs)
    cols = {"series_key": pa.array([p[0] for p in pairs], pa.string()),
            "obs_date": pa.array([p[1] for p in pairs], pa.date32()),
            "value": pa.array([rng.choice([None, float("nan"), 1.0, 2.0, 3.5]) for _ in range(n)], pa.float64())}
    if "flow" in keys:
        cols = {"flow": pa.array(["FG"[len(p[0] or "") % 2] for p in pairs], pa.string()), **cols}
    return pa.table(cols)


class _Log:
    """duckdb.connect with every statement and every batch size written down."""

    def __init__(self, folder, out):
        self.folder, self.out, self.con = folder, out, duckdb._real_connect()

    def execute(self, q, *a):
        q = q.replace(str(self.folder).replace("\\", "/"), "<D>").replace("\\", "/")
        q = re.sub(r"merge_pid\d+_[0-9a-f]+", "<SPILL>", q)
        self.out.append(re.sub(r"(max_temp_directory_size=')\d+", r"\1N", q))
        res, out = self.con.execute(self._raw(q, *a), *a), self.out

        class R:
            def to_arrow_reader(self, n):
                out.append(f"batch {n}")
                return res.to_arrow_reader(n)

            def __getattr__(self, name):
                return getattr(res, name)
        return R()

    def _raw(self, q, *a):
        return self._q

    def __getattr__(self, name):
        return getattr(self.con, name)


def _connect(folder, out):
    class C(_Log):
        def execute(self, q, *a):
            self._q = q
            return super().execute(q, *a)
    return lambda *a, **k: C(folder, out)


def _run(mod, monkeypatch, folder, form, seed, small=False, years_new=(2003, 2004, 2005), stored=True, drop=None):
    how, keys, kw = FORMS[form]
    os.makedirs(folder)
    rng = random.Random(seed)
    old, new = _table(rng, 400, keys, (2001, 2002, 2003)), _table(rng, 150, keys, years_new)
    if drop:
        new = new.drop_columns([drop])
    store = os.path.join(folder, "store.parquet")
    if stored:
        pq.write_table(old, store, row_group_size=90)
    before = open(store, "rb").read() if stored else None
    kw = dict(kw)
    if how == "table":
        args = (store, new)
    else:
        staged = os.path.join(folder, "new.parquet")
        pq.write_table(new, staged)
        args, kw["new_path"] = (store,), staged
        if how == "path+copy" and stored:
            kw["stored_copy"] = os.path.join(folder, "copy.parquet")
            pq.write_table(old, kw["stored_copy"], row_group_size=90)
    said = []
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", os.path.join(folder, "spill"))
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.delenv("AQUEDUCT_BOUNDED_MERGE_MEMORY", raising=False)
    monkeypatch.setattr(duckdb, "_real_connect", REAL_CONNECT, raising=False)
    monkeypatch.setattr(duckdb, "connect", _connect(folder, said))
    if not small:
        monkeypatch.setattr(mod, "BOUNDED_IN_MEMORY_MAX_BYTES", -1)
        monkeypatch.setattr(mod, "BOUNDED_IN_MEMORY_MAX_NEW_ROWS", -1)
    mod.begin_change_report()
    try:
        ret = mod.merge_and_write_bounded(*args, **kw)
        ret = (*ret[:2], type(ret[2]), list(ret[2].items())) if len(ret) == 3 else ret
    except Exception as e:                                               # noqa: BLE001 - a refusal is compared too
        ret = (type(e).__name__, str(e).replace(folder, "<D>"))
    after = open(store, "rb").read() if os.path.exists(store) else None
    left = sorted(os.listdir(folder))
    return {"ret": ret, "said": said, "bytes": after, "kept": after == before, "report": mod.change_report(), "left": left,
            "schema": pq.read_schema(store) if after else None}


REAL_CONNECT = duckdb.connect

_SORT = ('SELECT * FROM (SELECT {c}, CAST(file_row_number AS BIGINT) AS __i FROM read_parquet(\'<D>/{s}.parquet\', '
         'file_row_number=true) UNION ALL {n}) AS u ORDER BY {o}, __i ASC')
_NEWFILE = ("SELECT {c}, CAST(file_row_number AS BIGINT) + 400 AS __i FROM read_parquet('<D>/new.parquet', "
            "file_row_number=true)")


@pytest.mark.parametrize("form", sorted(FORMS))
def test_the_statements_settings_and_batch_size_are_those_of_780b71eda(tmp_path, monkeypatch, form):
    how, keys, kw = FORMS[form]
    got = _run(merge, monkeypatch, str(tmp_path / "a"), form, 1)
    cols = ", ".join(f'"{c}"' for c in (*[k for k in keys], "value"))
    new = (f"SELECT {cols}, __i FROM __bounded_new_rows" if how == "table" else _NEWFILE.format(c=cols))
    assert got["said"] == [
        f"SET memory_limit='{kw.get('memory_limit', '2GB')}'", "PRAGMA threads=2", "SET preserve_insertion_order=false",
        "SET temp_directory='<D>/spill/<SPILL>'", "SET max_temp_directory_size='NMB'",
        _SORT.format(c=cols, s="copy" if how == "path+copy" else "store", n=new,
                     o=", ".join(f'"{k}" ASC NULLS LAST' for k in keys)),
        f"batch {1 << 19}"]


# ------------------------------------------------------------------------------------------- the files, against the old code

@pytest.fixture(scope="module")
def old_code():
    if not BASE:
        pytest.skip("ECON_MERGE_BASE is not set")
    spec = importlib.util.spec_from_file_location("updater._merge_base", BASE)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert not hasattr(mod, "_Folded"), "this is not the old code"
    return mod


CASES = {"bounded": {}, "small inputs": {"small": True}, "first build": {"stored": False},
         "new data without a column (refused)": {"drop": "value"}}


@pytest.mark.parametrize("case", sorted(CASES))
@pytest.mark.parametrize("form", sorted(FORMS))
def test_the_file_and_all_answers_equal_the_old_code(tmp_path, monkeypatch, old_code, form, case):
    for seed in range(4):
        a = _run(old_code, monkeypatch, str(tmp_path / f"old{seed}"), form, seed, **CASES[case])
        b = _run(merge, monkeypatch, str(tmp_path / f"new{seed}"), form, seed, **CASES[case])
        assert a["bytes"] == b["bytes"] and a == b, (form, case, seed)
        if case == "bounded":
            assert not a["kept"] and a["said"], ("the bounded road was taken and it wrote a file", a["ret"])
            assert a["report"]["revised_rows"] > 5 and len(a["report"]["added"]) > 1, a["report"]
            t = pq.read_table(tmp_path / f"new{seed}" / "store.parquet").to_pylist()
            empty = {(x["series_key"], x["obs_date"]) for x in t if x["series_key"] is None or x["obs_date"] is None}
            assert empty == {(None, dt.date(2001, 12, 31)), (None, dt.date(2003, 12, 31)), ("A.1", None), (None, None)}
        if "refused" in case:
            assert a["kept"] and "missing column" in str(a["ret"])
