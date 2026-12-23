"""The key form of an imf_*_direct source is pinned (ledger R1725).

On 2026-10-28 the key of GFS_SOO got a METHODOLOGY slot. On 2026-12-23 ONE of its 715,824 series carried that
attribute (Albania, "GFSM14"). Every key got one more slot, so all October rows went to keys that no catalogue id
reaches, and the run said `ok`. These tests run the real parser on small SDMX documents of that shape, then the
real run() and the real merge on a temporary store.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import glob
import json
import os
import re
import sqlite3
import sys

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pytest.importorskip("duckdb")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from jobs import ingest_imf_direct as ing  # noqa: E402
from tools import audit_key_form_drift as audit  # noqa: E402
from tools import fold_imf_key_form as foldtool  # noqa: E402
from updater import key_form  # noqa: E402
from updater.errors import DefinitiveError  # noqa: E402
from updater.strategies.fetchers import _common, _imf_direct as M  # noqa: E402

SOO = "imf_gfssoo_direct"
PINS = ["COUNTRY", "FREQUENCY", "GFS_GRP", "INDICATOR", "SECTOR", "TYPE_OF_TRANSFORMATION"]


def ser(country="ALB", obs=(("2024", "1"),), sector="S13", **extra):
    at = {"COUNTRY": country, "SECTOR": sector, "GFS_GRP": "G1", "INDICATOR": "G1_T",
          "TYPE_OF_TRANSFORMATION": "XDC", "FREQUENCY": "A", "SCALE": "6", **extra}
    body = "".join(f'<Obs TIME_PERIOD="{p}" OBS_VALUE="{v}"/>' for p, v in obs)
    return "<Series " + " ".join(f'{k}="{v}"' for k, v in at.items() if v is not None) + f">{body}</Series>"


def doc(*series):
    return "<D><DataSet>" + "".join(series) + "</DataSet></D>"


FILL = [ser(country=f"C{i:03d}") for i in range(300)]              # so that one split stays under KEY_SPLIT_MAX


@pytest.fixture
def imf(monkeypatch, tmp_path):
    """IMF serves `box['xml']`; the store is tmp_path."""
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(M.config, "source_dir", lambda sid: str(tmp_path))
    monkeypatch.setattr(M, "_flow_version", lambda flow: "12.0.0")
    box = {"xml": doc(ser())}

    def get(url, dest):
        with open(dest, "w", encoding="utf-8") as fh:
            fh.write(box["xml"](url) if callable(box["xml"]) else box["xml"])
        return os.path.getsize(dest)
    monkeypatch.setattr(ing, "http_get_to_file", get)
    box["path"] = tmp_path / f"{SOO}.parquet"
    ing.KEY_REPORT.clear()
    yield box
    ing.KEY_REPORT.clear()


def rows(path):
    t = pq.read_table(path).to_pylist()
    out = {(r["series_key"], r["obs_date"].year): r["value"] for r in t}
    assert len(out) == len(t), "a (key, date) pair is stored twice"
    return out


def run(flow="GFS_SOO", sid=SOO):
    return M.run(flow, "IMF.STA", sid)


# ---- the fault itself ---------------------------------------------------------------------------------

def test_one_new_attribute_on_one_series_moves_no_key(imf, capsys):
    imf["xml"] = doc(ser("ALB"), ser("ITA"))
    assert run().status == "ok"
    imf["xml"] = doc(ser("ALB", METHODOLOGY="GFSM14", obs=(("2024", "2"), ("2025", "3"))),
                     ser("ITA", obs=(("2024", "1"), ("2025", "4"))))
    res = run()
    alb, ita = "GFS_SOO:ALB.A.G1.G1_T.S13.XDC", "GFS_SOO:ITA.A.G1.G1_T.S13.XDC"
    assert rows(imf["path"]) == {(alb, 2024): 2.0, (alb, 2025): 3.0, (ita, 2024): 1.0, (ita, 2025): 4.0}
    assert res.status == "ok" and "KEY FORM" not in (res.error or "")
    assert "excluded attribute METHODOLOGY (1 of 2 series)" in capsys.readouterr().out
    side = json.loads((imf["path"].parent / f"{SOO}.parquet.dims.json").read_text())
    assert side["key_dims"] == PINS, "the title builder reads this file"


def test_the_attribute_goes_away_again_and_the_key_stays(imf):
    imf["xml"] = doc(ser(METHODOLOGY="GFSM14"))
    run()
    imf["xml"] = doc(ser(obs=(("2025", "2"),)))
    assert run().status == "ok"
    assert {k for k, _ in rows(imf["path"])} == {"GFS_SOO:ALB.A.G1.G1_T.S13.XDC"}


def test_a_pinned_slot_that_the_pull_lacks_stays_as_an_empty_slot(imf):
    ing.pull("GFS_BS", "IMF.STA", "imf_gfsbs_direct", out_path=str(imf["path"]))
    assert set(rows(imf["path"])) == {("GFS_BS:ALB.A.G1.G1_T..S13.XDC", 2024)}


def test_a_source_without_a_pin_says_so(imf, capsys):
    ing.pull("NEW", "IMF.STA", "imf_new_direct", out_path=str(imf["path"]))
    assert "NO PIN" in capsys.readouterr().out


# ---- one old key, two or more methodologies -------------------------------------------------------------

def test_two_variants_the_untagged_one_keeps_the_present_id_and_no_row_is_lost(imf):
    imf["xml"] = doc(*FILL, ser(obs=(("2024", "1"),)), ser(METHODOLOGY="GFSM14", obs=(("2024", "9"),)))
    res = run()
    got = rows(imf["path"])
    assert got[("GFS_SOO:ALB.A.G1.G1_T.S13.XDC", 2024)] == 1.0
    assert got[("GFS_SOO:ALB.A.G1.G1_T.S13.XDC~METHODOLOGY=GFSM14", 2024)] == 9.0
    assert len(got) == 302
    assert res.status == "partial" and "two or more variants" in res.error and res.series_cursors


def test_two_tagged_variants_nobody_guesses(imf):
    imf["xml"] = doc(*FILL, ser(METHODOLOGY="GFSM01"), ser(METHODOLOGY="GFSM14"))
    res = run()
    base = "GFS_SOO:ALB.A.G1.G1_T.S13.XDC~METHODOLOGY="
    assert {k for k, _ in rows(imf["path"]) if "ALB" in k} == {base + "GFSM01", base + "GFSM14"}
    assert res.status == "partial" and "1 of them without one that keeps the present id" in res.error


def test_a_variant_without_data_does_not_count(imf):
    imf["xml"] = doc(*FILL, ser(obs=(("2024", "NaN"),)), ser(METHODOLOGY="GFSM14", obs=(("2024", "9"),)))
    assert run().status == "ok"
    assert rows(imf["path"])[("GFS_SOO:ALB.A.G1.G1_T.S13.XDC", 2024)] == 9.0


def test_a_real_new_dimension_is_refused_and_the_store_is_untouched(imf):
    run()
    before = imf["path"].read_bytes()
    imf["xml"] = doc(*[ser(c, VALUATION=v) for c in ("ALB", "ITA") for v in ("M", "N")])
    with pytest.raises(DefinitiveError, match="KEY FORM.*new dimension"):
        run()
    assert imf["path"].read_bytes() == before


def test_a_renamed_dimension_is_refused(imf):
    imf["xml"] = doc(ser(None, REF_AREA="ALB"), ser(None, REF_AREA="ITA", sector="S1"))
    with pytest.raises(ing.KeyFormRefused, match="rename"):
        ing.pull("GFS_SOO", "IMF.STA", SOO, out_path=str(imf["path"]))


# ---- slices ---------------------------------------------------------------------------------------------

def test_slices_that_carry_different_attributes_give_one_key_form(imf, monkeypatch):
    monkeypatch.setattr(ing, "_slice_windows", lambda first=1950: [("2010", "2019"), ("2020", "2029")])
    imf["xml"] = lambda u: doc(ser(obs=(("2015", "1"),))) if "startPeriod=2010" in u else doc(ser(METHODOLOGY="GFSM14"))
    ing._pull_sliced("GFS_SOO", "IMF.STA", SOO, str(imf["path"]), 0)
    assert set(rows(imf["path"])) == {("GFS_SOO:ALB.A.G1.G1_T.S13.XDC", 2015), ("GFS_SOO:ALB.A.G1.G1_T.S13.XDC", 2024)}


def test_a_slice_that_splits_a_key_is_refused_and_not_kept_for_resume(imf, monkeypatch, tmp_path):
    monkeypatch.setattr(ing, "_slice_windows", lambda first=1950: [("2010", "2019")])
    imf["xml"] = doc(*FILL, ser(), ser(METHODOLOGY="GFSM14"))
    with pytest.raises(ing.KeyFormRefused, match="sliced"):
        ing._pull_sliced("GFS_SOO", "IMF.STA", SOO, str(imf["path"]), 0, resume_token="v")
    assert not glob.glob(str(tmp_path / "*.slice00.parquet"))


# ---- the run-time guard ---------------------------------------------------------------------------------

def put(path, keyed):
    pq.write_table(pa.table({"series_key": [k for k, _, _ in keyed],
                             "obs_date": pa.array([dt.date(y, 12, 31) for _, y, _ in keyed], pa.date32()),
                             "value": [float(v) for _, _, v in keyed]}), path)


def test_run_goes_partial_when_the_store_holds_the_other_form(imf):
    put(imf["path"], [("GFS_SOO:ALB.A.G1.G1_T..S13.XDC", 2024, 1)])
    res = run()
    assert res.status == "partial" and res.error.startswith("KEY FORM: 1 stored key(s) stopped getting data")
    assert res.series_cursors, "the CSV phase still needs the cursors"


def test_run_goes_partial_when_an_attribute_slot_gets_a_value(imf):
    """The same fault inside a pinned form: gfsbs has a METHODOLOGY slot, so a value there moves the key."""
    assert run("GFS_BS", "imf_gfsbs_direct").status == "ok"
    imf["xml"] = doc(ser(METHODOLOGY="GFSM14", obs=(("2025", "2"),)))
    res = run("GFS_BS", "imf_gfsbs_direct")
    assert res.status == "partial" and "GFSM14" in res.error


def test_a_withdrawn_series_is_not_a_twin():
    d = ["COUNTRY", "FREQUENCY", "INDICATOR"]
    assert key_form.stale_twins(["F:A.A.X", "F:B.A.X"], ["F:A.A.X", "F:C.A.X"], d) == {}


def test_a_form_that_two_fresh_keys_share_proves_nothing():
    assert key_form.stale_twins(["F:A.BPM4"], ["F:A.BPM5", "F:A.BPM6"], ["COUNTRY", "METHODOLOGY"]) == {}


# ---- the pins -------------------------------------------------------------------------------------------

def test_each_source_that_uses_the_shared_run_has_a_pin():
    with open(ing.KEY_DIMS_FILE, encoding="utf-8") as fh:
        pins = json.load(fh)
    unproven = set(pins["_unproven"])
    users = set()
    for p in glob.glob(os.path.join(ROOT, "updater", "strategies", "fetchers", "imf_*_direct.py")):
        with open(p, encoding="utf-8") as fh:
            if re.search(r"^\s+return _base\.run\(", fh.read(), re.M):
                users.add(os.path.basename(p)[:-3])
    assert len(users) > 40
    assert users - set(pins) == unproven, "a new source needs a pin equal to its catalogued key form"


def test_the_soo_pin_is_the_catalogued_form():
    assert ing.pinned_key_dims(SOO) == PINS
    assert "METHODOLOGY" in ing.pinned_key_dims("imf_gfsbs_direct"), "the siblings have had the slot since August"


def test_no_pin_holds_publication_metadata_or_is_out_of_order():
    with open(ing.KEY_DIMS_FILE, encoding="utf-8") as fh:
        for sid in json.load(fh):
            if not sid.startswith("_"):
                d = ing.pinned_key_dims(sid)
                assert d == sorted(d) and not set(d) & ing.NON_IDENTITY, sid


# ---- the fold ------------------------------------------------------------------------------------------

O, N = "GFS_SOO:{}.A.G1.G1_T.S13.XDC", "GFS_SOO:{}.A.G1.G1_T.{}.S13.XDC"
OLD_ROWS = [(O.format("ALB"), 2023, 1), (O.format("ALB"), 2024, 1), (O.format("ITA"), 2024, 5), (O.format("OLD"), 1999, 7)]
MIXED = OLD_ROWS + [(N.format("ALB", "GFSM14"), 2024, 2), (N.format("ALB", "GFSM14"), 2025, 3),
                    (N.format("ITA", ""), 2024, 5), (N.format("NEW", ""), 2025, 8)]


def test_fold_gives_what_the_pinned_run_would_have_given(tmp_path, imf):
    """The oracle is the real path: the August rows, then the October pull through run() with the pin."""
    put(tmp_path / "mixed.parquet", MIXED)
    out, rep, changed = foldtool.fold(pq.read_table(tmp_path / "mixed.parquet"), PINS, ["METHODOLOGY"])
    pq.write_table(out, tmp_path / "folded.parquet")
    put(imf["path"], OLD_ROWS)
    imf["xml"] = doc(ser("ALB", METHODOLOGY="GFSM14", obs=(("2024", "2"), ("2025", "3"))),
                     ser("ITA", obs=(("2024", "5"),)), ser("NEW", obs=(("2025", "8"),)))
    assert run().status == "ok"
    assert rows(tmp_path / "folded.parquet") == rows(imf["path"])
    assert changed == [O.format("ALB"), O.format("NEW")]
    assert (rep["rows_out"], rep["keys_out"], rep["keys_in_both"]) == (6, 4, 2)
    assert (rep["pairs_in_both_same_value"], rep["pairs_in_both_new_value_wins"],
            rep["dates_only_old_form_of_a_twin"]) == (1, 1, 1)
    assert all(rep["checks"].values())


@pytest.mark.parametrize("extra_rows,why", [
    ([(N.format("ITA", "GFSM01"), 2024, 6)], "two long keys become one"),
    ([("GFS_SOO:A.B", 2024, 6)], "slots"),
    ([(O.format("ITA"), 2024, 6)], "stored twice")])
def test_fold_refuses(tmp_path, extra_rows, why):
    put(tmp_path / "m.parquet", MIXED + extra_rows)
    with pytest.raises(foldtool.Refused, match=why):
        foldtool.fold(pq.read_table(tmp_path / "m.parquet"), PINS, ["METHODOLOGY"])


def test_fold_apply_backs_up_publishes_and_reads_back(tmp_path, monkeypatch):
    from core import catalog_path
    from tools import prune_series_cursors as psc
    from updater import blob, config
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    d = tmp_path / "data" / "clean_full" / SOO
    d.mkdir(parents=True)
    path = d / f"{SOO}.parquet"
    put(path, MIXED)
    old = path.read_bytes()
    side = d / f"{SOO}.parquet.dims.json"
    side.write_text(json.dumps({"flow": "GFS_SOO", "agency": "IMF.STA", "key_dims": ["X"]}))
    monkeypatch.setattr(config, "source_dir", lambda sid: str(d))
    monkeypatch.setattr(psc, "runs_in_flight", lambda: [])
    monkeypatch.setattr(blob, "refuse_unless_live_checkout", lambda what: None)
    monkeypatch.setattr(catalog_path, "write_session", lambda *a, **k: contextlib.nullcontext())
    kept = {}

    def backup(p, key):
        with open(p, "rb") as fh:
            kept[key] = fh.read()
        return key
    monkeypatch.setattr(blob, "backup_store_object", backup)
    args = ["--source", SOO, "--extra", "METHODOLOGY", "--report", str(tmp_path / "r.json")]
    assert foldtool.main(args) == 0 and path.read_bytes() == old, "the default is a dry run"
    monkeypatch.setattr(psc, "runs_in_flight", lambda: ["busy"])
    assert foldtool.main([*args, "--apply"]) == 1 and path.read_bytes() == old
    monkeypatch.setattr(psc, "runs_in_flight", lambda: [])
    assert foldtool.main([*args, "--apply"]) == 0
    assert old in kept.values() and len(kept) == 2
    assert len(rows(path)) == 6
    assert json.loads(side.read_text()) == {"flow": "GFS_SOO", "agency": "IMF.STA", "key_dims": PINS}
    assert foldtool.main([*args, "--apply"]) == 1, "a second run finds nothing to fold"


# ---- the detector --------------------------------------------------------------------------------------

def test_detector_finds_the_soo_fault_and_leaves_the_healthy_forms():
    a = O.format("ALB")
    r = audit.judge({a: "2024-12-31", N.format("ALB", ""): "2025-12-31"}, {a}, PINS)
    assert (r["verdict"], r["forks"], r["newer"]) == ("FORK", 1, 1)
    b = "GFS_BS:ALB.A.BS.F12..S13.XDC"
    assert audit.judge({b: "2025-12-31"}, {b})["verdict"] == "CLEAN"
    # a new series without a catalogue row is coverage, not a fork
    assert audit.judge({b: "2025-12-31", b.replace("ALB", "ITA"): "2025-12-31"}, {b})["verdict"] == "CLEAN"
    dims = ["COUNTRY", "FREQUENCY", "GFS_GRP", "INDICATOR", "METHODOLOGY", "SECTOR", "TYPE_OF_TRANSFORMATION"]
    assert audit.judge({b: "2024", b.replace("..", ".GFSM14."): "2025"}, {b}, dims)["verdict"] == "FORK"
    assert audit.judge({"EURUSD": "2025"}, {"EUR:USD"})["verdict"] == "BRIDGED"
    assert audit.judge({"F:A.B": "1", "F:C.D.E": "1"}, {"F:A.B"})["verdict"] == "MIXED"


def test_detector_never_calls_an_unmeasured_source_clean():
    assert audit.judge({}, {"a"})["verdict"] == "UNMEASURED"
    assert audit.judge({"a": "1"}, set())["verdict"] == "UNMEASURED"
    assert audit.judge({"a": "1"}, {"a"}, capped=True)["verdict"] == "UNMEASURED"
    assert audit.CURSOR_CAP == _common.CURSOR_CAP


def test_detector_end_to_end_on_databases(tmp_path, capsys):
    s, c = str(tmp_path / "s.db"), str(tmp_path / "c.db")
    con = sqlite3.connect(s)
    con.execute("CREATE TABLE series_cursor(source_id TEXT, series_key TEXT, last_obs_date TEXT)")
    con.executemany("INSERT INTO series_cursor VALUES(?,?,?)", [
        (SOO, O.format("ALB"), "2024-12-31"), (SOO, N.format("ALB", ""), "2025-12-31")])
    con.commit()
    con.close()
    con = sqlite3.connect(c)
    con.execute("CREATE TABLE series(series_id TEXT PRIMARY KEY)")
    con.execute("INSERT INTO series VALUES(?)", (f"{SOO}:" + O.format("ALB"),))
    con.commit()
    con.close()
    args = ["--state", s, "--catalog", c, "--source", SOO]
    assert audit.main(args) == 1
    (tmp_path / "k.txt").write_text(O.format("ALB") + "\n")
    assert audit.main([*args, "--keys", f"{SOO}={tmp_path / 'k.txt'}"]) == 0
    assert "CLEAN 1" in capsys.readouterr().out
