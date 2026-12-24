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
from updater.strategies.fetchers import _common, _imf_direct as M, _key_hold as key_hold  # noqa: E402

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
    monkeypatch.setattr(M.config, "DATA_ROOT", str(tmp_path / "data" / "clean_full"))    # the stage goes beside it
    monkeypatch.setattr(M, "_flow_version", lambda flow: "12.0.0")
    monkeypatch.setattr(M.config, "STATE_DB", str(tmp_path / "no_state.db"))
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


def run(flow="GFS_SOO", sid=SOO, **kw):
    return M.run(flow, "IMF.STA", sid, **kw)


# ---- the fault itself ---------------------------------------------------------------------------------

def test_one_new_attribute_on_one_series_moves_no_key(imf, capsys):
    imf["xml"] = doc(ser("ALB"), ser("ITA"))
    assert run().status == "ok"
    imf["xml"] = doc(ser("ALB", METHODOLOGY="GFSM14", obs=(("2024", "2"), ("2025", "3"))),
                     ser("ITA", obs=(("2024", "1"), ("2025", "4"))))
    res = run()
    alb, ita = "GFS_SOO:ALB.A.G1.G1_T.S13.XDC", "GFS_SOO:ITA.A.G1.G1_T.S13.XDC"
    assert rows(imf["path"]) == {(alb, 2024): 2.0, (alb, 2025): 3.0, (ita, 2024): 1.0, (ita, 2025): 4.0}
    assert res.status == "partial", "same id, another methodology: the data is merged, but nobody may call it ok"
    assert "METHODOLOGY" in capsys.readouterr().out
    assert "excluded attribute METHODOLOGY on 1 of 2 series (GFSM14 1)" in res.error
    side = json.loads((imf["path"].parent / f"{SOO}.parquet.dims.json").read_text())
    assert side["key_dims"] == PINS, "the title builder reads this file"


def test_the_attribute_goes_away_again_and_the_key_stays(imf):
    imf["xml"] = doc(ser(METHODOLOGY="GFSM14"))
    run()
    imf["xml"] = doc(ser(obs=(("2025", "2"),)))
    assert run().status == "partial"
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


@pytest.mark.parametrize("other", [ser(obs=(("2024", "9"),)), ser(METHODOLOGY="GFSM01", obs=(("2024", "9"),))])
def test_a_tagged_variant_without_data_does_not_count(imf, other):
    imf["xml"] = doc(*FILL, other, ser(METHODOLOGY="GFSM14", obs=(("2024", "NaN"),)))
    assert run().status == "ok", "one variant has data, so nothing is split"
    assert rows(imf["path"])[("GFS_SOO:ALB.A.G1.G1_T.S13.XDC", 2024)] == 9.0
    assert not [k for k, _ in rows(imf["path"]) if "~" in k]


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
    assert not glob.glob(str(tmp_path / "*.slice00*")), "the slice, its key record or its document is still there"


# ---- the hold and the tag record (review of PR 395: A, B) ------------------------------------------------

ALB = "GFS_SOO:ALB.A.G1.G1_T.S13.XDC"


def files(imf):
    d = imf["path"].parent
    return [json.loads((d / f).read_text()) if (d / f).exists() else None for f in (key_hold.TAGS, key_hold.HOLD)]


@pytest.mark.parametrize("was,then", [(None, "GFSM14"), ("GFSM14", None), ("GFSM01", "GFSM14")])
def test_a_stored_series_whose_methodology_changes_is_never_ok(imf, was, then):
    imf["xml"] = doc(ser(METHODOLOGY=was), ser("ITA"))
    assert run().status == "ok"
    imf["xml"] = doc(ser(METHODOLOGY=then, obs=(("2024", "2"), ("2025", "3"))), ser("ITA"))
    res = run()
    old, new = ("METHODOLOGY=" + was if was else "no tag"), ("METHODOLOGY=" + then if then else "no tag")
    assert res.status == "partial" and res.error.startswith("KEY FORM HOLD since 20")
    assert f"1 stored series changed an attribute that is not in the key (e.g. {ALB}: {old} -> {new})" in res.error
    assert res.series_cursors[ALB] == "2025-12-31" and rows(imf["path"])[(ALB, 2025)] == 3.0, "the data is merged"
    tags, hold = files(imf)
    assert tags["tags"] == ({ALB: [old]} if was else {}), "the record waits for a person"
    assert hold["pending_tags"] == {ALB: [new if then else ""]}


def test_a_series_that_is_new_in_the_store_may_have_a_tag(imf):
    imf["xml"] = doc(ser("ITA"))
    run()
    imf["xml"] = doc(ser("ITA"), ser(METHODOLOGY="GFSM14"))
    res = run()
    assert res.status == "ok"
    assert res.error.endswith("excluded attribute METHODOLOGY on 1 of 2 series (GFSM14 1)"), "the note names it"
    assert files(imf)[0]["tags"] == {ALB: ["METHODOLOGY=GFSM14"]}
    assert run().status == "no_change", "the same tag again is no change"


def test_a_series_without_data_keeps_its_recorded_tag(imf):
    imf["xml"] = doc(ser(METHODOLOGY="GFSM14"), ser("ITA"), ser("BFA"))
    run()
    imf["xml"] = doc(ser("ITA"), ser("BFA"))
    assert run().status == "no_change"
    assert files(imf)[0]["tags"] == {ALB: ["METHODOLOGY=GFSM14"]}


def test_slices_of_an_earlier_run_are_not_compared(imf, monkeypatch, capsys):
    imf["xml"] = doc(ser(METHODOLOGY="GFSM14"))
    run()
    real = ing.pull

    def pull(*a, **k):
        n = real(*a, **k)
        ing.KEY_REPORT.update(tags={}, tags_incomplete=True)
        return n
    monkeypatch.setattr(ing, "pull", pull)
    assert run().status == "no_change" and "tags not compared" in capsys.readouterr().out
    assert files(imf)[0]["tags"] == {ALB: ["METHODOLOGY=GFSM14"]}


@pytest.fixture
def faulty(imf, monkeypatch):
    """A store whose last pass found a methodology change and placed the hold; `imf['pulls']` counts the pulls."""
    imf["xml"] = doc(ser())
    run()
    imf["xml"] = doc(ser(METHODOLOGY="GFSM14"))
    imf["res"] = run()
    imf["pulls"], real = [], ing.pull
    monkeypatch.setattr(ing, "pull", lambda *a, **k: imf["pulls"].append(1) or real(*a, **k))
    monkeypatch.setattr(M, "_flow_version", lambda flow: pytest.fail("a held pass asks IMF nothing"))
    return imf


def test_a_held_pass_says_the_fault_again_and_sends_no_request(faulty):
    for _ in range(3):
        res = run()
        assert res.status == "partial" and "no request to IMF before" in res.error and "GFSM14" in res.error
        assert res.changed_keys == {} and res.merged_rows == 0 and res.obs == 0, "nothing for the CSV step to do"
    assert faulty["pulls"] == []


def state_with(tmp_path, monkeypatch, error):
    from updater import config
    p = tmp_path / "unit.db"
    p.unlink(missing_ok=True)
    con = sqlite3.connect(str(p))
    con.execute("CREATE TABLE unit_state(source_id TEXT, last_error TEXT)")
    con.execute("INSERT INTO unit_state VALUES(?,?)", (SOO, error))
    con.commit()
    con.close()
    monkeypatch.setattr(config, "STATE_DB", str(p))


def test_a_pass_that_died_before_its_csv_step_is_handed_over_again(faulty, tmp_path, monkeypatch):
    err = faulty["res"].error
    for recorded, want in ((err, {}), ("an older error", {ALB: "2024-12-31"}),
                           (err + "; csv_derive crashed: X", {ALB: "2024-12-31"})):
        state_with(tmp_path, monkeypatch, recorded)
        assert run().changed_keys == want, recorded
    assert faulty["pulls"] == []


def test_the_csv_words_are_the_orchestrators_own():
    with open(os.path.join(ROOT, "updater", "orchestrate.py"), encoding="utf-8") as fh:
        src = fh.read()
    assert all(w in src for w in key_hold.LOST_NOTES)


@pytest.mark.parametrize("ends", ["accept", "new pin", "time"])
def test_the_hold_ends(faulty, monkeypatch, ends):
    monkeypatch.setattr(M, "_flow_version", lambda flow: "12.0.0")
    h = key_hold.KeyHold(str(faulty["path"].parent), SOO)
    if ends == "accept":
        with pytest.raises(DefinitiveError, match="read it again"):
            h.accept("2026-01-01T00:00:00+00:00")
        h.accept(h.hold()["utc"])
        assert h.tags() == {ALB: ["METHODOLOGY=GFSM14"]}
    elif ends == "new pin":
        monkeypatch.setattr(ing, "pin_signature", lambda sid: "other")
    else:
        later = key_hold._now() + dt.timedelta(days=key_hold.hold_days(SOO, False), minutes=1)
        monkeypatch.setattr(key_hold, "_now", lambda: later)
    res = run()
    assert faulty["pulls"] == [1]
    assert (res.status, bool(files(faulty)[1])) == (("no_change", False) if ends == "accept" else ("partial", True)), \
        "only a person's yes makes the fault go away"


def test_a_refused_pull_is_held_too(imf, monkeypatch):
    run()
    imf["xml"] = doc(*[ser(c, VALUATION=v) for c in ("ALB", "ITA") for v in ("M", "N")])
    with pytest.raises(DefinitiveError, match="new dimension"):
        run()
    monkeypatch.setattr(ing, "pull", lambda *a, **k: pytest.fail("pulled again"))
    with pytest.raises(DefinitiveError, match="no request to IMF before.*new dimension"):
        run()


def test_a_damaged_record_stops_before_the_pull(imf, monkeypatch):
    monkeypatch.setattr(ing, "pull", lambda *a, **k: pytest.fail("pulled"))
    for f in (key_hold.TAGS, key_hold.HOLD):
        (imf["path"].parent / f).write_text("[1")
        with pytest.raises(DefinitiveError, match="damaged"):
            run()
        (imf["path"].parent / f).unlink()


def test_the_recovery_that_the_error_names_does_not_hide_a_tag(imf):
    """The person does what the text says, word for word."""
    imf["xml"] = doc(ser(METHODOLOGY="GFSM14"), ser("ITA"))
    assert run().status == "ok"
    d = imf["path"].parent
    for f in (key_hold.TAGS, key_hold.HOLD):
        (d / f).write_text("[1")
        with pytest.raises(DefinitiveError) as e:
            run()
        (d / f).write_text(re.search(r"write (.+?) to it through blob", str(e.value)).group(1))
        res = run()
        assert res.status == "partial" and f"(e.g. {ALB}: no tag -> METHODOLOGY=GFSM14)" in res.error, f
    assert json.loads((d / key_hold.HOLD).read_text())["seen"] == 1, "{} in the hold file is no hold, so it is a new one"


def after(monkeypatch, days):
    later = key_hold._now() + dt.timedelta(days=days)
    monkeypatch.setattr(key_hold, "_now", lambda: later)


def test_a_merged_fault_is_said_again_with_its_first_date(faulty, monkeypatch):
    first = files(faulty)[1]["utc"]
    monkeypatch.setattr(M, "_flow_version", lambda flow: "12.0.0")
    after(monkeypatch, 80)
    assert "seen 1x" in run().error and faulty["pulls"] == [], "a quarterly source is not asked before its time"
    after(monkeypatch, 2)
    res = run()
    hold = files(faulty)[1]
    assert faulty["pulls"] == [1] and (hold["first"], hold["seen"]) == (first, 2) and hold["utc"] > first
    assert res.error.startswith(f"KEY FORM HOLD since {first} (seen 2x, last {hold['utc']}; no request to IMF before ")


def test_a_second_refusal_ends_the_requests(imf, monkeypatch):
    run()
    imf["xml"] = doc(*[ser(c, VALUATION=v) for c in ("ALB", "ITA") for v in ("M", "N")])
    pulls, real = [], ing.pull
    monkeypatch.setattr(ing, "pull", lambda *a, **k: pulls.append(1) or real(*a, **k))
    for days, n, words in ((0, 1, "no request to IMF before"), (31, 2, "no more requests to IMF"), (400, 2, "no more requests to IMF")):
        after(monkeypatch, days)
        with pytest.raises(DefinitiveError, match=words):
            run()
        assert len(pulls) == n, "one more pull after the first refusal, then a person must act"
    assert files(imf)[1]["until"] is None and files(imf)[1]["seen"] == 2


def test_a_merged_fault_makes_no_more_pulls_than_the_cadence():
    from updater import registry
    from updater.strategies.base import CADENCE_DAYS
    assert key_hold.hold_days("imf_eer_direct", False) == pytest.approx(6.3), "weekly"
    assert key_hold.hold_days(SOO, False) == pytest.approx(81), "quarterly: no 30-day limit"
    cad = {e["source_id"]: e.get("cadence") for e in registry.load()["sources"]}
    with open(ing.KEY_DIMS_FILE, encoding="utf-8") as fh:
        for sid in json.load(fh):
            if not sid.startswith("_"):
                assert key_hold.hold_days(sid, False) == pytest.approx(0.9 * CADENCE_DAYS.get(cad.get(sid), 7)), sid
                assert key_hold.hold_days(sid, True) == 30, sid


def test_the_version_probe_is_held_too(faulty, monkeypatch):
    from updater.strategies.fetchers import imf_gfssoo_direct as mod
    assert mod.current_vintage(None) is None, "the fixture fails the test when the probe asks IMF"
    h = key_hold.KeyHold(str(faulty["path"].parent), SOO)
    h.accept(h.hold()["utc"])
    monkeypatch.setattr(M, "_flow_version", lambda flow: "12.0.0")
    assert mod.current_vintage(None) == "GFS_SOO:12.0.0"


@pytest.mark.parametrize("paused", [False, True])
def test_health_and_the_mail_name_a_hold_of_a_source_that_is_not_live(tmp_path, monkeypatch, paused):
    """`paused`: the registry pauses the IMF sources (2026-12-24), so the row reads PAUSED; the hold stays in it."""
    from updater import health, send_digest
    from updater.state import StateStore
    sid, now = "imf_eer_direct", dt.datetime.now(dt.timezone.utc)
    h = key_hold.KeyHold(str(tmp_path), sid)
    first = (now - dt.timedelta(days=10)).isoformat(timespec="seconds")
    err = h.note({**h.place("pin", "1 stored series changed (e.g. EER:A.B)"), "first": first})
    monkeypatch.setattr(health, "paused_reason", lambda e: "on hold" if paused and e["source_id"] == sid else None)
    st = StateStore(path=str(tmp_path / "s.db"))
    iso = now.isoformat(timespec="seconds")
    st.upsert_source(sid, status="ok", last_success_utc=iso, last_attempt_utc=iso)
    st.upsert_unit(sid, "_all", status="partial", last_obs_date=iso[:10], last_attempt_utc=iso, last_success_utc=iso,
                   last_error="hand-over ab12: " + err)
    row = next(r for r in health.assess(store=st)["sources"] if r["source"] == sid)
    st.close()
    assert (row["health"], row["live"], row["key_form_hold"]["since"]) == ("PAUSED" if paused else "ATTENTION", False, first)
    if paused:
        assert row["attention"][:2] == ["paused on purpose (registry paused): on hold", "without the pause this row reads ATTENTION"]
    said = row["attention"][2 if paused else 0]
    assert said.startswith(f"KEY FORM HOLD since {first[:10]} (10 days): 1 stored series changed (e.g. EER:A.B)"), said
    assert f"--source {sid} --accept " in said
    rows = [(sid, "partial", None, None, err, iso), ("cnb", "ok", None, None, err, iso)]
    lines = send_digest.key_form_lines(rows, now, {"cnb"})
    assert "1 source(s)" in lines[0] and said in lines[1] and f"{sid} (not live): " in lines[1]
    assert send_digest.key_form_lines(rows[1:], now) == ["  key form holds: none", ""], "an ok source has no hold"


def test_the_accept_tool(store, monkeypatch):
    from tools import key_form_hold as tool
    from tools import prune_series_cursors as psc
    h = key_hold.KeyHold(os.path.dirname(store.p), SOO)
    utc = h.place("pin", "a tag changed", pending={ALB: ["METHODOLOGY=GFSM14"]})["utc"]
    accept = ["--source", SOO, "--accept", utc]
    assert tool.main(["--source", SOO]) == 0 and h.hold(), "without --accept it only reads"
    assert tool.main([*accept[:3], "2026-01-01T00:00:00+00:00"]) == 1 and h.hold(), "another hold than the one read"
    monkeypatch.setattr(psc, "runs_in_flight", lambda: ["busy"])
    assert tool.main(accept) == 1 and h.hold()
    monkeypatch.setattr(psc, "runs_in_flight", lambda: [])
    with monkeypatch.context() as m:
        m.setenv("AQUEDUCT_BACKEND", "local" if os.environ.get("AQUEDUCT_BACKEND") == "r2" else "r2")
        assert tool.main(["--source", SOO]) == 1, "the store that users do not get says nothing about the hold"
    assert tool.main(accept) == 0 and h.hold() == {} and h.tags() == {ALB: ["METHODOLOGY=GFSM14"]}


# ---- the run-time guard ---------------------------------------------------------------------------------

def put(path, keyed):
    pq.write_table(pa.table({"series_key": [k for k, _, _ in keyed],
                             "obs_date": pa.array([dt.date(y, 12, 31) for _, y, _ in keyed], pa.date32()),
                             "value": [float(v) for _, _, v in keyed]}), path)


def test_a_retired_key_that_is_only_a_copy_is_no_fault_and_no_cursor(imf):
    put(imf["path"], [(N.format("ALB", ""), 2024, 1), (O.format("ALB"), 2024, 1)])
    res = run()
    assert res.status == "no_change" and set(res.series_cursors) == {ALB}
    assert res.obs == 1, "the public row count does not count the copy"
    assert len(rows(imf["path"])) == 2, "and nothing is removed"


@pytest.mark.parametrize("copy", [("ALB", 2025), ("OLD", 2020)])
def test_a_retired_key_with_data_that_its_public_key_has_not_is_a_fault(imf, copy):
    put(imf["path"], [(N.format(copy[0], ""), copy[1], 1)])
    res = run()
    assert res.status == "partial" and "of the retired form hold data that their public key has not" in res.error
    assert set(res.series_cursors) == {ALB}, "the CSV phase still needs the public cursors"


def test_the_copy_does_not_raise_the_floor_of_a_pull(imf, monkeypatch):
    """Half of (public rows + copy) is about one full pull of GFS_SOO: the floor would refuse each good pull."""
    put(imf["path"], [(f.format("ALB", "") if f is N else f.format("ALB"), y, 1) for f in (N, O) for y in range(2000, 2010)])
    seen = []
    real = ing.pull
    monkeypatch.setattr(ing, "pull", lambda *a, **k: seen.append(k["min_obs"]) or real(*a, **{**k, "min_obs": 0}))
    run()
    assert seen == [5]


def test_run_goes_partial_when_an_attribute_slot_gets_a_value(imf):
    """The same fault inside a pinned form: gfsbs has a METHODOLOGY slot, so a value there moves the key."""
    assert run("GFS_BS", "imf_gfsbs_direct").status == "ok"
    imf["xml"] = doc(ser(METHODOLOGY="GFSM14", obs=(("2025", "2"),)))
    res = run("GFS_BS", "imf_gfsbs_direct")
    assert res.status == "partial" and "GFSM14" in res.error


def test_a_measured_source_says_the_key_form_after_its_token_and_owes_its_keys_while_held(imf, monkeypatch, tmp_path):
    """The owed mark (PR 391) and the hold together: the token stays first, and a held pass pays only its debt."""
    from updater import config
    gfsbs = ("GFS_BS", "imf_gfsbs_direct")
    assert run(*gfsbs, measured=True).status == "ok"
    imf["xml"] = doc(ser(METHODOLOGY="GFSM14", obs=(("2025", "2"),)))
    res = run(*gfsbs, measured=True)
    new = "GFS_BS:ALB.A.G1.G1_T.GFSM14.S13.XDC"
    assert res.status == "partial" and re.match(r"hand-over \S+: KEY FORM HOLD since 20", res.error), res.error
    assert res.changed_keys == {new: "2025-12-31"}
    monkeypatch.setattr(ing, "pull", lambda *a, **k: pytest.fail("a held pass pulled"))

    def recorded(error):
        monkeypatch.setattr(config, "STATE_DB", str(tmp_path / f"u{abs(hash(error))}.db"))
        con = sqlite3.connect(config.STATE_DB)
        con.execute("CREATE TABLE unit_state(source_id TEXT, status TEXT, obs_count INTEGER, last_error TEXT)")
        con.execute("INSERT INTO unit_state VALUES('imf_gfsbs_direct','partial',2,?)", (error,))
        con.commit()
        con.close()
    recorded("an older error")                                 # the CSV step of that pass was never recorded
    again = run(*gfsbs, measured=True)
    assert again.status == "partial" and again.changed_keys == {new: "2025-12-31"}
    assert re.match(r"hand-over \S+: KEY FORM HOLD since .* no request to IMF before", again.error)
    recorded(again.error)
    assert run(*gfsbs, measured=True).changed_keys == {}, "recorded: nothing is owed"


def test_a_withdrawn_series_is_not_a_twin():
    d = ["COUNTRY", "FREQUENCY", "INDICATOR"]
    assert key_form.stale_twins(["F:A.A.X", "F:B.A.X"], ["F:A.A.X", "F:C.A.X"], d) == {}


def test_a_form_that_two_fresh_keys_share_proves_nothing():
    assert key_form.stale_twins(["F:A.BPM4"], ["F:A.BPM5", "F:A.BPM6"], ["COUNTRY", "METHODOLOGY"]) == {}


# ---- the pins -------------------------------------------------------------------------------------------

def test_each_source_that_uses_the_shared_run_has_a_pin():
    with open(ing.KEY_DIMS_FILE, encoding="utf-8") as fh:
        pins = json.load(fh)
    users = set()
    for p in glob.glob(os.path.join(ROOT, "updater", "strategies", "fetchers", "imf_*_direct.py")):
        with open(p, encoding="utf-8") as fh:
            if re.search(r"^\s+return _base\.run\(", fh.read(), re.M):
                users.add(os.path.basename(p)[:-3])
    assert len(users) > 40
    assert users - set(pins) == set(), "a new source needs a pin equal to its catalogued key form"


def test_the_soo_pin_is_the_catalogued_form():
    assert ing.pinned_key_dims(SOO) == PINS
    assert "METHODOLOGY" in ing.pinned_key_dims("imf_gfsbs_direct"), "the siblings have had the slot since August"
    assert ing.key_forms(SOO) == (PINS, RETIRED) and ing.key_forms("imf_gfsbs_direct")[1] is None


def test_no_pin_holds_publication_metadata_or_is_out_of_order():
    with open(ing.KEY_DIMS_FILE, encoding="utf-8") as fh:
        for sid in json.load(fh):
            if not sid.startswith("_"):
                d = ing.pinned_key_dims(sid)
                assert d == sorted(d) and not set(d) & ing.NON_IDENTITY, sid


# ---- the fold ------------------------------------------------------------------------------------------

O, N = "GFS_SOO:{}.A.G1.G1_T.S13.XDC", "GFS_SOO:{}.A.G1.G1_T.{}.S13.XDC"
RETIRED = sorted([*PINS, "METHODOLOGY"])
OLD_ROWS = [(O.format("ALB"), 2023, 1), (O.format("ALB"), 2024, 1), (O.format("ITA"), 2024, 5), (O.format("OLD"), 1999, 7)]
LONG_ROWS = [(N.format("ALB", "GFSM14"), 2024, 2), (N.format("ALB", "GFSM14"), 2025, 3),
             (N.format("ITA", ""), 2024, 5), (N.format("NEW", ""), 2025, 8)]
MIXED = OLD_ROWS + LONG_ROWS


def public(got):
    return {k: v for k, v in got.items() if not key_form.public_form(k[0], PINS, RETIRED)}


def test_fold_gives_what_the_pinned_run_would_have_given_and_removes_nothing(tmp_path, imf):
    """The oracle is the real path: the August rows, then the October pull through run() with the pin."""
    put(tmp_path / "mixed.parquet", MIXED)
    out, add, rep, changed = foldtool.fold(pq.read_table(tmp_path / "mixed.parquet"), PINS, RETIRED)
    pq.write_table(out, tmp_path / "folded.parquet")
    put(imf["path"], OLD_ROWS)
    imf["xml"] = doc(ser("ALB", METHODOLOGY="GFSM14", obs=(("2024", "2"), ("2025", "3"))),
                     ser("ITA", obs=(("2024", "5"),)), ser("NEW", obs=(("2025", "8"),)))
    assert run().status == "ok"
    got = rows(tmp_path / "folded.parquet")
    assert public(got) == rows(imf["path"])
    assert {k: v for k, v in got.items() if k not in public(got)} == {(k, y): float(v) for k, y, v in LONG_ROWS}
    assert changed == [O.format("ALB"), O.format("NEW")] and add.num_rows == 4
    assert (rep["rows_public"], rep["rows_stored"], rep["keys_public"], rep["keys_in_both"]) == (6, 10, 4, 2)
    assert (rep["pairs_in_both_same_value"], rep["pairs_in_both_new_value_wins"],
            rep["dates_only_old_form_of_a_twin"], rep["keys_long_form_with_a_tag"]) == (1, 1, 1, 1)
    assert all(rep["checks"].values())


@pytest.mark.parametrize("extra_rows,why", [
    ([(N.format("ITA", "GFSM01"), 2024, 6)], "two long keys become one"),
    ([("GFS_SOO:A.B", 2024, 6)], "slots"),
    ([(O.format("ITA"), 2024, 6)], "stored twice")])
def test_fold_refuses(tmp_path, extra_rows, why):
    put(tmp_path / "m.parquet", MIXED + extra_rows)
    with pytest.raises(foldtool.Refused, match=why):
        foldtool.fold(pq.read_table(tmp_path / "m.parquet"), PINS, RETIRED)


@pytest.mark.parametrize("saved", [True, False])
def test_a_fold_after_a_pull_with_the_pin_is_refused(imf, tmp_path, monkeypatch, saved):
    """The last date is the same, and only the value is newer: the key record says so, or else the tag record."""
    if not saved:
        monkeypatch.setattr(M, "_carry_dims_sidecar", lambda stage, path: False)
    put(imf["path"], MIXED)
    side = imf["path"].parent / f"{SOO}.parquet.dims.json"
    side.write_text(json.dumps({"key_dims": RETIRED}))
    imf["xml"] = doc(ser("ALB", METHODOLOGY="GFSM14", obs=(("2024", "99"), ("2025", "3"))),
                     ser("ITA", obs=(("2024", "5"),)), ser("NEW", obs=(("2025", "8"),)))
    run()
    january = rows(imf["path"])
    assert january[(ALB, 2024)] == 99.0 and json.loads(side.read_text())["key_dims"] == (PINS if saved else RETIRED)
    rep = tmp_path / "r.json"
    assert foldtool.main(["--source", SOO, "--report", str(rep)]) == 1
    assert "later pull" in json.loads(rep.read_text())["refused"] and rows(imf["path"]) == january


class FakeR2:
    """The R2 store before T0: the calls that blob makes, over one dict."""
    objs: dict = {}
    bucket = "econ-data"

    def __init__(self, *a, **k):
        self.client = self

    def copy_object(self, Bucket, Key, CopySource):
        self.objs[Key] = self.objs[CopySource["Key"]]

    def get(self, key):
        return self.objs.get(key)

    def get_range(self, key, byte_range, if_match=None):
        from updater import blob
        return blob.bytes_range(self.objs[key], byte_range) if key in self.objs else None

    def exists(self, key):
        return key in self.objs

    def size(self, key):
        return len(self.objs[key]) if key in self.objs else None

    def put_atomic(self, key, data, **k):
        self.objs[key] = data


@pytest.fixture(params=["r2 before T0", "local after T0"])
def store(request, tmp_path, monkeypatch):
    """A live checkout with the mixed store and a reviewed report, on each of the two store routes."""
    from core import catalog_path, cutover
    from tools import prune_series_cursors as psc
    from updater import blob, config
    r2 = request.param.startswith("r2")
    d = tmp_path / "live" / "data" / "clean_full" / SOO
    d.mkdir(parents=True)
    path = d / f"{SOO}.parquet"
    put(path, MIXED)
    side = json.dumps({"flow": "GFS_SOO", "agency": "IMF.STA", "key_dims": RETIRED})
    (d / f"{SOO}.parquet.dims.json").write_text(side)
    live = str(tmp_path / "live")
    for m, n, v in ((foldtool, "ROOT", live), (config, "ROOT", live), (catalog_path, "LIVE_STORE_ROOT", live),
                    (config, "DATA_ROOT", str(d.parent)), (config, "STATE_DB", str(tmp_path / "no.db")),
                    (catalog_path, "BUILD_PATH", os.path.join(live, "data", "catalog.db")),
                    (catalog_path, "LOCK_PATH", str(tmp_path / "lock" / "w.lock")),
                    (blob, "_code_root", lambda: live), (psc, "runs_in_flight", lambda: []),
                    (cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))):
        monkeypatch.setattr(m, n, v)
    for e in ("ECONDL_ROOT", "ECONDL_DATA", "ECONDL_CATALOG"):
        monkeypatch.delenv(e, raising=False)
    key = f"clean_full/{SOO}/{SOO}.parquet"
    if r2:
        monkeypatch.setenv("AQUEDUCT_BACKEND", "r2")
        monkeypatch.setattr(FakeR2, "objs", {key: path.read_bytes(), key + ".dims.json": side.encode()})
        monkeypatch.setattr(blob, "R2Blob", FakeR2)
        path.write_bytes(b"an old mirror")
    else:
        monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
        (tmp_path / "CUTOVER").write_text("")

    class S:
        rep, p = str(tmp_path / "r.json"), str(path)
        backups = staticmethod(lambda: ([k for k in FakeR2.objs if k.startswith("_backup/")] if r2 else
                                        glob.glob(os.path.join(live, "data", "_backup", "*", "*"))))

        @staticmethod
        def spoil_backup(raw):
            for b in S.backups():
                if r2:
                    FakeR2.objs[b] = raw
                else:
                    with open(b, "wb") as fh:
                        fh.write(raw)

        @staticmethod
        def rows():
            t = blob.read_table(str(path)).to_pylist()
            return {(x["series_key"], x["obs_date"].year): x["value"] for x in t}

        @staticmethod
        def side():
            return json.loads(blob.read_bytes(str(path) + ".dims.json"))

        @staticmethod
        def do(*a):
            return foldtool.main(["--source", SOO, *a])
    assert S.do("--report", S.rep) == 0
    S.before = S.rows()
    return S


AFTER = {**{(k, y): float(v) for k, y, v in MIXED}, (O.format("ALB"), 2024): 2.0, (O.format("ALB"), 2025): 3.0,
         (O.format("NEW"), 2025): 8.0}


def test_apply_merges_backs_up_records_and_can_run_again(store):
    assert store.rows() == store.before and not store.backups(), "a dry run writes nothing"
    assert store.do("--apply", store.rep) == 0
    assert store.rows() == AFTER, "each public key has the October rows and each 7-slot row is still there"
    assert store.side() == {"flow": "GFS_SOO", "agency": "IMF.STA", "key_dims": PINS}
    h = key_hold.KeyHold(os.path.dirname(store.p), SOO)
    assert h.tags() == {O.format("ALB"): ["METHODOLOGY=GFSM14"]}, "October's tags are the first record"
    assert len(store.backups()) == 1
    assert store.do("--apply", store.rep) == 0 and store.rows() == AFTER, "a second run changes nothing"


def rewrite(store, keyed, dims):
    from updater import blob
    put(store.p + ".x", keyed)
    blob.write_table_atomic(store.p, pq.read_table(store.p + ".x"))
    blob.write_bytes_atomic(store.p + ".dims.json", json.dumps({"key_dims": dims}).encode())


def test_apply_refuses_a_late_fold_also_with_the_report_of_the_refused_dry_run(store):
    keyed = [(k, y, 99 if (k, y) == (ALB, 2024) else v) for k, y, v in MIXED]
    rewrite(store, keyed, PINS)
    now = store.rows()
    assert store.do("--report", store.rep) == 1
    with open(store.rep, encoding="utf-8") as fh:
        rv = json.load(fh)
    assert rv.pop("refused")
    for edited in (False, True):                                    # also when a person takes the word out
        if edited:
            with open(store.rep, "w", encoding="utf-8") as fh:
                json.dump(rv, fh)
        assert store.do("--apply", store.rep) == 1 and store.rows() == now and not store.backups()


@pytest.mark.parametrize("trace,rc", [("tags", 1), ("merged hold", 1), ("refused hold", 0), ("damaged", 1)])
def test_what_a_pull_with_the_pin_leaves_stops_the_fold(store, trace, rc):
    from updater import blob
    h = key_hold.KeyHold(os.path.dirname(store.p), SOO)
    if trace == "tags":
        assert h.save_tags({}), "an empty record is a record"
    elif trace == "damaged":
        blob.write_bytes_atomic(h.tags_path, b"[1")
    else:
        h.place("pin", "a fault", refused=trace.startswith("refused"))
    assert store.do("--apply", store.rep) == rc, "also when it came after the review"
    assert store.rows() == (store.before if rc else AFTER)
    if rc:
        assert store.do("--report", store.rep + "2") == rc


def test_restore_takes_no_report_of_a_refused_dry_run(store):
    h = key_hold.KeyHold(os.path.dirname(store.p), SOO)
    h.save_tags({})
    assert store.do("--report", store.rep) == 1
    assert store.do("--restore", store.rep) == 1 and h.tags() == {}, "the trace of the later pull stays"


def test_apply_refuses_when_only_the_key_record_moved(store):
    rewrite(store, MIXED, PINS)
    assert store.do("--apply", store.rep) == 1 and store.rows() == store.before


def test_a_public_key_that_ends_later_than_its_copy_needs_a_person(store):
    rewrite(store, MIXED + [(O.format("ITA"), 2026, 9)], RETIRED)
    assert store.do("--report", store.rep) == 1
    assert store.do("--report", store.rep, "--later-public", "2") == 1, "the exact number, not a yes to anything"
    assert store.do("--report", store.rep, "--later-public", "1") == 0
    assert store.do("--apply", store.rep) == 0
    assert store.rows() == {**AFTER, (O.format("ITA"), 2026): 9.0}, "the later row stays"


def test_a_dry_run_on_the_folded_store_is_no_late_fold(store):
    assert store.do("--apply", store.rep) == 0 and store.do("--report", store.rep + "2") == 0


def test_an_update_that_starts_during_the_backup_stops_the_merge(store, monkeypatch):
    from tools import prune_series_cursors as psc
    asked = []
    monkeypatch.setattr(psc, "runs_in_flight", lambda: asked.append(1) or (["busy"] if len(asked) > 1 else []))
    assert store.do("--apply", store.rep) == 1 and store.rows() == store.before and len(asked) == 2


def test_a_report_without_a_key_record_is_refused(store):
    with open(store.rep, encoding="utf-8") as fh:
        rv = json.load(fh)
    with open(store.rep, "w", encoding="utf-8") as fh:
        json.dump({**rv, "sidecar_in": None}, fh)
    assert store.do("--apply", store.rep) == 1 and store.do("--restore", store.rep) == 1 and not store.backups()


@pytest.mark.parametrize("stop", ["merge", "sidecar", "tags"])
def test_a_stop_between_two_writes_is_finished_by_the_same_command(store, monkeypatch, stop):
    from updater import blob, merge
    real = {"merge": merge.merge_and_write, "sidecar": blob.write_bytes_atomic, "tags": key_hold.KeyHold.save_tags}
    mod, name = {"merge": (merge, "merge_and_write"), "sidecar": (blob, "write_bytes_atomic"),
                 "tags": (key_hold.KeyHold, "save_tags")}[stop]

    def die(*a, **k):
        raise KeyboardInterrupt
    monkeypatch.setattr(mod, name, die)
    with pytest.raises(KeyboardInterrupt):
        store.do("--apply", store.rep)
    monkeypatch.setattr(mod, name, real[stop])
    assert store.rows() == (store.before if stop == "merge" else AFTER)
    assert store.do("--apply", store.rep) == 0
    assert store.rows() == AFTER and store.side()["key_dims"] == PINS
    assert key_hold.KeyHold(os.path.dirname(store.p), SOO).tags() and len(store.backups()) == 1


def test_a_record_that_cannot_be_saved_is_not_done(store, monkeypatch):
    monkeypatch.setattr(key_hold.KeyHold, "save_tags", lambda self, t: False)
    assert store.do("--apply", store.rep) == 3


def test_restore_puts_the_exact_rows_and_the_key_record_back(store):
    assert store.do("--apply", store.rep) == 0
    assert store.do("--restore", store.rep) == 0
    assert store.rows() == store.before and store.side()["key_dims"] == RETIRED
    assert key_hold.KeyHold(os.path.dirname(store.p), SOO).tags() is None
    assert store.do("--restore", store.rep) == 0, "again: nothing to do"
    assert store.do("--apply", store.rep) == 0 and store.rows() == AFTER


def test_restore_refuses_newer_rows_and_a_bad_backup(store):
    from updater import blob
    assert store.do("--apply", store.rep) == 0
    good = blob.read_table(store.p)
    put_rows = [(k, y, v) for (k, y), v in {**AFTER, (O.format("ITA"), 2026): 1.0}.items()]
    put(store.p + ".x", put_rows)
    blob.write_table_atomic(store.p, pq.read_table(store.p + ".x"))
    assert store.do("--restore", store.rep) == 1 and len(store.rows()) == len(AFTER) + 1, "a later pull is not lost"
    blob.write_table_atomic(store.p, good)
    with open(store.p + ".x", "rb") as fh:
        store.spoil_backup(fh.read())                               # a readable parquet with other rows
    assert store.do("--restore", store.rep) == 1 and store.rows() == AFTER


def test_apply_needs_a_backup_with_the_same_content(store, monkeypatch):
    from updater import blob
    real = blob.backup_store_object

    def bad(path, key):
        where = real(path, key)
        put(store.p + ".x", OLD_ROWS)
        with open(store.p + ".x", "rb") as fh:
            store.spoil_backup(fh.read())
        return where
    monkeypatch.setattr(blob, "backup_store_object", bad)
    assert store.do("--apply", store.rep) == 1 and store.rows() == store.before


@pytest.mark.parametrize("field", ["rows_long_form", "pairs_in_both_new_value_wins", "changed_ids_sha256", "digest_out",
                                   "digest_in", "source", "checks"])
def test_apply_takes_only_the_reviewed_numbers(store, field):
    with open(store.rep, encoding="utf-8") as fh:
        rv = json.load(fh)
    rv[field] = {"no_double_row": False} if field == "checks" else 5
    with open(store.rep, "w", encoding="utf-8") as fh:
        json.dump(rv, fh)
    assert store.do("--apply", store.rep) == 1
    assert store.rows() == store.before and not store.backups()


def test_apply_refuses_a_store_that_changed_after_the_review(store):
    from updater import blob
    put(store.p + ".x", MIXED + [(O.format("ITA"), 2025, 9)])
    blob.write_table_atomic(store.p, pq.read_table(store.p + ".x"))
    assert store.do("--apply", store.rep) == 1 and not store.backups()


@pytest.mark.parametrize("wrong", ["code", "econdl_root", "busy", "backend"])
def test_apply_refuses_another_checkout_a_running_update_and_the_wrong_store(store, monkeypatch, tmp_path, wrong):
    from tools import prune_series_cursors as psc
    from updater import config
    if wrong == "code":
        monkeypatch.setattr(foldtool, "ROOT", str(tmp_path))
    elif wrong == "econdl_root":
        monkeypatch.setattr(config, "ROOT", str(tmp_path))
    elif wrong == "busy":
        monkeypatch.setattr(psc, "runs_in_flight", lambda: ["busy"])
    else:
        now = os.environ.get("AQUEDUCT_BACKEND")
        monkeypatch.setenv("AQUEDUCT_BACKEND", "local" if now == "r2" else "r2")
    with pytest.raises(foldtool.Refused):
        foldtool.refuse_unless_live()


# ---- the copy is counted, listed and served nowhere -------------------------------------------------------

def test_the_census_counts_the_copy_once(tmp_path):
    import duckdb
    from tools import series_census as census
    p = str(tmp_path / "s.parquet")
    put(p, [(k, y, v) for (k, y), v in AFTER.items()])
    con = duckdb.connect()
    assert census.retired_copy(con, SOO, [p]) == (4, 3), "10 rows and 7 keys: 6 and 4 are the public ones"
    assert census.retired_copy(con, "imf_gfsbs_direct", [p]) == (0, 0)
    put(p, LONG_ROWS)
    assert census.retired_copy(con, SOO, [p]) == (0, 0), "without its public key a row is held once, so it counts"


def test_the_cataloguer_does_not_list_the_copy(tmp_path, monkeypatch, capsys):
    from tools import catalog_complete as cc
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(cc.config, "source_dir", lambda sid: str(tmp_path))
    put(tmp_path / f"{SOO}.parquet", [(k, y, v) for (k, y), v in AFTER.items()])
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE series(series_id TEXT PRIMARY KEY,source_id,title,frequency,unit,geography,category,"
                "license_id,start_date,end_date,last_updated,metadata)")
    con.execute("CREATE TABLE series_fts(series_id,title,geography)")
    con.execute("CREATE TABLE license(license_id,commercial_ok,no_modify,attribution_required,name)")
    con.execute("INSERT INTO license VALUES('imf-terms',0,0,1,'IMF')")
    con.execute("INSERT INTO series(series_id,source_id,license_id) VALUES(?,?,'imf-terms')",
                (f"{SOO}:" + O.format("ALB"), SOO))
    assert cc.complete(con, SOO) == 3
    assert {i for (i,) in con.execute("SELECT series_id FROM series")} == {
        f"{SOO}:" + O.format(c) for c in ("ALB", "ITA", "OLD", "NEW")}


def test_the_cursor_tool_keeps_the_public_keys_only(tmp_path, monkeypatch):
    from tools import prune_series_cursors as psc
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(psc.config, "source_dir", lambda sid: str(tmp_path))
    put(tmp_path / f"{SOO}.parquet", [(k, y, v) for (k, y), v in AFTER.items()])
    keep = psc.keep_set(SOO)
    assert keep == {O.format(c) for c in ("ALB", "ITA", "OLD", "NEW")}
    gone = [N.format("ALB", "GFSM14"), N.format("ITA", "")]
    assert psc.wrong_grain(SOO, sorted(keep), gone) == ([], [])
    assert psc.wrong_grain(SOO, gone, sorted(keep)) == (gone, sorted(keep)), "the cross-check sees a swapped set"
    put(tmp_path / f"{SOO}.parquet", MIXED)
    with pytest.raises(SystemExit, match="Fold the store first"):
        psc.keep_set(SOO)
    with pytest.raises(SystemExit, match="no keep-set rule"):
        psc.keep_set("imf_gfsbs_direct")


@pytest.mark.parametrize("units", [1, 0, 2])
def test_the_cursor_tool_end_to_end(tmp_path, monkeypatch, units):
    from core import catalog_path
    from tools import prune_series_cursors as psc
    from updater.state import StateStore
    db = str(tmp_path / "state.db")
    st = StateStore(path=db)
    st.put_series_cursors(SOO, {k: "2025-12-31" for k, _, _ in MIXED})
    for u in ["_all", "other"][:units]:
        st.upsert_unit(SOO, u, status="partial", obs_count=10)
    st.close()
    put(tmp_path / f"{SOO}.parquet", [(k, y, v) for (k, y), v in AFTER.items()])
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(psc.config, "source_dir", lambda sid: str(tmp_path))
    monkeypatch.setattr(psc, "StateStore", lambda: StateStore(path=db))
    monkeypatch.setattr(psc, "runs_in_flight", lambda: [])
    monkeypatch.setattr(catalog_path, "write_session", lambda *a, **k: contextlib.nullcontext())
    monkeypatch.setattr(sys, "argv", ["prune_series_cursors.py", SOO, "--apply"])
    assert psc.main() == (0 if units == 1 else 2)
    st = StateStore(path=db)
    if units != 1:
        assert set(st.series_cursors(SOO)) == {k for k, _, _ in MIXED}, "refused before any write"
        assert [u["obs_count"] for u in st.units_for_source(SOO)] == [10] * units
        st.close()
        return
    assert set(st.series_cursors(SOO)) == {O.format(c) for c in ("ALB", "ITA", "OLD")}
    assert [u["obs_count"] for u in st.units_for_source(SOO)] == [6], "/v1/last-updates shows the public rows"
    st.close()


@pytest.mark.parametrize("tool", ["fold_imf_key_form", "key_form_hold"])
def test_a_store_tool_that_is_mapped_none_none_opens_no_catalogue(tool):
    """tools/selfhost/reconcile/writers.tsv says that these two take write_session() only as the store lock."""
    import ast
    with open(os.path.join(ROOT, "tools", "selfhost", "reconcile", "writers.tsv"), encoding="utf-8") as fh:
        row = next(ln.split("\t") for ln in fh if ln.startswith(f"tools/{tool}.py\t"))
    assert row[1:4] == ["none", "none", ""]
    with open(os.path.join(ROOT, "tools", f"{tool}.py"), encoding="utf-8") as fh:
        tree = ast.parse(fh.read())
    called = {ast.unparse(n.func) for n in ast.walk(tree) if isinstance(n, ast.Call)}
    imported = {a.name for n in ast.walk(tree) if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
    assert "catalog_path.write_session" in called                       # positive control
    assert not {c for c in called if re.search(r"sqlite3|connect_path|catalog_path[.]connect|writer_lock", c)}
    assert not imported & {"sqlite3", "catalog"}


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
    con = sqlite3.connect(s)
    con.execute("UPDATE series_cursor SET last_obs_date='2025-12-31'")
    con.commit()
    con.close()
    assert audit.main(args) == 0, "after the fold the 7-slot key is a copy, not a fork"
    capsys.readouterr()
    (tmp_path / "k.txt").write_text(O.format("ALB") + "\n")
    assert audit.main([*args, "--keys", f"{SOO}={tmp_path / 'k.txt'}"]) == 0
    assert "CLEAN 1" in capsys.readouterr().out
