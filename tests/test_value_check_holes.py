"""Attacks on updater/value_check.py that its first version did not see (review of 2026-12-24), and the repairs."""
import datetime as dt
import json
import os

import pytest

from tests.test_value_check import DAY, ENTRIES, World, good_rows, month, w  # noqa: F401
from updater import value_check as vc


def new_month(series=10, v=5.0, day=dt.date(2026, 12, 1)):
    return [(f"S{s:03d}", day, v) for s in range(series)]


def test_h01_new_files_with_zero_rows_every_day(w):
    """cbs_nl, July 2026: the crawler writes files with no row."""
    for i in range(120):
        w.write("src", f"new{i}", [])
        w.check()
    print("faults", w.rules(), "last_new", w.res["sources"]["src"]["last_new"], vc.report_lines(w.res, w.now))
    assert "src" in w.res["red"]


def test_h02_a_new_source_of_empty_files(w):
    for i in range(30):
        w.write("other", f"n{i}", [])
    w.write("third", "a", [])
    w.check(entries={**ENTRIES, "third": {**ENTRIES["src"], "source_id": "third"}})
    assert "third" in w.res["red"]


def test_h03_a_new_file_almost_empty(w):
    w.write("src", "n", [(k, d, 1.0 if i == 0 else None) for i, (k, d, _v) in enumerate(good_rows())])
    w.check()
    print(vc.report_lines(w.res, w.now))
    assert "src" in w.res["red"] or any("n.parquet" in x for x in vc.report_lines(w.res, w.now))


def test_h04_a_new_file_of_zeros(w):
    w.write("src", "n", [(k, d, 0.0) for k, d, _v in good_rows()])
    w.check()
    assert "src" in w.res["red"]


def test_h07_slow_loss_of_values(tmp_path):
    x = World(tmp_path / "s")
    rows = good_rows(100, 119)                            # 11,900 values
    x.write("src", "a", rows)
    x.check()
    for i in range(150):                                  # 9 values go away each day
        for j in range(9):
            k = i * 9 + j
            rows[k] = (rows[k][0], rows[k][1], None)
        x.write("src", "a", rows)
        x.check()
        if x.res["red"]:
            break
    assert x.rules() == {"SLOW_LOSS"} and sum(r[2] is None for r in rows) == 126, "14 days: the first above 1% (119)"


def test_h08_nine_of_ten_new_rows_are_empty(w):
    rows = good_rows() + [(f"S{s:03d}", dt.date(2026, 12, 1), 5.0 if s < 2 else None) for s in range(10)]
    w.write("src", "a", rows)
    w.check()
    lines = vc.report_lines(w.res, w.now)
    print(lines, w.res["sources"]["src"]["notes"])
    assert "src" in w.res["red"] or any("ROWS_WITHOUT" in x for x in lines)


def test_h09_the_record_of_the_check_is_lost(w):
    w.write("src", "a", [(k, d, None if i < 600 else v) for i, (k, d, v) in enumerate(good_rows())])
    w.check()
    assert "src" in w.res["red"]
    w.base = None
    w.check()
    lines = vc.report_lines(w.res, w.now)
    print(lines)
    assert "src" in w.res["red"] or "first" in " ".join(lines).lower()


def test_h10_a_new_file_that_can_never_be_read(w):
    p = w.path("src", "broken")
    with open(p, "wb") as f:
        f.write(b"not a parquet file")
    for _ in range(40):
        w.check()
    assert "src" in w.res["red"]


def test_h11_an_accepted_loss_is_new_again_after_its_end_date(w):
    w.write("src", "a", [(k, d, None if i < 600 else v) for i, (k, d, v) in enumerate(good_rows())])
    w.check()
    f = w.res["sources"]["src"]["faults"][0]
    ack = {"source": "src", "rule": f["rule"], "file": f["file"], "etag": f["etag"], "reason": "for one day only"}
    w.check(acks=[ack])
    assert "src" not in w.res["red"]
    w.check()                                             # the entry has ended
    assert "src" in w.res["red"]


def test_h12_one_of_two_files_stops_for_two_years(tmp_path):
    x = World(tmp_path / "s")
    x.write("src", "z", good_rows())
    x.check()
    rows = good_rows()
    for i in range(24):
        d = dt.date(2026 + (11 + i) // 12, (11 + i) % 12 + 1, 1)
        rows = rows + new_month(day=d, v=float(i + 200))
        x.write("src", "a", rows)
        x.check(step=dt.timedelta(days=31))
    assert "src" in x.res["red"] or any("z.parquet" in t for t in vc.report_lines(x.res, x.now))


def _main(monkeypatch, tmp_path, x, now_ok=True):
    from updater import config, registry
    monkeypatch.setattr(config, "STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(registry, "load", lambda: {"sources": list(ENTRIES.values())})
    return vc.main(["--save", "--files-dir", str(tmp_path / "f"), "--store-root", x.root])


def test_h13_a_failed_run_after_a_good_one_on_the_same_computer(tmp_path, monkeypatch):
    x = World(tmp_path / "s")
    now = dt.datetime.now(dt.timezone.utc)
    rows = [(k, now.date() - dt.timedelta(days=i), v) for i, (k, _d, v) in enumerate(good_rows(1, 100))]
    for s in ("src", "other"):
        x.write(s, "a" if s == "src" else "b", rows)
    rc = _main(monkeypatch, tmp_path, x)
    from updater import config
    first = vc.read_local(config.STATE_DIR)
    assert first is not None, rc
    monkeypatch.setattr(vc, "run", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("planted")))
    assert _main(monkeypatch, tmp_path, x) == 2
    lines = vc.report_lines(vc.read_local(config.STATE_DIR))
    print(lines[0])
    assert "DID NOT RUN" in lines[0]


def test_h14_not_measured_is_not_a_clean_mail(w):
    with open(w.path("src", "a"), "wb") as f:
        f.write(b"cut")
    w.check()
    print(w.res["red"], w.res["not_measured"])
    assert w.res["not_measured"] == ["src"]
    assert vc.mail_word(w.res, w.now) and vc.open_points(w.res)


def test_h15_withheld_list_cannot_be_read(w):
    e = {**ENTRIES, "secret_one": {**ENTRIES["src"], "source_id": "secret_one"}}
    w.write("secret_one", "x", [("S", month(1), None)])
    w.check(entries=e, withheld=None)
    text = " ".join(vc.report_lines(w.res, w.now))
    print(text)
    assert "secret_one" not in text
    os.remove(w.path("secret_one", "x"))


def test_c1_control_large_loss_is_red(w):
    w.write("src", "a", [(k, d, None if i < 600 else v) for i, (k, d, v) in enumerate(good_rows())])
    w.check()
    assert "src" in w.res["red"]


# ---------------------------------------------------------------- the repairs, one by one
SIGNED = {"reason": "the publisher withdrew them", "evidence": "https://stat.example/notice/12", "by": "A Person",
          "accepted_on": "2026-12-22", "until": "2027-01-10"}


def bulk(w, **kw):
    return {"source": "src", "rules": ["VALUES_LOST", "NO_VALUES"], "written_on": w.now.date().isoformat(),
            "max_values": 1000, **SIGNED, **kw}


def lose(w, name, n):
    w.write("src", name, [(k, d, None if i < n else v) for i, (k, d, v) in enumerate(good_rows())])


def test_an_empty_file_does_not_restart_the_clock(w):
    before = w.res["sources"]["src"]["last_new"]
    w.write("src", "new", [])
    w.check()
    assert w.rules() == {"NO_ROWS"} and w.res["sources"]["src"]["last_new"] == before


@pytest.mark.parametrize("value", [-9999.0, 0.0])
def test_one_number_in_all_rows_is_red_and_a_series_of_other_values_is_not(w, value):
    w.write("src", "a", [(k, d, value) for k, d, _v in good_rows()])
    w.check()
    assert "ONE_NUMBER" in w.rules()
    w.write("src", "a", [(k, d, value if i else 1.0) for i, (k, d, _v) in enumerate(good_rows())])
    w.check()
    assert "ONE_NUMBER" not in w.rules()


def test_a_new_file_that_is_nearly_empty_is_red_and_stays_red(w):
    w.write("src", "new", [(k, d, 1.0 + i if i % 20 == 0 else None) for i, (k, d, _v) in enumerate(good_rows())])
    for _ in range(2):
        w.check()
        assert w.rules() == {"NEARLY_EMPTY"}
    w.write("src", "new", good_rows())
    w.check()
    assert w.rules() == set()


@pytest.mark.parametrize("cap", [0, vc.DECODE_FILE_BYTES])
def test_what_was_so_at_the_start_of_the_record_is_named_and_not_red(tmp_path, cap):
    x = World(tmp_path / "s")
    x.write("src", "thin", [(k, d, 1.0 + i if i < 3 else None) for i, (k, d, _v) in enumerate(good_rows())])
    x.write("src", "flat", [(k, d, 0.0) for k, d, _v in good_rows()])
    for _ in range(2):
        x.check(file_cap=cap)
        text = "\n".join(vc.report_lines(x.res, x.now))
        assert x.res["red"] == [] and "90% or more empty: thin.parquet" in text and "one number in all rows: flat.parquet" in text


@pytest.mark.parametrize("backwards", [False, True])
def test_a_planned_repair_is_one_entry_with_one_limit_for_the_whole_source(w, monkeypatch, backwards):
    """The disk lists the files in any order; the report has them in the order of their names."""
    listing = vc.LocalStore.files
    monkeypatch.setattr(vc.LocalStore, "files", lambda s: dict(sorted(listing(s).items(), reverse=backwards)))
    w.write("src", "a2", good_rows())
    w.check()
    lose(w, "a", 400)
    lose(w, "a2", 500)
    w.now += dt.timedelta(minutes=1)
    e = bulk(w, max_values=900)
    assert vc._ack_fault(e, w.now + DAY) is None
    w.check(acks=[e])
    text = "\n".join(vc.report_lines(w.res, w.now))
    assert w.res["red"] == [] and "a.parquet, a2.parquet" in text and "By A Person on 2026-12-22, until 2027-01-10" in text
    w.check(acks=[{**e, "max_values": 899}])                          # above the limit: the entry holds for no file
    assert w.res["red"] == ["src"] and len(w.res["sources"]["src"]["faults"]) == 2 and w.res["ack_faults"]
    w.check(acks=[{**e, "written_on": "2026-12-01"}])                 # another day
    assert w.res["red"] == ["src"]


def test_after_an_acceptance_the_next_version_is_judged_against_the_accepted_state(w):
    lose(w, "a", 400)
    e = bulk(w)
    w.check(acks=[e])
    assert w.res["red"] == []
    lose(w, "a", 404)                                                 # another day, four more: a note
    w.check(acks=[e])
    assert w.res["red"] == [] and w.res["sources"]["src"]["accepted"]
    w.check(acks=[{**e, "until": "2027-02-10"}])                      # the end was moved: said
    assert "extended 1 time(s)" in "\n".join(vc.report_lines(w.res, w.now))
    lose(w, "a", 600)
    w.check(acks=[{**e, "until": "2027-02-10"}])
    assert w.res["red"] == ["src"]                                    # a new loss is not covered
    w.write("src", "a", good_rows())
    w.check()
    assert w.res["red"] == [] and not w.res["sources"]["src"]["accepted"]


def test_an_entry_needs_who_when_evidence_and_no_placeholder(w):
    ok = {"source": "src", "rule": "NO_VALUES", "file": "a.parquet", "etag": "1", **SIGNED}
    assert vc._ack_fault(ok, w.now) is None
    for k in SIGNED:
        for v in (None, "", "TODO: look", "<who>", "..."):
            assert vc._ack_fault({**ok, k: v}, w.now), (k, v)
    assert vc._ack_fault({**ok, "accepted_on": "2027-01-01"}, w.now) and vc._ack_fault({**ok, "until": "2027-06-01"}, w.now)
    b = bulk(w)
    assert vc._ack_fault({**b, "rules": ["FILE_GONE"]}, w.now) and vc._ack_fault({**b, "max_values": 0}, w.now)


def test_the_clocks_of_a_source_that_no_job_updates_are_notes_and_its_values_are_judged(w):
    e = {**ENTRIES, "src": {**ENTRIES["src"], "live": False}}
    w.write("other", "b", good_rows() + [("S000", dt.date(2027, 11, 1), 1.0)])
    w.check(entries=e, step=300 * DAY)
    assert "src" not in w.res["red"] and {n["rule"] for n in w.res["sources"]["src"]["notes"]} >= {"NOTHING_NEW"}
    assert all("no job updates this source" in n["text"] for n in w.res["sources"]["src"]["notes"])
    w.write("src", "a", [(k, d, None) for k, d, _v in good_rows()])
    w.check(entries=e)
    assert "src" in w.res["red"]


def moving(series=10, months=119, stuck=0, last=3, num=None):
    """Series that change each month; the first `stuck` of them repeat one number in the last `last` months."""
    return [(f"S{s:03d}", month(i), (float(num) if num is not None else s + 1.0 + months - last) if s < stuck and i >= months - last
             else s + 1.0 + i) for s in range(series) for i in range(months)]


@pytest.mark.parametrize("batch", [1 << 19, 50, 7])
@pytest.mark.parametrize("kw, listed", [
    (dict(stuck=10), "10 of 10"), (dict(stuck=5), "5 of 10"), (dict(stuck=4), None), (dict(stuck=10, last=2), None),
    (dict(series=3, stuck=2), "2 of 3"), (dict(series=2, stuck=2), None), (dict(stuck=10, num=0), None), (dict(), None)])
def test_the_last_number_repeated_is_listed_and_never_red(w, monkeypatch, kw, listed, batch):
    real = vc.pq.ParquetFile.iter_batches
    monkeypatch.setattr(vc.pq.ParquetFile, "iter_batches", lambda self, batch_size=0, **k: real(self, batch_size=batch, **k))
    w.write("src", "m", moving(**kw))
    w.check()
    notes = [n["text"] for n in w.res["sources"]["src"]["notes"] if n["rule"] == "REPEATED"]
    assert "src" not in w.res["red"] and len(notes) == bool(listed)
    if listed:
        assert notes[0].startswith(listed) and "last 3 or more periods, to 2026-11-01" in notes[0]
        assert any("LOOK src: 1 file(s) with the last number repeated" in x for x in vc.report_lines(w.res, w.now))
        w.check()                                                         # the file does not change: still listed
        assert any("LOOK src" in x for x in vc.report_lines(w.res, w.now))


def test_quiet_cases_of_the_repeated_number(w):
    day = dt.date(2026, 12, 21)
    fx = [(f"S{s}", day - dt.timedelta(days=99 - i), 1.0 + s + min(i, 94 if s < 6 else 92)) for s in range(10) for i in range(100)]
    for name, rows in {"pegged": [(k, d, 5.0 + int(k[1:])) for k, d, _v in good_rows()],
                       "ended": [(k, d - dt.timedelta(days=800), v) for k, d, v in moving(stuck=10)],
                       "weekend": fx}.items():
        w.write("src", name, rows)
    w.check()
    assert not [n for n in w.res["sources"]["src"]["notes"] if n["rule"] == "REPEATED"]
    w.write("src", "weekend", [(k, d, min(v, 93.0 + int(k[1:]))) for k, d, v in fx])
    w.check()
    assert "10 of 10" in [n for n in w.res["sources"]["src"]["notes"] if n["rule"] == "REPEATED"][0]["text"]


def test_a_local_file_is_read_only_in_the_version_that_was_listed(w):
    s = vc.LocalStore(w.root)
    key = vc.PREFIX + "src/a.parquet"
    etag, _size, _t = s.files()[key]
    assert s.get_range(key, "bytes=0-3", f'"{etag}"')[0] == b"PAR1"
    w.now += DAY
    w.write("src", "a", good_rows())                                      # another time, perhaps the same size
    with pytest.raises(IOError, match="another version"):
        s.get_range(key, "bytes=0-3", f'"{etag}"')


def test_a_paused_source_is_a_note(w):
    e = {**ENTRIES, "src": {**ENTRIES["src"], "paused": "waits for the publisher"}}
    w.write("other", "b", good_rows() + [("S000", dt.date(2027, 11, 1), 1.0)])
    w.check(entries=e, step=300 * DAY)
    assert w.res["red"] == [] or w.res["red"] == ["other"]
    assert any("paused: waits" in n["text"] for n in w.res["sources"]["src"]["notes"])


def test_the_word_of_the_mail_is_empty_only_when_all_is_measured_and_good(w):
    w.check()
    assert vc.mail_word(w.res, w.now) == "" and vc.open_points(w.res) == []
    assert "NOT COMPARED" in vc.mail_word({**w.res, "first_run": True}, w.now)
    assert "NOT COMPARED" in vc.mail_word({**w.res, "record_lost": True}, w.now)
    assert "1 NOT MEASURED" in vc.mail_word({**w.res, "not_measured": ["src"]}, w.now)
    assert vc.mail_word({**w.res, "ack_faults": ["x"]}, w.now)
    assert vc.mail_word(None) == "values NOT CHECKED"


def test_a_result_of_another_run_is_never_shown_as_this_run(w, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_GATE_RUN", raising=False)
    monkeypatch.setenv("GITHUB_RUN_ID", "71")
    w.check()
    assert ", run 71" in vc.report_lines(w.res, w.now)[0]
    monkeypatch.setenv("GITHUB_RUN_ID", "72")
    assert "is of run 71, not of this run" in vc.report_lines(w.res, w.now)[0] and set(vc.health_reds(w.res, w.now)) == {"*"}
    monkeypatch.delenv("GITHUB_RUN_ID")
    assert vc.not_run(w.res, w.now + 11 * DAY / 24) is None and vc.not_run(w.res, w.now + 13 * DAY / 24)


def test_the_daily_runner_of_this_computer_gives_its_own_run_number(w, monkeypatch):
    """After the move there is no GitHub run: a check that never started must not show the result of a try 2 hours before."""
    monkeypatch.delenv("GITHUB_RUN_ID", raising=False)
    monkeypatch.setenv("AQUEDUCT_GATE_RUN", "20270105T140000Z")
    w.check()
    assert vc.not_run(w.res, w.now) is None
    monkeypatch.setenv("AQUEDUCT_GATE_RUN", "20270105T160000Z")
    assert "not of this run" in vc.not_run(w.res, w.now + 2 * DAY / 24)
    assert vc.mail_word(w.res, w.now + 2 * DAY / 24) == "values NOT CHECKED"


def test_a_temporary_file_that_ends_during_the_listing_does_not_stop_the_check(w, monkeypatch):
    p = os.path.join(w.root, "src", "a.parquet.77.tmp")
    with open(p, "wb") as f:
        f.write(b"x")
    real = os.stat

    def stat(q, *a, **k):
        if str(q) == p:
            raise FileNotFoundError(p)
        return real(q, *a, **k)
    monkeypatch.setattr(vc.os, "stat", stat)
    w.check()
    assert set(w.res["sources"]) == {"src", "other"} and not w.res["red"] and not w.res["not_measured"]


def test_a_lost_record_is_red_each_day_until_a_person_starts_a_new_one(tmp_path, monkeypatch, capsys):
    x = World(tmp_path / "s")
    out = tmp_path / "f"
    assert _main(monkeypatch, tmp_path, x) == 1 and "first run" in capsys.readouterr().out
    _main(monkeypatch, tmp_path, x)
    assert (out / "baseline.prev.json.gz").exists() and "NOT CLEAN" not in capsys.readouterr().out
    os.remove(out / "baseline.json.gz")
    for _ in range(2):
        assert _main(monkeypatch, tmp_path, x) == 1
        assert "record of the good states is LOST" in capsys.readouterr().out and not (out / "baseline.json.gz").exists()
    from updater import config
    assert "NOT COMPARED" in vc.mail_word(vc.read_local(config.STATE_DIR))
    vc.main(["--save", "--new-record", "--files-dir", str(out), "--store-root", x.root])
    assert (out / "baseline.json.gz").exists() and "LOST" not in capsys.readouterr().out


@pytest.mark.parametrize("number", [None, "71"])
def test_no_list_of_withheld_sources_stops_the_command_and_keeps_the_record(tmp_path, monkeypatch, capsys, number):
    """With and without the number of a run: the text must give the real reason, not "the last result is of run None"."""
    monkeypatch.delenv("AQUEDUCT_GATE_RUN", raising=False)
    monkeypatch.delenv("GITHUB_RUN_ID", raising=False)
    if number:
        monkeypatch.setenv("GITHUB_RUN_ID", number)
    x = World(tmp_path / "s")
    _main(monkeypatch, tmp_path, x)
    before = (tmp_path / "f" / "baseline.json.gz").read_bytes()
    monkeypatch.setattr("updater.health.gated_ids_or_none", lambda: None)
    capsys.readouterr()
    assert _main(monkeypatch, tmp_path, x) == 2
    out = capsys.readouterr().out
    assert "DID NOT RUN: it stopped" in out and "src" not in out
    assert (tmp_path / "f" / "baseline.json.gz").read_bytes() == before


def test_the_move_to_local_files_keeps_the_record(w):
    """The version of an object is an ETag, of a local file its size and time: the same size is the same version once."""
    base = json.loads(json.dumps(w.base))
    for r in base["files"].values():
        r["etag"] = r["good_etag"] = "9f8e7d"
    w.base = base
    w.check()
    assert w.res["files_changed"] == 0 and w.res["red"] == [] and not w.res["first_run"]


def test_after_the_move_the_record_lives_beside_the_state(tmp_path, monkeypatch):
    from core import cutover
    from updater import config, registry
    x = World(tmp_path / "s")
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    monkeypatch.setattr(config, "STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(config, "DATA_ROOT", x.root)
    monkeypatch.setattr(config, "BACKEND", "local")
    monkeypatch.setattr(registry, "load", lambda: {"sources": list(ENTRIES.values())})
    assert vc.main(["--save"]) == 1                                   # the first run is said, nothing else
    assert sorted(os.listdir(tmp_path / "state" / "value_check")) == ["baseline.json.gz", "latest.json"]


def test_a_local_file_can_be_replaced_while_it_is_read(w):
    store = vc.LocalStore(w.root)
    k = "clean_full/src/a.parquet"
    etag, size, _m = store.files()[k]
    pf = store.open(k, size, etag)
    w.now += DAY
    w.write("src", "a", good_rows()[:50])
    with pytest.raises(OSError):
        pf.read()


def test_the_lines_for_the_page_name_registered_sources_only(w):
    w.write("loose", "x", [("S", month(1), None)])
    lose(w, "a", 400)
    w.check()
    lines = vc.public_lines({**w.res, "generated_utc": dt.datetime.now(dt.timezone.utc).isoformat()})
    rows = [json.loads(x.split(" ", 1)[1]) for x in lines if x.startswith("VALUE-ROW ")]
    assert "loose" in w.res["red"] and {r["source"] for r in rows} == {"src", "other"} and "loose" not in "".join(lines)
    assert next(r for r in rows if r["source"] == "src")["faults"][0]["rule"] == "VALUES_LOST"


# ---------------------------------------------------------------- round 2 of the review
def text(x):
    return "\n".join(vc.report_lines(x.res, x.now))


def test_a_source_with_a_high_limit_is_listed_long_before_the_limit(w, monkeypatch):
    """cadence irregular: the clock limit is years. The crawler of such a source stops."""
    e = {**ENTRIES, "crawl": {"source_id": "crawl", "cadence": "irregular", "run_location": "local"}}
    w.write("crawl", "a", good_rows())
    w.check(entries=e)
    w.check(step=dt.timedelta(days=88), entries=e)
    assert "no new value for more than 90 days" not in text(w)
    w.check(step=dt.timedelta(days=112), entries=e)
    line = next(x for x in text(w).splitlines() if "no new value for more than 90 days" in x)
    limit = w.res["sources"]["crawl"]["rhythm_days"]
    assert limit > 1000 and f"crawl 201/{limit:,.0f}" in line and "crawl" not in w.res["red"]
    assert "src" not in line.split(":", 1)[1]                          # monthly: red by its own clock, so not here again
    assert "NOTHING_NEW" in w.rules() and w.res["sources"]["src"]["quiet_days"] > 90
    monkeypatch.setattr(vc, "not_run", lambda *a: None)                # the clock of this test is not today
    row = next(x for x in vc.public_lines(w.res) if '"source":"crawl"' in x)
    assert '"quiet_days":201' in row and '"rhythm_days":' in row       # the daily page reads these


def month26(i):
    return dt.date(2026 + (11 + i) // 12, (11 + i) % 12 + 1, 1)


@pytest.mark.parametrize("zeros, seen", [(5, True), (8, True), (4, False)])
def test_series_that_move_and_become_zero_are_listed_not_red(tmp_path, zeros, seen):
    x = World(tmp_path / "s")
    x.check()
    rows, found = good_rows(), []
    for i in range(6):
        rows = rows + [(f"S{s:03d}", month26(i), 0.0 if s < zeros else float(200 + i + s)) for s in range(10)]
        x.write("src", "a", rows)
        x.check(step=dt.timedelta(days=31))
        found.append(f"series that became 0: look at the publisher: a.parquet ({zeros} of 10 series" in text(x))
        assert "src" not in x.res["red"]
    assert found == [False, False] + [seen] * 4                        # from the third zero


def test_a_few_stored_values_that_became_zero_leave_a_note(w):
    rows = good_rows()
    w.write("src", "a", [(k, d, 0.0 if i < 47 else v) for i, (k, d, v) in enumerate(rows)])
    w.check()
    assert w.res["red"] == [] and "BECAME_ZERO: at least 47 stored values are now 0" in text(w)


def test_known_at_the_start_is_only_for_a_file_that_was_judged_then(tmp_path):
    x = World(tmp_path / "s")
    with open(x.path("src", "n"), "wb") as f:
        f.write(b"cut")
    x.check()
    x.write("src", "n", [(k, d, 1.0 if i == 0 else None) for i, (k, d, _v) in enumerate(good_rows())])
    x.check()
    assert x.rules() == {"NEARLY_EMPTY"}


def test_the_limit_of_a_planned_repair_counts_all_writes_of_the_day(w):
    def day(first, second, limit):
        x = w
        x.write("src", "a", good_rows())
        x.check()
        e = {**bulk(x, max_values=limit), "written_on": (x.now + DAY).date().isoformat()}
        x.now += DAY
        for n in (first, second):
            lose(x, "a", n)
            x.check(step=dt.timedelta(hours=1), acks=[e])
        x.check(step=dt.timedelta(hours=1), acks=[e])                  # looked at again without a write: the same answer
        return x.res["red"], bool(x.res["ack_faults"])
    assert day(140, 280, 280) == ([], False)
    assert day(140, 280, 279) == (["src"], True)
