"""updater/store_audit.py: can each file of our own store be read? It reads, says and counts; it repairs nothing."""
from __future__ import annotations

import datetime as dt
import errno
import json
import os
import sys
import threading

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from updater import store_audit as S  # noqa: E402

NOW = dt.datetime(2027, 1, 20, 13, 0, tzinfo=dt.timezone.utc)
NEW, OLD, GROUPED = "clean_full/boe/new.parquet", "clean_full/boe/old.parquet", "clean_grouped/ofr/old.parquet"
REAL_REGISTERED = S._registered
OPEN = {"managed": {"boe", "ofr"}, "gated": set()}


def at(days):
    return NOW + dt.timedelta(days=days)


def put(path, days=0.0, rows=5000):
    """A file of two columns and three row groups that changed `days` before NOW."""
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"series_key": [f"K{i % 7}" for i in range(rows)], "value": [i * 1.5 for i in range(rows)]}), path,
                   compression="zstd", row_group_size=2000)
    t = (NOW - dt.timedelta(days=days)).timestamp()
    os.utime(path, (t, t))
    return path


def spoil(path, column=None, footer=False):
    """Zeros in the data pages of a file (of one column) whose footer stays good, or in the footer. The time stays."""
    raw, st = bytearray(path.read_bytes()), path.stat()
    n = int.from_bytes(raw[-8:-4], "little")
    spans = [(len(raw) - 8 - n, len(raw) - 8) if footer else (4, len(raw) - 8 - n)]
    if column is not None:
        with pq.ParquetFile(path) as f:
            chunks = [f.metadata.row_group(g).column(column) for g in range(f.metadata.num_row_groups)]
        spans = [(a, a + c.total_compressed_size) for c in chunks
                 for a in [min(x for x in (c.dictionary_page_offset, c.data_page_offset) if x)]]
    for a, b in spans:
        raw[a:b] = bytes(b - a)
    path.write_bytes(raw)
    os.utime(path, (st.st_atime, st.st_mtime))


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(S.config, "DATA_ROOT", str(tmp_path / "clean_full"))
    monkeypatch.setattr(S, "OUT", str(tmp_path / "_store_audit"))
    monkeypatch.setattr(S, "PASS_LOCK", str(tmp_path / "local_heavy.lock"))
    monkeypatch.setattr(S.writer_lock, "LOCK_DIR", str(tmp_path / "locks"))
    flag = tmp_path / "CUTOVER"
    flag.write_text("")
    os.utime(flag, (at(-1).timestamp(),) * 2)
    monkeypatch.setattr(S.cutover, "FLAG_PATH", str(flag))
    monkeypatch.setattr(S.catalog_path, "LIVE_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(S.blob, "_store_deletes_path", lambda: str(tmp_path / "state" / S.blob.STORE_DELETES))
    monkeypatch.setattr(S, "_registered", lambda: {"boe", "ofr"})
    put(tmp_path / "clean_full" / "boe" / "new.parquet", 1)
    put(tmp_path / "clean_full" / "boe" / "old.parquet", 30)
    put(tmp_path / "clean_grouped" / "ofr" / "old.parquet", 30)
    return tmp_path


def record(store):
    return json.loads((store / "_store_audit" / "record.json").read_text(encoding="utf-8"))


def mail(now, **k):
    return S.mail_lines(json.loads(json.dumps(S.beat_value())), now, **{**OPEN, **k})


def held(*_a, **_k):
    raise PermissionError(errno.EACCES, "held")


def test_a_good_store(store):
    row = S.audit("daily", NOW)
    assert (row["seen"], row["read"], row["error"], row["damaged"]) == (3, 1, "", {}) and row["good"] == S._z(NOW)
    assert S.audit("weekly", NOW)["read"] == 3
    red, lines = mail(NOW)
    assert red == [] and "daily look at our store files: each file looked at since 2027-01-20T13:00Z" in lines[0]
    assert "weekly look" in lines[1] and "3 of 3 files read" in lines[1]


# ---- before the switch

def test_nothing_is_done_and_nothing_said_before_the_switch(store, capsys):
    (store / "CUTOVER").unlink()
    spoil(store / NEW)
    assert S.main(["weekly"]) == 0 and "before the switch" in capsys.readouterr().out
    assert S.audit("daily", NOW)["read"] == 0
    assert not (store / "_store_audit").exists() and not (store / "locks").exists()
    assert mail(at(99)) == ([], [])


def test_a_look_that_never_ran_is_red_some_days_after_the_switch(store):
    assert mail(at(1))[0] == []                                # the switch was one day before NOW
    red, lines = mail(at(2.1))
    assert len(red) == 1 and red[0].startswith("daily look") and "never complete" in red[0] and "weekly look" in lines[0]


# ---- what is damage

def test_damage_in_the_data_is_seen_by_the_daily_look_and_named_in_the_mail(store):
    spoil(store / NEW)
    assert list(S.audit("daily", NOW)["damaged"]) == [NEW]
    red, _ = mail(NOW)
    assert red[0].startswith("1 FILE(S)") and NEW + ": " in red[1]


@pytest.mark.parametrize("name", [OLD, GROUPED])
def test_a_damaged_footer_of_an_old_file_is_seen_by_the_weekly_look(store, name):
    spoil(store / name, footer=True)
    assert S.audit("daily", NOW)["damaged"] == {}
    assert list(S.audit("weekly", NOW)["damaged"]) == [name]


def test_a_cut_or_empty_file_is_damage(store):
    p = store / NEW
    whole = p.read_bytes()
    for raw in (b"", whole[:len(whole) // 2]):
        p.write_bytes(raw)
        assert S.look(str(p), True)


def test_a_file_without_rows_is_good(store):
    p = store / "clean_full" / "boe" / "none.parquet"
    pq.write_table(pa.table({"series_key": pa.array([], pa.string())}), p)
    assert S.look(str(p), True) == "" and S.look_at_all(str(p)) == ""


def _places(monkeypatch):
    seen = []

    class File(pq.ParquetFile):
        def iter_batches(self, batch_size, row_groups, columns):
            seen.append((row_groups[0], columns[0]))
            return super().iter_batches(batch_size=batch_size, row_groups=row_groups, columns=columns)
    monkeypatch.setattr(S.pq, "ParquetFile", File)
    return seen


def test_the_chunk_is_another_one_on_another_day(store, monkeypatch):
    seen = _places(monkeypatch)
    for day in range(6):
        assert S.look(str(store / NEW), True, day) == ""
    assert len(set(seen)) == 6                                 # 3 row groups, 2 columns


def test_a_large_chunk_is_not_taken_when_there_is_a_smaller_one(store, monkeypatch):
    seen = _places(monkeypatch)
    with pq.ParquetFile(store / NEW) as f:
        size = {(g, c): f.metadata.row_group(g).column(c).total_compressed_size for g in range(3) for c in range(2)}
    names, order = ("series_key", "value"), sorted(size, key=size.get)
    for limit, want in ((size[order[2]], set(order[:3])), (0, {order[0]})):
        seen.clear()
        monkeypatch.setattr(S, "CHUNK_MAX", limit)
        for day in range(12):
            S.look(str(store / NEW), True, day)
        assert set(seen) == {(g, names[c]) for g, c in want}


def test_a_fault_of_the_machine_is_no_damage_and_no_good_look(store, monkeypatch):
    def full(*a, **k):
        raise OSError(errno.EMFILE, "too many open files")
    monkeypatch.setattr(S.pq, "ParquetFile", full)
    row = S.audit("weekly", NOW)
    assert row["damaged"] == {} and row["error"].startswith("3 file(s) gave an error") and "good" not in row and row["read"] == 0


# ---- an error that is no known damage

def _strange(monkeypatch, bad, error=None):
    """Each file for which bad(name) is true gives an error that is no known damage, and its text holds the path."""
    real = pq.ParquetFile

    def opened(path, *a, **k):
        if bad(str(path).replace("\\", "/")):
            raise error or pa.ArrowNotImplementedError(f"cannot read {path}")
        return real(path, *a, **k)
    monkeypatch.setattr(S.pq, "ParquetFile", opened)


def test_one_strange_file_does_not_stop_the_look_and_its_round_is_not_good(store, monkeypatch):
    with monkeypatch.context() as m:
        _strange(m, lambda p: p.endswith(OLD))                 # the second one of three
        row = S.audit("weekly", NOW)
        assert (row["read"], row["damaged"], row["round"]) == (2, {}, None)
        assert row["error"] == "1 file(s) gave an error that is no known damage" and "good" not in row
        red, _ = mail(NOW)
        assert len(red) == 1 and red[0].startswith("1 store file(s) gave an error") and ".parquet" not in red[0]
        assert S.audit("daily", at(1))["error"].startswith("1 file(s)"), "each look asks for it, of either kind"
        assert record(store)["strange"][OLD]["since"] == S._z(NOW) and record(store)["strange"][OLD]["seen"] == S._z(at(1))
    row = S.audit("daily", at(2))
    assert row["error"] == "" and row["good"] == S._z(at(2)) and record(store)["strange"] == {}
    weekly = record(store)["weekly"]
    assert (weekly["good"], weekly["error"]) == (S._z(NOW), ""), "its round waited only for this file"
    assert mail(at(2))[0] == []


def _strange_place(monkeypatch, bad, error=None):
    """An error that is no known damage in each chunk [row group, column] for which bad(place) is true. Returns what was read."""
    real, asked = S._read, []

    def read(f, place):
        asked.append(list(place))
        if bad(list(place)):
            raise error or pa.ArrowNotImplementedError("no known damage")
        return real(f, place)
    monkeypatch.setattr(S, "_read", read)
    return asked


def test_a_good_answer_from_another_place_does_not_end_a_strange_error(store, monkeypatch):
    with monkeypatch.context() as m:
        first = _strange_place(m, lambda p: True)
        S.audit("daily", NOW)
    place = first[0]
    with monkeypatch.context() as m:
        asked = _strange_place(m, lambda p: p == place)        # the chunk of the next day is good, this one is not
        row = S.audit("daily", at(1))
        assert asked == [place] and list(record(store)["strange"]) == [NEW] and "good" not in row
        S.audit("weekly", at(1))
        assert list(record(store)["strange"]) == [NEW], "and a good footer says nothing"
    asked = _strange_place(monkeypatch, lambda p: False)
    assert S.audit("daily", at(2))["error"] == "" and asked == [place] and record(store)["strange"] == {}


def test_damage_in_the_first_check_is_not_lost_when_the_next_check_is_good(store, monkeypatch):
    """A strange file that owes two checks: its chunk is damaged now, its footer is good."""
    with monkeypatch.context() as m:
        _strange_place(m, lambda p: True)
        S.audit("daily", NOW)
    rec = record(store)
    rec["strange"][NEW]["checks"].append([None, []])           # two looks at one time leave this, see the test of the two looks
    (store / "_store_audit" / "record.json").write_text(json.dumps(rec), encoding="utf-8")
    spoil(store / NEW)
    assert list(S.audit("daily", at(1))["damaged"]) == [NEW]


def test_another_version_of_a_strange_file_is_read_whole(store, monkeypatch):
    with monkeypatch.context() as m:
        _strange_place(m, lambda p: True)
        S.audit("daily", NOW)
    put(store / NEW, -1, rows=5500)
    for last in ([2, 1], None):
        with monkeypatch.context() as m:
            asked = _strange_place(m, lambda p, last=last: p == last)
            S.audit("daily", at(2))
            assert asked == [[g, c] for g in range(3) for c in range(2)]
            assert [e["checks"] for e in record(store)["strange"].values()] == ([["whole"]] if last else [])


@pytest.mark.parametrize("error", [None, PermissionError(errno.EACCES, "held")])
def test_a_file_that_came_back_stays_on_the_list_until_all_of_it_was_read(store, monkeypatch, error):
    assert _gone(store, deletes=_delete()) == {}
    put(store / GROUPED)
    for day, kind in ((61, "weekly"), (62, "daily"), (63, "daily")):
        with monkeypatch.context() as m:
            asked = _strange_place(m, lambda p: p == [2, 1], error)      # its footer and the other chunks are good
            S.audit(kind, at(day))
            assert asked.count([2, 1]) == 1 and list(record(store)["removed"]) == [GROUPED]
            assert list(record(store)["held" if error else "strange"]) == [GROUPED]
    if error:
        assert record(store)["held"][GROUPED]["looks"] == 3, "the good footer does not end the count"
    asked = _strange_place(monkeypatch, lambda p: False)
    S.audit("weekly", at(64))
    assert len(asked) == 6 and [record(store)[k] for k in ("removed", "strange", "held")] == [{}, {}, {}]


def test_two_looks_that_meet_a_strange_file_keep_the_checks_of_both():
    def meet(d, version, check):
        a = S._Findings("daily", NOW)
        a.strange["n"] = (version, check, "why")
        a.into(d)
        return d["strange"]["n"]["checks"]
    d = {}
    assert meet(d, [1, 1], [5, []]) == [[5, []]] == meet(d, [1, 1], [5, []])
    before = json.loads(json.dumps(d["strange"]["n"]))
    assert meet(d, [1, 1], [None, []]) == [[5, []], [None, []]]
    late = S._Findings("weekly", NOW)
    late.clear_now["n"] = before                               # it did only the check that it knew
    late.into(d)
    assert "n" in d["strange"]
    assert meet(d, [2, 1], [6, []]) == ["whole"] == meet(d, [2, 1], [7, []])


def test_each_check_of_a_strange_file_is_done(store, monkeypatch):
    with monkeypatch.context() as m:
        _strange_place(m, lambda p: True)
        S.audit("daily", NOW)

    def two(d):
        d["strange"][NEW]["checks"] = [[None, [[0, 0]]], [None, [[2, 1]]]]
    S._change(two)
    with monkeypatch.context() as m:
        asked = _strange_place(m, lambda p: p == [2, 1])
        S.audit("daily", at(1))
        assert asked == [[0, 0], [2, 1]] and list(record(store)["strange"]) == [NEW]
    S.audit("daily", at(2))
    assert record(store)["strange"] == {}


def test_a_damaged_file_with_a_strange_error_is_asked_the_same_places_again(store, monkeypatch):
    spoil(store / NEW, column=1)
    S.audit("daily", at(_day_that_sees(store / NEW)))
    places = record(store)["damaged"][NEW]["places"]
    with monkeypatch.context() as m:
        _strange_place(m, lambda p: True)
        S.audit("daily", at(9))
    assert record(store)["strange"][NEW]["checks"] == [[None, places]] and list(record(store)["damaged"]) == [NEW]


def test_a_strange_file_that_vanishes_goes_off_the_list(store, monkeypatch):
    with monkeypatch.context() as m:
        _strange(m, lambda p: p.endswith(OLD))
        S.audit("weekly", NOW)
    (store / OLD).unlink()
    row = S.audit("daily", at(1))
    assert record(store)["strange"] == {} and row["error"] == ""


def test_a_weekly_round_with_a_strange_file_rests_too(store, monkeypatch, capsys):
    monkeypatch.setattr(S, "_now", lambda: NOW)
    _strange(monkeypatch, lambda p: p.endswith(OLD))
    assert S.main(["weekly"]) == 1 and S.main(["weekly"]) == 0
    assert "is complete: not started" in capsys.readouterr().out


def test_an_open_round_of_the_other_kind_is_not_ended_with_the_strange_file(store, monkeypatch):
    with monkeypatch.context() as m:
        _strange(m, lambda p: p.endswith(NEW))
        S.audit("weekly", NOW)
        _names(m, 1, store / "local_heavy.lock")
        S.audit("weekly", at(7))
        (store / "local_heavy.lock").unlink()
    S.audit("daily", at(8))
    weekly = record(store)["weekly"]
    assert weekly["good"] == S._z(NOW) and weekly["round"] and "a pass runs" in weekly["error"]


def test_many_strange_files_one_after_the_other_end_the_look_and_the_next_one_goes_on(store, monkeypatch):
    for i in range(20):
        put(store / "clean_full" / "boe" / f"m{i:02}.parquet", 30)
    with monkeypatch.context() as m:
        _strange(m, lambda p: True, OSError(errno.EMFILE, "too many open files"))
        row = S.audit("weekly", NOW)
        assert row["error"].startswith("stopped: 5 files one after the other") and len(record(store)["strange"]) == 5
        assert row["round"]["after"] == max(record(store)["strange"]), "the last file that was asked is done for this round"
        S.audit("weekly", at(1))
        assert len(record(store)["strange"]) == 10, "a look never begins again at the same file"
    row = S.audit("weekly", at(2))
    assert (row["error"], row["read"], record(store)["strange"]) == ("", 23, {}) and row["good"] == S._z(NOW)


def test_only_strange_files_in_a_row_end_the_look(store, monkeypatch):
    for i in range(20):
        put(store / "clean_full" / "boe" / f"m{i:02}.parquet", 30)
    _strange(monkeypatch, lambda p: os.path.basename(p)[0] == "m" and int(p[-10:-8]) % 5 != 4)     # four of five
    row = S.audit("weekly", NOW)
    assert row["round"] is None and row["error"].startswith("16 file(s)") and row["read"] == 7


@pytest.mark.parametrize("how", ["file", "folder"])
def test_the_text_of_an_error_never_names_a_withheld_source(store, monkeypatch, how):
    """The path stays in the record on the server; the heartbeat and the mail have the kind of the error."""
    where = "clean_full/boe/secret"                            # short: the record cuts a long text
    if how == "file":
        _strange(monkeypatch, lambda p: "/boe/" in p, OSError(errno.EMFILE, "too many open files", where))
    else:
        def walk(root, onerror):
            onerror(PermissionError(errno.EACCES, "no", where))
            yield
        monkeypatch.setattr(S.os, "walk", walk)
    for kind in ("weekly", "daily"):
        S.audit(kind, NOW)
    assert "secret" in json.dumps(record(store))
    beat = json.dumps(S.beat_value())
    red, lines = mail(at(20), managed={"boe", "ofr"}, gated={"boe"})
    for text in (beat, " ".join(red + lines)):
        assert "boe" not in text and "secret" not in text and ".parquet" not in text
    assert ("PermissionError EACCES" if how == "folder" else "2 file(s) gave an error") in " ".join(red)


# ---- a person says why a damaged file is gone

def test_a_person_ends_the_red_line_of_a_file_that_is_gone(store, monkeypatch, capsys):
    monkeypatch.setattr(S, "_now", lambda: at(61))
    assert list(_gone(store)) == [GROUPED]
    entry = record(store)["damaged"][GROUPED]
    (store / "local_heavy.lock").write_text("")                # it needs no quiet disk
    assert S.main(["removed", GROUPED, "--by", "A person", "--why", "a new edition without this part"]) == 0
    assert "its removal is on record" in capsys.readouterr().out
    (store / "local_heavy.lock").unlink()
    d = record(store)
    assert d["damaged"] == {} and d["signed"] == [{"file": GROUPED, "by": "A person", "why": "a new edition without this part",
                                                   "at": S._z(at(61)), "damage": entry}]
    assert S.audit("daily", at(62))["damaged"] == {} and not any("CANNOT BE READ" in x for x in mail(at(62))[0])
    put(store / GROUPED, 90)
    spoil(store / GROUPED, column=1)                           # an old time and a good footer: only the whole read sees it
    assert list(S.audit("daily", at(63))["damaged"]) == [GROUPED]


@pytest.mark.parametrize("name, by, why, no", [
    (GROUPED, " ", "a new edition without this part", "a name and a reason"),
    (GROUPED, "A person", "gone", "a name and a reason"),
    ("clean_full/boe/other.parquet", "A person", "a new edition without this part", "not on the list"),
    ("there", "A person", "a new edition without this part", "the file is there"),
    ("no answer", "A person", "a new edition without this part", "not known if the file is gone (PermissionError EACCES)"),
    ("no store", "A person", "a new edition without this part", "the store is not there")])
def test_what_does_not_end_the_red_line(store, monkeypatch, capsys, name, by, why, no):
    _gone(store)
    if name == "there":
        put(store / GROUPED, 1)
    if name == "no answer":
        real = os.stat

        def stat(p, *a, **k):
            if str(p).endswith("ofr" + os.sep + "old.parquet"):
                raise PermissionError(errno.EACCES, "no", str(p))
            return real(p, *a, **k)
        monkeypatch.setattr(S.os, "stat", stat)
    if name == "no store":
        monkeypatch.setattr(S.config, "DATA_ROOT", str(store / "elsewhere" / "clean_full"))
    before = record(store)["damaged"]
    assert S.main(["removed", name if "/" in name else GROUPED, "--by", by, "--why", why]) == 1
    assert "NOT DONE, " in (out := capsys.readouterr().out) and no in out
    d = record(store)
    assert d["damaged"] == before and list(before) == [GROUPED] and "signed" not in d


@pytest.mark.parametrize("argv", [["removed"], ["daily", GROUPED], ["daily", "--by", "A person"], ["weekly", "--why", "x"]])
def test_the_command_takes_a_name_only_for_a_removal(store, argv):
    with pytest.raises(SystemExit) as e:
        S.main(argv)
    assert e.value.code == 2 and not (store / "_store_audit").exists()


def test_a_read_error_of_the_disk_is_damage(store, monkeypatch):
    def broken(*a, **k):
        raise OSError(errno.EIO, "read error")
    monkeypatch.setattr(S.pq, "ParquetFile", broken)
    assert len(S.audit("weekly", NOW)["damaged"]) == 3


# ---- damage stays until it is repaired

def _day_that_sees(path):
    """The first day whose chunk is a bad one. The file then changed on that day, so the daily look takes it."""
    day = next(d for d in range(12) if S.look(str(path), True, at(d).toordinal()))
    os.utime(path, (at(day).timestamp(),) * 2)
    return day


@pytest.mark.parametrize("then", ["weekly", "daily"])
def test_a_good_answer_from_another_place_does_not_end_the_damage(store, then):
    spoil(store / NEW, column=1)
    day = _day_that_sees(store / NEW)
    S.audit("daily", at(day))
    for d in range(1, 7):                                      # each other chunk is read well once, and the footer
        assert list(S.audit(then, at(day + d))["damaged"]) == [NEW], d
    assert record(store)["damaged"][NEW]["found"] == S._z(at(day))


def test_the_same_place_read_well_ends_it(store):
    """E.g. the disk answers again: the file is the same one, by its time and size."""
    good = (store / NEW).read_bytes()
    spoil(store / NEW, column=1)
    day = _day_that_sees(store / NEW)
    st = (store / NEW).stat()
    S.audit("daily", at(day))
    (store / NEW).write_bytes(good)
    os.utime(store / NEW, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert S.audit("weekly", at(day + 1))["damaged"] == {} and mail(at(day + 1))[0] == []


def test_two_bad_places_are_both_asked_for(store):
    good, st = (store / NEW).read_bytes(), (store / NEW).stat()
    spoil(store / NEW)
    S.audit("daily", at(0))
    S.audit("daily", at(1))                                    # another chunk, bad too
    places = record(store)["damaged"][NEW]["places"]
    assert len(places) == 2
    (store / NEW).write_bytes(good)
    spoil(store / NEW, column=places[1][1])                    # only the first of the two is repaired
    os.utime(store / NEW, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert list(S.audit("weekly", at(2))["damaged"]) == [NEW]


def test_a_new_file_ends_it_only_when_all_of_it_can_be_read(store):
    spoil(store / NEW, column=1)
    day = _day_that_sees(store / NEW)
    S.audit("daily", at(day))
    put(store / NEW, -day, rows=4000)
    spoil(store / NEW, column=0)                               # another file, and another column is bad
    assert list(S.audit("weekly", at(day + 1))["damaged"]) == [NEW]
    e = record(store)["damaged"][NEW]
    assert e["places"] == [[0, 0]] and e["found"] == S._z(at(day))
    put(store / NEW, -day - 1, rows=3000)
    assert S.audit("weekly", at(day + 2))["damaged"] == {}


def test_the_proof_of_a_new_file_reads_every_row_group(store):
    spoil(store / NEW, footer=True)
    S.audit("daily", NOW)
    p = put(store / NEW, -1)
    with pq.ParquetFile(p) as f:
        c = f.metadata.row_group(2).column(1)
    raw, a = bytearray(p.read_bytes()), min(x for x in (c.dictionary_page_offset, c.data_page_offset) if x)
    raw[a:a + c.total_compressed_size] = bytes(c.total_compressed_size)            # only the last one is bad
    p.write_bytes(raw)
    S.audit("daily", at(1))
    assert record(store)["damaged"][NEW]["places"] == [[2, 1]]


def test_a_new_file_without_the_old_place_is_judged_whole(store):
    spoil(store / NEW, column=1)
    S.audit("daily", at(_day_that_sees(store / NEW)))
    pq.write_table(pa.table({"series_key": ["K"]}), store / NEW)
    assert S.audit("daily", at(9))["damaged"] == {}


def _state(store, name, text):
    p = store / "state" / name
    p.parent.mkdir(exist_ok=True)
    p.write_text(text, encoding="utf-8")


def _gone(store, licence="", deletes=""):
    """A damaged file is found at NOW and vanishes. The damage after the look of day 60."""
    spoil(store / GROUPED, footer=True)
    S.audit("weekly", NOW)
    (store / GROUPED).unlink()
    _state(store, S.licence_targets.REMOVAL_LOG, licence)
    _state(store, S.blob.STORE_DELETES, deletes)
    S.audit("daily", at(1))
    return S.audit("daily", at(60))["damaged"]


def _line(what, source="ofr", days=1):
    return json.dumps({"at": at(days).isoformat(timespec="seconds"), "tool": "t", "source": source, "what": what}) + "\n"


def _delete(name=GROUPED, days=1, ended=True):
    a = {"at": S._z(at(days)), "step": "begin", "id": "i", "file": name}
    return "".join(json.dumps(x) + "\n" for x in ([a, {**a, "step": "end"}] if ended else [a]))


ENDED = "retired and ended: store objects deleted"


def test_a_damaged_file_that_vanished_stays_in_red_until_its_removal_is_on_record(store):
    assert list(_gone(store)) == [GROUPED]
    red, _ = mail(at(60))
    assert red[0].startswith("1 FILE(S)") and "gone, no record of its removal, since 2027-01-21" in red[1]
    _state(store, S.blob.STORE_DELETES, _delete(days=61))
    assert S.audit("daily", at(62))["damaged"] == {}


@pytest.mark.parametrize("licence, deletes, stays", [
    (_line(ENDED), "", False),
    ("", _delete(), False),
    ("", _delete(ended=False), True),
    ("", _delete(days=-1), True),
    ("", _delete("clean_grouped/ofr/other.parquet"), True),
    (_line("retired: catalogue rows, series CSVs and store objects"), "", True),
    (_line(ENDED, days=-1), "", True),
    (_line(ENDED, source="boe"), "", True),
    (_line("delisted: catalogue rows"), "", True),
    (_line("series CSVs under series/ofr%3A"), "", True),
    (_line(ENDED) + '{"at": "2027', "", True)])
def test_what_is_a_record_of_a_removal(store, licence, deletes, stays):
    assert bool(_gone(store, licence, deletes)) == stays


def test_a_real_delete_is_a_record(store, monkeypatch):
    monkeypatch.setattr(S.blob, "_refuse_store_change_without_the_lock", lambda what: None)
    monkeypatch.setattr(S.blob, "_path_to_key", lambda p: os.path.relpath(p, store).replace("\\", "/"))
    spoil(store / GROUPED, footer=True)
    S.audit("weekly", NOW)
    monkeypatch.setattr(S.blob.time, "gmtime", lambda: at(0.5).timetuple())
    S.blob.delete_store_object(str(store / GROUPED), tool="t", reason="r")
    assert S.audit("daily", at(1))["damaged"] == {}


def test_a_file_that_comes_back_is_read_as_a_new_one(store):
    """With its old time and size, e.g. from a backup copy: a daily look goes by the time and would not take it."""
    st = (store / GROUPED).stat()
    assert _gone(store, deletes=_delete()) == {} and list(record(store)["removed"]) == [GROUPED]
    put(store / GROUPED)
    spoil(store / GROUPED, column=1)
    os.utime(store / GROUPED, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert list(S.audit("daily", at(61))["damaged"]) == [GROUPED] == list(record(store)["removed"])
    assert record(store)["damaged"][GROUPED]["found"] == S._z(at(61))
    (store / GROUPED).unlink()
    assert list(S.audit("daily", at(62))["damaged"]) == [GROUPED], "the delete of day 1 is not the record of this one"


def test_the_old_delete_does_not_excuse_a_file_that_came_back_before_the_next_look(store):
    spoil(store / GROUPED, footer=True)
    raw = (store / GROUPED).read_bytes()
    S.audit("weekly", NOW)
    _state(store, S.blob.STORE_DELETES, _delete(days=1))
    assert list(S.audit("daily", at(2))["damaged"]) == [GROUPED], "it is there again, and damaged"
    (store / GROUPED).unlink()
    assert list(S.audit("daily", at(3))["damaged"]) == [GROUPED]
    (store / GROUPED).write_bytes(raw)
    assert "gone" not in S.audit("daily", at(4)) and "gone" not in record(store)["damaged"][GROUPED]


def test_the_old_file_put_back_is_judged_whole(store):
    """It has the time and the size of the damaged one, and another place is bad now."""
    good, st = (store / NEW).read_bytes(), (store / NEW).stat()
    spoil(store / NEW, column=1)
    day = _day_that_sees(store / NEW)
    S.audit("daily", at(day))
    st = (store / NEW).stat()
    (store / NEW).unlink()
    S.audit("daily", at(day + 1))
    (store / NEW).write_bytes(good)
    spoil(store / NEW, column=0)
    os.utime(store / NEW, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert list(S.audit("weekly", at(day + 2))["damaged"]) == [NEW]


def test_a_source_that_leaves_the_registry_is_a_record(store, monkeypatch):
    S_gone = _gone(store)
    assert list(S_gone) == [GROUPED]
    monkeypatch.setattr(S, "_registered", lambda: {"boe"})
    assert S.audit("daily", at(61))["damaged"] == {}


def _exits():
    raise SystemExit("registry not found")


@pytest.mark.parametrize("registered", [_exits, set])
def test_a_registry_that_cannot_be_read_or_is_empty_is_no_record(store, monkeypatch, registered):
    _gone(store)
    monkeypatch.setattr(S, "_registered", registered)
    assert list(S.audit("daily", at(61))["damaged"]) == [GROUPED]


def test_a_folder_that_never_was_a_source_needs_a_line_in_the_log(store, monkeypatch):
    monkeypatch.setattr(S, "_registered", lambda: {"boe"})
    assert list(_gone(store)) == [GROUPED]


def test_the_line_that_the_tool_for_a_retired_source_writes():
    """_on_record looks for these words of it."""
    with open(os.path.join(ROOT, "tools", "retire_source.py"), encoding="utf-8") as f:
        assert f'record_removal("retire_source", src, "{ENDED}")' in f.read() and S.RETIRED in ENDED
    assert "ofr" in REAL_REGISTERED()


def test_the_time_limit_holds_for_the_proof_of_a_new_file(store, monkeypatch):
    spoil(store / NEW)
    S.audit("daily", NOW)
    put(store / NEW, -1)
    reads, real = [], S._read
    monkeypatch.setattr(S, "_read", lambda f, place: (reads.append(place), (store / "local_heavy.lock").write_text(""), real(f, place)))
    row = S.audit("daily", at(1))
    assert len(reads) == 1 and "a pass runs" in row["error"] and list(row["damaged"]) == [NEW]


# ---- a file that another program holds

def test_a_held_file_is_no_damage_and_is_asked_for_again(store, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(S.pq, "ParquetFile", held)
        for d in range(3):
            assert S.audit("daily", at(d))["damaged"] == {}
            assert bool(mail(at(d))[0]) == (d == 2), "in red after three looks in a row"
        assert "1 store file(s) could not be looked at in 3 looks" in mail(at(2))[0][0]
        assert mail(at(2))[0][0].count(".parquet") == 0
    assert S.audit("daily", at(8))["read"] == 1, "changed 9 days ago, and still asked for"
    assert mail(at(8))[0] == [] and record(store)["held"] == {}


def test_a_file_that_was_held_is_read_one_time_in_the_next_look(store, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(S.pq, "ParquetFile", held)
        S.audit("weekly", NOW)
    assert S.audit("weekly", at(7))["read"] == 3


def test_a_damaged_place_that_is_held_is_not_answered_by_another_chunk(store, monkeypatch):
    spoil(store / NEW, column=1)
    day = _day_that_sees(store / NEW)
    S.audit("daily", at(day))
    place = record(store)["damaged"][NEW]["places"][0]
    _strange_place(monkeypatch, lambda p: p == place, PermissionError(errno.EACCES, "held"))
    for i in (1, 2, 3):
        S.audit("daily", at(day + i))
        assert record(store)["held"][NEW]["looks"] == i
    assert list(record(store)["damaged"]) == [NEW]


def test_only_looks_in_a_row_count(store, monkeypatch):
    put(store / NEW, -2)
    for d in (0, 1, 2, 3, 4):
        with monkeypatch.context() as m:
            if d != 2:
                m.setattr(S.pq, "ParquetFile", held)
            S.audit("weekly" if d == 1 else "daily", at(d))
    assert record(store)["held"][NEW]["looks"] == 2


def test_a_damaged_file_that_is_held_counts_one_time_in_a_look(store, monkeypatch):
    real = pq.ParquetFile
    spoil(store / NEW, footer=True)
    S.audit("weekly", NOW)
    with monkeypatch.context() as m:
        m.setattr(S.pq, "ParquetFile", lambda p, *a, **k: held() if str(p).endswith("new.parquet") else real(p, *a, **k))
        for d in (0.1, 0.2):
            assert S.audit("daily", at(d))["held"] == 1
    assert record(store)["held"][NEW]["looks"] == 2 and list(record(store)["damaged"]) == [NEW]


def test_a_held_file_that_is_asked_for_twice_counts_one_time_in_a_look(store, monkeypatch):
    """It is on two lists, damaged and removed. Between the two a second damaged file is found, and that writes the record."""
    real, second = pq.ParquetFile, store / "clean_grouped" / "ofr" / "second.parquet"
    assert _gone(store, deletes=_delete()) == {}
    for path in (store / GROUPED, second):
        put(path)
        spoil(path, footer=True)
    assert len(S.audit("weekly", at(61))["damaged"]) == 2 and list(record(store)["removed"]) == [GROUPED]
    asked = []

    def one_held(p, *a, **k):
        if str(p).replace("\\", "/").endswith(GROUPED):
            asked.append(p)
            held()
        return real(p, *a, **k)
    monkeypatch.setattr(S.pq, "ParquetFile", one_held)
    assert S.audit("daily", at(62))["held"] == 1
    assert len(asked) == 2 and record(store)["held"][GROUPED]["looks"] == 1


def test_a_held_file_that_is_gone_is_forgotten(store, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(S.pq, "ParquetFile", held)
        S.audit("daily", NOW)
    (store / NEW).unlink()
    S.audit("daily", at(1))
    assert record(store)["held"] == {} and record(store)["damaged"] == {}


@pytest.mark.skipif(os.name != "nt", reason="a lock of Windows; elsewhere it does not stop a reader")
def test_a_file_with_a_locked_part_is_held_too(store):
    import msvcrt
    p = store / NEW
    with open(p, "rb+") as f:
        msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, os.path.getsize(p))
        row = S.audit("weekly", NOW)
        f.seek(0)
        msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, os.path.getsize(p))
    assert (row["held"], row["read"], row["damaged"], row["error"]) == (1, 2, {}, "")


# ---- a look that was stopped goes on

def _names(monkeypatch, stop_after=None, lock=None):
    seen, real = [], S.look

    def look(path, *a):
        seen.append(os.path.basename(os.path.dirname(path)) + "/" + os.path.basename(path))
        if stop_after and len(seen) == stop_after:
            lock.write_text("")                                # a pass starts while this file is read
        return real(path, *a)
    monkeypatch.setattr(S, "look", look)
    return seen


def test_a_weekly_look_goes_on_where_it_stopped(store, monkeypatch):
    lock = store / "local_heavy.lock"
    for d, want in ((0, "boe/new.parquet"), (1, "boe/old.parquet")):
        with monkeypatch.context() as m:
            seen = _names(m, 1, lock)
            row = S.audit("weekly", at(d))
        lock.unlink()
        assert seen == [want] and "a pass runs" in row["error"] and "good" not in row
    with monkeypatch.context() as m:
        seen = _names(m)
        row = S.audit("weekly", at(2))
    assert seen == ["ofr/old.parquet"] and row["error"] == "" and row["good"] == S._z(NOW), "the start of the round"
    with monkeypatch.context() as m:
        seen = _names(m)
        assert S.audit("weekly", at(9))["good"] == S._z(at(9)) and len(seen) == 3, "a new round"


def test_a_daily_look_goes_on_with_the_days_of_its_round(store, monkeypatch):
    put(store / "clean_full" / "boe" / "a.parquet", 1)
    lock = store / "local_heavy.lock"
    with monkeypatch.context() as m:
        seen = _names(m, 1, lock)
        S.audit("daily", NOW)
    lock.unlink()
    with monkeypatch.context() as m:
        more = _names(m)
        row = S.audit("daily", at(5))                          # new.parquet changed 6 days before
    assert (seen, more) == (["boe/a.parquet"], ["boe/new.parquet"]) and row["good"] == S._z(NOW)


def test_a_missed_day_is_made_up(store):
    S.audit("daily", NOW)
    put(store / "clean_full" / "boe" / "mid.parquet", -1)      # changed one day after the look
    assert S.audit("daily", at(9))["read"] == 1                # nine days later it is older than DAY_BACK


def test_the_place_is_kept_when_the_process_is_killed(store, monkeypatch):
    monkeypatch.setattr(S, "SAVE_S", -1.0)
    n = []

    def look(*a):
        n.append(1)
        if len(n) == 2:
            raise KeyboardInterrupt
        return ""
    with monkeypatch.context() as m:
        m.setattr(S, "look", look)
        with pytest.raises(KeyboardInterrupt):
            S.audit("weekly", NOW)
    row = record(store)["weekly"]
    assert row["error"] == "the last look was cut" and "good" not in row and row["round"]["after"] == NEW


def test_the_time_limit(store, monkeypatch):
    monkeypatch.setitem(S.MAX_MIN, "daily", -1.0)
    row = S.audit("daily", NOW)
    assert "stopped after" in row["error"] and "good" not in row and row["read"] == 0


def test_a_complete_weekly_round_rests(store, monkeypatch, capsys):
    clock = [NOW]
    monkeypatch.setattr(S, "_now", lambda: clock[0])
    assert S.main(["weekly"]) == 0 and "3 read" in capsys.readouterr().out
    clock[0] = at(6)
    assert S.main(["weekly"]) == 0 and "is complete: not started" in capsys.readouterr().out
    assert S.main(["daily"]) == 0 and "[store-audit] daily" in capsys.readouterr().out
    clock[0] = at(7)
    lock = store / "local_heavy.lock"
    with monkeypatch.context() as m:
        _names(m, 1, lock)
        assert S.main(["weekly"]) == 1
    assert S.main(["weekly"]) == 0 and "a pass runs: not started" in capsys.readouterr().out
    lock.unlink()
    assert S.main(["weekly"]) == 0 and "2 read" in capsys.readouterr().out, "an open round goes on at once"


# ---- two looks at one time

def test_two_looks_at_one_time_keep_what_both_found(store, monkeypatch):
    spoil(store / NEW, column=1)
    day = _day_that_sees(store / NEW)
    real, once = S.look, []

    def look(*a):
        if not once:
            once.append(1)
            S.audit("daily", at(day))
        return real(*a)
    monkeypatch.setattr(S, "look", look)
    row = S.audit("weekly", at(day))
    assert list(row["damaged"]) == [NEW] and record(store)["daily"]["good"] == S._z(at(day))


def test_a_place_that_another_look_found_meanwhile_is_not_ended(store):
    """The one look read the old bad place well, the other one found a new place in the same file."""
    old = {"version": [1, 2], "places": [[0, 0]], "why": "x", "found": "f"}
    now = {**old, "places": [[0, 0], [1, 1]]}
    f = S._Findings("weekly", NOW)
    f.good = {NEW: old}
    d = {"damaged": {NEW: now}}
    f.into(d)
    assert d["damaged"] == {NEW: now}


def test_the_record_waits_for_its_lock(store, monkeypatch):
    real, order = S._record, []

    def slow():
        order.append("read")
        d = real()
        threading.Event().wait(0.3)
        return d
    monkeypatch.setattr(S, "_record", slow)
    monkeypatch.setattr(S, "atomic_replace", lambda a, b: (order.append("write"), os.replace(a, b)))
    t = [threading.Thread(target=S._change, args=(lambda d, k=k: d.setdefault("n", []).append(k),)) for k in "ab"]
    [x.start() for x in t]
    [x.join() for x in t]
    assert order == ["read", "write"] * 2 and sorted(real()["n"]) == ["a", "b"]
    assert S.writer_lock.acquire("store_audit") and (S.writer_lock.release("store_audit") is None), "the lock is given back"
    monkeypatch.setattr(S.writer_lock, "acquire", lambda *a: False)
    with pytest.raises(TimeoutError):
        S._change(lambda d: None, wait_s=0)


@pytest.mark.parametrize("raw", ["{", "[]"])
def test_a_broken_record_is_not_written_new(store, raw):
    (store / "_store_audit").mkdir()
    (store / "_store_audit" / "record.json").write_text(raw)
    with pytest.raises(ValueError):
        S.audit("daily", NOW)
    assert (store / "_store_audit" / "record.json").read_text() == raw


# ---- a look that proves nothing

def test_an_empty_store_or_a_folder_that_cannot_be_listed_is_not_good(store, monkeypatch, tmp_path):
    def walk(root, onerror):
        onerror(PermissionError(errno.EACCES, "no"))
        yield
    with monkeypatch.context() as m:
        m.setattr(S.os, "walk", walk)
        assert "PermissionError" in S.audit("weekly", NOW)["error"]
    monkeypatch.setattr(S.config, "DATA_ROOT", str(tmp_path / "nothing" / "clean_full"))
    row = S.audit("weekly", at(1))
    assert row["error"] == "no store file was found" and "good" not in row


# ---- the mail

def test_the_age_turns_red(store):
    S.audit("daily", NOW)
    S.audit("weekly", NOW)
    assert mail(at(2.9))[0] == []
    red, _ = mail(at(3.1))
    assert len(red) == 1 and red[0].startswith("daily look")
    assert len(mail(at(10.1))[0]) == 2


def test_the_age_counts_from_the_first_try_when_the_looks_start_long_after_the_switch(store, monkeypatch):
    os.utime(store / "CUTOVER", (at(-30).timestamp(),) * 2)
    for kind in ("daily", "weekly"):
        monkeypatch.setitem(S.MAX_MIN, kind, -1.0)
        S.audit(kind, NOW)
    assert mail(at(2.9))[0] == [] and len(mail(at(3.1))[0]) == 1


def test_a_look_that_never_ends_well_turns_red_too(store, monkeypatch):
    monkeypatch.setitem(S.MAX_MIN, "daily", -1.0)
    S.audit("daily", NOW)
    S.audit("daily", at(3.5))
    assert "never complete" in mail(at(3.5))[0][0]


def test_many_damaged_files_are_counted_and_some_named(store):
    for i in range(25):
        (store / "clean_full" / "boe" / f"b{i:02}.parquet").write_bytes(b"x")
    S.audit("weekly", NOW)
    red, _ = mail(NOW)
    assert red[0].startswith("25 FILE(S)") and len(red) == 22 and red[-1].startswith("5 of them not named here")


@pytest.mark.parametrize("who, named", [
    ({}, True), ({"gated": {"boe"}}, False), ({"gated": None}, False), ({"managed": None}, False), ({"managed": {"ofr"}}, False)])
def test_a_withheld_source_is_counted_and_never_named(store, who, named):
    (store / "clean_full" / "boe" / "bad.parquet").write_bytes(b"x")
    S.audit("weekly", NOW)
    red, lines = mail(NOW, **who)
    assert red[0].startswith("1 FILE(S)") and ("boe" in " ".join(red + lines).lower()) == named
    assert ("1 of them not named here" in red[-1]) == (not named)


def test_from_the_heartbeat_to_the_mail(store):
    from tools import guard_heartbeat
    from updater import send_digest
    (store / "clean_full" / "boe" / "bad.parquet").write_bytes(b"x")
    S.audit("weekly", NOW)
    beat = json.loads(json.dumps({"store_audit": guard_heartbeat._store_audit_beat()}))
    red, lines = send_digest.store_audit_lines(beat, NOW, {"boe"}, set())
    assert "clean_full/boe/bad.parquet" in red[1] and lines
    assert "boe" not in str(send_digest.store_audit_lines(beat, NOW)), "without the two lists nothing is named"
    (store / "_store_audit" / "record.json").write_text("{")
    beat = {"store_audit": guard_heartbeat._store_audit_beat()}
    assert "unreadable" in beat["store_audit"] and "damage is unknown" in send_digest.store_audit_lines(beat, NOW)[0][0]
    assert send_digest.store_audit_lines({"unreadable": "x"}, NOW) == ([], [])
    assert send_digest.store_audit_lines({}, NOW) == ([], [])


@pytest.mark.parametrize("hours, field, word", [
    (0.1, True, ""), (1.9, True, ""), (2.1, True, "2 h old"), (None, True, "undated"), (0.1, False, "says nothing of the audit")])
def test_after_the_switch_an_old_beat_or_one_without_the_audit_is_red(store, hours, field, word):
    from updater import send_digest
    S.audit("daily", NOW)
    S.audit("weekly", NOW)
    beat = {"utc": S._z(NOW - dt.timedelta(hours=hours)) if hours else "x", **({"store_audit": S.beat_value()} if field else {})}
    red, lines = send_digest.store_audit_lines(beat, NOW, after_t0=True)
    assert len(red) == bool(word) and word in "".join(red) and bool(lines) == field
    assert send_digest.store_audit_lines(beat, NOW)[0] == [], "before the switch it says nothing of the beat"
    assert send_digest.store_audit_lines({"unreadable": "x"}, NOW, after_t0=True) == ([], []), "the swap section names it"


def test_an_old_beat_does_not_hide_the_damage_that_it_names(store, monkeypatch):
    from updater import send_digest, store_audit
    (store / "clean_full" / "boe" / "bad.parquet").write_bytes(b"PAR1 no table")
    S.audit("weekly", NOW)
    beat = {"utc": S._z(NOW - dt.timedelta(hours=9)), "store_audit": S.beat_value()}
    red, _lines = send_digest.store_audit_lines(beat, NOW, {"boe"}, set(), after_t0=True)
    assert "9 h old" in red[0] and "clean_full/boe/bad.parquet" in "".join(red[1:]), red

    def broken(*a, **k):
        raise KeyError("looks")
    monkeypatch.setattr(store_audit, "mail_lines", broken)
    red, lines = send_digest.store_audit_lines(beat, NOW, {"boe"}, set(), after_t0=True)
    assert len(red) == 2 and "9 h old" in red[0] and "could not be rendered (KeyError)" in red[1] and lines == [], red


def test_the_beat_that_is_sent_holds_the_record(store, monkeypatch):
    from tools import guard_heartbeat as G
    put_ = {}
    S.audit("weekly", NOW)
    monkeypatch.setattr(G, "_alive_jobs_detail", lambda: [])
    for name in ("_emptiness_verdict", "_lane_beat", "_sec_edgar_beat", "_notices_beat", "_launcher_watchdog_beat",
                 "_list_renewal_beat", "_gus_dbw_beat", "_local_publish_beat"):
        monkeypatch.setattr(G, name, lambda *a, **k: {})

    class OwnStore:                                            # after T0 the beat goes to our own store, not to R2
        def put_atomic(self, key, data):
            put_[key] = data
    monkeypatch.setattr(S.blob, "SelfhostBlob", OwnStore)
    assert G.publish() == 0
    assert json.loads(put_[G.KEY])["store_audit"]["looks"]["weekly"]["read"] == 3


@pytest.mark.parametrize("withheld", [False, True])
def test_the_morning_mail(store, tmp_path, monkeypatch, capsys, healthy_values, withheld):
    """A good look is one line. A damaged file is in the red box, and the subject says ATTENTION. A withheld source is not
    named in it."""
    from tests.test_digest_in_progress import NOTE, _gate, _send, _write_state
    from updater import send_digest
    os.utime(store / "CUTOVER")
    _write_state(tmp_path, [("bls", "ok", 3, None, 1, None), ("abs", "partial", 10, NOTE, 1, None)])
    _gate(tmp_path, monkeypatch, capsys)
    monkeypatch.setattr(send_digest, "read_guard_beat", lambda *a, **k: {"store_audit": S.beat_value()})
    real = send_digest._gated_ids
    monkeypatch.setattr(send_digest, "_gated_ids", lambda: (real() or set()) | ({"boe"} if withheld else set()))
    S.audit("weekly", S._now())
    calm = _send(tmp_path, monkeypatch, capsys, run_status="success")
    for body in (calm["body"], calm["html"]):
        assert "weekly look at our store files: each file looked at since" in body
    assert ": OK" in calm["subject"]
    (store / "clean_full" / "boe" / "bad.parquet").write_bytes(b"x")
    S.audit("weekly", S._now())
    red = _send(tmp_path, monkeypatch, capsys, run_status="success")
    assert "ATTENTION" in red["subject"]
    for body in (red["body"], red["html"]):
        assert "1 FILE(S) OF OUR OWN STORE CANNOT BE READ" in body
        assert ("clean_full/boe/bad.parquet" in body) == (not withheld)
