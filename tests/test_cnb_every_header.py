"""cnb: a year file can change its header line in the middle; every value stays with its own currency.

THE DEFECT (found 2026-12-24): jobs/ingest_cnb.py read the first header line of a year file only. In 2005 the bank put
CNY before CYP on 1 April, so GBP got the numbers of EUR from that day on. The planted fault below is that old
parser: the checks that compare must see it. tools/repair_cnb_history.py is run against an in-memory store."""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import io
import json
import os
import sys

import pandas  # noqa: F401 - before pyarrow: its own late import of pandas can end in a stack overflow
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

import repair_cnb_history as T                                    # noqa: E402
from jobs import ingest_cnb as J                                  # noqa: E402
from updater.strategies.fetchers import cnb as C                  # noqa: E402

A, B = "Date|1 AUD|1 EUR|1 GBP", "Date|1 AUD|1 CNY|1 EUR|1 GBP|100 HUF"


def year_text(y, second=True):
    """250 days; from the 101st day on the second header stands (or not)."""
    out, d = [A], dt.date(y, 1, 1)
    for i in range(250):
        if second and i == 100:
            out.append(B)
        v = f"{10 + i / 1000:.3f}|3.024|{30 + i / 1000:.3f}|{42 + i / 1000:.3f}|11.500" if second and i >= 100 else \
            f"{10 + i / 1000:.3f}|{30 + i / 1000:.3f}|{42 + i / 1000:.3f}"
        out.append(f"{d + dt.timedelta(i):%d.%m.%Y}|{v}")
    return "\r\n".join(out) + "\r\n"


def first_header_only(text):
    """The planted fault: the parser of the first load, written here a second time."""
    lines = text.splitlines()
    return C._parse_year("\n".join([lines[0]] + [x for x in lines[1:] if not x.startswith("Date")]))


DAY = dt.date(2005, 1, 1) + dt.timedelta(150)


def test_the_first_loader_and_the_fetcher_read_every_header():
    want = {"CNB_FX:AUD_CZK": 10.15, "CNB_FX:CNY_CZK": 3.024, "CNB_FX:EUR_CZK": 30.15, "CNB_FX:GBP_CZK": 42.15,
            "CNB_FX:HUF_CZK": 0.115}
    for rows in (C._parse_year(year_text(2005)), J.parse_cnb_year(year_text(2005), 2005)):
        assert {k: v for k, d, v in rows if d == DAY} == pytest.approx(want)
        assert len(rows) == 100 * 3 + 150 * 5
    bad = {k: v for k, d, v in first_header_only(year_text(2005)) if d == DAY}
    assert bad["CNB_FX:GBP_CZK"] == 30.15                         # the planted fault is the real one


@pytest.mark.parametrize("old,new", [
    (B, "Date|1 AUD|1 CNY|1 EUR|GBP|100 HUF"), (B, "Date|1 AUD|1 CNY|1 EUR|1 EUR|100 HUF"), (B, A),
    ("10.04.2005|", "9.04.2005|"), ("10.04.2005|", "10.04.2006|"), ("10.04.2005|", "x|"), (A + "\r\n", "")])
def test_a_file_that_is_not_understood_is_refused(old, new):
    t = year_text(2005)
    assert t.count(old) >= 1 and len(T.check_year(t, 2005, 2026)) == 250
    with pytest.raises(T.Refused):
        T.check_year(t.replace(old, new, 1), 2005, 2026)


def test_a_short_past_year_is_refused():
    t = "\r\n".join(year_text(2005, False).splitlines()[:200])
    assert len(T.check_year(t, 2005, 2005)) == 199
    with pytest.raises(T.Refused):
        T.check_year(t, 2005, 2026)


class Store:
    """R2 in memory: single-part ETags, CSVs gzipped, one conditional write."""

    def __init__(self, objects):
        self.o = dict(objects)
        self.writes = []

    def get(self, k):
        return self.o[k]

    def list_meta(self, prefix):
        return {k: {} for k in self.o if k.startswith(prefix)}

    def put_if(self, k, b, if_match):
        if hashlib.md5(self.o[k]).hexdigest() != if_match:
            return None
        self.o[k] = b
        self.writes.append(k)
        return hashlib.md5(b).hexdigest()

    def put_atomic(self, k, b):
        self.o[k] = gzip.compress(b, mtime=0)
        self.writes.append(k)


def as_csv(rows, sid):
    body = "".join(f"{sid},{d},{v}\n" for (k, d), v in sorted(rows.items()) if k == sid)
    return ("series_id,obs_date,value\n" + body).encode()


def parquet(rows):
    b = io.BytesIO()
    pq.write_table(T.table_of(rows), b, compression="zstd")
    return b.getvalue()


@pytest.fixture
def world(tmp_path, monkeypatch):
    """Two bank years (2004 with one header, 2005 with two), and a store that the old loader filled."""
    monkeypatch.setattr(T, "FIRST_YEAR", 2004)
    monkeypatch.setattr(T, "LISTED", (2005,))
    real = dt.datetime

    class Clock(real):
        @classmethod
        def now(cls, tz=None):
            return real(2005, 12, 23, tzinfo=tz)
    monkeypatch.setattr(T.dt, "datetime", Clock)
    texts = {2004: year_text(2004, False), 2005: year_text(2005)}
    bank = tmp_path / "bank0"
    bank.mkdir()
    for y, t in texts.items():
        (bank / f"{y}.txt").write_bytes(t.encode())
    (bank / "SHA256.tsv").write_text("".join(f"{y}.txt\t{T.sha(t.encode())}\n" for y, t in texts.items()))
    old = {(k, d): v for y, t in texts.items() for k, d, v in first_header_only(t)}
    new, _ = T.bank_rows(texts)
    # a currency of its own that the old loader invented days for is the EUR/GBP column here; CNY and HUF were unknown to it
    csvs = {T.CSV_PREFIX + f"CNB_FX%3A{c}_CZK.csv": gzip.compress(as_csv(old, f"CNB_FX:{c}_CZK")) for c in ("AUD", "EUR", "GBP")}
    st = Store({T.STORE_KEY: parquet(old), **csvs})
    (tmp_path / "old.parquet").write_bytes(st.o[T.STORE_KEY])
    local = tmp_path / "live/data/clean_full/cnb/cnb.parquet"
    local.parent.mkdir(parents=True)
    local.write_bytes(st.o[T.STORE_KEY])

    def ns(**kw):
        return argparse.Namespace(**{"out": str(tmp_path / "out"), "bank": str(bank), "old": str(tmp_path / "old.parquet"),
                                     "rate": 0, "plan_sha": None, "mirror": None, **kw})
    return argparse.Namespace(st=st, new=new, old=old, ns=ns, out=tmp_path / "out", texts=texts, bank=bank,
                              mirror=local)


def built(w):
    assert T.build(w.ns()) == T.OK
    return T.sha((w.out / "plan.json").read_bytes())


CLEAR = lambda: (True, "CLEAR")                                   # noqa: E731


def test_build_counts_only_the_days_below_the_second_header(world):
    built(world)
    p = json.loads((world.out / "plan.json").read_text())
    # AUD stands left of the change and is equal; EUR and GBP are wrong on 150 days; CNY and HUF were absent
    assert (p["changed"], p["added"], p["removed"], p["tail"]) == (300, 300, 0, 0)
    assert p["years_changed"] == [2005] and p["equal"] == len(world.old) - 300


@pytest.mark.parametrize("day,change", [
    (dt.date(2004, 5, 5), "another value"), (dt.date(2005, 1, 5), "another value"), (dt.date(2004, 5, 5), "absent"),
    (dt.date(2004, 12, 31), "invented")])
def test_a_difference_outside_the_known_fault_is_refused(world, day, change):
    k = ("CNB_FX:GBP_CZK", day)
    world.old[k] = 1.0
    if change == "absent":
        del world.old[k]
    (world.out.parent / "old.parquet").write_bytes(parquet(world.old))
    with pytest.raises(T.Refused):
        T.build(world.ns())
    assert not (world.out / "plan.json").exists()


def test_a_stored_series_that_would_vanish_is_refused(world):
    world.old[("CNB_FX:XXX_CZK", dt.date(2005, 6, 1))] = 1.0
    (world.out.parent / "old.parquet").write_bytes(parquet(world.old))
    with pytest.raises(T.Refused, match="vanish"):
        T.build(world.ns())


def test_apply_writes_proves_and_restore_puts_back(world):
    s = built(world)
    before = dict(world.st.o)
    assert T.prove(world.st, world.new)                            # the old served side fails the proof
    with pytest.raises(T.Refused, match="good proof"):
        T.mirror(world.ns(mirror=str(world.mirror)))
    assert T.apply(world.ns(plan_sha=s), world.st, CLEAR) == T.OK
    assert T.mirror(world.ns(mirror=str(world.mirror))) == T.OK
    assert world.mirror.read_bytes() == world.st.o[T.STORE_KEY]
    assert (world.out / "backup/mirror.parquet").read_bytes() == before[T.STORE_KEY]
    assert T.prove(world.st, world.new) == [] and len(world.st.writes) == 4
    saved = {r.split("\t")[3]: r.split("\t")[1] for r in (world.out / "backup/SHA256.tsv").read_text().splitlines()}
    assert saved == {k: T.sha(b) for k, b in before.items()}
    assert T.restore(world.ns(mirror=str(world.mirror)), world.st) == T.OK
    assert world.mirror.read_bytes() == before[T.STORE_KEY]
    assert world.st.o[T.STORE_KEY] == before[T.STORE_KEY]
    assert all(T.csv_rows(world.st.o[k]) == T.csv_rows(before[k]) for k in before if k.endswith(".csv"))


# ---- the ways back and forward (the reviewer's cases of 2026-12-24) ----
TAIL = dt.date(2005, 12, 24)


def stop_after(st, n):
    real, seen = st.put_atomic, []

    def put(k, b):
        if len(seen) == n:
            raise OSError("cut")
        seen.append(k)
        real(k, b)
    st.put_atomic = put
    return real


def second(w, name="out2"):
    """A new build from what is served now, then apply."""
    (w.out.parent / "now.parquet").write_bytes(w.st.o[T.STORE_KEY])
    a = w.ns(out=str(w.out.parent / name), old=str(w.out.parent / "now.parquet"))
    assert T.build(a) == T.OK
    a.plan_sha = T.sha((w.out.parent / name / "plan.json").read_bytes())
    return T.apply(a, w.st, CLEAR)


def stopped(w):
    s = built(w)
    real = stop_after(w.st, 1)
    assert T.apply(w.ns(plan_sha=s), w.st, CLEAR) == T.DEFECT
    w.st.put_atomic = real
    assert T.prove(w.st, w.new)
    return s


def bank_adds_a_day(w):
    w.texts[2005] += f"{TAIL:%d.%m.%Y}|10.0|3.0|30.0|42.0|11.5\r\n"
    (w.bank / "2005.txt").write_bytes(w.texts[2005].encode())
    (w.bank / "SHA256.tsv").write_text("".join(f"{y}.txt\t{T.sha(t.encode())}\n" for y, t in w.texts.items()))


def test_stop_then_restore_then_again(world):
    before = dict(world.st.o)
    stopped(world)
    assert T.restore(world.ns(), world.st) == T.OK
    assert world.st.o[T.STORE_KEY] == before[T.STORE_KEY]
    assert second(world) == T.OK and T.prove(world.st, world.new) == []


def test_stop_then_only_a_new_build_goes_forward(world):
    s = stopped(world)
    with pytest.raises(T.Refused):
        T.apply(world.ns(plan_sha=s), world.st, CLEAR)
    with pytest.raises(T.Refused, match="good proof"):
        T.mirror(world.ns(mirror=str(world.mirror)))
    assert second(world) == T.OK and T.prove(world.st, world.new) == []


@pytest.mark.parametrize("stale", [False, True])
def test_a_daily_run_after_the_write(world, stale):
    """After a stop it adds a day to the new file; or it read the old file before our write and saved it after."""
    if stale:
        assert T.apply(world.ns(plan_sha=built(world)), world.st, CLEAR) == T.OK
    else:
        stopped(world)
    world.st.o[T.STORE_KEY] = parquet({**(world.old if stale else world.new), ("CNB_FX:GBP_CZK", TAIL): 42.0})
    if stale:
        assert T.prove(world.st, world.new) == ["the served parquet is not the new file"]
    now = dict(world.st.o)
    with pytest.raises(T.Refused, match="way forward"):           # restore would drop the new day
        T.restore(world.ns(), world.st)
    assert world.st.o == now
    bank_adds_a_day(world)
    assert second(world) == T.OK
    assert T.prove(world.st, T.bank_rows(world.texts)[0]) == []


def test_restore_cut_in_the_middle_can_be_run_again(world):
    s, before = built(world), dict(world.st.o)
    assert T.apply(world.ns(plan_sha=s), world.st, CLEAR) == T.OK
    real = stop_after(world.st, 1)
    with pytest.raises(OSError):
        T.restore(world.ns(), world.st)
    world.st.put_atomic = real
    with pytest.raises(T.Refused, match="good proof"):
        T.mirror(world.ns(mirror=str(world.mirror)))
    assert T.restore(world.ns(), world.st) == T.OK
    assert all(T.csv_rows(world.st.o[k]) == T.csv_rows(before[k]) for k in before if k.endswith(".csv"))


def test_restore_with_a_mirror_that_never_ran_changes_nothing(world):
    assert T.apply(world.ns(plan_sha=built(world)), world.st, CLEAR) == T.OK
    now = dict(world.st.o)
    with pytest.raises(T.Refused, match="never ran"):
        T.restore(world.ns(mirror=str(world.mirror)), world.st)
    assert world.st.o == now


def test_mirror_after_a_refused_apply_is_refused(world):
    s, before = built(world), world.mirror.read_bytes()
    world.st.put_if = lambda k, b, if_match: None
    with pytest.raises(T.Refused):
        T.apply(world.ns(plan_sha=s), world.st, CLEAR)
    with pytest.raises(T.Refused):
        T.mirror(world.ns(mirror=str(world.mirror)))
    assert world.mirror.read_bytes() == before


@pytest.mark.parametrize("how", ["412 on the retry", "timeout", "timeout, not written", "no answer at all"])
def test_the_answer_of_the_write_is_lost(world, how, monkeypatch, capsys):
    s, real, get = built(world), world.st.put_if, world.st.get

    def dead(k):
        raise OSError("read timeout")

    def put_if(k, b, if_match):
        if how != "timeout, not written":
            real(k, b, if_match)
        if how == "no answer at all":
            world.st.get = dead
        if how != "412 on the retry":
            raise OSError("read timeout")
    world.st.put_if = put_if
    monkeypatch.setattr(T, "_r2", lambda write: world.st)
    f = T.apply
    monkeypatch.setattr(T, "apply", lambda a: f(a, None, CLEAR))
    rc, out = T.main(["apply", "--out", str(world.out), "--plan-sha", s]), capsys.readouterr().out
    world.st.get = get
    if how == "timeout, not written":
        assert rc == T.REFUSED and world.st.writes == []
    elif how == "no answer at all":
        assert rc == T.DEFECT and "NOT KNOWN" in out and world.st.writes == [T.STORE_KEY]
        world.st.put_if = real
        monkeypatch.setattr(T, "apply", f)
        assert second(world) == T.OK
    else:
        assert rc == T.OK and T.prove(world.st, world.new) == []


def test_the_local_copy_stays_whole_when_it_cannot_be_replaced(world, monkeypatch):
    old, p = world.mirror.read_bytes(), str(world.mirror)
    monkeypatch.setattr(T.time, "sleep", lambda s: None)
    lock = world.mirror.parents[3] / "logs/local_heavy.lock"
    lock.parent.mkdir()
    lock.write_text("x")
    assert "local pass" in T.swap_local(p, b"new", T.sha(old))
    lock.unlink()
    assert "expected" in T.swap_local(p, b"new", "0")

    def held(a, b):
        raise PermissionError("held")
    with monkeypatch.context() as m:
        m.setattr(T.os, "replace", held)
        assert "holds" in T.swap_local(p, b"new", T.sha(old), sleep=lambda s: None)
    assert world.mirror.read_bytes() == old and os.listdir(world.mirror.parent) == ["cnb.parquet"]
    assert T.swap_local(p, b"new", T.sha(old)) is None and world.mirror.read_bytes() == b"new"


@pytest.mark.skipif(sys.platform != "win32", reason="Windows file locks")
def test_a_real_reader_on_windows_keeps_the_old_copy(world):
    old = world.mirror.read_bytes()
    with open(world.mirror, "rb"):
        assert "holds" in T.swap_local(str(world.mirror), b"new", T.sha(old), sleep=lambda s: None)
    assert world.mirror.read_bytes() == old


def test_a_store_error_is_said_without_its_text(world, monkeypatch, capsys):
    class ClientError(Exception):
        response = {"Error": {"Code": "SlowDown"}}

    def bad(write):
        raise ClientError("https://account-address.example/")
    monkeypatch.setattr(T, "_r2", bad)
    built(world)
    assert T.main(["prove", "--out", str(world.out)]) == T.NO_ANSWER
    out = capsys.readouterr()
    assert "SlowDown" in out.out and "account-address" not in out.out + out.err


def test_the_store_client_comes_from_the_live_checkout(tmp_path, monkeypatch):
    (tmp_path / "core").mkdir()
    (tmp_path / "core/r2_util.py").write_text("def client(write=False):\n    return ('live', write)\n")
    monkeypatch.setattr(T.catalog_path, "LIVE_STORE_ROOT", str(tmp_path))
    monkeypatch.setattr(T.cutover, "is_cut_over", lambda: False)
    assert T._r2(write=False).client == ("live", False) and T._r2(write=True).client == ("live", True)
    monkeypatch.setattr(T.cutover, "is_cut_over", lambda: True)
    with pytest.raises(T.Refused, match="T0"):
        T._r2(write=True)


def test_apply_refuses_without_writing(world):
    s = built(world)
    a = world.ns(plan_sha=s)
    with pytest.raises(T.Refused, match="plan-sha"):
        T.apply(world.ns(plan_sha="0" * 64), world.st, CLEAR)
    with pytest.raises(T.Refused, match="another writer"):
        T.apply(a, world.st, lambda: (False, "BLOCKED"))
    # a daily run between build and apply
    good = world.st.o[T.STORE_KEY]
    world.st.o[T.STORE_KEY] = parquet({**world.old, ("CNB_FX:GBP_CZK", dt.date(2005, 12, 22)): 42.398})
    with pytest.raises(T.Refused, match="build again"):
        T.apply(a, world.st, CLEAR)
    # a daily run in the seconds between the first read and the write
    world.st.o[T.STORE_KEY] = good
    real = world.st.list_meta

    def late(prefix):
        world.st.o[T.STORE_KEY] = good + b" "
        return real(prefix)
    world.st.list_meta = late
    with pytest.raises(T.Refused, match="R2 refused"):
        T.apply(a, world.st, CLEAR)
    assert world.st.writes == []


def test_served_csvs_in_another_format_are_refused_before_the_write(world):
    s = built(world)
    key = T.CSV_PREFIX + "CNB_FX%3AGBP_CZK.csv"
    world.st.o[key] = gzip.compress(gzip.decompress(world.st.o[key]).replace(b",42.0\n", b",42\n", 1))
    with pytest.raises(T.Refused, match="not what this tool makes"):
        T.apply(world.ns(plan_sha=s), world.st, CLEAR)
    assert world.st.writes == []


def test_a_failed_upload_after_the_write_is_said(world, capsys):
    s = built(world)

    def broken(k, b):
        raise OSError("no line")
    world.st.put_atomic = broken
    assert T.apply(world.ns(plan_sha=s), world.st, CLEAR) == T.DEFECT
    assert "STOPPED AFTER THE WRITE" in capsys.readouterr().out and world.st.writes == [T.STORE_KEY]


def test_the_csv_text_is_the_one_of_the_publisher_of_csvs(world, tmp_path, monkeypatch):
    from core import derive_csv
    from econdl import _resolve
    monkeypatch.setattr(_resolve, "resolve", lambda sid: argparse.Namespace(source="cnb", tidy_ok=True, parquet_path=""))
    monkeypatch.setattr(_resolve, "read_native", lambda res: None)
    sid = "CNB_FX:HUF_CZK"
    rows = sorted((d, v) for (k, d), v in world.new.items() if k == sid)
    monkeypatch.setattr(_resolve, "native_to_tidy", lambda res, t: pandas.DataFrame(
        {"series_id": sid, "source": "cnb", "obs_date": [d for d, _ in rows], "value": [v for _, v in rows]}))
    assert derive_csv._series_csv_bytes(f"cnb:{sid}") == T.csv_text(world.new, sid)


def test_the_proof_sees_one_wrong_value_in_one_csv(world):
    s = built(world)
    assert T.apply(world.ns(plan_sha=s), world.st, CLEAR) == T.OK
    key = T.CSV_PREFIX + "CNB_FX%3AGBP_CZK.csv"
    world.st.put_atomic(key, as_csv({**world.new, ("CNB_FX:GBP_CZK", DAY): 28.865}, "CNB_FX:GBP_CZK"))
    bad = T.prove(world.st, world.new)
    assert len(bad) == 1 and "GBP" in bad[0] and "1 day(s)" in bad[0]


def test_the_first_loader_writes_nothing_when_a_year_is_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(J, "OUT", str(tmp_path))
    monkeypatch.setattr(J.time, "sleep", lambda s: None)

    class R:
        def __init__(self, y):
            self.status_code, self.content = (503 if y == 2000 else 200), year_text(y, y == 2005).encode()
    monkeypatch.setattr(J.requests, "get", lambda url, **kw: R(int(url[-4:])))
    assert J.main() == 1 and not (tmp_path / "cnb.parquet").exists()
