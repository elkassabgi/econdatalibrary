"""eia, fed_board, fhfa and noaa put a store file in place only when it is whole (core.atomic.replacing).

Their writers opened the stored file itself. A run that was stopped in that moment, or an archive that ended early, left
a broken or a short file where the good one was. Each test stops a second write in the middle and reads the first one."""
from __future__ import annotations

import datetime as dt
import io
import json
import os
import sys
import tarfile
import zipfile

import pandas as pd
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from core import atomic  # noqa: E402
from jobs import ingest_eia, ingest_fed_board, ingest_fhfa  # noqa: E402


class Cut(BaseException):
    """The process is stopped: no `except Exception` sees it."""


def _files(folder):
    return {os.path.relpath(os.path.join(d, n), folder): open(os.path.join(d, n), "rb").read()
            for d, _, names in os.walk(folder) for n in names}


# ------------------------------------------------------------------------------------------------ the helper
def test_replacing_puts_a_whole_file_in_place(tmp_path):
    dest = tmp_path / "a.parquet"
    dest.write_bytes(b"old")
    with atomic.replacing(str(dest)) as tmp:
        with open(tmp, "wb") as f:
            f.write(b"new")
        assert dest.read_bytes() == b"old" and not tmp.endswith(".parquet") and os.path.dirname(tmp) == str(tmp_path)
    assert _files(tmp_path) == {"a.parquet": b"new"}


@pytest.mark.parametrize("error", [ValueError, Cut])
def test_replacing_keeps_the_old_file_when_the_block_raises(tmp_path, error):
    dest = tmp_path / "a.parquet"
    dest.write_bytes(b"old")
    with pytest.raises(error):
        with atomic.replacing(str(dest)) as tmp:
            with open(tmp, "wb") as f:
                f.write(b"ne")
            raise error()
    assert _files(tmp_path) == {"a.parquet": b"old"}


def test_replacing_keeps_the_old_file_when_nothing_was_written(tmp_path):
    dest = tmp_path / "a.parquet"
    dest.write_bytes(b"old")
    with atomic.replacing(str(dest)):
        pass
    assert _files(tmp_path) == {"a.parquet": b"old"}


def test_what_a_killed_run_left_is_removed_after_a_day_and_only_that(tmp_path):
    dest = str(tmp_path / "a.parquet")
    names = [dest + ".1.x" + atomic.TEMP_SUFFIX, dest + ".2.x" + atomic.TEMP_SUFFIX,
             str(tmp_path / "b.parquet.1.x") + atomic.TEMP_SUFFIX]
    for n in names:
        open(n, "wb").close()
    for n in (names[0], names[2]):
        os.utime(n, (1, 1))
    atomic.temp_beside(dest)
    assert [os.path.exists(n) for n in names] == [False, True, True]


# ------------------------------------------------------------------------------------------------ the four sources
def _eia(tmp_path, monkeypatch):
    out = tmp_path / "eia"
    (out / "_meta").mkdir(parents=True)
    monkeypatch.setattr(ingest_eia, "OUT", str(out))
    monkeypatch.setattr(ingest_eia, "META", str(out / "_meta"))
    monkeypatch.setattr(ingest_eia, "BATCH", 2)

    def write(n, values=True):
        z = str(tmp_path / "in.zip")
        lines = [json.dumps({"series_id": f"S{i}", "name": "n", "units": "u", "f": "A",
                             "data": [["2020", 1.0 if values else None]]}) for i in range(n)]
        with zipfile.ZipFile(z, "w") as f:
            f.writestr("X.txt", "\n".join(lines))
        return ingest_eia.write_dataset("X", z)
    return out, write, "X.parquet", (ingest_eia, "parse_obs_date")


def _fed(tmp_path, monkeypatch):
    out = tmp_path / "fed_board"
    out.mkdir()
    ig = ingest_fed_board
    monkeypatch.setattr(ig, "OUT", str(out))
    monkeypatch.setattr(ig, "BATCH", 2)

    def write(n, values=True):
        z = str(tmp_path / "in.zip")
        v = "1.5" if values else "ND"
        rows = "".join(f'<kf:Series SERIES_NAME="S{i}" FREQ="129"><frb:Obs OBS_STATUS="{"A" if values else "ND"}" '
                       f'OBS_VALUE="{v}" TIME_PERIOD="2020-01"/></kf:Series>' for i in range(n))
        with zipfile.ZipFile(z, "w") as f:
            f.writestr("X_data.xml", f'<m:G xmlns:m="{ig.NS_MSG}" xmlns:frb="{ig.NS_FRB}" xmlns:kf="urn:test:kf">'
                                     f'<frb:DataSet id="D">{rows}</frb:DataSet></m:G>')
        return ig.ingest_release("X", z)
    return out, write, "X.parquet", (ig, "parse_period")


SOURCES = {"eia": _eia, "fed_board": _fed}


@pytest.mark.parametrize("source", SOURCES)
def test_a_cut_parse_leaves_the_stored_files(tmp_path, monkeypatch, source):
    out, write, name, (mod, parser) = SOURCES[source](tmp_path, monkeypatch)
    write(3)
    before = _files(out)
    assert pq.read_metadata(out / name).num_rows == 3
    real, calls = getattr(mod, parser), []

    def cut(*a):
        calls.append(a)
        if len(calls) == 8:                    # row groups are on the disk already: BATCH is 2
            raise Cut()
        return real(*a)
    with monkeypatch.context() as mp:
        mp.setattr(mod, parser, cut)
        with pytest.raises(Cut):
            write(10)
    assert _files(out) == before
    write(5)
    assert pq.read_metadata(out / name).num_rows == 5 and set(_files(out)) == set(before)


@pytest.mark.parametrize("n", [4, 0])
@pytest.mark.parametrize("source", SOURCES)
def test_an_archive_without_a_value_or_a_series_leaves_the_stored_files(tmp_path, monkeypatch, source, n):
    """It returns 0 rows, so that the fetcher names a break. An error here would read as "try again"."""
    out, write, name, _ = SOURCES[source](tmp_path, monkeypatch)
    write(3)
    before = _files(out)
    assert write(n, values=False)["n_obs"] == 0
    assert _files(out) == before


@pytest.mark.parametrize("source", SOURCES)
def test_the_first_archive_without_a_value_leaves_only_the_series_file(tmp_path, monkeypatch, source):
    out, write, name, _ = SOURCES[source](tmp_path, monkeypatch)
    write(2, values=False)
    assert not (out / name).exists() and len(_files(out)) == 1


def test_eia_books_an_empty_archive_also_when_an_older_file_is_there(tmp_path, monkeypatch):
    """The updater published the older file as this pass's data and took the manifest's date for it."""
    from updater.strategies.fetchers import eia as F
    out, write, name, _ = _eia(tmp_path, monkeypatch)
    write(3)
    published = []
    monkeypatch.setattr(F.config, "source_dir", lambda s: str(out))
    monkeypatch.setattr(F.ig, "RAW", str(tmp_path))
    monkeypatch.setattr(F, "_manifest", lambda: {"X": {"last_updated": "2026-12-20", "accessURL": "u"}})
    monkeypatch.setattr(F.ig, "download", lambda url, path: True)
    monkeypatch.setattr(F.ig, "write_dataset", lambda key, path, before_replace=None: {"n_obs": 0})
    monkeypatch.setattr(F.blob, "publish_file", published.append)
    structural = []
    monkeypatch.setattr(F.Tally, "structural_unit", lambda self, note: structural.append(note))
    try:
        F.update(None, None)
    except Exception:                                        # noqa: BLE001 - finalize may refuse a pass like this
        pass
    assert structural and not published
    raw = out / F.SIDECAR
    assert not raw.exists() or "X" not in json.loads(raw.read_text())


def test_fhfa_a_cut_write_leaves_the_stored_files(tmp_path, monkeypatch):
    out = tmp_path / "fhfa"
    monkeypatch.setattr(ingest_fhfa, "OUT", str(out))

    def write(n):
        obs = pd.DataFrame({"series_key": [f"S{i}" for i in range(n)], "obs_date": [dt.date(2020, 1, 1)] * n,
                            "value": [1.0] * n})
        return ingest_fhfa._write_cube("c", obs, obs[["series_key"]].drop_duplicates(), ["value"])
    write(3)
    before = _files(out)
    real = pq.write_table

    def half(tbl, where, **k):
        real(tbl, where, **k)
        with open(where, "r+b") as f:
            f.truncate(os.path.getsize(where) // 2)
        raise Cut()
    with monkeypatch.context() as mp:
        mp.setattr(ingest_fhfa.pq, "write_table", half)
        with pytest.raises(Cut):
            write(9)
    assert _files(out) == before
    write(5)
    assert pq.read_metadata(out / "c.parquet").num_rows == 5 and set(_files(out)) == set(before)


# ------------------------------------------------------------------------------------------------ noaa
@pytest.fixture
def noaa(tmp_path, monkeypatch):
    from updater.strategies.fetchers import noaa as F
    out = tmp_path / "noaa"
    out.mkdir()
    monkeypatch.setattr(F.J, "OUT", str(out))
    monkeypatch.setattr(F.tempfile, "gettempdir", lambda: str(tmp_path))
    monkeypatch.setattr(F.shutil, "disk_usage", lambda p: type("U", (), {"free": 10 ** 12}))
    body = {}

    class _R:
        headers = {}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def raise_for_status(self):
            pass

        def iter_content(self, chunk_size):
            yield body["tar"]

    class _S:
        def get(self, *a, **k):
            return _R()

    def run(first_year, rows=3, short=False, value="1.0"):
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as tf:
            for sid in ("AA000000001", "BB000000001"):
                text = "STATION,DATE,TMAX\n" + "".join(f"{sid},{first_year + i}-01,{value}\n" for i in range(rows))
                info = tarfile.TarInfo(sid + ".csv")
                info.size = len(text)
                tf.addfile(info, io.BytesIO(text.encode()))
        whole = buf.getvalue()                    # cut in the middle: the last bytes can be only the zeros after the data
        body["tar"] = whole[:len(whole) // 2] if short else whole
        tally = F.Tally()
        return F._stream_dataset("gsom", _S(), {}, tally)
    run.dir, run.F = out, F
    return run


def _rows(noaa):
    return {n: pq.read_metadata(noaa.dir / n).num_rows for n in sorted(os.listdir(noaa.dir)) if "series" not in n}


def test_noaa_puts_all_shards_in_place(noaa):
    noaa(1950)
    assert _rows(noaa) == {"gsom__AA.parquet": 3, "gsom__BB.parquet": 3} and len(os.listdir(noaa.dir)) == 4
    noaa(1950, rows=5)
    assert _rows(noaa) == {"gsom__AA.parquet": 5, "gsom__BB.parquet": 5} and len(os.listdir(noaa.dir)) == 4


@pytest.mark.parametrize("case", ["not the whole history", "archive ends early", "stopped", "no value"])
def test_noaa_a_refused_or_cut_archive_leaves_the_stored_shards(noaa, monkeypatch, case):
    """The refusal said "existing data kept", but the shards had been written over by then."""
    noaa(1950)
    before = _files(noaa.dir)
    monkeypatch.setattr(noaa.F.J.ShardWriter, "add_obs", _flush_each(noaa.F.J.ShardWriter.add_obs))
    if case == "not the whole history":
        with pytest.raises(noaa.F.DefinitiveError):
            noaa(2020)
    elif case == "archive ends early":
        with pytest.raises(noaa.F.TransientError):
            noaa(1950, rows=2000, short=True)
    elif case == "no value":
        noaa(1950, value="")
    else:
        def cut(*a):
            raise Cut()
        monkeypatch.setattr(noaa.F.J.ShardWriter, "close", cut)
        with pytest.raises(Cut):
            noaa(1950, rows=9)
    assert _files(noaa.dir) == before


@pytest.mark.parametrize("stored, archive, free, ok", [
    (10, 1, 13 + 20, True), (10, 1, 12.9 + 20, False), (0, 2, 6 + 20, True), (0, 2, 5.9 + 20, False), (0, 0, 19, False)])
def test_noaa_refuses_when_the_drive_has_no_room_for_both(noaa, monkeypatch, stored, archive, free, ok):
    gb = 1024 ** 3
    real = os.path.getsize
    (noaa.dir / "gsom__US.parquet").write_bytes(b"")
    (noaa.dir / "gsoy__US.parquet").write_bytes(b"")
    monkeypatch.setattr(noaa.F.os.path, "getsize", lambda p: {
        "gsom__US.parquet": stored * gb, "gsoy__US.parquet": 500 * gb}.get(os.path.basename(p)) or (
            0 if str(p).endswith("US.parquet") else real(p)))
    monkeypatch.setattr(noaa.F.shutil, "disk_usage", lambda p: type("U", (), {"free": int(free * gb)}))
    if ok:
        noaa.F._refuse_without_room("gsom", archive * gb)
    else:
        with pytest.raises(noaa.F.TransientError, match="no room"):
            noaa.F._refuse_without_room("gsom", archive * gb)


def test_noaa_a_full_drive_stops_before_the_download(noaa, monkeypatch):
    noaa(1950)
    before = _files(noaa.dir)
    monkeypatch.setattr(noaa.F.shutil, "disk_usage", lambda p: type("U", (), {"free": 10 ** 9}))
    monkeypatch.setattr(noaa.F.tarfile, "open", lambda *a, _f=tarfile.open, **k: _f(*a, **k) if "fileobj" in k else 1 / 0)
    with pytest.raises(noaa.F.TransientError, match="no room"):
        noaa(1950, rows=9)
    assert _files(noaa.dir) == before


def _flush_each(real):
    def add(self, prefix, *a):
        real(self, prefix, *a)
        self._flush(prefix)                    # so that the shard is really on the disk when the run ends
    return add
