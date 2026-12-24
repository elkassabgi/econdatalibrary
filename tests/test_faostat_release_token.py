"""FAO units: look for a release every week, download only on a release, and never hide one (2026-12-23).

WHY. The fao_* units were looked at once a year, because each due pass downloads the whole file. FAO releases on dates
that move, so its Forestry release of 2026-12-21 would have waited until June 2027. _faostat.run now stores the release
token of the index entry it fetched, for the release check (tests/test_release_check.py has the general rules). A
stored token hides the unit from that check until FAO's index moves (R1960), so each reason not to store it has a test
here that fails without the guard (R1283).
"""
import io
import zipfile

import pyarrow.parquet as pq
import pytest

from updater import registry
from updater.errors import TransientError
from updater.strategies import base
from updater.strategies.fetchers import _faostat
from updater.strategies.overwrite_if_changed import OverwriteIfChanged

SID = "fao_qcl"
FAO_UNITS = sorted(e["source_id"] for e in registry.load()["sources"] if e["source_id"].startswith("fao_"))
LONG_AGO = "2026-07-29T08:35:51+00:00"
# not admitted in this change: these two wait for a review of their own
HELD = {"fao_et", "fao_pp"}


def _zip(rows):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("QCL_E_All_Data_(Normalized).csv",
                   "Area Code,Item Code,Year Code,Value\n" + "".join(f"{a},{i},{y},{v}\n" for a, i, y, v in rows))
    return buf.getvalue()


class Fao:
    """A stand-in publisher: one index entry and one file. `gets` counts the file downloads."""

    def __init__(self, rows, date="2026-12-21T00:00:00"):
        self.gets = 0
        self.release(rows, date)

    def release(self, rows, date):
        self.body, self.date = _zip(rows), date
        self.size = f"{-(-len(self.body) // 1024)}KB"

    def entry(self, code):
        return {"DatasetCode": code, "DateUpdate": self.date, "FileSize": self.size, "FileLocation": "stub"}

    def get(self, url, timeout=900):
        self.gets += 1
        return self.body


ROWS = [(4, 15, 2023, 7.0), (4, 15, 2024, 8.0), (5, 15, 2024, 9.0)]


@pytest.fixture
def fao(monkeypatch, tmp_path):
    f = Fao(ROWS)
    monkeypatch.setattr(_faostat.config, "source_dir", lambda s: str(tmp_path / s))
    monkeypatch.setattr(_faostat, "load", lambda s: {"code": "QCL", "key_columns": ["Area Code", "Item Code"],
                                                     "key_prefix": "FAO_QCL"})
    monkeypatch.setattr(_faostat, "_catalog_ids", lambda s: {"FAO_QCL:4.15", "FAO_QCL:5.15"})
    monkeypatch.setattr(_faostat, "_index", lambda: {"Datasets": {"Dataset": [f.entry("QCL")]}})
    monkeypatch.setattr(_faostat, "PROBE_INDEX_MAX_AGE_S", -1)          # each probe reads the index again
    monkeypatch.setattr(_faostat, "_PROBE_INDEX", {"at": None, "index": None})
    monkeypatch.setattr(_faostat, "_get", f.get)
    f.path = tmp_path / SID / f"{SID}.parquet"
    return f


def _values(f):
    t = pq.read_table(f.path).to_pydict()
    return {(k, d.year): v for k, d, v in zip(t["series_key"], t["obs_date"], t["value"])}


def test_a_clean_pass_stores_the_release_it_fetched(fao):
    r = _faostat.run(SID)
    assert r.status == "ok"
    assert _faostat.vintage(SID) == f"QCL:2026-12-21T00:00:00:{fao.size}"
    assert r.new_vintage == base.stamped(_faostat.vintage(SID))
    assert set(r.changed_keys) == {"FAO_QCL:4.15", "FAO_QCL:5.15"}


def _look(fao, vintage):
    unit = next(u for u in registry.all_units() if u.source_id == SID)
    us = {"status": "ok", "upstream_vintage": vintage, "last_success_utc": LONG_AGO, "last_attempt_utc": LONG_AGO}
    return OverwriteIfChanged().release_check(unit, us)[0]


def test_the_check_downloads_only_when_fao_releases(fao):
    held = _faostat.run(SID).new_vintage
    assert _look(fao, held) == "same"
    assert _look(fao, base.DATE_TAIL) == "moved"         # the state every FAO unit holds today
    fao.date = "2026-12-28T00:00:00"                     # a release of the same size on a new date
    assert _look(fao, held) == "moved"
    assert fao.gets == 1, "a check must not download the file"


def test_a_pass_with_no_new_row_still_stores_the_token(fao):
    _faostat.run(SID)
    r = _faostat.run(SID)
    assert r.status == "no_change" and r.changed_keys == {}
    assert r.new_vintage == base.stamped(_faostat.vintage(SID))


def test_a_release_that_only_revises_values_names_the_changed_series(fao):
    _faostat.run(SID)
    fao.release([(4, 15, 2023, 7.0), (4, 15, 2024, 8.5), (5, 15, 2024, 9.0)], "2026-12-28T00:00:00")
    r = _faostat.run(SID)
    assert r.status == "ok"                     # `no_change` would derive no CSV and serve the old 8.0
    assert set(r.changed_keys) == {"FAO_QCL:4.15"}
    assert _values(fao)[("FAO_QCL:4.15", 2024)] == 8.5


def test_a_file_that_is_not_the_listed_size_is_not_sealed(fao, capsys):
    fao.size = "18259KB"                        # the index moved first; the old file is still served
    r = _faostat.run(SID)
    # NO_STAMP, not the placeholder: the strategy would fill the placeholder with the pre-run probe, which IS the
    # token of the file we did not get
    assert r.status == "ok" and r.new_vintage == base.NO_STAMP
    assert "no release token stored" in capsys.readouterr().out


@pytest.mark.parametrize("n_bytes, listed", [(18_696_646, "18259KB"), (58_182_659, "56820KB"), (746_560, "730KB"),
                                             (1024, "1KB"), (1025, "2KB")])
def test_the_size_rule_is_faos(n_bytes, listed):
    assert _faostat._is_the_listed_file({"FileSize": listed}, n_bytes)
    assert not _faostat._is_the_listed_file({"FileSize": listed}, n_bytes + 1024)
    assert not _faostat._is_the_listed_file({}, n_bytes)


def test_a_release_during_the_pull_reads_as_changed_later(fao, monkeypatch):
    first = f"QCL:{fao.date}:{fao.size}"

    def get(url, timeout=900):
        body = fao.body
        fao.date = "2026-12-28T00:00:00"        # FAO releases while we download
        return body
    monkeypatch.setattr(_faostat, "_get", get)
    r = _faostat.run(SID)
    assert base.stamp_token(r.new_vintage) == first != _faostat.vintage(SID)


@pytest.mark.parametrize("field", ["DateUpdate", "FileSize"])
def test_an_index_entry_with_a_blank_field_is_no_token(fao, monkeypatch, field):
    monkeypatch.setattr(_faostat, "_index", lambda: {"Datasets": {"Dataset": [{**fao.entry("QCL"), field: None}]}})
    assert _faostat.vintage(SID) is None        # None = "cannot tell"
    assert _look(fao, base.DATE_TAIL) == "unknown"
    assert _faostat.run(SID).new_vintage == base.DATE_TAIL


def test_a_failed_download_stores_nothing(fao, monkeypatch):
    def get(url, timeout=900):
        raise OSError("reset")
    monkeypatch.setattr(_faostat, "_get", get)
    with pytest.raises(TransientError):
        _faostat.run(SID)


def test_above_the_cap_the_pass_merges_without_the_report(fao, monkeypatch):
    monkeypatch.setattr(_faostat, "CHANGED_KEYS_CAP", 2)
    r = _faostat.run(SID)
    assert r.status == "ok" and r.changed_keys is None and len(r.series_cursors) == 2


def test_one_index_read_serves_the_probes_of_a_pass_but_never_the_fetch(fao, monkeypatch):
    reads = []
    entry = fao.entry
    monkeypatch.setattr(_faostat, "_index", lambda: reads.append(1) or {"Datasets": {"Dataset": [entry("QCL")]}})
    monkeypatch.setattr(_faostat, "PROBE_INDEX_MAX_AGE_S", 900)
    for _ in range(5):
        _faostat.vintage(SID)
    assert len(reads) == 1
    fao.date = "2026-12-28T00:00:00"
    r = _faostat.run(SID)                       # the fetch reads the index itself: it stores what it fetched
    assert len(reads) == 2 and "2026-12-28" in r.new_vintage


def test_every_fao_unit_but_the_held_ones_is_checked_and_all_stay_annual_for_the_reader():
    from updater.strategies.fetchers import get
    reg = {e["source_id"]: e for e in registry.load()["sources"]}
    assert len(FAO_UNITS) == 19 and HELD <= set(FAO_UNITS)
    for s in FAO_UNITS:
        assert base.checks_releases(get(s)) == (s not in HELD), s
        assert reg[s]["cadence"] == "annual", s
