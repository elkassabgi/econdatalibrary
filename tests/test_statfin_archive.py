"""StatFin tables that moved to StatFin_Passiivi: read once, compared with our rows, written only when they agree."""
import datetime as dt
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from updater.strategies.fetchers import _statfin_archive
from updater.strategies.fetchers import statfin as sf

OLD, NEW = "aaa/11a.px", "aaa/statfin_pas_11a.px"
DAYS = [dt.date(2024, 12, 31), dt.date(2025, 12, 31)]
META = {"variables": [{"code": "alue", "values": ["1", "2"]},
                      {"code": "timeperiod_y", "values": ["2024", "2025"], "time": True},
                      {"code": "contentscode", "values": ["m"]}]}


def _answer(values):
    """json-stat2 of the archive: alue x year x content."""
    ids = ["alue", "timeperiod_y", "contentscode"]
    codes = [["1", "2"], ["2024", "2025"], ["m"]]
    return {"class": "dataset", "id": ids, "size": [2, 2, 1], "value": values, "role": {"time": ["timeperiod_y"]},
            "dimension": {i: {"category": {"index": {c: n for n, c in enumerate(cs)}, "label": {c: c for c in cs}}}
                          for i, cs in zip(ids, codes)}}


def _key(alue, swapped=False):
    parts = [f"alue={alue}", "contentscode=m"]
    return "aaa:11a.px:" + ":".join(reversed(parts) if swapped else parts)


@pytest.fixture
def wired(monkeypatch, tmp_path):
    """One subject. Its table 11b is listed and live, 11a is not listed any more. Ours: 11a with the year 2024."""
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(sf.config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(sf, "RATE", 0)
    monkeypatch.setattr(sf, "_session", lambda: None)
    monkeypatch.setattr(sf, "MOVED", {OLD: NEW})
    monkeypatch.setattr(sf, "ACCEPTED", {})
    monkeypatch.setattr(sf, "_crawl_catalog", lambda sess: [{"path": "aaa/11b.px"}])
    monkeypatch.setattr(sf, "_query_table", lambda sess, path, since:
                        ([("aaa:11b.px:x=1", DAYS[1], 9.0)], "data") if path == "aaa/11b.px" else ([], "missing"))
    asked = []

    def meta(sess, path, base=None):
        asked.append((base, path))
        return META if (base, path) == (sf.ARCHIVE_BASE, NEW) else None

    def go(values, stored=((_key("1"), 1.0), (_key("2"), 2.0))):
        pq.write_table(pa.table({"series_key": [k for k, _v in stored],
                                 "obs_date": pa.array([DAYS[0]] * len(stored), pa.date32()),
                                 "value": [v for _k, v in stored]}), tmp_path / "aaa.parquet")
        monkeypatch.setattr(sf, "_get_meta", meta)
        monkeypatch.setattr(sf, "_post_data", lambda sess, path, body, base=None: (
            _answer(values) if (base, path) == (sf.ARCHIVE_BASE, NEW) else None))
        res = sf.update(None, None)
        t = pq.read_table(tmp_path / "aaa.parquet").to_pylist()
        return res, {(r["series_key"], r["obs_date"]): r["value"] for r in t if ":11a.px:" in r["series_key"]}
    go.asked, go.dir = asked, tmp_path
    return go


def test_an_equal_archive_file_adds_its_new_year_under_our_old_id(wired):
    res, rows = wired([1.0, 1.5, 2.0, 2.5])
    assert res.status == "ok", res.error
    assert rows == {(_key("1"), DAYS[0]): 1.0, (_key("1"), DAYS[1]): 1.5,
                    (_key("2"), DAYS[0]): 2.0, (_key("2"), DAYS[1]): 2.5}
    note = json.loads((wired.dir / sf.MOVED_FILE).read_text(encoding="utf-8"))[OLD]
    assert (note["common"], note["differ"], note["new"], note["from"]) == (2, 0, 2, NEW)


def test_it_is_read_once(wired):
    wired([1.0, 1.5, 2.0, 2.5])
    n = len(wired.asked)
    res = sf.update(None, None)
    assert n == 1 and len(wired.asked) == 1 and res.status == "ok"


def test_another_order_of_the_dimensions_is_written_under_our_key(wired):
    stored = ((_key("1", True), 1.0), (_key("2", True), 2.0))
    res, rows = wired([1.0, 1.5, 2.0, 2.5], stored)
    assert res.status == "ok" and {k for k, _d in rows} == {_key("1", True), _key("2", True)} and len(rows) == 4


def test_a_different_value_stops_the_write_and_is_named(wired):
    res, rows = wired([1.0, 1.5, 2.1, 2.5])
    assert res.status == "partial" and f"{OLD}: archive not written, 1 of 2 common values differ" in res.error
    assert len(rows) == 2 and rows[(_key("2"), DAYS[0])] == 2.0, "nothing of the file is written"
    assert not (wired.dir / sf.MOVED_FILE).exists(), "it is asked again"


def test_a_person_can_accept_the_values_of_the_archive(wired, monkeypatch):
    monkeypatch.setattr(sf, "ACCEPTED", {OLD: ("2026-12-23", "a person compared the revised year with the page")})
    res, rows = wired([1.0, 1.5, 2.1, 2.5])
    assert res.status == "ok" and rows[(_key("2"), DAYS[0])] == 2.1 and len(rows) == 4


@pytest.mark.parametrize("entry", [("2026-12-23", "ok"), ("23 Dec 2026", "x" * 60), ("2999-01-01", "x" * 60),
                                   ("2026-12-23",), "x", True, None])
def test_an_accepted_table_without_date_or_evidence_is_refused(entry):
    name = next(iter(_statfin_archive.MOVED))
    with pytest.raises(ValueError, match=name):
        _statfin_archive.check({name: entry})


def test_an_accepted_table_must_be_a_moved_one():
    good = ("2026-12-23", "a person compared the revised year with the page of the archive")
    _statfin_archive.check({next(iter(_statfin_archive.MOVED)): good})
    with pytest.raises(ValueError, match="not in MOVED"):
        _statfin_archive.check({"aaa/99z.px": good})


def test_a_series_that_is_not_ours_stops_the_write(wired):
    res, rows = wired([1.0, 1.5, 2.0, 2.5], ((_key("1"), 1.0),))
    assert res.status == "partial" and "1 series of the archive are not ours" in res.error and len(rows) == 1


def test_no_common_point_stops_the_write(wired):
    res, rows = wired([None, 1.5, None, 2.5])
    assert res.status == "partial" and "no point in common" in res.error and len(rows) == 2


def test_a_list_that_still_has_the_table_reads_the_archive_after_the_missing_answer(wired, monkeypatch):
    monkeypatch.setattr(sf, "_crawl_catalog", lambda sess: [{"path": "aaa/11b.px"}, {"path": OLD}])
    res, rows = wired([1.0, 1.5, 2.0, 2.5])
    assert res.status == "ok" and len(rows) == 4


def test_a_subject_without_any_listed_table_is_still_visited(wired, monkeypatch):
    monkeypatch.setattr(sf, "_crawl_catalog", lambda sess: [{"path": "bbb/11b.px"}])
    monkeypatch.setattr(sf, "_query_table", lambda *a: ([], "empty"))
    res, rows = wired([1.0, 1.5, 2.0, 2.5])
    assert res.status == "ok" and len(rows) == 4


def test_a_moved_table_that_we_never_held_is_not_read(wired):
    res, rows = wired([1.0, 1.5, 2.0, 2.5], (("aaa:11b.px:x=1", 1.0),))
    assert wired.asked == [] and res.status == "ok" and rows == {}


def test_an_archive_that_does_not_answer_is_named_and_asked_again(wired, monkeypatch):
    def _down(*a):
        raise sf.TransientError("pretend it timed out")
    with monkeypatch.context() as mp:
        mp.setattr(sf, "_read_moved", _down)
        res, rows = wired([1.0, 1.5, 2.0, 2.5])
    assert res.status == "partial" and f"{OLD}: archive file {NEW} did not come" in res.error and len(rows) == 2
    res, rows = wired([1.0, 1.5, 2.0, 2.5])
    assert res.status == "ok" and len(rows) == 4


@pytest.mark.parametrize("fault, says", [("no metadata", "no metadata at"), ("refused", "refused the query"),
                                         ("no rows", "refused the query")])
def test_an_archive_without_metadata_or_answer_is_named_and_asked_again(wired, monkeypatch, fault, says):
    """Marked as read, the table would never be asked again and its new year would be lost without a word."""
    real = sf._read_moved

    def _fault(*a):
        with monkeypatch.context() as mp:
            if fault == "no metadata":
                mp.setattr(sf, "_get_meta", lambda *a: None)
            else:
                mp.setattr(sf, "_post_data", lambda *a: None if fault == "refused" else sf._NO_DATA)
            return real(*a)
    with monkeypatch.context() as mp:
        mp.setattr(sf, "_read_moved", _fault)
        res, rows = wired([1.0, 1.5, 2.0, 2.5])
    assert res.status == "partial" and f"{OLD}: archive not written, " in res.error and says in res.error, res.error
    assert len(rows) == 2
    res, rows = wired([1.0, 1.5, 2.0, 2.5])
    assert res.status == "ok" and len(rows) == 4


def test_a_refused_merge_does_not_mark_the_file_as_read(wired, monkeypatch):
    def _refuse(*a, **k):
        raise sf.DefinitiveError("pretend the guard refused")
    monkeypatch.setattr(sf.merge, "merge_and_write", _refuse)
    with pytest.raises(sf.DefinitiveError):
        wired([1.0, 1.5, 2.0, 2.5])
    assert len(wired.asked) == 1 and not (wired.dir / sf.MOVED_FILE).exists()


def test_the_list_keeps_folder_and_number():
    from updater.strategies.fetchers import _statfin_archive as a
    assert len(a.MOVED) == len(set(a.MOVED.values())) == 68
    # The archive has the letter of 152j after the year. The title of that file begins with 152j (seen 2026-12-24).
    split = {"vtp/152j.px": "vtp/statfinpas_vtp_pxt_152_2025j.px"}
    assert split.items() <= a.MOVED.items()
    for old, new in a.MOVED.items():
        assert old.split("/")[0] == new.split("/")[0], (old, new)
        assert old in split or old.split("/")[1].removesuffix(".px") in new, (old, new)
