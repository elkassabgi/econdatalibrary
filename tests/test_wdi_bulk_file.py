"""worldbank_wdi: a correction of an old year never came (2026-12-24).

The pass asked the newest years only. In 3 indicators 11,762 of 42,401 stored values were not the World Bank's, back to 1960.
Now the one file of the whole database is merged when its date moves. No network."""
import datetime as dt
import json
import os
import sys
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import config, merge  # noqa: E402
from updater.errors import DefinitiveError  # noqa: E402
from updater.strategies.base import Result  # noqa: E402
from updater.strategies.fetchers import _whole, worldbank_wdi as m  # noqa: E402

HEAD = '"Country Name","Country Code","Indicator Name","Indicator Code","1960","2024"'
GOOD = '"US","USA","a","A.B","9","9"'


@pytest.fixture
def bank(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(m.time, "sleep", lambda *_a: None)
    path = tmp_path / "worldbank_wdi.parquet"
    pq.write_table(pa.table({"series_key": ["WDI:A.B:USA", "WDI:A.B:USA", "WDI:GONE:USA"],
                             "obs_date": pa.array([dt.date(1960, 12, 31), dt.date(2024, 12, 31), dt.date(1960, 12, 31)]),
                             "value": [1.0, 2.0, 3.0]}), path)

    monkeypatch.setattr(m.tempfile, "tempdir", str(tmp_path / "work"))
    (tmp_path / "work").mkdir()

    class Answer:
        def __init__(self, b):
            self.b, self.status_code = b, b.codes.pop(0) if b.codes else 200
            self.headers = {"Last-Modified": b.mark, "Content-Length": str(len(b.body) + b.cut)}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def iter_content(self, n):
            self.b.read += 1
            yield self.b.body

    class Bank:
        mark, cut, read, api, codes = "Fri, 18 Dec 2026 12:20:43 GMT", 0, 0, 0, []
        release = "WDI:2026-12-16"                          # what the API says, as on 24 December 2026

        def lines(self, *lines, member=m.BULK_MEMBER, head=HEAD):
            p = tmp_path / "make.zip"
            with zipfile.ZipFile(p, "w") as z:
                z.writestr(member, "\ufeff" + "\n".join((head, *lines)) + "\n")
            self.body = p.read_bytes()
            p.unlink()

        def values(self):
            return {(r["series_key"], r["obs_date"].year): r["value"] for r in pq.read_table(path).to_pylist()}

        def run(self):
            self.read = self.api = 0
            merge.begin_change_report()
            return m.update(None, None)
    b = Bank()
    monkeypatch.setattr(m, "current_vintage", lambda _unit: b.release)
    b.record = tmp_path / _whole.FILE
    b.dir = tmp_path
    b.lines('"United States, the","USA","a","A.B","1.5","2"', '"France","FRA","a","A.B","","4"', '"France","FRA","e","EMPTY","",""',
            '"France","FRA","c","A.C","6",""')
    monkeypatch.setattr(m.requests, "get", lambda *a, **k: Answer(b))

    def api(out_dir, p, since):
        b.api += 1
        return Result(status="ok", obs=3, error="+1 new rows")
    monkeypatch.setattr(m, "_from_api", api)
    return b


def test_a_correction_of_1960_arrives_and_its_csv_is_named(bank):
    res = bank.run()
    assert res.status == "ok" and bank.api == 0 and res.changed_keys == {"A.B": "2024-12-31", "A.C": "1960-12-31"}, res
    assert bank.values() == {("WDI:A.B:USA", 1960): 1.5, ("WDI:A.B:USA", 2024): 2.0, ("WDI:A.B:FRA", 2024): 4.0,
                             ("WDI:A.C:FRA", 1960): 6.0, ("WDI:GONE:USA", 1960): 3.0}, "no row leaves"
    assert "list note: 1 held" in res.error and not list((bank.dir / "work").iterdir())


def test_a_value_with_fewer_digits_is_no_change(bank):
    bank.lines('"US","USA","a","A.B","1.0000000000001","2.00001"', '"US","USA","a","GONE","3",""', '"US","USA","z","ZERO","0",""')
    res = bank.run()
    assert bank.values()[("WDI:A.B:USA", 1960)] == 1.0 and bank.values()[("WDI:A.B:USA", 2024)] == 2.00001
    assert merge.change_report()["revised_rows"] == 1 and res.changed_keys == {"A.B": "2024-12-31", "ZERO": "1960-12-31"}, res


def _pass(bank, monkeypatch):
    """What the strategy stores: the probe is read before the pass, and base fills it in."""
    from updater.strategies import base
    s = type("S", (base.Strategy,), {"detect_change": lambda *a: None, "run": lambda *a: None})()
    s._cur = bank.release
    return s._carry_probe(bank.run(), m).new_vintage


def test_a_release_whose_file_has_not_come_yet_is_not_stored(bank, monkeypatch):
    from updater.strategies import base
    bank.lines('"US","USA","a","A.B","1.75","2"', '"France","FRA","a","A.B","","4"', '"US","USA","g","GONE","3",""', '"France","FRA","c","A.C","6",""')
    assert base.stamp_token(_pass(bank, monkeypatch)) == "WDI:2026-12-16" and bank.read == 1        # the file has the release
    bank.release = "WDI:2027-02-10"                                       # the API moves first
    assert _pass(bank, monkeypatch) == base.NO_STAMP and bank.read == 0
    assert _pass(bank, monkeypatch) == base.NO_STAMP and bank.read == 0
    bank.mark = "Fri, 12 Feb 2027 12:00:00 GMT"                           # then the file
    assert base.stamp_token(_pass(bank, monkeypatch)) == "WDI:2027-02-10" and bank.read == 1
    assert base.stamp_token(_pass(bank, monkeypatch)) == "WDI:2027-02-10" and bank.read == 0


def test_a_new_file_older_than_the_release_and_an_unknown_date_are_not_stored(bank, monkeypatch):
    from updater.strategies import base
    bank.lines('"US","USA","a","A.B","1.75","2"', '"France","FRA","a","A.B","","4"', '"US","USA","g","GONE","3",""', '"France","FRA","c","A.C","6",""')
    bank.release = "WDI:2026-12-19"
    assert _pass(bank, monkeypatch) == base.NO_STAMP and bank.read == 1
    bank.release = None
    assert _pass(bank, monkeypatch) == base.NO_STAMP
    bank.release, bank.mark = "WDI:2026-12-16", "no date"
    assert _pass(bank, monkeypatch) == base.NO_STAMP


def test_a_server_fault_is_tried_again_and_a_refusal_is_not(bank):
    bank.codes = [503, 502]
    assert bank.run().status == "ok" and bank.api == 0
    bank.codes, bank.mark = [403], "Fri, 25 Dec 2026"
    assert "HTTP 403" in bank.run().error and bank.api == 1


def test_the_same_date_is_not_read_again_and_a_new_date_is(bank):
    bank.run()
    res = bank.run()
    assert res.status == "no_change" and bank.read == 0 and res.obs == 5 and "list note: 1 held" in res.error, res
    bank.mark = "Fri, 25 Dec 2026"
    bank.lines('"US","USA","a","A.B","1.75","2"', '"France","FRA","a","A.B","","4"', '"US","USA","g","GONE","3",""',
               '"France","FRA","c","A.C","6",""')
    res = bank.run()
    assert bank.read == 1 and res.status == "ok" and set(res.changed_keys) == {"A.B"}, "a revision without a new row"
    assert bank.values()[("WDI:A.B:USA", 1960)] == 1.75


@pytest.mark.parametrize("fault", ["cut", "member", "few", "cell", "short", "no years", "record"])
def test_a_bad_file_merges_nothing_and_the_newest_years_are_asked(bank, fault):
    before = bank.values()
    if fault == "cut":
        bank.cut = 10
    elif fault == "member":
        bank.lines(GOOD, GOOD, member="other.csv")
    elif fault == "few":
        bank.lines(GOOD)
    elif fault == "cell":
        bank.lines(GOOD, '"US","USA","a","A.C","x","9"')
    elif fault == "short":
        bank.lines(GOOD, '"US","USA","a","A.C","9"')
    elif fault == "no years":
        bank.lines("USA,A.B,9", head="Country Code,Indicator Code,x")
    else:
        bank.record.write_text("{ damaged")
    res = bank.run()
    assert res.status == "partial" and "not merged" in res.error and bank.api == 1, res
    assert bank.values() == before
    assert fault == "record" or not bank.record.exists(), "the file stays owed"


def test_a_refused_merge_leaves_the_file_owed(bank, monkeypatch):
    def refuse(*a, **k):
        raise DefinitiveError("pretend")
    with monkeypatch.context() as mp, pytest.raises(DefinitiveError):
        mp.setattr(m.merge, "merge_and_write_bounded", refuse)
        bank.run()
    assert not bank.record.exists()
    bank.run()
    assert json.loads(bank.record.read_text())[m.BULK]["mark"] == bank.mark
