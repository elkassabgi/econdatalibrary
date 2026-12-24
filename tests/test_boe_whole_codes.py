"""boe: a correction of an old month never came (2026-12-24).

Each code was asked for the newest 120 days. In 251 codes 4,611 of 109,628 values were not the Bank's, back to 1982. Now each
code is asked in whole; if that does not come, the newest days are asked and the file stays owed. No network."""
import datetime as dt
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import config, merge  # noqa: E402
from updater.errors import TransientError  # noqa: E402
from updater.strategies.fetchers import boe  # noqa: E402

DAY = "%d/%b/%Y"


@pytest.fixture
def bank(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path))
    old, new = dt.date(1982, 6, 30), dt.date.today().replace(day=1)
    for pf, code in (("AAA", "AAAX"), ("BBB", "BBBX")):
        pq.write_table(pa.table({"series_key": [code] * 2, "obs_date": pa.array([old, new]), "value": [1.0, 2.0]}), tmp_path / f"{pf}.parquet")

    class Bank:
        obs = {"AAAX": {old: 1.5, new: 2.0}, "BBBX": {old: 1.0, new: 2.5}}
        asked, whole_dead, dead = [], set(), set()

        def csv(self, sess, codes, datefrom, dateto, tries=5):
            frm = dt.datetime.strptime(datefrom, DAY).date()
            whole = frm == boe.EPOCH
            self.asked += [(c, "whole" if whole else "newest") for c in codes]
            if self.dead & set(codes) or whole and self.whole_dead & set(codes):
                raise TransientError("pretend")
            days = sorted({d for c in codes for d in self.obs[c] if d >= frm})
            return "\n".join(["SERIES,DESCRIPTION"] + [f"{c},x" for c in codes] + ["", "DATE," + ",".join(codes)]
                             + [f"{d.strftime('%d %b %Y')}," + ",".join(str(self.obs[c].get(d, "")) for c in codes) for d in days])

        def values(self, pf):
            return {r["obs_date"]: r["value"] for r in pq.read_table(tmp_path / f"{pf}.parquet").to_pylist()}

        def run(self):
            self.asked = []
            merge.begin_change_report()
            return boe.update(None, None)
    b = Bank()
    b.old, b.new, b.dir = old, new, tmp_path
    monkeypatch.setattr(boe, "_fetch_csv", b.csv)
    monkeypatch.setattr(boe, "PREFIX_WAVE", 1)
    return b


def test_a_correction_of_an_old_month_arrives(bank):
    res = bank.run()
    assert res.status in ("ok", "no_change"), res.error
    assert sorted(bank.asked) == [("AAAX", "whole"), ("BBBX", "whole")]
    assert bank.values("AAA") == {bank.old: 1.5, bank.new: 2.0}
    assert res.status == "ok" and "+" not in res.error and set(res.changed_keys) == {"AAAX", "BBBX"}, res
    res = bank.run()
    assert len(bank.asked) == 2, "a clean pass closes the cycle: the next pass asks all again"
    assert res.status == "no_change" and res.changed_keys == {}, res
    bank.obs["BBBX"][dt.date(1990, 1, 31)] = 3.0
    res = bank.run()
    assert res.status == "ok" and "+1 new rows" in res.error and set(res.changed_keys) == {"BBBX"}, res


def test_a_whole_that_does_not_come_gives_the_newest_days_and_stays_owed(bank):
    bank.whole_dead = {"AAAX"}
    bank.obs["AAAX"][bank.new] = 7.0
    res = bank.run()
    assert res.status == "partial" and "AAA.parquet: only the newest days" in res.error, res.error
    assert bank.values("AAA") == {bank.old: 1.0, bank.new: 7.0} and bank.values("BBB")[bank.new] == 2.5
    bank.whole_dead = set()
    assert bank.run().status != "partial" and bank.asked == [("AAAX", "whole")]
    assert bank.values("AAA")[bank.old] == 1.5


def test_a_date_that_we_cannot_read_is_a_fault_of_the_pass(bank, monkeypatch):
    csv = bank.csv
    monkeypatch.setattr(boe, "_fetch_csv", lambda sess, codes, *a, **k: csv(sess, codes, *a, **k)
                        + (chr(10) + "30 Sept 1997,4.5" if codes == ["AAAX"] else ""))
    res = bank.run()
    assert res.status == "partial" and "AAA.parquet: 1 date(s) that we cannot read, e.g. 30 Sept 1997" in res.error, res.error
    assert bank.values("AAA")[bank.old] == 1.5


def test_nothing_came_for_a_file(bank):
    bank.dead = {"BBBX"}
    res = bank.run()
    assert res.status == "partial" and "BBB.parquet" in res.error and bank.values("BBB") == {bank.old: 1.0, bank.new: 2.0}
    assert res.obs == 4


def test_a_pass_that_the_budget_stopped_goes_on_with_the_rest(bank, monkeypatch):
    class Short:
        def __init__(self, minutes=None):
            self.n = 0

        def spent(self):
            self.n += 1
            return self.n > 1

        def elapsed_min(self):
            return 1.0
    with monkeypatch.context() as mp:
        mp.setattr(boe, "Deadline", Short)
        res = bank.run()
    first = bank.asked
    assert res.status == "partial" and "1 deferred by budget" in res.error and len(first) == 1 and res.obs == 4, res.error
    res = bank.run()
    assert res.status != "partial" and res.obs == 4 and len(bank.asked) == 1 and bank.asked != first, res
    assert json.loads((bank.dir / "_cycle.json").read_text())["visited"] == []


def test_a_refused_merge_leaves_the_file_owed(bank, monkeypatch):
    def refuse(*a, **k):
        raise RuntimeError("pretend")
    with monkeypatch.context() as mp, pytest.raises(RuntimeError):
        mp.setattr(boe.merge, "merge_and_write", refuse)
        bank.run()
    bank.run()
    assert len(bank.asked) == 2
