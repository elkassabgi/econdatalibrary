"""ilostat: a table that ILO changes without moving last.update is fetched again (measured 2026-12-24).

LAC_XEES_CUR_NB_A kept one last.update stamp and had 1,634, then 1,014, then 924 rows. The gate looked at the stamp
only, so our copy kept rows that ILO no longer gives. The version of an indicator is now the stamp and n.records.
Hermetic: the ILO downloader is faked; a tmp store under the LOCAL backend."""
from __future__ import annotations

import json
import os
import sqlite3
import sys

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from updater.strategies.fetchers import ilostat as I  # noqa: E402


class _Ilo:
    """toc: {id: [last.update, n.records]}; `drops`: rows that our parser leaves out."""

    def __init__(self, tmp_path, monkeypatch):
        self.tmp, self.toc, self.down, self.drops, self.budget = tmp_path, {}, [], 0, 99
        rig = self
        monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
        monkeypatch.setattr(I.config, "source_dir", lambda s: str(tmp_path))
        monkeypatch.setattr(I.config, "STATE_DB", str(tmp_path / "state.db"))
        monkeypatch.setattr(I.ig, "download_toc", lambda: None)
        monkeypatch.setattr(I.ig, "read_toc", lambda: [
            {"id": k, "last.update": u, "n.records": n} for k, (u, n) in self.toc.items()])

        class Budget:
            def __init__(self, minutes):
                self.left = rig.budget

            def spent(self):
                self.left -= 1
                return self.left < 0
        monkeypatch.setattr(I, "Deadline", Budget)

        def process_one(ds):
            iid, n = ds["id"], int(ds["n.records"] or 1) - self.drops
            self.down.append(iid)
            self.write(iid, n)
            return iid, n, 1, n, "ok", "2025-01-01", "2025-01-01", 10, 0.1
        monkeypatch.setattr(I.ig, "process_one", process_one)

    def write(self, iid, n):
        pq.write_table(pa.table({"series_key": [f"{iid}|{i}" for i in range(n)],
                                 "obs_date": pa.array(["2025-01-01"] * n).cast(pa.date32()),
                                 "value": [1.0] * n}), str(self.tmp / f"{iid}.parquet"))

    def sidecar(self, new=None):
        p = self.tmp / I.SIDECAR
        if new is not None:
            p.write_text(json.dumps(new), encoding="utf-8")
        return json.loads(p.read_text(encoding="utf-8"))

    def run(self):
        """One pass whose CSV step is recorded: (status, downloaded ids, changed ids)."""
        self.down = []
        res = I.update(None, None)
        con = sqlite3.connect(I.config.STATE_DB)
        con.execute("CREATE TABLE IF NOT EXISTS build_receipt(source_id TEXT, unit_id TEXT, receipt TEXT)")
        con.execute("DELETE FROM build_receipt")
        con.execute("INSERT INTO build_receipt VALUES('ilostat', '_all', ?)", (res.build_receipt,))
        con.commit()
        con.close()
        return res.status, self.down, sorted(res.changed_keys)


@pytest.fixture
def ilo(tmp_path, monkeypatch):
    return _Ilo(tmp_path, monkeypatch)


@pytest.mark.parametrize("now", [3, 9])
def test_another_count_at_the_same_stamp_is_fetched_again(ilo, now):
    ilo.toc = {"A": ["s1", "5"], "B": ["s1", "5"]}
    assert ilo.run()[1] == ["A", "B"]
    before = I.current_vintage(None)
    ilo.toc["A"][1] = str(now)
    assert I.current_vintage(None) != before, "the probe must see it, or no pass starts"
    assert ilo.run() == ("ok", ["A"], ["A"])
    assert pq.read_metadata(str(ilo.tmp / "A.parquet")).num_rows == now
    assert ilo.run()[1:] == ([], [])
    assert ilo.sidecar() == {"A": f"s1 n={now}", "B": "s1 n=5"}


def test_another_stamp_at_the_same_count_is_still_fetched_again(ilo):
    ilo.toc = {"A": ["s1", "5"]}
    ilo.run()
    ilo.toc["A"][0] = "s2"
    assert ilo.run()[1] == ["A"] and ilo.run()[1] == []


def test_a_table_of_which_the_parser_drops_a_row_is_asked_for_one_more_time_only(ilo, capsys):
    ilo.toc, ilo.drops = {"A": ["s1", "5"]}, 1
    assert ilo.run()[1] == ["A"] and I._ask_again(str(ilo.tmp)), "the probe must not skip the second question"
    assert "['A 4/5']" in capsys.readouterr().out
    assert ilo.run()[1] == ["A"] and not I._ask_again(str(ilo.tmp))
    assert ilo.run()[1] == [] and ilo.sidecar() == {"A": "s1 n=5"} and I.current_vintage(None)
    ilo.toc["A"][1] = "6"
    assert [ilo.run()[1] for _ in range(3)] == [["A"], ["A"], []], "a new count starts it again, once"


def test_a_new_list_beside_an_old_file_is_repaired_by_the_second_question(ilo):
    ilo.toc, ilo.drops = {"A": ["s1", "5"]}, 2                      # ILO still serves the file with 3 rows
    ilo.run()
    ilo.drops = 0
    assert ilo.run() == ("ok", ["A"], ["A"])
    assert pq.read_metadata(str(ilo.tmp / "A.parquet")).num_rows == 5
    assert ilo.run()[1] == [] and ilo.sidecar() == {"A": "s1 n=5"}


def test_an_indicator_that_left_the_list_does_not_keep_the_probe_open(ilo):
    ilo.toc, ilo.drops = {"A": ["s1", "5"], "B": ["s1", "3"]}, 1
    ilo.run()
    del ilo.toc["A"]
    ilo.run()
    assert ilo.sidecar()["A"] == "s1 n=5"
    ilo.run()
    assert I.current_vintage(None)


def test_a_table_that_falls_to_no_rows_is_named_and_keeps_its_file(ilo, monkeypatch, capsys):
    ilo.toc = {"A": ["s1", "5"], "B": ["s1", "5"]}
    ilo.run()
    ilo.toc["A"] = ["s1", "0"]
    monkeypatch.setattr(I.ig, "process_one", lambda ds: (ds["id"], 0, 0, 0, "empty", None, None, 0, 0))
    ilo.run()
    assert "1 indicator(s) have 0 rows in ILO's list and a file in our store, which stays: ['A']" in capsys.readouterr().out
    assert pq.read_metadata(str(ilo.tmp / "A.parquet")).num_rows == 5


def test_an_old_entry_is_compared_with_our_rows_once(ilo, capsys):
    ilo.toc = {"EQUAL": ["s1", "5"], "MORE_HERE": ["s1", "5"], "GONE": ["s1", "5"], "MOVED": ["s2", "5"]}
    for iid, n in (("EQUAL", 5), ("MORE_HERE", 7), ("MOVED", 5)):
        ilo.write(iid, n)
    ilo.sidecar({k: "s1" for k in ilo.toc})
    assert sorted(ilo.run()[1]) == ["GONE", "MORE_HERE", "MOVED"]
    assert "1 indicator(s) had a stamp without a row count" in capsys.readouterr().out
    assert ilo.run()[1] == []
    assert ilo.sidecar() == {"EQUAL": "s1 n=5", "MORE_HERE": "s1 n=5", "GONE": "s1 n=5", "MOVED": "s2 n=5"}
    assert "without a row count" not in capsys.readouterr().out, "once"


def test_old_entries_that_the_budget_does_not_reach_wait_and_are_named(ilo):
    ilo.toc = {k: ["s1", "5"] for k in "ABC"}
    for k in "ABC":
        ilo.write(k, 5)
    ilo.sidecar({k: "s1" for k in "ABC"})
    ilo.budget = 2
    assert ilo.run()[:2] == ("partial", [])
    assert sorted(ilo.sidecar().values()) == ["s1", "s1 n=5", "s1 n=5"]
    ilo.run()
    assert set(ilo.sidecar().values()) == {"s1 n=5"} and ilo.down == []


def test_an_old_pending_entry_keeps_its_report_and_gets_the_count(ilo):
    ilo.toc = {"A": ["s1", "5"]}
    ilo.write("A", 5)
    (ilo.tmp / "_csv_pending.json").write_text(json.dumps({"receipt": None, "datasets": {"A": ["s1", "2025-01-01"]}}),
                                               encoding="utf-8")
    assert ilo.run()[1:] == ([], ["A"]), "its CSVs are still owed"
    ilo.run()
    assert ilo.sidecar() == {"A": "s1 n=5"}


@pytest.mark.parametrize("ds, want", [
    ({"last.update": "s", "n.records": "924"}, "s n=924"), ({"last.update": "s", "n.records": 924.0}, "s n=924"),
    ({"last.update": "s", "n.records": "0"}, "s n=0"), ({"last.update": "s", "n.records": ""}, "s"),
    ({"last.update": "s", "n.records": None}, "s"), ({"last.update": "s"}, "s"),
    ({"last.update": "", "n.records": "5"}, ""), ({"n.records": "5"}, "")])
def test_the_version_text(ds, want):
    assert I._version(ds) == want
