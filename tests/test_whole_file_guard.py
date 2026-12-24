"""The guard for files that are written whole (updater/whole_file_guard.py), and its use by ilostat (2026-12-24).

The usda cases are in test_usda_atomic_reingest.py, the insee_melodi case in test_insee_melodi_supersede.py. Hermetic:
ILO's server is a function that returns bytes; the store is a temporary folder under the LOCAL backend.
"""
from __future__ import annotations

import datetime as dt
import io
import os
import sqlite3
import sys

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from jobs import ingest_ilostat as ig  # noqa: E402
from updater import whole_file_guard as G  # noqa: E402
from updater.strategies.fetchers import ilostat as I  # noqa: E402

YEARS = [str(y) for y in range(2000, 2030)]


def payload(values, years=None, column="obs_value"):
    n = len(values)
    years = (years or YEARS)[:n]
    t = {"ref_area": ["USA"] * n, "source": ["S"] * n, "sex": ["T"] * n, "classif1": ["C"] * n, "time": years,
         column: pa.array(values, pa.float64()), "indicator": ["EMP"] * n}
    b = io.BytesIO()
    pq.write_table(pa.table(t), b)
    return b.getvalue()


class Resp:
    status_code = 200

    def __init__(self, body, headers=None):
        self.content, self.headers = body, {"Content-Length": str(len(body))} if headers is None else headers


class World:
    def __init__(self, tmp_path, monkeypatch):
        self.dir, self.body, self.toc, self.asked = tmp_path / "ilostat", {}, [], []
        self.dir.mkdir()
        monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
        monkeypatch.setattr(I.config, "source_dir", lambda s: str(self.dir))
        monkeypatch.setattr(I.config, "STATE_DB", str(tmp_path / "state.db"))
        monkeypatch.setattr(ig, "OUT", str(self.dir))
        monkeypatch.setattr(ig, "RAW", str(tmp_path))
        monkeypatch.setattr(ig, "MANIFEST", str(tmp_path / "_manifest.csv"))
        monkeypatch.setattr(ig, "download_toc", lambda: None)
        monkeypatch.setattr(ig, "read_toc", lambda: self.toc)
        monkeypatch.setattr(ig.time, "sleep", lambda s: None)
        monkeypatch.setattr(ig.requests, "get", self.get)

    def get(self, url, headers=None, timeout=None):
        iid = url.split("id=")[1].split("&")[0]
        self.asked.append(iid)
        b = self.body[iid]
        return b if isinstance(b, Resp) else Resp(b)

    def publish(self, iid, body, stamp, records):
        """ILO publishes a new version."""
        self.body[iid] = body
        self.toc = [r for r in self.toc if r["id"] != iid] + [
            {"id": iid, "indicator": "EMP", "last.update": stamp, "n.records": str(records)}]

    def run(self, csvs=True):
        """One pass. csvs=True: its CSV step ended too, and state.db holds the receipt (_csv_pending.py)."""
        r = I.update(None, None)
        if csvs and r.build_receipt:
            con = sqlite3.connect(I.config.STATE_DB)
            con.execute("CREATE TABLE IF NOT EXISTS build_receipt (source_id, unit_id, receipt)")
            con.execute("DELETE FROM build_receipt")
            con.execute("INSERT INTO build_receipt VALUES ('ilostat', '_all', ?)", (r.build_receipt,))
            con.commit()
            con.close()
        return r

    def values(self, iid):
        return pq.read_table(str(self.dir / f"{iid}.parquet")).column("value").to_pylist()


@pytest.fixture
def w(tmp_path, monkeypatch):
    x = World(tmp_path, monkeypatch)
    x.publish("A_A", payload([float(i + 1) for i in range(30)]), "v1", 30)
    r = x.run()
    assert r.status == "ok" and "VALUES REFUSED" not in (r.error or ""), r
    return x


GOOD = [float(i + 1) for i in range(30)]


# ------------------------------------------------------------------------------------ refused from the first day
@pytest.mark.parametrize("body,records,why", [
    (payload(GOOD, column="something_else"), 30, "no column obs_value"),
    (payload([None] * 30), 30, "30 rows and not one number"),
    (payload([float("nan")] * 30), 30, "30 rows and not one number"),
    (payload([]), 30, "no rows, the old one has 30"),
    (payload([]), 0, "no rows, the old one has 30"),
    (payload(GOOD[:10]), 30, "10 rows came, ILO's list states 30 and the old file has 30"),
    (Resp(payload(GOOD), {"Content-Length": "999999"}), 30, "of 999,999 stated bytes"),
])
def test_a_file_that_is_not_usable_never_replaces_a_good_one(w, body, records, why):
    w.publish("A_A", body, "v2", records)
    r = w.run()
    assert w.values("A_A") == GOOD, "the old file stays"
    assert r.status == "partial" and "VALUES REFUSED" in r.error and why in r.error, r.error
    assert not r.changed_keys, "nothing was published, no CSV is derived"
    assert I._load(str(w.dir))["A_A"] == "v1 n=30", "never stamped as done"
    assert [f for f in os.listdir(w.dir) if f.endswith((".tmp", ".src"))] == []
    n = len(w.asked)
    w.publish("A_A", payload([v + 1 for v in GOOD]), "v2", 30)
    r = w.run()
    assert len(w.asked) == n + 1 and r.status == "ok" and w.values("A_A")[0] == 2.0, "asked again, and healed"


def test_the_first_file_of_an_indicator_is_judged_too(w):
    w.publish("B_A", payload([None] * 5), "v1", 5)
    r = w.run()
    assert r.status == "partial" and "ilostat/B_A" in r.error and not (w.dir / "B_A.parquet").exists()


def test_an_indicator_that_ilo_declares_empty_and_we_never_held_is_no_fault(w):
    w.publish("B_A", payload([]), "v1", 0)
    r = w.run()
    assert "VALUES REFUSED" not in (r.error or "") and r.status in ("ok", "no_change"), r


def test_one_refused_indicator_does_not_stop_the_others(w):
    w.publish("A_A", payload([None] * 30), "v2", 30)
    w.publish("B_A", payload(GOOD), "v1", 30)
    r = w.run()
    assert r.changed_keys == {"B_A": "2029-01-01"} and r.status == "partial" and "ilostat/A_A" in r.error
    assert w.values("B_A") == GOOD


def test_a_short_file_is_published_when_it_is_not_smaller_and_asked_for_one_more_time(w, monkeypatch):
    w.publish("A_A", payload([v + 1 for v in GOOD]), "v2", 40)
    r = w.run()
    assert w.values("A_A")[0] == 2.0 and r.changed_keys == {"A_A": "2029-01-01"}
    assert r.status == "partial" and "SHORT FILES: 1 indicator(s)" in r.error and "A_A (30 of 40)" in r.error
    n = len(w.asked)
    later = I._now() + I.dt.timedelta(hours=I.ASK_AFTER_H, minutes=1)
    monkeypatch.setattr(I, "_now", lambda: later)
    r = w.run()
    assert len(w.asked) == n + 1 and "SHORT FILES" not in (r.error or ""), "the same number again is accepted"
    r = w.run()
    assert len(w.asked) == n + 1 and r.status != "partial", r
    assert I._load(str(w.dir))["A_A"].startswith("v2 n=40 accepted=30@")


def test_a_refusal_keeps_the_csvs_that_an_earlier_pass_owes(w):
    w.publish("A_A", payload([v + 1 for v in GOOD]), "v2", 30)
    w.run(csvs=False)                                        # stored, and the CSV step was lost
    w.publish("A_A", payload([None] * 30), "v3", 30)
    r = w.run(csvs=False)
    assert "VALUES REFUSED" in r.error and r.changed_keys == {"A_A": "2029-01-01"} and r.build_receipt
    assert w.values("A_A")[0] == 2.0
    w.publish("A_A", payload([v + 2 for v in GOOD]), "v3", 30)
    assert w.run().status == "ok" and w.values("A_A")[0] == 3.0


def test_a_refusal_is_never_read_as_a_clean_deferral(w):
    from updater import health
    w.publish("A_A", payload([None] * 30), "v2", 30)
    r = w.run()
    assert not health._deferral_only([{"unit_id": "_all", "status": r.status, "last_error": r.error}])
    note = "3 sub-unit(s) attempted, none failed; 2 deferred by budget, not reached in this pass [X, Y]"
    assert health._deferral_only([{"unit_id": "_all", "status": "partial", "last_error": note}]), "the control"


def test_a_download_cut_is_tried_again_first(w, monkeypatch):
    good, left = payload([v + 1 for v in GOOD]), [Resp(payload(GOOD), {"Content-Length": "999999"})]
    w.publish("A_A", good, "v2", 30)
    monkeypatch.setattr(ig.requests, "get", lambda *a, **k: left.pop() if left else Resp(good))
    assert w.run().status == "ok" and w.values("A_A")[0] == 2.0


def test_the_http_library_saw_the_cut(w, monkeypatch):
    def cut(*a, **k):
        raise ig.requests.exceptions.ChunkedEncodingError("Connection broken: IncompleteRead(5 bytes read, 9 more)")
    w.publish("A_A", b"", "v2", 30)
    monkeypatch.setattr(ig.requests, "get", cut)
    r = w.run()
    assert "VALUES REFUSED" in r.error and "was cut" in r.error and w.values("A_A") == GOOD


def test_a_server_that_does_not_answer_is_no_refusal(w, monkeypatch):
    def down(*a, **k):
        raise ig.requests.exceptions.ConnectionError("refused")
    w.publish("A_A", b"", "v2", 30)
    monkeypatch.setattr(ig.requests, "get", down)
    r = w.run()
    assert r.status == "partial" and "transient-failed" in r.error and "VALUES REFUSED" not in r.error


def test_a_compressed_answer_is_not_judged_by_its_length():
    assert G.stated_length({"Content-Encoding": "gzip", "Content-Length": "999"}, b"abc") is None
    assert G.stated_length({}, b"abc") is None
    assert G.stated_length({"Content-Length": "3"}, b"abc") is None
    assert "3 of 4 stated bytes" in G.stated_length({"Content-Length": "4"}, b"abc")


# ----------------------------------------------------------------------------------------- only a report, no limit yet
def test_a_loss_is_reported_and_the_file_is_written(w, capsys):
    capsys.readouterr()
    new = [None] * 10 + [0.0] * 5 + GOOD[15:]
    w.publish("A_A", payload(new), "v2", 30)
    r = w.run()
    log = capsys.readouterr().out
    assert r.status == "ok" and w.values("A_A") == new
    line = next(ln for ln in log.splitlines() if ln.startswith("WHOLE-FILE-REPORT ilostat/A_A "))
    assert "lost_rows=0 lost_numbers=10 more_zeros=5" in line and "old_numbers=30 new_numbers=20" in line, line
    assert "WHOLE-FILE-REPORT ilostat TOTAL files=1 with_loss=1 not_measured=0" in log


def test_a_new_period_cannot_hide_a_loss(tmp_path):
    a, b = tmp_path / "a.parquet", tmp_path / "b.parquet"
    d = [dt.date(2000 + i, 1, 1) for i in range(40)]
    pq.write_table(pa.table({"obs_date": d[:20], "value": [1.0] * 20}), a)
    pq.write_table(pa.table({"obs_date": d, "value": [None] * 8 + [1.0] * 32}), b)
    c = G.compare([a], [b])
    assert c["new_numbers"] > c["old_numbers"] and c["lost_numbers"] == 8 and c["lost_rows"] == 0


def test_a_gain_at_one_old_date_cannot_hide_a_loss_at_another(tmp_path):
    a, b = tmp_path / "a.parquet", tmp_path / "b.parquet"
    d = [dt.date(2000, 1, 1)] * 3 + [dt.date(2001, 1, 1)] * 3
    pq.write_table(pa.table({"obs_date": d, "value": [1.0, 1.0, 1.0, None, None, None]}), a)
    pq.write_table(pa.table({"obs_date": d[:1] + d[3:] + d[3:4], "value": [1.0] * 5}), b)
    c = G.compare([a], [b])
    assert (c["new_numbers"], c["lost_numbers"], c["lost_rows"]) == (5, 2, 2)


def test_rows_that_moved_to_another_part_are_no_loss(tmp_path):
    d = [dt.date(2000 + i, 1, 1) for i in range(20)]
    for n, cut in (("o", 5), ("n", 12)):
        for j, s in enumerate((slice(0, cut), slice(cut, 20))):
            pq.write_table(pa.table({"obs_date": d[s], "value": [1.0] * len(d[s])}), tmp_path / f"{n}{j}.parquet")
    c = G.compare([tmp_path / "o0.parquet", tmp_path / "o1.parquet"], [tmp_path / "n0.parquet", tmp_path / "n1.parquet"])
    assert (c["old_rows"], c["new_rows"], c["lost_rows"], c["lost_numbers"]) == (20, 20, 0, 0)


def test_a_report_that_fails_or_has_no_time_never_stops_the_write(w, monkeypatch, capsys):
    monkeypatch.setattr(G, "compare", lambda *a: (_ for _ in ()).throw(MemoryError("x")))
    w.publish("A_A", payload([v + 1 for v in GOOD]), "v2", 30)
    assert w.run().status == "ok" and w.values("A_A")[0] == 2.0
    assert "NOT MEASURED (MemoryError)" in capsys.readouterr().out
    monkeypatch.setattr(G, "spent", lambda: True)
    monkeypatch.setattr(ig.blob, "local_copy", lambda p: pytest.fail("no old file is fetched without time"))
    w.publish("A_A", payload([v + 2 for v in GOOD]), "v3", 30)
    assert w.run().status == "ok" and w.values("A_A")[0] == 3.0
    assert "files=0 with_loss=0 not_measured=1" in capsys.readouterr().out


def test_before_t0_the_old_file_is_the_published_one_and_its_copy_goes(w, monkeypatch):
    """Under r2 the runner's disk is empty: the row count and the old file come from the object store."""
    copy = w.dir / "A_A.parquet.1.src"
    os.replace(w.dir / "A_A.parquet", copy)
    monkeypatch.setattr(ig.blob, "row_count", lambda p: 30)
    monkeypatch.setattr(ig.blob, "local_copy", lambda p: (str(copy), True))
    ds = {"id": "A_A", "indicator": "EMP", "n.records": "30"}
    w.body["A_A"] = payload([None] * 30)
    with pytest.raises(G.FileRefused):
        ig.process_one(ds)
    assert copy.exists() and not (w.dir / "A_A.parquet").exists()
    w.body["A_A"] = payload([v + 1 for v in GOOD])
    assert ig.process_one(ds)[4] == "full" and not copy.exists()
