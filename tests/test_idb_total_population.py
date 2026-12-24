"""tools/idb_total_population.py: one idb file is loaded again, or nothing changes. IDB and the store are in memory."""
import copy
import datetime as dt
import gzip
import hashlib
import io
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tools import idb_total_population as t

FIELDS = [{"id": i, "type": k} for i, k in (("_id", "int"), ("year", "int8"), ("month", "int8"), ("isoalpha3", "text"),
          ("source", "text"), ("indicator", "text"), ("area", "text"), ("sex", "text"), ("value", "numeric"), ("se", "numeric"))]
OTHER = "clean_full/idb/another__00000000.parquet"


def key(c):
    return f"IDB:{t.SLUG}:pob_total:{c}"


def csv_key(c):
    return t.r2_key("idb:" + key(c))


class Store:
    """R2Blob as the tool uses it. `on_put(key)` runs before a PUT and can raise or change the store."""

    def __init__(self):
        self.d, self.puts, self.on_put = {}, [], lambda k: None

    def etag(self, k):
        return hashlib.md5(self.d[k]).hexdigest() if k in self.d else None

    def get(self, k):
        return self.d.get(k)

    def put_if(self, k, b, if_match):
        self.on_put(k)
        if self.etag(k) != if_match:
            return None
        self.d[k] = b
        self.puts.append(k)
        return self.etag(k)

    def put_atomic(self, k, b):
        self.on_put(k)
        self.d[k] = gzip.compress(b)
        self.puts.append(k)


class World:
    def __init__(self, tmp_path, monkeypatch):
        self.out, self.s = str(tmp_path / "out"), Store()
        self.rows = [{"_id": n, "year": y, "month": None, "isoalpha3": c, "source": c + "-S", "indicator": "pob_total", "area": "Total",
                      "sex": "Total", "value": v, "se": None}
                     for n, (c, y, v) in enumerate((("BRA", 2021, 212e6), ("BRA", 2022, 214153641.5), ("BRA", 2023, 215602317.0),
                                                    ("BLZ", 2007, 313924.0), ("BLZ", 2018, 395882.0)))]
        old = pa.table({"series_key": [key("BLZ"), key("BLZ"), key("BRA"), key("BRA")],
                        "obs_date": pa.array([dt.date(2007, 12, 31), dt.date(2018, 12, 31), dt.date(2021, 12, 31), dt.date(2022, 12, 31)], pa.date32()),
                        "value": [1.0] * 4})
        self.set_old(old)
        for c, years in (("BLZ", (2007, 2018)), ("BRA", (2021, 2022))):
            text = "series_id,obs_date,value\n" + "".join(f"{key(c)},{y}-12-31,1.0\n" for y in years)
            self.s.d[csv_key(c)] = gzip.compress(text.encode())
        self.s.d[OTHER] = b"another file"
        self.first = dict(self.s.d)
        self.modified = ["2026-09-07T10:00:00"]
        self.totals = []
        monkeypatch.setattr(t.ig, "get_json", self.idb)
        monkeypatch.setattr(t.ig, "RATE", 0)
        monkeypatch.setattr(t.cutover, "is_cut_over", lambda: False)
        monkeypatch.setattr(t, "gate", lambda: "CLEAR")
        monkeypatch.setenv("AQUEDUCT_BACKEND", "r2")

    def set_old(self, table):
        b = io.BytesIO()
        pq.write_table(table, b)
        self.s.d[t.KEY] = b.getvalue()

    def idb(self, url, params=None):
        assert params.get("id", params.get("resource_id")) == t.RID
        if url.endswith("resource_show"):
            return {"result": {"last_modified": self.modified.pop(0) if len(self.modified) > 1 else self.modified[0]}}
        total = self.totals.pop(0) if self.totals else len(self.rows)
        off = params.get("offset", 0)
        return {"result": {"total": total, "fields": FIELDS, "records": copy.deepcopy(self.rows[off:off + params["limit"]])}}

    def run(self, *args):
        return t.main([*args, "--out", self.out], r2=self.s)

    def receipt(self):
        p = os.path.join(self.out, sorted(os.listdir(self.out))[-1], "receipt.json")
        with open(p, encoding="utf-8") as f:
            return p, json.load(f)

    def digest(self):
        assert self.run() == 0
        return self.receipt()[1]["digest"]

    def text(self, c):
        return gzip.decompress(self.s.d[csv_key(c)]).decode()


@pytest.fixture
def w(tmp_path, monkeypatch):
    return World(tmp_path, monkeypatch)


def test_a_dry_run_reads_and_writes_no_object(w, capsys):
    assert w.run() == 0 and w.s.puts == [] and w.s.d == w.first
    out = capsys.readouterr().out
    assert "4 get another value, 1 are new, 0 are lost; 2 public CSVs" in out and "DRY RUN" in out
    assert w.receipt()[1]["series"][key("BRA")] == ["2021-12-31", "2023-12-31", 3]


def test_apply_writes_the_file_and_its_csvs_and_nothing_else(w):
    assert w.run("--apply", "--expect", w.digest()) == 0
    assert w.s.puts == [t.KEY, csv_key("BLZ"), csv_key("BRA")] and w.s.d[OTHER] == b"another file"
    assert w.text("BRA").splitlines()[1:] == [f"{key('BRA')},2021-12-31,212000000.0", f"{key('BRA')},2022-12-31,214153641.5",
                                              f"{key('BRA')},2023-12-31,215602317.0"]
    stored = t.pairs(pq.read_table(io.BytesIO(w.s.d[t.KEY])))
    assert len(stored) == 5 and stored[(key("BLZ"), dt.date(2018, 12, 31))] == 395882.0
    p, rec = w.receipt()
    assert rec["result"] == "written and read back" and len(rec["objects"]) == 3
    with open(os.path.join(os.path.dirname(p), "saved", t.NAME), "rb") as f:
        assert f.read() == w.first[t.KEY]


def test_the_way_back_puts_every_old_object_back(w):
    assert w.run("--apply", "--expect", w.digest()) == 0
    p, _ = w.receipt()
    assert w.run("--restore", p) == 0
    assert w.s.d[t.KEY] == w.first[t.KEY] and all(gzip.decompress(w.s.d[csv_key(c)]) == gzip.decompress(w.first[csv_key(c)]) for c in ("BRA", "BLZ"))
    n = len(w.s.puts)
    assert w.run("--restore", p) == 0 and len(w.s.puts) == n                 # a second one has nothing to do


def change(**kw):
    def f(w):
        w.rows[-1].update(kw)
    return f


def second_group(w):
    w.rows.append({**w.rows[-1], "_id": 99, "sex": "Female"})


def twice(w):
    w.rows.append({**w.rows[-1], "_id": 99})


def served_differs(w):
    w.s.d[csv_key("BRA")] = gzip.compress(b"series_id,obs_date,value\n")


@pytest.mark.parametrize("plant, word, code", [
    (second_group, "more than one group", 2),
    (twice, "repeat a (series, date) pair", 2),
    (change(_id=0), "a row came twice", 2),
    (change(value=None), "no date or no number", 2),
    (change(value=1.0), "cannot be a number of people", 2),
    (change(value=9e9), "cannot be a number of people", 2),
    (change(year=2019), "stored rows are not in IDB's file", 2),
    (lambda w: w.rows.append({**w.rows[-1], "_id": 99, "isoalpha3": "XXX"}), "no catalogue entry", 2),
    (lambda w: [r.update(indicator="pob_x") for r in w.rows], "the indicator is not", 2),
    (served_differs, "are not what the stored file gives", 2),
    (lambda w: w.s.d.pop(csv_key("BRA")), "is not there", 2),
    (lambda w: w.s.d.pop(t.KEY), "is not there", 2),
    (lambda w: w.totals.extend([9, 9, 9]), "of 9 rows came", 1),
    (lambda w: w.totals.extend([5, 5, 6]), "changed while it was read", 1),
    (lambda w: w.modified.append("2026-12-24T10:00:00"), "changed while it was read", 1),
])
def test_a_fault_in_the_data_stops_before_any_write(w, capsys, plant, word, code):
    plant(w)
    before = dict(w.s.d)
    assert w.run("--apply", "--expect", "x") == code
    assert word in capsys.readouterr().out and w.s.d == before and w.s.puts == []


def test_an_apply_needs_the_digest_of_this_state_the_backend_and_the_time_before_t0(w, monkeypatch, capsys):
    good = w.digest()
    w.rows[0]["value"] += 1                                                  # IDB changed a number after the dry run
    assert w.run("--apply", "--expect", good) == 2 and "is not the digest" in capsys.readouterr().out
    w.rows[0]["value"] -= 1
    assert w.run("--apply") == 2
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    assert w.run("--apply", "--expect", good) == 2 and "AQUEDUCT_BACKEND=r2" in capsys.readouterr().out
    monkeypatch.setenv("AQUEDUCT_BACKEND", "r2")
    monkeypatch.setattr(t.cutover, "is_cut_over", lambda: True)
    assert w.run("--apply", "--expect", good) == 2 and w.s.puts == []


def test_a_gate_that_is_not_clear_stops_both_writes(w, monkeypatch):
    good = w.digest()

    def busy():
        raise t.Refused("the writer gate is not clear")
    monkeypatch.setattr(t, "gate", busy)
    assert w.run("--apply", "--expect", good) == 2 and w.s.puts == []
    monkeypatch.setattr(t, "gate", lambda: "CLEAR")
    assert w.run("--apply", "--expect", good) == 0
    monkeypatch.setattr(t, "gate", busy)
    n = len(w.s.puts)
    assert w.run("--restore", w.receipt()[0]) == 2 and len(w.s.puts) == n


def test_another_writer_between_the_measure_and_the_put_wins(w, capsys):
    good = w.digest()
    w.s.on_put = lambda k: w.s.d.update({t.KEY: b"of another writer"}) if k == t.KEY else None
    assert w.run("--apply", "--expect", good) == 2 and "changed after it was measured" in capsys.readouterr().out
    assert w.s.d[t.KEY] == b"of another writer" and w.s.puts == []


def test_a_good_file_of_another_writer_before_the_merge_is_not_merged(w, monkeypatch):
    good = w.digest()
    monkeypatch.setattr(t, "gate", lambda: w.set_old(pa.table({"series_key": [key("BRA")], "obs_date": pa.array([dt.date(2022, 12, 31)], pa.date32()),
                                                              "value": [2.0]})) or "CLEAR")
    assert w.run("--apply", "--expect", good) == 2 and w.s.puts == []
    assert list(t.pairs(pq.read_table(io.BytesIO(w.s.d[t.KEY]))).values()) == [2.0]


def test_a_csv_of_another_writer_after_the_measure_stays(w, monkeypatch, capsys):
    good, newer = w.digest(), gzip.compress(b"newer")
    monkeypatch.setattr(t, "gate", lambda: w.s.d.update({csv_key("BLZ"): newer}) or "CLEAR")
    assert w.run("--apply", "--expect", good) == 3 and "no longer the saved one" in capsys.readouterr().out
    assert w.s.d[csv_key("BLZ")] == newer and w.s.puts == [t.KEY]


@pytest.mark.parametrize("which", [t.KEY, csv_key("BRA")])
def test_a_write_that_does_not_read_back_is_a_fault(w, monkeypatch, capsys, which):
    good, real, seen = w.digest(), w.s.get, []

    def get(k):
        seen.extend([k] if k == which and which in w.s.puts else [])
        return w.first[k] if seen and k == which else real(k)
    monkeypatch.setattr(w.s, "get", get)
    assert w.run("--apply", "--expect", good) == 3 and "does not read back" in capsys.readouterr().out


def test_a_put_whose_answer_is_lost_with_the_network_names_the_way_back(w, monkeypatch, capsys):
    good, real = w.digest(), w.s.put_if

    def gone(*_a, **_k):
        raise ConnectionError("no network")

    def put_if(k, b, if_match):
        real(k, b, if_match)                                                 # the store took it, the answer never came
        monkeypatch.setattr(w.s, "etag", gone)
        gone()
    monkeypatch.setattr(w.s, "put_if", put_if)
    assert w.run("--apply", "--expect", good) == 3
    p, rec = w.receipt()
    assert "FAULT" in rec["result"] and f"--restore {p}" in capsys.readouterr().out
    monkeypatch.setattr(w.s, "put_if", real)
    monkeypatch.setattr(w.s, "etag", lambda k: Store.etag(w.s, k))
    assert w.run("--restore", p) == 0 and w.s.d[t.KEY] == w.first[t.KEY]


def test_a_damaged_saved_file_is_never_put_back(w, capsys):
    assert w.run("--apply", "--expect", w.digest()) == 0
    p, _ = w.receipt()
    with open(os.path.join(os.path.dirname(p), "saved", "00.csv"), "ab") as f:
        f.write(b"x")
    n = len(w.s.puts)
    assert w.run("--restore", p) == 2 and "is not the saved file" in capsys.readouterr().out and len(w.s.puts) == n


@pytest.mark.parametrize("place", ["BLZ", "BRA"])
def test_a_cut_between_the_csvs_names_the_way_back_and_it_works(w, capsys, place):
    good = w.digest()

    def cut(k):
        if k == csv_key(place):
            raise ConnectionError("cut")
    w.s.on_put = cut
    assert w.run("--apply", "--expect", good) == 3
    p, rec = w.receipt()
    assert "FAULT" in rec["result"] and f"--restore {p}" in capsys.readouterr().out
    w.s.on_put = lambda k: None
    assert w.run("--restore", p) == 0 and w.s.d[t.KEY] == w.first[t.KEY] and "214153641" not in w.text("BRA")


def test_a_cut_right_after_the_parquet_can_be_put_back(w, monkeypatch):
    """The receipt on disk is then still the first one: it does not name the new parquet, but it knows its rows."""
    good, real, n = w.digest(), t.write_receipt, []

    def once(out, rec):
        n.append(1)
        if len(n) > 1:
            raise OSError("the disk said no")
        return real(out, rec)
    monkeypatch.setattr(t, "write_receipt", once)
    assert w.run("--apply", "--expect", good) == 3
    monkeypatch.setattr(t, "write_receipt", real)
    p, rec = w.receipt()
    assert rec["result"] == "started" and "new" not in rec["objects"][t.KEY] and w.s.d[t.KEY] != w.first[t.KEY]
    assert w.run("--restore", p) == 0 and w.s.d[t.KEY] == w.first[t.KEY]


def test_the_way_back_does_not_touch_the_object_of_somebody_else(w, capsys):
    assert w.run("--apply", "--expect", w.digest()) == 0
    p, _ = w.receipt()
    w.s.d[csv_key("BRA")] = gzip.compress(b"newer")
    n, before = len(w.s.puts), dict(w.s.d)
    assert w.run("--restore", p) == 2 and len(w.s.puts) == n and w.s.d == before
    assert "neither the old nor the new" in capsys.readouterr().out
