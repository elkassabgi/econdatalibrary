"""tools/repair_time_in_key.py on a copy of a store: a wrong row goes only when its number is proved at the publisher."""
import datetime as dt
import itertools
import json
import os

import pyarrow.parquet as pq
import pytest

from tools import load_pxweb_whole as L
from tools import rekey_hagstofa_tables as K
from tools import repair_time_in_key as T

LISTS = [("Region", ["1902", "1903", "0301"]), ("ContentsCode", ["A", "B"]), ("Tid", ["2016", "2017", "2018 Ny"])]
TABLE, GROUP = "FysTest", "grp_Fy.parquet"


def number(codes):
    r, c, t = codes
    return None if codes == ("1903", "B", "2017") else 100 * LISTS[0][1].index(r) + 10 * LISTS[1][1].index(c) + LISTS[2][1].index(t) + 1


class Office:
    def __init__(self, value=number):
        self.value = value

    def get(self, url, **kw):
        body = {"variables": [{"code": c, "values": v, "valueTexts": v, **({"time": True} if c == "Tid" else {})} for c, v in LISTS]}
        return type("R", (), {"status_code": 200, "content": json.dumps(body).encode()})

    def post(self, url, **kw):
        q = [(x["code"], x["selection"]["values"]) for x in kw["json"]["query"]]
        j = {"id": [c for c, _ in q], "size": [len(v) for _, v in q], "updated": "v1",
             "dimension": {c: {"category": {"index": {x: i for i, x in enumerate(v)}}} for c, v in q},
             "value": [self.value(t) for t in itertools.product(*(v for _, v in q))]}
        return type("R", (), {"status_code": 200, "content": json.dumps(j).encode()})


def wrong(region, c, t, v=None):
    return (f"SSB:{TABLE}:ContentsCode={c}:Tid={t}", dt.date(int(region), 12, 31), float(number((region, c, t)) if v is None else v))


def right(region, c, t, v=None):
    return (f"SSB:{TABLE}:Region={region}:ContentsCode={c}", dt.date(int(t), 12, 31), float(number((region, c, t)) if v is None else v))


OTHERS = [("SSB:FysTest2:ContentsCode=A:Tid=2016", dt.date(1902, 12, 31), 7.0), ("SSB:FysOther:Region=1:ContentsCode=A", dt.date(2016, 12, 31), 8.0)]


@pytest.fixture
def room(tmp_path, monkeypatch):
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    root = tmp_path / "copy" / "clean_full"
    (root / "ssb").mkdir(parents=True)
    (tmp_path / "list.txt").write_text(TABLE)

    class Room:
        file, out = root / "ssb" / GROUP, tmp_path / "out"

        def store(self, *rows):
            pq.write_table(K.release_table([*rows, *OTHERS]), self.file)

        def read(self, value=number):
            assert L.main(["--source", "ssb", "--tables", str(tmp_path / "list.txt"), "--out", str(tmp_path), "--state", str(tmp_path / "state"),
                           "--min-free-gb", "0"], session=Office(value), sleep=lambda s: None) == 0

        def run(self, *more):
            code = T.main(["--source", "ssb", "--store-root", str(root), *(more or ["--table", TABLE, "--load", str(tmp_path), "--out-dir", str(self.out)])])
            return code, self.last()

        def write(self, sha=None):
            _, rec = self.run()
            return self.run("--table", TABLE, "--load", str(tmp_path), "--out-dir", str(self.out / "w"), "--apply",
                            "--expect-receipt-sha256", sha or rec["receipt_sha256"])

        def last(self):
            files = [os.path.join(d, n) for d, _, ns in os.walk(self.out) for n in ns if n.endswith(".json")]
            if not files:
                return None
            self.path = max(files, key=os.path.getmtime)
            with open(self.path, encoding="utf-8") as f:
                return json.load(f)

        def rows(self):
            return sorted(T.triples(pq.read_table(self.file)))
    return Room()


ALL_RIGHT = [(f"SSB:{TABLE}:Region={r}:ContentsCode={c}", dt.date(int(t), 12, 31), float(number((r, c, t))))
             for r in LISTS[0][1] for c in "AB" for t in ("2016", "2017") if number((r, c, t)) is not None]


def test_a_table_with_wrong_rows_only_takes_the_whole_table(room):
    room.store(wrong("1902", "A", "2016"), wrong("1903", "A", "2017"))
    room.read()
    code, rec = room.run()
    assert code == 0 and rec["mode"] == "whole table" and rec["proved"] == 2 and rec["rows_in"] == len(ALL_RIGHT) == 11
    assert rec["result"] == "looked only" and len(room.rows()) == 4
    code, rec = room.write()
    assert code == 0 and rec["result"] == "written and read back"
    assert room.rows() == sorted([*ALL_RIGHT, *OTHERS])


def test_beside_right_rows_only_the_wrong_rows_change(room):
    kept = [right("0301", "A", "2016", 999.0), right("1903", "A", "2016")]      # the first one has another number at the publisher now
    room.store(*kept, wrong("1902", "A", "2016"), wrong("1902", "B", "2017"))
    room.read()
    code, rec = room.write()
    assert code == 0 and rec["mode"] == "only the wrong rows"
    assert (rec["rows_out"], rec["rows_in"], rec["right_rows_other_value"]) == (2, 2, 1)
    assert room.rows() == sorted([*kept, right("1902", "A", "2016"), right("1902", "B", "2017"), *OTHERS])


def test_a_right_form_that_is_there_is_not_changed(room):
    kept = right("1902", "A", "2016", 555.0)
    room.store(kept, wrong("1902", "A", "2016"))
    room.read()
    code, rec = room.write()
    assert code == 0 and rec["rows_in"] == 0 and rec["right_form_was_there_with_other_value"] == 1
    assert room.rows() == sorted([kept, *OTHERS])


def test_rows_that_are_not_proved_stay(room):
    stay = [wrong("1902", "A", "2017", 4444.0), wrong("1903", "B", "2017", 5.0), wrong("1903", "A", "2018 Ny"),
            (f"SSB:{TABLE}:ContentsCode=A:Tid=2016", dt.date(1950, 12, 31), 6.0), (f"SSB:{TABLE}:ContentsCode=A:Tid=2009", dt.date(1902, 12, 31), 6.0)]
    room.store(wrong("1902", "A", "2016"), *stay)
    room.read()
    code, rec = room.write()
    assert code == 0 and [rec[k] for k in ("proved", "changed", "gone", "undated")] == [1, 1, 3, 1]
    assert ["undated", "2018 Ny", 1] in rec["stay_by_time"]
    assert room.rows() == sorted([*ALL_RIGHT, *stay, *OTHERS])


def test_other_numbers_than_the_reviewed_receipt(room):
    room.store(wrong("1902", "A", "2016"))
    room.read()
    before = room.rows()
    assert room.write("0" * 64)[0] == 2 and room.rows() == before
    _, rec = room.run()
    room.store(wrong("1902", "A", "2016"), wrong("1902", "A", "2017"))
    before = room.rows()
    assert room.write(rec["receipt_sha256"])[0] == 2 and room.rows() == before


def test_a_file_that_changes_before_the_write_is_not_written(room, monkeypatch):
    room.store(wrong("1902", "A", "2016"))
    room.read()
    sha = room.run()[1]["receipt_sha256"]
    real = T.measure

    def and_then_another_writer(*a):
        out = real(*a)
        room.store(wrong("1902", "A", "2016"), wrong("1902", "B", "2016"))
        return out
    monkeypatch.setattr(T, "measure", and_then_another_writer)
    code, _ = room.run("--table", TABLE, "--load", str(room.out.parent), "--out-dir", str(room.out), "--apply", "--expect-receipt-sha256", sha)
    assert code == 2 and room.rows() == sorted([wrong("1902", "A", "2016"), wrong("1902", "B", "2016"), *OTHERS])


def test_the_way_back(room):
    room.store(wrong("1902", "A", "2016"), wrong("1903", "A", "2017"))
    room.read()
    first = room.file.read_bytes()
    assert room.write()[0] == 0 and room.file.read_bytes() != first
    receipt = room.path
    code, rec = room.run("--restore", receipt)
    assert code == 0 and room.file.read_bytes() == first and rec["result"] == "restored"
    assert room.run("--restore", receipt)[0] == 2                      # it is not this run's write any more


def test_a_write_that_did_not_land_is_not_called_done(room, monkeypatch):
    room.store(wrong("1902", "A", "2016"))
    room.read()
    sha = room.run()[1]["receipt_sha256"]
    monkeypatch.setattr(K.FileStore, "put_if", lambda self, key, data, etag: "someetag")
    code, rec = room.write(sha)
    assert code == 1 and rec["result"].startswith("NOT PROVED")


def test_a_reading_that_is_not_finished_is_refused(room):
    room.store(wrong("1902", "A", "2016"))
    room.read()
    os.remove(os.path.join(L.folder_of(str(room.out.parent), "ssb", TABLE), "done.json"))
    assert room.run()[0] == 2


def test_nothing_to_repair_is_refused(room):
    room.store(right("1902", "A", "2016"))
    room.read()
    assert room.run()[0] == 2
