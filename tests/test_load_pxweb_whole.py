"""tools/load_pxweb_whole.py: every cell of every list comes once, a stopped run goes on, a wrong answer is a fault."""
import itertools
import json
import os
import random
from math import ceil, prod

import pytest

from tools import load_pxweb_whole as L


class Answer:
    def __init__(self, code, body=b""):
        self.status_code, self.content = code, body


class Office:
    """A publisher with one table. `spoil(n, json)` may change the answer of data call n; `codes` = {call: HTTP code}."""

    def __init__(self, sizes, spoil=None, codes=None, updated=lambda n: "v1", cells=60):
        self.lists = [(f"D{i}", [f"{i}.{j}" for j in range(s)]) for i, s in enumerate(sizes)]
        self.spoil, self.codes, self.updated, self.cells = spoil, codes or {}, updated, cells
        self.data = self.metas = 0
        self.asked = []
        self.before = {}                         # {data call: what happens at the publisher before it}

    def get(self, url, **kw):
        self.metas += 1
        return Answer(200, json.dumps({"title": "t", "variables": [{"code": c, "values": v, "valueTexts": v} for c, v in self.lists]}).encode())

    def value(self, codes):
        x = sum((i + 3) * int(c.split(".")[1]) for i, c in enumerate(codes)) % 11
        return None if x == 3 else 0 if x < 3 else x

    def post(self, url, **kw):
        n, self.data = self.data, self.data + 1
        if n in self.before:
            self.before[n](self)
        if n in self.codes:
            return Answer(self.codes[n])
        q = [(x["code"], x["selection"]["values"]) for x in kw["json"]["query"]]
        if any(set(v) - set(dict(self.lists)[c]) for c, v in q):
            return Answer(400)
        assert prod(len(v) for _, v in q) <= self.cells
        self.asked.append(q)
        j = {"id": [c for c, _ in q], "size": [len(v) for _, v in q], "updated": self.updated(n),
             "dimension": {c: {"category": {"index": {x: i for i, x in enumerate(v)}}} for c, v in q},
             "value": [self.value(t) for t in itertools.product(*(v for _, v in q))]}
        if self.spoil:
            self.spoil(n, j)
        return Answer(200, json.dumps(j).encode())


@pytest.fixture
def run(tmp_path, monkeypatch):
    monkeypatch.setitem(L.SOURCES, "scb", {"base": "https://office.test", "cells": 60, "values": 40, "gap": 1})
    lst = tmp_path / "list.txt"
    lst.write_text("A/B/T")
    waits = []

    def go(office, *more):
        return L.main(["--source", "scb", "--tables", str(lst), "--out", str(tmp_path), "--state", str(tmp_path / "state"), "--min-free-gb", "0", *more], session=office, sleep=waits.append)
    go.folder, go.waits, go.list = L.folder_of(str(tmp_path), "scb", "A/B/T"), waits, lst
    return go


def done(folder):
    with open(os.path.join(folder, "done.json"), encoding="utf-8") as f:
        return json.load(f)


def cells(folder):
    out = {}
    for asked, body in L.answers(folder):
        for key, v in zip(itertools.product(*(x for _, x in asked)), json.loads(body)["value"]):
            assert key not in out
            out[key] = v
    return out


@pytest.mark.parametrize("sizes", [[1], [3, 4], [7, 13, 2], [2, 61, 3], [5, 1, 9, 4], [200]])
def test_each_cell_comes_once(run, sizes):
    o = Office(sizes)
    assert run(o) == 0
    got = cells(run.folder)
    assert got == {k: o.value(k) for k in itertools.product(*(v for _, v in o.lists))}
    d = done(run.folder)
    assert d["asked"] == d["received"] == d["cells"] == prod(sizes)
    assert d["empty"] == sum(v is None for v in got.values()) and d["zero"] == sum(v == 0 for v in got.values())
    assert L.check(run.folder) is None


def test_plan_fits_and_is_not_worse_than_a_simple_cut():
    r = random.Random(5)
    for _ in range(300):
        sizes = [r.choice([1, 2, 3, 7, 30, 312, 2525]) for _ in range(r.randint(1, 6))]
        step = L.plan(sizes, 1500, 1100)
        assert prod(step) <= 1500 and sum(step) <= 1100 and all(1 <= k <= s for k, s in zip(step, sizes))
        k, simple = 1, 1
        for s in sorted(sizes):                                        # the small lists whole, then one code each
            if k * s <= 1500 and s <= 500:
                k *= s
            else:
                simple *= s
        assert prod(ceil(s / k) for s, k in zip(sizes, step)) <= simple


def test_a_stopped_run_goes_on(run):
    o = Office([7, 13, 2])
    assert run(o, "--most", "2") == 5
    assert not os.path.exists(os.path.join(run.folder, "done.json"))
    with open(os.path.join(run.folder, "pieces.bin"), "ab") as f:
        f.write(b"half an answer")
    with open(os.path.join(run.folder, "pieces.jsonl"), "ab") as f:
        f.write(b'{"n": 2, "as')
    assert run(o) == 0
    assert L.check(run.folder) is None
    assert len(o.asked) == done(run.folder)["pieces"]                  # nothing asked two times
    before = o.data
    assert run(o) == 0 and o.data == before


def test_a_part_of_a_table(run, tmp_path):
    o = Office([7, 13, 2])
    assert run(o, "--only", "D1=1.12,1.3") == 0
    f = L.folder_of(str(tmp_path), "scb", "A/B/T", {"D1": ["1.12", "1.3"]})
    assert f != run.folder and not os.path.exists(run.folder)
    assert set(cells(f)) == set(itertools.product(o.lists[0][1], ["1.3", "1.12"], o.lists[2][1]))
    assert done(f)["cells"] == 28 and L.check(f) is None
    with pytest.raises(SystemExit):
        run(o, "--only", "D1=1.3", "--only", "D1=1.4")
    assert run(Office([7, 13, 2]), "--only", "D1=1.99") == 1           # a code that the publisher does not have
    assert run(o) == 0 and done(run.folder)["cells"] == 182


def drop(n, j):
    if n == 1:
        j["value"].pop()


def other_order(n, j):
    if n == 1:
        c = next(d["category"]["index"] for d in j["dimension"].values() if len(d["category"]["index"]) > 1)
        a, b = list(c)[:2]
        c[a], c[b] = c[b], c[a]


def other_code(n, j):
    if n == 1:
        c = j["dimension"][j["id"][1]]["category"]["index"]
        c["x"] = c.pop(next(iter(c)))


def lists_swapped(n, j):
    if n == 1:
        j["id"].reverse()


@pytest.mark.parametrize("spoil", [drop, other_order, other_code, lists_swapped])
def test_a_wrong_answer_is_a_fault(run, spoil):
    assert run(Office([7, 13, 2], spoil=spoil)) == 4
    assert not os.path.exists(os.path.join(run.folder, "done.json"))
    assert len(L.ledger(run.folder)[0]) == 1


@pytest.mark.parametrize("code", [403, 429])
def test_the_publisher_stops_us_for_the_day(run, code):
    o = Office([7, 13, 2], codes={1: code})
    assert run(o) == 3
    assert o.data == 2
    assert run(o) == 3 and o.data == 2                                 # no second start on this day


def test_server_errors_are_asked_again(run):
    assert run(Office([7, 13, 2], codes={1: 502, 2: 500})) == 0
    assert [w for w in run.waits if w > 1] == [30, 120]


def test_a_dead_server_ends_the_run(run):
    o = Office([7, 13, 2], codes={i: 503 for i in range(9)})
    assert run(o) == 4 and o.data == 4


def test_a_refused_table_does_not_stop_the_others(run, tmp_path):
    run.list.write_text(chr(10).join(["A/B/T", "A/B/U"]))
    assert run(Office([3, 4], codes={0: 404})) == 1
    assert done(L.folder_of(str(tmp_path), "scb", "A/B/U"))["cells"] == 12


def test_a_table_changed_during_the_reading_is_read_again(run):
    o = Office([7, 13, 2], updated=lambda n: "v1" if n < 2 else "v2")
    assert run(o) == 0
    d = done(run.folder)
    assert d["versions"] == ["v2"] and o.data == d["pieces"] + 2
    assert L.check(run.folder) is None


def more_codes(code, *new):
    def f(o):
        o.lists = [(c, [*v, *new] if c == code else v) for c, v in o.lists]
        o.updated = lambda n: "v2"
    return f


def fewer_codes(o):
    o.lists = [(c, v[1:] if c == "D1" else v) for c, v in o.lists]


@pytest.mark.parametrize("call", [0, 2])
def test_a_new_period_during_the_reading_comes_too(run, call):
    o = Office([7, 13, 2])
    o.before[call] = more_codes("D2", "2.2")
    assert run(o) == 0
    assert cells(run.folder) == {k: o.value(k) for k in itertools.product(*(v for _, v in o.lists))}
    assert len(cells(run.folder)) == 7 * 13 * 3 and done(run.folder)["plus"] and L.check(run.folder) is None


def test_a_new_period_between_two_runs_comes_too(run):
    o = Office([7, 13, 2])
    assert run(o, "--most", "2") == 5
    more_codes("D2", "2.2")(o)
    assert run(o, "--most", "3") == 5
    more_codes("D2", "2.3")(o)
    assert run(o) == 0
    assert cells(run.folder) == {k: o.value(k) for k in itertools.product(*(v for _, v in o.lists))}
    assert len(cells(run.folder)) == 7 * 13 * 4 and L.check(run.folder) is None


def test_a_code_that_is_gone_begins_the_table_again(run):
    o = Office([7, 13, 2])
    assert run(o, "--most", "2") == 5
    fewer_codes(o)
    assert run(o) == 0
    assert len(cells(run.folder)) == 7 * 12 * 2 and not done(run.folder)["plus"]
    o = Office([7, 13, 2])                                             # and when it goes during the reading
    os.rename(run.folder, run.folder + "x")
    o.before[2] = fewer_codes
    assert run(o) == 1 and not os.path.exists(os.path.join(run.folder, "done.json"))
    assert run(o) == 0 and len(cells(run.folder)) == 7 * 12 * 2


def test_a_reading_of_the_first_program_is_looked_at_again(run):
    o = Office([7, 13, 2])
    assert run(o) == 0
    d = done(run.folder)
    del d["plus"]
    with open(os.path.join(run.folder, "done.json"), "w", encoding="utf-8") as f:
        json.dump(d, f)
    before = o.data
    more_codes("D2", "2.2")(o)
    assert run(o, "--check") == 1                                      # good only when the lists were read again
    with pytest.raises(ValueError):
        next(L.answers(run.folder))
    assert run(o) == 0 and done(run.folder)["plus"] and o.data > before
    assert len(cells(run.folder)) == 7 * 13 * 3 and done(run.folder)["versions"] == ["v2"]


def test_a_new_month_and_then_one_more_version(run):
    o = Office([7, 13, 2])
    o.get_real = o.get

    def get(url, **kw):                                                # the month comes when the main folder is read whole
        if o.metas == 1:
            more_codes("D2", "2.2")(o)
        return o.get_real(url, **kw)
    o.get = get
    o.updated = lambda k: "v1"
    versions = {"now": "v2"}

    def third(o):
        versions["now"] = "v3"
    assert run(o, "--most", "4") in (0, 5)
    o.before[o.data + 3] = third                                       # a third version while the old pieces are read again
    o.updated = lambda k: versions["now"]
    for _ in range(3):
        if run(o) == 0:
            break
    d = done(run.folder)
    assert d["versions"] == ["v3"] and d["plus"] and L.check(run.folder) is None
    assert {x["updated"] for f in (run.folder, os.path.join(run.folder, "plus")) for x in L.ledger(f)[0].values()} == {"v3"}
    assert cells(run.folder) == {k: o.value(k) for k in itertools.product(*(v for _, v in o.lists))}


def test_check_leaves_out_old_folders(run, tmp_path):
    o = Office([3])
    assert run(o) == 0
    os.rename(run.folder, run.folder + ".old_1")
    assert L.main(["--source", "scb", "--out", str(tmp_path), "--check"]) == 1      # no table at all is not good


def test_two_versions_are_never_done(run):
    o = Office([7, 13, 2], updated=lambda n: f"v{n:02d}")
    assert run(o) == 1
    assert not os.path.exists(os.path.join(run.folder, "done.json"))
    assert run(o, "--check") == 1
    with pytest.raises(ValueError):
        next(L.answers(run.folder))
    o.updated = lambda n: "v99"
    assert run(o) == 0 and done(run.folder)["versions"] == ["v99"] and run(o, "--check") == 0


def test_metadata_that_is_no_json_ends_the_run(run):
    o = Office([3])
    o.get = lambda url, **kw: Answer(200, b"<html>busy</html>")
    assert run(o) == 4


def test_check_sees_a_lost_piece_and_damage(run):
    assert run(Office([7, 13, 2])) == 0
    p = os.path.join(run.folder, "pieces.jsonl")
    with open(p, "rb") as f:
        lines = f.readlines()
    with open(p, "wb") as f:
        f.writelines(lines[:-1])
    assert "noted" in L.check(run.folder)
    x = json.loads(lines[0])
    x["sha256"] = "0" * 64
    with open(p, "wb") as f:
        f.writelines([json.dumps(x).encode(), lines[0][-1:], *lines[1:]])
    assert "damaged" in L.check(run.folder)


def test_stop_file_and_mark(run, tmp_path):
    (tmp_path / "quiet").write_text("")
    o = Office([7, 13, 2])
    assert run(o, "--mark", str(tmp_path / "quiet")) == 5 and o.data == 0
    (tmp_path / "STOP").write_text("")
    assert run(o) == 5 and o.data == 0


def test_little_disk_ends_the_run(run):
    o = Office([7, 13, 2])
    assert run(o, "--min-free-gb", "100000000") == 5 and o.data == 0


def test_one_process_for_a_source(run, tmp_path):
    os.makedirs(tmp_path / "state")
    held = L.lock(str(tmp_path / "state" / "scb.lock"))
    o = Office([3])
    assert run(o) == 5 and o.data == 0
    held.close()
    assert run(o) == 0


def test_filled_cells_only():
    asked = [("A", ["x", "y"]), ("B", ["p", "q"])]
    j = {"id": ["A", "B"], "size": [2, 2], "value": {"0": 0, "3": 5},
         "dimension": {"A": {"category": {"index": ["x", "y"]}}, "B": {"category": {"index": {"p": 0, "q": 1}}}}}
    assert L.read_answer(json.dumps(j).encode(), asked) == {"asked": 4, "received": 4, "empty": 2, "zero": 1, "updated": None}
    j["value"]["4"] = 1
    with pytest.raises(ValueError):
        L.read_answer(json.dumps(j).encode(), asked)
