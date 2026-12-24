"""tools/selfhost/import_parts.py: import_from_r2.py in several processes, and the proof that no key was left out.

R2 is a JSON file here. The processes are real ones: this file, started as a program, puts that R2 in the place of the
cloud client and then runs import_from_r2.py or import_parts.py unchanged.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import os
import pathlib
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))

import import_from_r2 as imp  # noqa: E402
import import_parts as ip  # noqa: E402

OLD, LATE = "2026-09-01T12:00:00+00:00", "2026-12-01T12:00:00+00:00"


class NotFound(Exception):
    response = {"Error": {"Code": "404"}}


class Bucket:
    """keys: {key: [text, LastModified]}. unlisted: keys that HEAD finds and the list leaves out. corrupt: keys whose
    bytes are not those of the etag. backwards: the full lists come in the wrong order."""

    def __init__(self, spec: dict):
        self.keys, self.unlisted = spec["keys"], set(spec.get("unlisted", ()))
        self.corrupt, self.backwards = set(spec.get("corrupt", ())), spec.get("backwards", False)
        self.dies = spec.get("dies")

    def list_objects_v2(self, Bucket, Prefix, MaxKeys=3, StartAfter="", ContinuationToken=None):
        got = sorted((k for k in self.keys if k.startswith(Prefix) and k not in self.unlisted
                      and k.encode() > StartAfter.encode()), key=str.encode, reverse=self.backwards and MaxKeys > 1)
        i = int(ContinuationToken or 0)
        out = {"Contents": [{"Key": k, "ETag": f'"{etag(self.keys[k][0])}"', "Size": len(self.keys[k][0].encode()),
                             "LastModified": dt.datetime.fromisoformat(self.keys[k][1])} for k in got[i:i + MaxKeys]],
               "IsTruncated": i + MaxKeys < len(got)}
        return out | ({"NextContinuationToken": str(i + MaxKeys)} if out["IsTruncated"] else {})

    def head_object(self, Bucket, Key):
        if Key not in self.keys:
            raise NotFound(Key)
        return {}

    def get_object(self, Bucket, Key):
        if Key == self.dies:
            os._exit(9)                                  # as if somebody had stopped the process
        text, modified = self.keys[Key]
        return {"Body": io.BytesIO(b"x" if Key in self.corrupt else text.encode()), "ETag": f'"{etag(text)}"',
                "ContentType": "text/csv", "Metadata": {}, "LastModified": dt.datetime.fromisoformat(modified)}


def etag(text: str) -> str:
    return hashlib.md5(text.encode()).hexdigest()  # noqa: S324


def no_flush(monkeypatch=None) -> None:
    """Nothing here has to survive a power cut, and on a busy disk each flush takes up to a second."""
    class Quick(imp.BlobStore):
        def __init__(self, *a, **kw):
            super().__init__(*a, **kw)
            self._w.execute("PRAGMA synchronous=OFF")
    put = monkeypatch.setattr if monkeypatch else setattr
    put(imp, "BlobStore", Quick)
    put(os, "fsync", lambda _fd: None)


def as_program() -> int:
    """<bucket.json> import|parts <arguments of that tool>"""
    from core import cutover, r2_util
    with open(sys.argv[1], encoding="utf-8") as fh:
        spec = json.load(fh)
    no_flush()
    r2_util.cloud_client = lambda: Bucket(spec)
    cutover.is_cut_over = lambda: spec.get("cut_over", False)
    if spec.get("cut_over"):
        from updater import blob
        blob._refuse_or_own_store_write = lambda _what: None
    tool = {"import": imp, "parts": ip}[sys.argv[2]]
    sys.argv = [tool.__file__, *sys.argv[3:]]
    return tool.main()


if __name__ == "__main__":
    raise SystemExit(as_program())


import subprocess  # noqa: E402

import pytest  # noqa: E402


def key(source: str, i) -> str:
    return f"series/{source}%3A{i}.csv"


BASE = {k: [f"id,v\n{k},1\n", OLD] for k in (
    *(key("planted_big", f"{i:02}") for i in range(30)), *(key("planted_mid", x) for x in ("a", "b", "ä", "中", "z")),
    key("planted_x", 1), key("planted_y", 1), key("planted_y", 2), "series/plain")}
CHANGED, NEW, DELETED, LOST = key("planted_big", "07"), key("planted_big", "07b"), key("planted_big", "21"), key("planted_mid", "中")


class World:
    def __init__(self, tmp: pathlib.Path, monkeypatch):
        self.tmp, self.root, self.n = tmp, tmp / "blobs", 0
        self.spec = {"keys": {k: list(v) for k, v in BASE.items()}}
        no_flush(monkeypatch)
        self.store = imp.BlobStore(str(self.root), create=True)
        for k, (text, modified) in BASE.items():
            self.put(k, text, modified)
        self.put("other/one", "not a series", OLD)
        self.file = tmp / "r2.json"
        me = [sys.executable, "-B", os.path.abspath(__file__), str(self.file)]
        monkeypatch.setattr(ip, "IMPORT", [*me, "import"])
        monkeypatch.setattr(ip, "SELF", [*me, "parts"])
        from core import cutover, r2_util
        monkeypatch.setattr(r2_util, "cloud_client", lambda: Bucket(self.spec))
        monkeypatch.setattr(cutover, "is_cut_over", lambda: self.spec.get("cut_over", False))

    def put(self, k, text, modified):
        self.store.put(k, text.encode(), etag=etag(text), content_type="text/csv", stored_utc=modified)

    def change(self):
        """One changed, one new and one deleted object on R2, and one that our store has lost."""
        self.spec["keys"][CHANGED] = ["id,v\nchanged\n", LATE]
        self.spec["keys"][NEW] = ["id,v\nnew\n", LATE]
        del self.spec["keys"][DELETED]
        self.store.delete(LOST)

    def remove(self, copied, n, at_most=5):
        return self.run("--remove", str(copied), "--expect", str(n), "--at-most", str(at_most))

    def run(self, *args, out=None, parts=3) -> tuple[int, dict, pathlib.Path]:
        self.n += 1
        out = out or self.tmp / f"out{self.n}"
        self.file.write_text(json.dumps(self.spec), encoding="utf-8")
        rc = ip.main(["--root", str(self.root), "--out", str(out), "--parts", str(parts), "--workers", "2", *args])
        return rc, ip.read_json(str(out / ip.RESULT)), out

    def held(self) -> dict:
        got = {}
        for k in self.store.list("series/"):
            h = self.store.head(k)
            got[k] = [pathlib.Path(h["path"]).read_bytes().decode(), h["stored_utc"]]
        return got


@pytest.fixture
def w(tmp_path, monkeypatch):
    return World(tmp_path, monkeypatch)


def test_changed_new_lost_and_deleted_all_arrive_and_the_second_run_has_nothing_to_do(w, capsys):
    w.change()
    before = w.held()
    rc, r, _out = w.run("--count")
    assert rc == 3 and w.held() == before, "the rehearsal writes nothing"
    assert {x: r["counts"][x] for x in ("changed", "new", "deleted", "time_only")} == {
        "changed": 1, "new": 2, "deleted": 1, "time_only": 0}, "new = one new on R2 and one lost here"

    rc, r, copied = w.run("--copy")
    assert rc == 3 and (r["counts"]["copied"], r["counts"]["absent"], r["counts"]["failed"]) == (3, 1, 0)
    assert w.held() == {**w.spec["keys"], DELETED: BASE[DELETED]}, "a copy removes nothing"

    assert w.remove(copied, 2)[0] == 2 and DELETED in w.held(), "a number that nobody read removes nothing"
    rc, r, _out = w.remove(copied, 1)
    assert rc == 0 and r["counts"]["pruned"] == 1 and w.held() == w.spec["keys"]
    assert w.store.head("other/one") is not None

    rc, r, _out = w.run("--copy")
    assert rc == 0 and r["counts"]["copied"] == r["counts"]["absent"] == 0
    assert w.run("--count")[0] == 0
    assert "planted" not in capsys.readouterr().out, "the screen names no source"


def test_the_same_import_after_the_cutover_only_keeps_and_never_heals(w):
    """Why the import must run before the flag, and what the check after it (S11) shows: kept is counted as copied."""
    w.change()
    before = w.held()
    w.spec["cut_over"] = True
    w.file.write_text(json.dumps(w.spec), encoding="utf-8")
    p = w.tmp / "s11.json"
    code = ip.run_all({0: [*ip.IMPORT, "--root", str(w.root), "--prefix", "series/", "--resume", "--quiet", "--progress",
                           str(p)]}, str(w.tmp), print)
    got = ip.read_json(str(p))
    assert code == {0: 1} and (got["copied"], got["failed"]) == (1, 2) and w.held() == before
    assert w.run("--copy")[0] == 2 and w.remove("x", 1)[0] == 2
    rc, r, _out = w.run("--count")
    assert rc == 3 and r["counts"]["changed"] == 1 and r["counts"]["deleted"] == 1, "the count finds all of them"


def plan_of(w, parts=3) -> dict:
    return ip.make_plan(ip.R2(Bucket(w.spec)), ip.Index(str(w.root)), parts)


def test_no_prefix_is_inside_another_each_key_has_one_and_the_large_source_is_split(w):
    w.change()
    plan = plan_of(w)
    pre = plan["prefixes"]
    assert sorted(p for part in plan["parts"] for p in part) == sorted(pre) and len(set(pre)) == len(pre)
    assert not [(p, q) for p in pre for q in pre if p != q and q.startswith(p)]
    for k in {*w.spec["keys"], *w.held()}:
        assert len([p for p in pre if k.startswith(p)]) == 1, k
    big = {i for i, part in enumerate(plan["parts"]) for p in part if p.startswith("series/planted_big")}
    assert big == {0, 1, 2} and max(plan["keys_of_parts"]) - min(plan["keys_of_parts"]) <= 6
    assert plan["new_sources"] == plan["gone_sources"] == []


def test_a_key_that_is_the_start_of_other_keys_is_not_lost(w):
    for i in range(12):
        w.spec["keys"][f"series/plain{i:02}"] = ["x", OLD]
        w.put(f"series/plain{i:02}", "x", OLD)
    assert "series/plai" in plan_of(w)["prefixes"], "13 keys, more than the share, and it stays one part"
    assert w.run("--count")[0] == 0


def test_a_source_that_r2_has_no_more_is_named_by_a_person_and_then_goes(w, capsys):
    for i in (1, 2):
        del w.spec["keys"][key("planted_y", i)]
    whole = ("--copy", "--largest-part", "100")
    rc, _r, out = w.run(*whole)
    assert rc == 2 and ip.read_json(str(out / ip.PLAN))["gone_sources"] == ["series/planted_y%3A"]
    assert w.run(*whole, "--gone-source", "planted_x")[0] == 2 and "planted" not in capsys.readouterr().out
    rc, r, out = w.run(*whole, "--gone-source", "planted_y")
    assert rc == 3 and r["counts"]["absent"] == 2
    rc, _r, _out = w.remove(out, 2)
    assert rc == 0 and w.held() == w.spec["keys"], "a prefix for which R2 lists nothing would refuse this"


def test_a_gone_branch_that_leaves_one_part_with_nearly_all_keys_stops_the_copy(w, capsys):
    del w.spec["keys"][key("planted_x", 1)]
    rc, _r, out = w.run("--copy", "--gone-source", "planted_x")
    assert rc == 2 and "38 of 39 keys" in capsys.readouterr().out and not list(out.glob("*.log"))
    assert w.run("--count")[0] == 3 and "THE PARTS ARE NOT EQUAL" in capsys.readouterr().out
    assert w.run("--copy", "--gone-source", "series/planted_x%3A", "--largest-part", "38")[0] == 3


def test_the_limit_is_for_all_parts_together(w):
    gone = [key("planted_big", f"{i:02}") for i in (3, 4, 5, 13, 14, 15, 23, 24, 25)]
    for k in gone:
        del w.spec["keys"][k]
    rc, r, out = w.run("--copy")
    of_parts = r["absent_of_parts"].values()
    assert rc == 3 and sum(of_parts) == 9 and max(of_parts) < 8, "each part is below the limit"
    before = w.held()
    assert w.remove(out, 9, at_most=8)[0] == 2 and w.held() == before
    assert w.run("--remove", str(out), "--expect", "9")[0] == 2 and w.held() == before, "no limit was given"
    assert w.remove(out, 9, at_most=9)[0] == 0 and w.held() == w.spec["keys"]


def test_a_source_that_only_r2_has_stops_the_copy_until_it_is_read(w):
    w.spec["keys"][key("0_planted_new", 1)] = ["x", LATE]           # no key of the store begins as this one does
    rc, _r, out = w.run("--copy")
    assert rc == 2 and ip.read_json(str(out / ip.PLAN))["new_sources"] == ["series/0_planted_new%3A"]
    assert w.held() == BASE and not list(out.glob("*.log")), "no process was started"
    assert w.run("--copy", "--new-source", "0_planted_new")[0] == 0 and w.held() == w.spec["keys"]


def test_an_object_that_a_list_leaves_out_is_never_removed(w, capsys):
    w.spec["unlisted"] = [DELETED]
    rc, _r, out = w.run("--copy")
    assert rc == 3
    rc, r, _out = w.remove(out, 1)
    assert rc == 1 and r["counts"]["kept_on_r2"] == 1 and w.held() == BASE
    assert "kept_on_r2 1" in capsys.readouterr().out


def test_an_object_that_cannot_be_proved_makes_the_run_not_good(w):
    w.change()
    w.spec["corrupt"] = [CHANGED]
    rc, r, out = w.run("--copy")
    assert rc == 1 and r["counts"]["failed"] == 1 and any("failed 1" in x for x in r["bad"])
    assert w.remove(out, 1)[0] == 2, "nothing is removed after a copy that was not good"


def test_a_change_on_r2_between_the_copy_and_the_removal_is_not_good(w):
    w.change()
    _rc, _r, out = w.run("--copy")
    w.spec["keys"][key("planted_big", "20")] = ["later", LATE]
    rc, r, _out = w.remove(out, 1)
    assert rc == 1 and any("something still writes there" in x for x in r["bad"])


def test_a_removal_needs_the_good_copy_of_this_store(w, capsys):
    w.change()
    counted = w.run("--count")[2]
    assert w.remove(counted, 1)[0] == 2, "a count is no copy"
    out = w.run("--copy")[2]
    plan = ip.read_json(str(out / ip.PLAN))
    ip.write_json(str(out / ip.PLAN), {**plan, "root": "another"})
    assert w.remove(out, 1)[0] == 2
    capsys.readouterr()
    assert w.run("--copy", "--again", str(out))[0] == 2 and "into this store" in capsys.readouterr().out
    ip.write_json(str(out / ip.PLAN), plan)
    (receipt,) = [p for p in out.glob("*.absent.txt") if ip.absent_keys(str(p))]
    text = receipt.read_text(encoding="utf-8")
    receipt.write_text(text.replace("ABSENT", "GONE"), encoding="utf-8")
    assert w.remove(out, 1)[0] == 2, "the receipt has fewer keys than the count"
    assert DELETED in w.held()


@pytest.mark.parametrize("mode", ["--count", "--copy"])
def test_a_list_in_the_wrong_order_is_not_good(w, mode):
    w.spec["backwards"] = True
    rc, r, _out = w.run(mode, parts=1)                                # one part, so that a prefix has more than one key
    assert rc == 1 and any("did not end" in x for x in r["bad"]) and w.held() == BASE


@pytest.mark.parametrize("mode", ["--count", "--copy"])
def test_a_process_that_dies_is_not_good(w, monkeypatch, mode):
    monkeypatch.setattr(ip, "IMPORT", [sys.executable, "-c", "raise SystemExit(0)"])
    monkeypatch.setattr(ip, "SELF", ip.IMPORT)
    rc, r, _out = w.run(mode)
    assert rc == 1 and len([x for x in r["bad"] if "did not end" in x]) == 3


def test_after_a_process_died_in_the_middle_only_its_part_starts_again(w, capsys):
    w.change()
    for i in range(30):
        w.spec["keys"][key("planted_big", f"{i:02}n")] = ["new", LATE]
    w.spec["dies"] = key("planted_big", "15n")
    rc, r, first = w.run("--copy")
    parts = ip.read_json(str(first / ip.PLAN))["parts"]
    (dead,) = [i for i, part in enumerate(parts) for p in part if w.spec["dies"].startswith(p)]
    assert rc == 1 and {x.split(":")[0] for x in r["bad"] if x.startswith("part ")} == {f"part {dead}"}
    assert any("the lists give" in x for x in r["bad"]), "the sum is red"
    assert f"NOT GOOD: part {dead}: it did not end" in capsys.readouterr().out, "the screen says which"
    assert w.remove(first, 1)[0] == 2

    rc, r, second = w.run("--copy", "--again", str(first))
    assert rc == 1 and any("the lists give" in x for x in r["bad"]), "it died again: still red"
    assert [p.name for p in second.glob("*.log")] == [f"part{dead}.log"], "only this part was started"

    held = len(w.held())
    del w.spec["dies"]
    rc, r, third = w.run("--copy", "--again", str(second))
    assert rc == 3 and r["bad"] == [] and [p.name for p in third.glob("*.log")] == [f"part{dead}.log"]
    again = ip.read_json(str(third / f"part{dead}.progress.json"))
    assert 0 < again["copied"] <= len(w.held()) - held + 1, "what it had copied is not copied again"
    assert r["counts"]["listed"] == len(w.spec["keys"]), "the sum is over all parts"
    assert w.run("--copy", "--again", str(third))[0] == 2, "each part is good now"
    assert w.remove(third, 1)[0] == 0 and w.held() == w.spec["keys"]
    assert w.run("--count", "--again", str(first))[0] == 2


def test_after_the_starter_itself_died_each_part_starts_again(w):
    w.change()
    out = w.run("--copy")[2]
    (out / ip.RESULT).unlink()
    (out / "part1.log").unlink()
    with ip.open_log(str(out / "part1.log")) as fh:                    # its process goes on
        p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(600)"], stdout=fh)
    try:
        assert w.run("--copy", "--again", str(out))[0] == 2 and (out / "part1.log").exists()
    finally:
        p.kill()
        p.wait()
    rc, r, again = w.run("--copy", "--again", str(out))
    assert rc == 3 and r["counts"]["copied"] == 0 and len(list(again.glob("*.log"))) == 3


def test_a_key_outside_the_prefixes_is_found_on_both_sides(w):
    plan = plan_of(w)
    r2, index = ip.R2(Bucket(w.spec)), ip.Index(str(w.root))
    assert ip.outside(r2, plan["prefixes"], 4) == ip.outside(index, plan["prefixes"]) == 0
    for gone in plan["prefixes"]:
        left = [p for p in plan["prefixes"] if p != gone]
        assert ip.outside(r2, left, 4) == ip.outside(index, left) == 1, gone


def test_the_proof_asks_again_at_the_end(w):
    plan, index = plan_of(w), ip.Index(str(w.root))

    def bad(want=len(BASE)):
        got = []
        ip.prove(Bucket(w.spec), index, plan, want, got)
        return got
    assert bad() == [] and len(bad(len(BASE) + 1)) == 1
    w.spec["keys"]["series/~late%3A1.csv"] = ["x", LATE]
    assert [x.split(" has")[0] for x in bad()] == ["R2"]
    w.put("series/~late%3A1.csv", "x", LATE)
    assert [x.split(" has")[0] for x in bad(len(BASE) + 1)] == ["R2", "the store"]


GOOD = {"listed": 5, "absent_listed": 5, "absent": 0, "pruned": 0, "failed": 0, "r2_not_held": 0, "r2_new": 0, "kept_on_r2": 0,
        "done": True}


@pytest.mark.parametrize("change, end, rc, removing, why", [
    ({}, "# END absent 0", 0, None, None), ({"absent": 2}, "# END absent 2", 1, None, None),
    ({"absent": 2, "pruned": 2}, "# END", 0, 2, None),
    ({"done": False}, "# END", 0, None, "did not end"), ({}, "# ABORTED", 0, None, "did not end"),
    ({}, "# NOT RUN", 0, None, "did not end"), ({}, "# END", 1, None, "exit code 1"),
    ({"absent": 1}, "# END", 0, None, "exit code 0"), ({"failed": 1}, "# END", 1, None, "failed 1"),
    ({"r2_not_held": 1}, "# END", 1, None, "r2_not_held 1"), ({"r2_new": 1}, "# END", 0, None, "r2_new 1"),
    ({"absent_listed": 4}, "# END", 0, None, "two lists"), ({"absent": 2}, "# END REFUSED: x", 1, 2, "refused to remove"),
    ({"absent": 3, "pruned": 3}, "# END", 0, 2, "2 to remove, 3 removed")])
def test_what_one_process_must_prove(tmp_path, change, end, rc, removing, why):
    (tmp_path / "part0.progress.json").write_text(json.dumps({**GOOD, **change}))
    (tmp_path / "part0.absent.txt").write_text(f"# BEGIN\n{end}\n")
    _c, bad = ip.judge(str(tmp_path), 0, rc, removing)
    assert bad == [] if why is None else any(why in x for x in bad)


def test_what_is_refused_before_anything_starts(w, monkeypatch, capsys):
    assert w.run("--copy", out=w.root / "here")[0] == 2 and not (w.root / "here").exists()
    assert w.run("--copy", out=w.tmp)[0] == 2, "a folder that exists"
    assert w.run("--copy", parts=9)[0] == 2 and w.run("--copy", parts=0)[0] == 2
    monkeypatch.setattr(ip, "MAX_COMMAND", 100)
    rc, _r, out = w.run("--copy")
    assert rc == 2 and not list(out.glob("*.log"))
    w.spec["keys"] = {}
    assert w.run("--count")[0] == 2 and "R2 lists nothing" in capsys.readouterr().out


def test_the_same_bytes_put_again_are_told_apart_from_a_change(w):
    w.spec["keys"][CHANGED][1] = LATE
    rc, r, _out = w.run("--count")
    assert rc == 3 and r["counts"]["time_only"] == 1 and r["counts"]["changed"] == 0
    assert w.run("--copy")[0] == 0 and w.held() == w.spec["keys"]
