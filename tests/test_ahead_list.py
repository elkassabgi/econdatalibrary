"""B20 (T0 plan): tools/selfhost/ahead_list.py. Offline; the R2 is tests/_level_fake.py."""
import argparse
import hashlib
import os
import sys
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost")]
import _level_fake as F  # noqa: E402
import ahead_list as A  # noqa: E402
import levelkit as K  # noqa: E402

LM = F.T0.timestamp()


class Env:
    def __init__(self, tmp):
        self.data, self.out = str(tmp / "data"), str(tmp / "out")
        self.s3 = F.FakeS3()
        self.both("clean_full/aa/same.parquet", b"11111")
        self.both("clean_grouped/gg/deep/er/x.parquet", b"22222")

    def local(self, key, body, dt=0.0):
        p = os.path.join(self.data, *key.split("/"))
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(body)
        os.utime(p, (LM + dt, LM + dt))
        return p

    def both(self, key, body, dt=0.0):
        self.s3.put(key, body)
        self.local(key, body, dt)

    def scan(self, gate=("hiddensrc",), **kw):
        a = argparse.Namespace(**{**dict(data=self.data, out=self.out, budget_s=60.0, workers=4, md5=True, head=True,
                                         relist=True, max_age_h=6.0, only=[], no_md5=[], read_again=False), **kw})
        rc = A.scan(a, client=K.ReadOnlyS3(self.s3, ("ListObjectsV2", "HeadObject")), gate=set(gate))
        return rc, K.read_json(os.path.join(self.out, "summary.json"))

    def cand(self):
        return [r["name"] for r in K.read_tsv(os.path.join(self.out, "candidates.tsv"), ("store", "name"))]


@pytest.fixture
def env(tmp_path):
    return Env(tmp_path)


# ---- scan ------------------------------------------------------------------------------------------------------

def test_equal_files_are_equal_even_with_a_later_local_time(env):
    env.both("clean_full/aa/mirrored.parquet", b"33333", dt=9e5)       # a mirror's file is always written later
    rc, s = env.scan()
    assert rc == 0 and s["complete"] and s["classes"]["same_bytes"] == 3 and env.cand() == []


def test_every_class_and_only_list_and_head(env):
    env.both("clean_full/aa/new.parquet", b"x")
    env.local("clean_full/aa/new.parquet", b"longer", dt=60)
    env.both("clean_full/aa/samesize.parquet", b"44444")
    env.local("clean_full/aa/samesize.parquet", b"55555", dt=60)
    env.both("clean_full/aa/old.parquet", b"x")
    env.local("clean_full/aa/old.parquet", b"longer", dt=-60)
    env.local("clean_full/bb/mine.parquet", b"x")
    env.s3.put("clean_full/cc/theirs.parquet", b"x")
    env.s3.put("clean_full/cc/_state.json", b"x")                      # not a parquet: B19's work
    rc, s = env.scan()
    assert rc == 1 and s["complete"]
    assert s["classes"] == {"same_bytes": 2, "local_newer": 2, "r2_newer": 1, "local_only": 1, "r2_only": 1,
                            "unjudged": 0}
    assert env.cand() == ["new", "samesize"]
    assert {op for op, _k in env.s3.log} == {"ListObjectsV2", "HeadObject"}
    assert s["files"] == {"r2": 6, "local": 6}


def test_equal_size_with_no_md5_is_not_judged(env):
    rc, s = env.scan(md5=False)
    assert rc == 1 and not s["complete"] and s["classes"]["unjudged"] == 2


def test_a_multipart_etag_that_nothing_gives_is_not_judged(env):
    env.s3.put("clean_full/aa/same.parquet", b"11111", etag="3" * 32 + "-2")
    rc, s = env.scan()
    assert rc == 1 and s["classes"]["unjudged"] == 1


def test_the_scan_refuses_after_the_cutover(env, monkeypatch, tmp_path):
    from core import cutover
    flag = tmp_path / "CUTOVER"
    flag.write_text("x")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(flag))
    with pytest.raises(cutover.CutoverRefused):
        env.scan()
    assert not env.s3.log


def test_a_multipart_file_is_matched(env):
    body = os.urandom(2 * F.MIB + 1)
    env.both("clean_full/aa/big.parquet", body)
    env.s3.put("clean_full/aa/big.parquet", body, etag=F.multipart(body, F.MIB))
    assert env.scan()[0] == 0


def tsv(env, name, *cols):
    return [tuple(r[c] for c in cols) for r in K.read_tsv(os.path.join(env.out, name), cols)]


def test_K5_each_unjudged_file_is_named_with_its_reason(env):
    env.s3.put("clean_full/aa/same.parquet", b"11111", etag="3" * 32 + "-2")
    rc, s = env.scan()
    assert tsv(env, "unjudged.tsv", "store", "name", "reason") == [("clean_full/aa", "same", "no part size fits")]
    assert rc == 1 and s["unjudged_reasons"] == {"no part size fits": 1}
    os.remove(A._part(env.out, "md5", "clean_grouped", "gg"))
    env.scan(md5=False)
    assert ("clean_grouped/gg", "deep/er/x", "no md5 yet") in tsv(env, "unjudged.tsv", "store", "name", "reason")


def test_K5_a_candidate_whose_object_moved_is_named(env):
    env.local("clean_full/aa/same.parquet", b"longer", dt=60)
    env.s3.before = lambda op, k: op == "HeadObject" and env.s3.put(k, b"moved")
    env.scan()
    assert tsv(env, "unjudged.tsv", "name", "reason") == [("same", "the object on R2: moved")]


def test_K4_r2_newer_files_of_local_stores_are_listed(env, monkeypatch):
    monkeypatch.setattr(K, "registry_sources", lambda path=None: {"aa": {"sources": ["aa"], "local": True},
                                                                  "gg": {"sources": ["gg"], "local": False}})
    env.local("clean_full/aa/same.parquet", b"22222", dt=-60)                    # the same shape, other values
    env.local("clean_grouped/gg/deep/er/x.parquet", b"33333", dt=-60)
    rc, s = env.scan()
    assert s["classes"]["r2_newer"] == 2 and tsv(env, "r2_newer_local.tsv", "store", "name") == [("clean_full/aa", "same")]
    assert s["r2_newer_in_local_stores"] == {"files": 1, "stores": 1, "r2_bytes": 5, "local_bytes": 5}


def test_K3_a_scan_that_its_budget_ended_counts_no_old_listing(env):
    assert env.scan()[0] == 0
    env.both("clean_full/aa/late.parquet", b"late")
    rc, s = env.scan(budget_s=-1.0)                                              # --relist, and no time for a store
    assert rc == 4 and s["stores_judged"] == 0 and len(s["stores_not_listed"]) == 2
    rc, s = env.scan(relist=False)                                               # the next part ends the round
    assert rc == 0 and s["files"]["r2"] == 3 and s["listings"]["oldest"] >= s["round_start_utc"]


def test_K3_a_listing_from_before_the_round_is_not_counted_and_is_made_again(env):
    env.scan()
    p = A._part(env.out, "list", "clean_full", "aa")
    K.write_json(p, {**K.read_json(p), "utc": "2026-12-01T00:00:00Z", "local": {}})
    rc, s = env.scan(relist=False, budget_s=-1.0, max_age_h=1e6)
    assert rc == 4 and s["stores_not_listed"] == ["clean_full/aa"]
    rc, s = env.scan(relist=False, max_age_h=1e6)
    assert rc == 0 and s["files"]["local"] == 2
    assert all(t >= s["round_start_utc"] for _s, t in tsv(env, "stores.tsv", "store", "listing_utc"))


@pytest.mark.parametrize("ps", [1, 2, 3, 4, 8])
def test_each_part_size_is_found_in_at_most_two_reads(tmp_path, ps, monkeypatch):
    body = os.urandom(9 * F.MIB + 7)
    p = tmp_path / "x"
    p.write_bytes(body)
    reads = []
    real = K._multipart_etags
    monkeypatch.setattr(K, "_multipart_etags", lambda *a: reads.append(1) or real(*a))
    assert K.file_matches_etag(str(p), F.multipart(body, ps * F.MIB)) is True and len(reads) <= 2
    assert K.file_matches_etag(str(p), F.multipart(body[:-1] + b"?", ps * F.MIB)) is (None if body[-1:] != b"?" else True)
    p.write_bytes(body[:8 * F.MIB])                                             # an exact number of parts
    assert K.file_matches_etag(str(p), F.multipart(body[:8 * F.MIB], ps * F.MIB)) is True


def test_a_store_with_a_live_writer_is_not_read_and_stays_unjudged(env, monkeypatch):
    seen = []
    real = K.file_matches_etag
    monkeypatch.setattr(A.K, "file_matches_etag", lambda p, e: seen.append(p) or real(p, e))
    rc, s = env.scan(no_md5=["aa"])
    assert rc == 1 and s["classes"]["unjudged"] > 0 and not [p for p in seen if "aa" in p.split(os.sep)]
    with pytest.raises(K.Refused):
        env.scan(no_md5=["aaa"])


def test_a_store_that_cannot_be_listed_is_not_judged_and_is_asked_again(env):
    def fail(op, key):
        if key == "clean_full/aa/":
            raise F.ClientErr(503)
    env.s3.before = fail
    rc, s = env.scan()
    assert rc == 1 and s["store_errors"] == [["clean_full/aa", "503"]]
    got = A.open_scan(env.out)                                                   # the scan's own files, not a fake
    assert "no good listing" in got.problem("aa") and got.problem("gg") is None
    env.s3.before = None
    assert env.scan(relist=False)[0] == 0


def test_an_object_that_moved_after_the_listing_is_not_judged(env):
    env.both("clean_full/aa/new.parquet", b"x")
    env.local("clean_full/aa/new.parquet", b"longer", dt=60)
    env.s3.before = lambda op, key: op == "HeadObject" and env.s3.put(key, b"other")
    rc, s = env.scan()
    assert rc == 1 and s["classes"]["unjudged"] == 1 and env.cand() == []


def test_the_parts_continue_and_the_budget_is_not_a_pass(env):
    assert env.scan(budget_s=0.0)[0] == 4
    rc, s = env.scan(relist=False)
    assert rc == 0
    n = sum(1 for op, k in env.s3.log if k == "clean_full/aa/")
    assert env.scan(relist=False)[0] == 0
    assert sum(1 for op, k in env.s3.log if k == "clean_full/aa/") == n          # a fresh listing is not made again


def test_E1_read_again_reads_only_the_named_folders_and_once_in_a_round(env, monkeypatch, capsys):
    monkeypatch.setattr(A.E, "EQUAL_BYTES", (("clean_grouped", "gg"),))
    env.scan()
    p = A._part(env.out, "md5", "clean_grouped", "gg")
    first = {n: r[4] for n, r in K.read_json(p).items()}
    env.scan()
    assert "0 files read now" in capsys.readouterr().out.rsplit("md5:", 1)[1]    # a kept answer keeps its old time
    assert {n: r[4] for n, r in K.read_json(p).items()} == first
    time.sleep(1.1)                                                              # round.json holds whole seconds
    env.scan(read_again=True)
    start = A.round_start(env.out)
    assert first and all(r[4] >= start > first[n] for n, r in K.read_json(p).items())
    assert f"{len(first)} files read now" in capsys.readouterr().out.rsplit("md5:", 1)[1]
    env.scan(read_again=True, relist=False)
    assert "0 files read now" in capsys.readouterr().out.rsplit("md5:", 1)[1]    # a resume does not read it again


def test_E1_read_again_finds_other_bytes_with_the_same_size_and_time(env, monkeypatch):
    monkeypatch.setattr(A.E, "EQUAL_BYTES", (("clean_grouped", "gg"),))
    env.scan()
    p = A._part(env.out, "md5", "clean_grouped", "gg")
    n = next(n for n, r in K.read_json(p).items() if r[3] is True)
    f = os.path.join(env.data, "clean_grouped", "gg", *(n + ".parquet").split("/"))
    st = os.stat(f)
    with open(f, "r+b") as h:
        h.write(b"~")
    os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns))
    env.scan()
    assert K.read_json(p)[n][3] is True                                          # a kept answer does not see it
    time.sleep(1.1)
    env.scan(read_again=True)
    assert K.read_json(p)[n][3] is not True


def test_an_md5_of_another_version_is_not_used(env):
    env.scan()
    env.local("clean_full/aa/same.parquet", b"99999", dt=60)
    rc, s = env.scan(md5=False)
    assert rc == 1 and s["classes"]["unjudged"] == 1


def test_files_with_one_basename_are_two_files(env):
    """R389: the key is the path."""
    env.both("clean_full/aa/p/t.parquet", b"1")
    env.both("clean_full/aa/q/t.parquet", b"2")
    env.local("clean_full/aa/q/t.parquet", b"22", dt=60)
    env.scan()
    assert env.cand() == ["q/t"]


def test_withheld_names_stay_out_and_are_not_a_pass(env, capsys):
    env.both("clean_full/hiddensrc/a.parquet", b"1")
    rc, s = env.scan()
    assert rc == 1 and s["names_withheld"] is True
    text = capsys.readouterr().out
    for dp, _d, fs in os.walk(env.out):
        text += " ".join(fs) + "".join(open(os.path.join(dp, f), encoding="utf-8").read() for f in fs)
    assert "hiddensrc" not in text


@pytest.mark.parametrize("workers", [0, 25])
def test_the_worker_limit(env, workers):
    with pytest.raises(K.Refused):
        env.scan(workers=workers)


def test_an_empty_store_list_is_refused(env):
    env.s3.o.clear()
    with pytest.raises(K.Refused):
        env.scan()


# ---- build and check -------------------------------------------------------------------------------------------

BEFORE, RUN = "2026-12-09T01:00:00Z", "2026-12-10T01:00:00Z"
REV = ["r", 3, 3, "fl", "fr", "2026-12-01T00:00:00Z"]


class Dec(F.World):
    """aa = in the content set: t/x is ahead, r is revised. ll = run_location local: y is ahead."""

    def __init__(self, tmp):
        super().__init__(tmp, [{"store": "aa", "content_set": True}, {"store": "ll", "content_set": False}])
        self.out = str(tmp / "d.tsv")
        for st, n in (("aa", "t/x"), ("aa", "r"), ("ll", "y")):
            self.put(st, n)
        self.listed()
        self.runs()

    def runs(self, **kw):
        self.run("footer", "aa", ahead=[["t/x", 10, 8]], **kw)
        self.run("footer", "ll", ahead=[["y", 5, 4]], **kw)
        self.run("content", "aa", content=True, ahead=[["t/x", 10, 8]], revised=[REV], **kw)

    def build(self, previous=None, may=lambda *a: False, runs=("footer", "content")):
        return A.build(argparse.Namespace(sources=self.src, scan=self.scan, econ_repo=self.repo, data=self.data,
                                          runs=[str(self.t / r) for r in runs], out=self.out, previous=previous),
                       may_replace=may)

    def todo(self, runs=("footer", "content"), after=None):
        out = str(self.t / "todo.tsv")
        rc = A.todo(argparse.Namespace(sources=self.src, scan=self.scan, econ_repo=self.repo, out=out,
                                       runs=[str(self.t / r) for r in runs], footer_after=after))
        return rc, [(r["store"], r["name"], r["need"]) for r in K.read_tsv(out, ("store", "name", "need", "why"))]

    def check(self):
        return A.main(["check", "--decisions", self.out, "--data", self.data])

    def again(self, **kw):
        """The second build, after the hold, with the signed list as --previous: (void, open names)."""
        old = str(self.t / "old.tsv")
        os.replace(self.out, old)
        self.build(previous=old, **kw)
        return (K.read_json(self.out + ".receipt.json")["signatures_void"],
                [r["name"] for r in self.rows() if not A.is_signed(r)])

    def rows(self):
        return K.read_tsv(self.out, A.COLS)

    def answers(self):
        return {r["name"]: r["answer"] for r in K.read_tsv(self.out + ".answers.tsv", ("store", "name", "answer"))}

    def sign(self, **kw):
        rows = self.rows()
        for r in rows:
            r.update({"decision": "keep-local", "reason": "why", "signed_by": "me", "signed_utc": "2026-12-01T00:00:00Z",
                      **kw})
        K.write_tsv(self.out, A.COLS, rows)


@pytest.fixture
def dec(tmp_path):
    return Dec(tmp_path)


def test_one_open_row_for_each_ahead_and_each_revised_file(dec):
    assert dec.build() == 1
    assert [(r["source"], r["kind"], r["name"]) for r in dec.rows()] == [("aa", "ahead", "t/x"), ("aa", "revised", "r"),
                                                                         ("ll", "ahead", "y")]
    assert dec.check() == 1
    dec.sign()
    assert dec.check() == 0


def test_a_revised_file_that_mirror_sync_may_take_needs_no_decision(dec):
    seen = []
    dec.build(may=lambda *a: seen.append(a) or True)
    assert [r["kind"] for r in dec.rows()] == ["ahead", "ahead"]
    assert seen == [("aa", "clean_full", "r", REV[5], dec.data)]


@pytest.mark.parametrize("field,value", [("decision", ""), ("decision", "yes"), ("reason", ""), ("signed_by", ""),
                                         ("signed_utc", ""), ("signed_utc", "2026-12-01T00:00:00"),
                                         ("signed_utc", "2999-01-01T00:00:00Z")])
def test_a_half_signed_row_is_open(dec, field, value):
    dec.build()
    dec.sign(**{field: value})
    assert dec.check() == 1


@pytest.mark.parametrize("fault,why", [
    ("absent", "no run compared"), ("not json", "receipt names"), ("no key", "no key `ahead`"),
    ("other source", "for another store"), ("errors", "in `errors`"), ("no revised", "no key `revised`"),
    ("edited versions", "receipt names"), ("failed", "failed, not done"), ("late write", "written during"),
    ("other code", "comparing code"), ("other sources", "comparing code"), ("local moved", "changed after the listing"),
    ("local gone", "changed after the listing"), ("listing error", "no good listing"), ("not listed", "no good listing"), ("old listing", "no good listing"),
    ("old form", "no good listing"), ("new store", "not in the source list")])
def test_what_is_not_proven_is_a_row_that_nobody_can_sign(dec, fault, why):
    base = str(dec.t / "footer" / "ll")
    y = [["y", 5, 4]]
    if fault == "absent":
        os.remove(base + ".receipt.json")
    elif fault in ("not json", "edited versions"):
        with open(base + (".json" if fault == "not json" else ".versions.json"), "w") as f:
            f.write("{")
    elif fault == "no key":
        dec.run("footer", "ll", drop="ahead")
    elif fault == "other source":
        dec.run("footer", "ll", source="zz", ahead=y)
    elif fault == "errors":
        dec.run("footer", "ll", errors=[["y", "R2 X"]])
    elif fault == "no revised":
        dec.run("content", "aa", content=True, drop="revised")
    elif fault == "failed":
        dec.run("footer", "ll", state="failed", ahead=y)
    elif fault == "late write":
        dec.run("footer", "ll", versions={}, ahead=y)
    elif fault == "other code":
        with open(os.path.join(dec.repo, "core", "derive_csv.py"), "a") as f:
            f.write("#")
    elif fault == "other sources":
        dec.stores.append({"store": "new", "content_set": True})
        dec.save()
    elif fault == "local moved":
        dec.put("ll", "y", local=b"more than before")
    elif fault == "local gone":
        os.remove(os.path.join(dec.data, "clean_full", "ll", "y.parquet"))
    elif fault == "listing error":
        dec.listed(errors=["clean_full/ll"])
    elif fault == "not listed":
        dec.listed(bad=["clean_full/ll"])
    elif fault == "old listing":
        dec.listed(utc="2026-12-10T01:59:59Z")
    elif fault == "old form":
        dec.listed(form=1)
    else:
        dec.put("nobody", "z")
        dec.listed()
    dec.build()
    assert [r for r in dec.rows() if r["kind"] == "unjudged" and why in r["detail"]]
    dec.sign()
    assert dec.check() == 1


# ---- rule U: an early answer, for exactly the same version -----------------------------------------------------

def test_U_a_baseline_and_an_unchanged_file_are_enough(dec):
    dec.runs(start=BEFORE)
    assert dec.todo() == (0, []) and dec.build() == 1 and {r["kind"] for r in dec.rows()} == {"ahead", "revised"}


@pytest.mark.parametrize("change", ["local size", "local time", "etag", "r2 time", "r2 size"])
def test_U_a_changed_file_needs_a_new_run_and_only_that_file(dec, change):
    kw = {"local size": {"local": b"longer than it was"}, "local time": {"ns": int(LM) * 10**9 + 100},
          "etag": {"etag": "e2"}, "r2 time": {"r2_dt": 1.0}, "r2 size": {"r2": 10}}[change]
    dec.put("aa", "t/x", **kw)
    dec.listed()
    assert dec.todo() == (0, [("clean_full/aa", "t/x", "content")])
    dec.build()
    assert [r["name"] for r in dec.rows() if r["kind"] == "unjudged"] == ["t/x"]
    dec.run("hold", "aa", asked={"t/x": "content"}, behind=[["t/x", 8, 9]])      # the named run answers for it alone
    assert dec.todo(runs=("hold", "footer", "content")) == (0, [])
    dec.build(runs=("hold", "footer", "content"))
    assert [(r["kind"], r["name"]) for r in dec.rows()] == [("revised", "r"), ("ahead", "y")]


def test_U_a_named_run_answers_only_for_its_files_and_at_its_depth(dec):
    dec.put("aa", "s")
    dec.listed()
    dec.run("hold", "aa", asked={"s": "footer"})
    assert dec.todo(runs=("hold", "footer", "content"))[1] == [("clean_full/aa", "s", "content")]
    dec.run("hold", "aa", asked={"s": "content"})
    assert dec.todo(runs=("hold", "footer", "content"))[1] == []


def test_a_footer_run_that_must_be_new_is_asked_for_each_file(dec):
    assert dec.todo(after="2026-12-10T00:59:00Z")[1] == []
    assert len(dec.todo(after="2026-12-10T01:30:00Z")[1]) == 3
    dec.md5s.clear()
    dec.put("ll", "eq", local=b"local", r2=5)
    dec.md5("ll", "eq", True)
    dec.listed()
    assert dec.todo()[1] == [] and ("clean_full/ll", "eq", "footer") in dec.todo(after="2026-12-10T00:59:00Z")[1]


# ---- K4 and K5: the stores outside the content set, and both roots ----------------------------------------------

def test_K4_a_file_that_is_newer_on_r2_in_a_local_store_needs_a_content_answer(dec):
    dec.put("ll", "n", r2_dt=60.0)
    dec.put("ll", "mine")                                                        # other bytes, but written here
    dec.listed()
    dec.run("footer", "ll", ahead=[["y", 5, 4]])                                 # rows and dates of n are equal
    assert dec.todo() == (0, [("clean_full/ll", "n", "content")])
    dec.build()
    assert [r["detail"] for r in dec.rows() if r["name"] == "n"] == ["only the footer was compared"]
    dec.run("named", "ll", asked={"n": "content"}, revised=[["n", *REV[1:]]])
    dec.build(runs=("footer", "content", "named"))
    row = [r for r in dec.rows() if r["name"] == "n"][0]
    assert (row["kind"], row["r2_fp"], row["r2_etag"]) == ("revised", "fr", "e1")
    dec.run("named", "ll", asked={"n": "content"})
    dec.build(runs=("footer", "content", "named"))
    assert "n" not in [r["name"] for r in dec.rows()]


@pytest.mark.parametrize("st", ["aa", "ll"])
def test_K5_a_file_that_md5_cannot_judge_is_named_with_its_answer(dec, st):
    dec.put(st, "big", local=b"local", r2=5)
    dec.md5(st, "big", None)
    dec.listed()
    dec.runs()
    asked = {"big": "content"}
    dec.run("footer", st, ahead=[["t/x", 10, 8]] if st == "aa" else [["y", 5, 4]])
    if st == "ll":
        assert dec.todo()[1] == [("clean_full/ll", "big", "content")]
        dec.build()
        assert dec.answers() == {"big": "no answer: only the footer was compared"}
    dec.run("named", st, asked=asked)
    dec.build(runs=("named", "footer", "content"))
    assert dec.answers() == {"big": "level"}
    dec.run("named", st, asked=asked, revised=[["big", *REV[1:]]])
    dec.build(runs=("named", "footer", "content"))
    assert dec.answers() == {"big": "revised"} and "big" in [r["name"] for r in dec.rows()]


def test_md5_that_proves_equal_needs_no_run(dec):
    dec.put("aa", "eq", local=b"local", r2=5)
    dec.md5("aa", "eq", True)
    dec.listed()
    assert dec.todo()[1] == []
    dec.md5s["clean_full", "aa"]["eq"][1] += 1                                   # an answer for another version
    dec.listed()
    assert dec.todo()[1] == [("clean_full/aa", "eq", "content")]


def test_a_store_in_both_roots_is_judged_in_both(dec):
    dec.put("aa", "r", root="clean_grouped")
    dec.listed()
    assert dec.todo()[1] == [("clean_grouped/aa", "r", "content")]               # the run saw clean_full only
    dec.run("named", "aa", root="clean_grouped", asked={"r": "content"}, revised=[REV])
    dec.build(runs=("footer", "content", "named"))
    assert [(r["root"], r["name"]) for r in dec.rows() if r["kind"] == "revised"] == [
        ("clean_grouped", "clean_grouped:r"), ("clean_full", "r")]
    dec.sign()
    assert dec.check() == 0
    dec.put("aa", "r", local=b"another one", root="clean_grouped")
    assert dec.check() == 1


# ---- signatures --------------------------------------------------------------------------------------------------

def test_a_signature_goes_with_its_evidence_only(dec):
    dec.build()
    dec.sign()
    dec.run("footer", "ll", ahead=[["y", 6, 4]])                                 # another count for the same version
    assert dec.again() == ([["ll", "ahead", "y"]], ["y"])


def test_a_signature_stays_when_nothing_changed(dec):
    dec.build()
    dec.sign()
    dec.listed(utc="2026-12-10T09:00:00Z")
    assert dec.again() == ([], []) and dec.check() == 0


@pytest.mark.parametrize("change", ["size", "time", "time by 100 ns", "etag"])
def test_K1_an_old_take_r2_is_void_when_the_file_changed_and_the_rows_did_not(dec, change, capsys):
    dec.build()
    dec.sign(decision="take-r2")
    dec.put("ll", "y", **{"size": {"local": b"local, but longer"}, "time": {"ns": int(LM + 60) * 10**9},
                          "time by 100 ns": {"ns": int(LM) * 10**9 + 100}, "etag": {"etag": "e2"}}[change])
    dec.listed()
    dec.run("footer", "ll", ahead=[["y", 5, 4]])
    assert dec.check() == (0 if change == "etag" else 1)                          # check sees the local side
    assert dec.again() == ([["ll", "ahead", "y"]], ["y"])
    assert "VOID  ll  ahead  y" in capsys.readouterr().out


def test_a_signature_of_a_list_without_versions_is_void(dec):
    dec.build()
    dec.sign(local_size="", local_mtime_ns="", r2_etag="")
    assert len(dec.again()[0]) == 3


# ---- two listings ------------------------------------------------------------------------------------------------

def test_o1_each_changed_new_and_missing_file_is_named(dec, capsys):
    new, out = str(dec.t / "new"), str(dec.t / "changed.tsv")
    dec.put("ll", "leaves")
    dec.listed()

    def ask():
        rc = A.main(["changed", "--old", dec.scan, "--new", new, "--out", out])
        return rc, {(r["store"], r["name"]): r["what"] for r in K.read_tsv(out, ("store", "name", "what", "bytes"))}
    dec.listed(to=new)
    assert ask() == (0, {})
    dec.put("aa", "r", etag="e2")
    dec.put("ll", "y", ns=int(LM) * 10**9 + 100)
    dec.put("ll", "leaves", local=None)
    dec.put("ll", "comes", r2=None)
    dec.put("fresh", "f", root="clean_grouped")
    dec.listed(to=new)
    assert ask() == (0, {("clean_full/aa", "r"): "r2 changed", ("clean_full/ll", "y"): "local changed",
                         ("clean_full/ll", "leaves"): "local gone", ("clean_full/ll", "comes"): "local new",
                         ("clean_grouped/fresh", "f"): "local new, r2 new"})
    dec.listed(to=new, bad=["clean_full/aa"])
    rc, rows = ask()
    assert rc == 1 and ("clean_full/aa", "r") not in rows and "NOT COMPARED" in capsys.readouterr().out
    os.remove(os.path.join(new, "round.json"))
    assert A.main(["changed", "--old", dec.scan, "--new", new, "--out", out]) == 2


def test_a_second_scan_reads_only_what_changed(env, monkeypatch, capsys):
    env.scan()
    seen = []
    real = K.file_matches_etag
    monkeypatch.setattr(A.K, "file_matches_etag", lambda p, e: seen.append(os.path.basename(p)) or real(p, e))
    env.scan()
    assert seen == [] and "2 answers kept from before, 0 files read" in capsys.readouterr().out
    p = env.local("clean_full/aa/same.parquet", b"11111")
    ns = os.stat(p).st_mtime_ns + 100
    os.utime(p, ns=(ns, ns))                                                     # the least step of NTFS
    assert env.scan()[0] == 0 and seen == ["same.parquet"]


def test_a_listing_of_the_old_form_is_made_again(env):
    env.scan()
    p = A._part(env.out, "list", "clean_full", "aa")
    rec = K.read_json(p)
    del rec["v"]
    K.write_json(p, {**rec, "local": {}})
    rc, s = env.scan(relist=False)
    assert rc == 0 and s["files"]["local"] == 2


@pytest.mark.parametrize("fault", ["row removed", "row added", "rows changed", "version changed", "no receipt", "double"])
def test_a_list_that_was_changed_by_hand_is_refused(dec, fault, capsys):
    dec.build()
    dec.sign()
    rows = dec.rows()
    if fault == "row removed":
        rows = rows[1:]
    elif fault == "row added":
        rows.append({**rows[0], "name": "new"})
    elif fault == "rows changed":
        rows[0]["local_rows"] = "11"
    elif fault == "version changed":
        rows[0]["r2_etag"] = "0" * 32
    elif fault == "double":
        rows.append(rows[0])
    else:
        os.remove(dec.out + ".receipt.json")
    K.write_tsv(dec.out, A.COLS, rows)
    assert dec.check() == 2
    out = capsys.readouterr()
    assert ("two times" in out.out + out.err) is (fault == "double")


def test_an_empty_list_from_build_is_a_pass_and_an_empty_source_list_is_not(dec):
    dec.run("footer", "aa")
    dec.run("footer", "ll")
    dec.run("content", "aa", content=True)
    assert dec.build() == 0 and dec.check() == 0
    dec.stores.clear()
    dec.save()
    with pytest.raises(K.Refused):
        dec.build()


def test_mirror_syncs_own_rule_decides_who_may_replace(tmp_path, monkeypatch):
    from tools import mirror_sync
    p = tmp_path / "clean_full" / "aa" / "r.parquet"
    p.parent.mkdir(parents=True)
    p.write_bytes(b"x")
    os.utime(p, (LM, LM))
    monkeypatch.setattr(mirror_sync, "r2_authoritative", lambda s: (True, ""))

    def ask(lm):
        return A.mirror_may_replace("aa", "clean_full", "r", lm, str(tmp_path))
    assert ask("2026-12-02T00:00:00Z") is True
    assert ask("2026-12-01T00:00:00Z") is False and ask(None) is False
    monkeypatch.setattr(mirror_sync, "r2_authoritative", lambda s: (False, "local"))
    assert ask("2026-12-02T00:00:00Z") is False


# ---- K6: the crawler stores -------------------------------------------------------------------------------------------

@pytest.fixture
def cr(dec):
    """gus_dbw: a and b are newer here, c is newer on R2, parts/p is only here, z is only on R2. The others are empty."""
    dec.stores.append({"store": "gus_dbw", "content_set": False, "reason": "run_location: local"})
    for n, kw in (("a", {}), ("b", {"r2": 5}), ("c", {"r2_dt": 60.0}), ("parts/p", {"r2": None}), ("z", {"local": None})):
        dec.put("gus_dbw", n, **kw)
    for st in ("cbs_nl", "istat", "statcan"):
        dec.files["clean_full", st] = {"local": {}, "r2": {}}
        dec.stores.append({"store": st, "content_set": False, "reason": ""})
    dec.save()
    dec.listed()
    dec.runs()                                                                   # the source list is another one now
    dec.run("footer", "gus_dbw")
    return dec


NS = int(F.T0.timestamp()) * 10**9
WITH = ("footer", "content", "named")


def crawler(d, *argv):
    out = str(d.t / "crawler.tsv")
    rc = A.main(["crawler", "--scan", d.scan, "--data", d.data, "--out", out, *argv])
    return rc, {r["name"]: r for r in K.read_tsv(out, A.CRAWL)}


def test_K6_every_file_of_a_crawler_store_that_is_not_proven_equal_needs_a_content_answer(cr):
    _rc, rows = cr.todo()
    assert {r for r in rows if r[0].endswith("gus_dbw")} == {("clean_full/gus_dbw", n, "content") for n in "abc"}
    cr.build()
    mine = {r["name"]: r["kind"] for r in cr.rows() if r["source"] == "gus_dbw"}
    assert mine == {"a": "unjudged", "b": "unjudged", "c": "unjudged", "parts/p": "local_only"}
    cr.run("named", "gus_dbw", asked=dict.fromkeys("abc", "content"), revised=[["a", *REV[1:]]])
    cr.build(runs=WITH)
    assert {r["name"]: r["kind"] for r in cr.rows() if r["source"] == "gus_dbw"} == {"a": "revised", "parts/p": "local_only"}


def test_K6_a_file_that_is_only_here_is_signed_for_its_version_and_only_as_keep_local(cr):
    cr.run("named", "gus_dbw", asked=dict.fromkeys("abc", "content"))
    assert cr.build(runs=WITH) == 1 and cr.check() == 1
    cr.sign()
    assert cr.check() == 0
    assert cr.again(runs=WITH) == ([], [])                                       # the signature is carried
    row = next(r for r in cr.rows() if r["kind"] == "local_only")
    assert row["r2_etag"] == "" and row["local_size"] == "5"
    cr.sign(decision="take-r2")
    assert cr.check() == 1
    cr.sign()
    with open(os.path.join(cr.data, "clean_full", "gus_dbw", "parts", "p.parquet"), "ab") as f:
        f.write(b"x")
    assert cr.check() == 1                                                       # another file than the signed one
    cr.build(runs=WITH)
    assert next(r["kind"] for r in cr.rows() if r["name"] == "parts/p") == "unjudged"          # not the listed one
    cr.put("gus_dbw", "parts/p", local=b"other", r2=None, ns=NS + 7)
    cr.listed()
    cr.build(runs=WITH)
    cr.sign()
    cr.put("gus_dbw", "parts/p", local=b"other", r2=None, ns=NS + 1007)
    cr.listed()
    void, still_open = cr.again(runs=WITH)
    assert void == [["gus_dbw", "local_only", "parts/p"]] and still_open == ["parts/p"]


def test_K6_only_the_crawler_stores_need_a_row_for_a_file_that_is_only_here(cr):
    cr.put("ll", "mine", r2=None)
    cr.put("cbs_nl", "mine", r2=None)
    cr.listed()
    cr.build()
    assert [r["source"] for r in cr.rows() if r["kind"] == "local_only"] == ["cbs_nl", "gus_dbw"]


def test_K6_the_report_has_a_row_for_each_file_that_is_newer_or_only_here(cr, capsys):
    rc, r = crawler(cr)
    assert rc == 1 and set(r) == {"a", "b", "parts/p"}                           # rc 1: b has the size of R2's, no md5
    assert (r["a"]["equality"], r["b"]["equality"]) == ("other size", "same size, md5 owed")
    assert (r["parts/p"]["state"], r["parts/p"]["class"], r["parts/p"]["r2_etag"]) == ("only here", "a part of a sweep", "")
    assert not any(x["signed_by"] or x["reason"] for x in r.values())
    assert "newer on R2 (K4: todo names them) 1, only on R2 1" in capsys.readouterr().out
    rc, r = crawler(cr, "--hash")
    assert rc == 0 and r["b"]["equality"] == "same size, other bytes"
    assert r["a"]["local_md5"] == r["b"]["local_md5"] == hashlib.md5(b"local").hexdigest()
    assert (r["b"]["local_size"], r["b"]["local_mtime_ns"], r["b"]["r2_size"], r["b"]["r2_etag"]) == ("5", str(NS), "5", "e1")


def test_K6_the_report_leaves_out_only_what_md5_proves_equal(cr):
    cr.put("gus_dbw", "b", r2=5, etag=hashlib.md5(b"local").hexdigest())
    cr.put("gus_dbw", "a", r2=5, etag="0" * 32 + "-2")
    cr.listed()
    rc, r = crawler(cr, "--hash")
    assert rc == 0 and set(r) == {"a", "parts/p"} and "content run" in r["a"]["equality"]
    cr.md5s["clean_full", "gus_dbw"] = {"a": [5, NS, "0" * 32 + "-2", True]}     # the scan proved it part by part
    cr.listed()
    assert set(crawler(cr)[1]) == {"parts/p"}
    cr.md5s["clean_full", "gus_dbw"] = {"a": [5, NS + 100, "0" * 32 + "-2", True]}                 # another version
    cr.listed()
    assert set(crawler(cr)[1]) == {"a", "parts/p"}


def test_K6_the_md5_is_of_the_listed_version_and_a_budget_leaves_it_owed(cr):
    assert crawler(cr, "--hash", "--budget-s", "-1")[0] == 1
    with open(os.path.join(cr.data, "clean_full", "gus_dbw", "b.parquet"), "wb") as f:
        f.write(b"LOCAL")
    rc, r = crawler(cr, "--hash")
    assert rc == 1 and r["b"]["local_md5"] == "" and r["b"]["equality"] == "same size, md5 owed"


def test_K6_a_crawler_store_with_no_good_listing_is_named(cr, capsys):
    cr.listed(errors=["clean_full/istat"])
    assert crawler(cr, "--hash")[0] == 1 and "NOT REPORTED, no good listing: istat" in capsys.readouterr().out


def test_K6_the_folders_that_no_source_list_names(cr):
    cr.put("old", "x", r2=None)
    cr.put("old", "y", local=None)
    cr.files["clean_full", "nothing"] = {"local": {}, "r2": {}}
    cr.listed()
    crawler(cr, "--sources", cr.src)
    rows = K.read_tsv(str(cr.t / "crawler.tsv.folders.tsv"), ("folder", "local", "r2", "only_here", "only_r2", "local_bytes"))
    assert [(r["folder"], r["local"], r["r2"], r["only_here"], r["only_r2"], r["local_bytes"]) for r in rows] == [
        ("clean_full/old", "1", "1", "1", "1", "5")]
