"""B20 (T0 plan): tools/selfhost/ahead_list.py. Offline; the R2 is tests/_level_fake.py."""
import argparse
import os
import sys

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
                                         relist=True, max_age_h=6.0, only=[], no_md5=[]), **kw})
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


def test_K3_build_takes_no_listing_from_before_the_round(dec):
    K.write_json(os.path.join(dec.scan, "round.json"), {"start_utc": "2026-12-05T02:00:00Z"})
    dec.build()
    assert {r["kind"] for r in dec.rows()} == {"unjudged"}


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

def footer(folder, store, **lists):
    d = {"source": store, "root": "clean_full", "same": 1, "behind": [], "ahead": [], "r2_only": [], "local_only": [],
         "errors": [], **lists}
    d = {k: v for k, v in d.items() if v is not None}
    p = os.path.join(folder, store + ".json")
    K.write_json(p, d)
    K.write_json(os.path.join(folder, store + ".receipt.json"),
                 {"store": store, "state": "done", "start_utc": RUN, "json_sha256": K.sha256_file(p)})


RUN, LISTED = "2026-12-05T00:00:00Z", "2026-12-05T01:00:00Z"             # the files are of 2026-12-01 (LM)
FILES = {"aa": ("t/x", "r"), "ll": ("y",)}


class Dec:
    def __init__(self, tmp):
        self.f, self.c, self.src, self.out = (str(tmp / n) for n in ("footer", "content", "sources.json", "d.tsv"))
        os.makedirs(self.f)
        os.makedirs(self.c)
        self.data, self.scan = str(tmp / "data"), str(tmp / "scan")
        os.makedirs(os.path.join(self.scan, "list"))
        for st, names in FILES.items():
            for n in names:
                self.touch(st, n)
            self.listing(st)
        K.write_json(self.src, {"stores": [{"store": "aa", "content_set": True}, {"store": "ll", "content_set": False}]})
        footer(self.f, "aa", ahead=[["t/x", 10, 8]])
        footer(self.f, "ll", ahead=[["y", 5, 4]])
        footer(self.c, "aa", ahead=[["t/x", 10, 8]], revised=[["r", 3, 3, "fl", "fr", "2026-12-01T00:00:00Z"]])

    def touch(self, st, n, body=b"local", ns=int(LM) * 10**9):
        p = os.path.join(self.data, "clean_full", st, *(n + ".parquet").split("/"))
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(body)
        os.utime(p, ns=(ns, ns))

    def listing(self, st, etag="e1", lm=LM, utc=LISTED, **kw):
        """What `scan --relist` would write now."""
        local = A.local_parquets(os.path.join(self.data, "clean_full", st))
        K.write_json(A._part(self.scan, "list", "clean_full", st),
                     {"v": A.LISTING, "root": "clean_full", "store": st, "utc": utc, "error": None, "local": local,
                      "r2": {n: [9, etag, lm] for n in local}, **kw})

    def build(self, previous=None, may=lambda *a: False):
        return A.build(argparse.Namespace(sources=self.src, footer=self.f, content=self.c, data=self.data,
                                          scan=self.scan, out=self.out, previous=previous), may_replace=may)

    def check(self):
        return A.main(["check", "--decisions", self.out, "--data", self.data])

    def again(self, tmp):
        """The second build after the hold, with the signed list as --previous."""
        old = str(tmp / "old.tsv")
        os.replace(self.out, old)
        rc = self.build(previous=old)
        return rc, [r["name"] for r in self.rows() if not A.is_signed(r)]

    def rows(self):
        return K.read_tsv(self.out, A.COLS)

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
    dec.build(may=lambda *a: True)
    assert [r["kind"] for r in dec.rows()] == ["ahead", "ahead"]


@pytest.mark.parametrize("field,value", [("decision", ""), ("decision", "yes"), ("reason", ""), ("signed_by", ""),
                                         ("signed_utc", ""), ("signed_utc", "2026-12-01T00:00:00"),
                                         ("signed_utc", "2999-01-01T00:00:00Z")])
def test_a_half_signed_row_is_open(dec, field, value):
    dec.build()
    dec.sign(**{field: value})
    assert dec.check() == 1


@pytest.mark.parametrize("fault", ["absent", "not json", "no key", "other source", "errors", "no revised"])
def test_what_cannot_be_read_is_a_row_that_nobody_can_sign(dec, fault):
    p = os.path.join(dec.f, "ll.json")
    if fault == "absent":
        os.remove(p)
    elif fault == "not json":
        with open(p, "w") as f:
            f.write("{")
    elif fault == "no key":
        footer(dec.f, "ll", ahead=None)
    elif fault == "other source":
        footer(dec.f, "ll", source="zz")
    elif fault == "errors":
        footer(dec.f, "ll", errors=[["y", "R2 X"]])
    else:
        footer(dec.c, "aa")
    dec.build()
    dec.sign()
    assert dec.check() == 1


def test_a_signature_goes_with_its_evidence_only(dec, tmp_path):
    dec.build()
    dec.sign()
    footer(dec.f, "ll", ahead=[["y", 6, 4]])                                     # the local file got a row more
    assert dec.again(tmp_path) == (1, ["y"])


def test_a_signature_stays_when_nothing_changed(dec, tmp_path):
    dec.build()
    dec.sign()
    dec.listing("ll", utc="2026-12-05T09:00:00Z")                                # a second scan, the same files
    assert dec.again(tmp_path) == (0, []) and dec.check() == 0


@pytest.mark.parametrize("change", ["size", "time", "time by 100 ns", "etag"])
def test_K1_an_old_take_r2_is_void_when_the_file_changed_and_the_rows_did_not(dec, tmp_path, change, capsys):
    dec.build()
    dec.sign(decision="take-r2")
    if change == "size":
        dec.touch("ll", "y", b"local, but longer")
    elif change == "time":
        dec.touch("ll", "y", ns=int(LM + 60) * 10**9)
    elif change == "time by 100 ns":
        dec.touch("ll", "y", ns=int(LM) * 10**9 + 100)
    dec.listing("ll", etag="e2" if change == "etag" else "e1")
    assert dec.check() == (0 if change == "etag" else 1)                          # check sees the local side
    assert dec.again(tmp_path) == (1, ["y"])
    assert "VOID  ll  ahead  y" in capsys.readouterr().out
    assert K.read_json(dec.out + ".receipt.json")["signatures_void"] == [["ll", "ahead", "y"]]


def test_a_signature_of_a_list_without_versions_is_void(dec, tmp_path):
    dec.build()
    dec.sign(local_size="", local_mtime_ns="", r2_etag="")
    assert dec.again(tmp_path)[0] == 1


@pytest.mark.parametrize("fault,why", [
    ("old listing", "older than the footer run"), ("old form", "no good listing"), ("no listing", "no good listing"),
    ("listing error", "no good listing"), ("local moved", "changed after the listing"), ("local gone", "FileNotFound"),
    ("local late", "after the footer run began"), ("r2 late", "after the footer run began"),
    ("r2 gone", "on both sides"), ("no receipt", "FileNotFound"), ("other json", "no good run receipt")])
def test_a_version_that_cannot_be_shown_gives_a_row_that_nobody_can_sign(dec, fault, why):
    late = K.parse_utc(RUN).timestamp() + 60
    if fault == "old listing":
        dec.listing("ll", utc=RUN)
    elif fault == "old form":
        dec.listing("ll", v=1)
    elif fault == "no listing":
        os.remove(A._part(dec.scan, "list", "clean_full", "ll"))
    elif fault == "listing error":
        dec.listing("ll", error="503")
    elif fault == "local moved":
        dec.touch("ll", "y", b"more than before")
    elif fault == "local gone":
        os.remove(os.path.join(dec.data, "clean_full", "ll", "y.parquet"))
    elif fault == "local late":
        dec.touch("ll", "y", ns=int(late) * 10**9)
        dec.listing("ll")
    elif fault == "r2 late":
        dec.listing("ll", lm=late)
    elif fault == "r2 gone":
        dec.listing("ll", r2={})
    elif fault == "no receipt":
        os.remove(os.path.join(dec.f, "ll.receipt.json"))
    else:
        K.write_json(os.path.join(dec.f, "ll.receipt.json"), {"state": "done", "start_utc": RUN, "json_sha256": "0"})
    dec.build()
    row = [r for r in dec.rows() if r["name"] == "y"][0]
    assert row["kind"] == "unjudged" and why in row["detail"]
    dec.sign()
    assert dec.check() == 1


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
    footer(dec.f, "aa")
    footer(dec.f, "ll")
    footer(dec.c, "aa", revised=[])
    assert dec.build() == 0 and dec.check() == 0
    K.write_json(dec.src, {"stores": []})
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
