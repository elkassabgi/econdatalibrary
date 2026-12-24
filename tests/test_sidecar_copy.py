"""B19 (T0 plan): tools/selfhost/sidecar_copy.py and its base, levelkit.py. Offline; the R2 is tests/_level_fake.py."""
import datetime as dt
import hashlib
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost")]
import _level_fake as F  # noqa: E402
import levelkit as K  # noqa: E402
import sidecar_copy as S  # noqa: E402

from core import cutover, r2_util  # noqa: E402

OLD = dt.datetime(2026, 11, 1, tzinfo=dt.timezone.utc).timestamp()
IMTS = "clean_full/imf_imts_direct/"
UN = "clean_full/unctad_demo/"
CENSUS = "clean_full/census/_census_owed.json"
SPLIT = "clean_full/census/_split_map.json"
SOO = "clean_full/imf_gfssoo_direct/"
IMTS_DIMS, SOO_DIMS = IMTS + "imf_imts_direct.parquet.dims.json", SOO + "imf_gfssoo_direct.parquet.dims.json"
SOO_TAGS, SOO_HOLD = SOO + "_key_tags.json", SOO + "_key_form_hold.json"
GOOD_DIMS, GOOD_TAGS = b'{"key_dims": ["COUNTRY", "FREQ"]}', b'{"tags": {"A.B": ["GFSM14"]}}'
REG = ("census", "imf_imts_direct", "imf_gfssoo_direct", "unctad_demo", "wid", "bfs", "oecd", "statcan", "sdmx_demo")
OTHER = "clean_full/bfs/_rotation.json"
GATE = {"hiddensrc"}
REAL_REGISTRY = K.registry_sources


class Env:
    def __init__(self, tmp):
        self.data, self.out, self.foot = (str(tmp / n) for n in ("data", "out", "foot"))
        self.logs = str(tmp / "logs")
        for d in (self.out, self.foot, self.logs):
            os.makedirs(d)
        self.s3 = F.FakeS3()
        for k in S.LANE_KEYS:
            self.both(k, b'{"lane": 1}')
        for k in ("clean_full/census/a.parquet", IMTS + "imf_imts_direct.parquet", UN + "unctad_demo.parquet",
                  "clean_grouped/sec_edgar/x.parquet", "clean_full/bfs/a.parquet",
                  SOO + "imf_gfssoo_direct.parquet"):
            self.both(k, b"PAR1")
        self.both(IMTS_DIMS, GOOD_DIMS)
        self.both(SOO_DIMS, GOOD_DIMS)
        self.both(SOO_TAGS, GOOD_TAGS)
        for n in ("STOP_DISPATCH", "local_heavy.DONE"):
            open(os.path.join(self.logs, n), "w").close()
        for src in ("census", "imf_imts_direct", "unctad_demo", "imf_gfssoo_direct"):
            self.level(src)

    def local(self, key, body, mtime=OLD):
        p = os.path.join(self.data, *key.split("/"))
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(body)
        os.utime(p, (mtime, mtime))
        return p

    def both(self, key, body):
        self.s3.put(key, body)
        self.local(key, body)

    def read(self, key):
        p = os.path.join(self.data, *key.split("/"))
        return open(p, "rb").read() if os.path.exists(p) else None

    def level(self, src, start=None, **lists):
        d = {"source": src, "behind": [], "r2_only": [], "errors": [], "ahead": [], **lists}
        p = os.path.join(self.foot, src + ".json")
        K.write_json(p, d)
        K.write_json(os.path.join(self.foot, src + ".receipt.json"),
                     {"start_utc": start or K.utcnow(), "json_sha256": K.sha256_file(p)})

    def run(self, *argv, footer=True):
        ap = ["--data", self.data, "--out", self.out, *argv] + (["--footer", self.foot] if footer else [])
        real = K.open_client
        try:
            fresh = F.FakeS3(page=self.s3.page)       # one client for one run, as in use: a lock stays on its client
            fresh.o, fresh.log, fresh.before = self.s3.o, self.s3.log, self.s3.before
            S.K.open_client = lambda ops, pool=24: K.ReadOnlyS3(fresh, ops)
            return S.main(ap)
        finally:
            S.K.open_client = real

    def ready(self):
        import t0_ready
        mine = F.FakeS3(page=self.s3.page)        # its own client, as open_client makes: the lock stays on a client
        mine.o = self.s3.o
        return t0_ready.key_records(self.data, K.ReadOnlyS3(mine, ("ListObjectsV2",)))

    def rows(self, mode, kind):
        return {r["key"]: r for r in K.read_tsv(os.path.join(self.out, f"{mode}.{kind}.tsv"), ("key",))}

    def table(self, mode):
        return self.rows(mode, "table")

    def lines(self, mode):
        return self.rows(mode, "lines")

    def sign(self, what, **kw):
        """--lines for {key: decision}, signed for the files that are there now."""
        p, rows = os.path.join(self.out, "signed.tsv"), []
        for k, d in what.items():
            s = S.side(self.data, k, self.s3.o.get(k) and self.head(k))
            rows.append({"key": k, "decision": d, "reason": "why", "signed_by": "me", "r2_etag": s["r2_etag"],
                         "local_md5": s["local_md5"], **kw})
        K.write_tsv(p, S.LINE, rows)
        return ["--lines", p]

    def head(self, key):
        o = K.list_prefix(K.ReadOnlyS3(self.fresh(), ("ListObjectsV2",)), key)[0]
        return next(x for x in o if x["Key"] == key)

    def fresh(self):
        f = F.FakeS3(page=self.s3.page)
        f.o = self.s3.o
        return f

    def ledger(self):
        with open(os.path.join(self.out, "ledger.jsonl"), encoding="utf-8") as f:
            return [json.loads(x) for x in f]

    def gets(self):
        return [k for op, k in self.s3.log if op == "GetObject"]


REAL_PINNED = dict(S.PINNED)


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(S, "PINNED", {SOO_DIMS: (len(GOOD_DIMS), hashlib.md5(GOOD_DIMS).hexdigest())})
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no" / "CUTOVER"))
    monkeypatch.setattr(K, "registry_sources", lambda path=None: dict.fromkeys(REG))
    real = K.Withheld.__init__
    monkeypatch.setattr(K.Withheld, "__init__", lambda self, gate=None: real(self, GATE))
    return Env(tmp_path)


# ---- the split maps -------------------------------------------------------------------------------------------------
MAPS = pytest.mark.parametrize("src", ["census", "ilostat", "istat", "statcan"])


def _with_store(env, src):
    env.both(f"clean_full/{src}/a.parquet", b"PAR1")
    env.level(src)
    return f"clean_full/{src}/_split_map.json"


@MAPS
@pytest.mark.parametrize("mtime", [OLD, dt.datetime(2027, 1, 1, tzinfo=dt.timezone.utc).timestamp()])
def test_a_split_map_that_is_here_is_never_replaced(env, monkeypatch, src, mtime):
    monkeypatch.setattr(K, "registry_sources", lambda path=None: dict.fromkeys((*REG, "ilostat", "istat")))
    key = _with_store(env, src)
    env.local(key, b'{"t": {"dim": "here"}}', mtime)
    env.s3.put(key, b'{"t": {"dim": "cloud"}}')
    take = [[], env.sign({key: "take-r2"})] + ([["--take-r2", key]] if src == "census" else [])
    for args in take:
        assert env.run("--apply", *args) == (2 if args else 1), args
        assert env.read(key) == b'{"t": {"dim": "here"}}' and key not in env.gets(), args
    assert env.run("--apply", *env.sign({key: "keep-local"})) == 0 and env.read(key) == b'{"t": {"dim": "here"}}'


@pytest.mark.parametrize("src", ["census", "ilostat", "istat"])
def test_a_split_map_that_is_only_on_R2_is_still_copied(env, monkeypatch, src):
    monkeypatch.setattr(K, "registry_sources", lambda path=None: dict.fromkeys((*REG, "ilostat", "istat")))
    key = _with_store(env, src)
    env.s3.put(key, b'{"t": {"dim": "cloud"}}')
    line = env.sign({key: "take-r2"}) if src != "census" else []
    assert env.run("--apply", *line) == 0 and env.read(key) == b'{"t": {"dim": "cloud"}}'
    assert env.run("--verify", *line) == 0, "the signed line stays valid after the copy"


def test_a_split_map_that_appears_during_the_run_is_kept(env):
    env.s3.put(SPLIT, b'{"t": {"dim": "cloud"}}')
    obj = env.head(SPLIT)
    env.local(SPLIT, b'{"t": {"dim": "here"}}')
    assert S.copy_one(env.fresh(), env.data, env.out, SPLIT, obj, [SPLIT]).startswith("KEPT: a split map is here")
    assert env.read(SPLIT) == b'{"t": {"dim": "here"}}'


# ---- the dry run, the copy, the proof --------------------------------------------------------------------------

def test_a_level_store_is_level(env, capsys):
    assert env.run() == 0 and env.run("--verify") == 0
    assert env.gets() == [] and "0 difference(s)" in capsys.readouterr().out


def test_the_dry_run_names_the_difference_and_writes_no_store_file(env, capsys):
    env.s3.put(SPLIT, b'{"d": 1}')
    assert env.run() == 1
    assert env.read(SPLIT) is None and env.gets() == []
    assert SPLIT in capsys.readouterr().out


def test_apply_copies_proves_and_the_second_run_copies_nothing(env):
    env.s3.put(SPLIT, b'{"d": 1}')
    env.local(CENSUS, b"old")
    env.s3.put(CENSUS, b"new!")
    assert env.run("--apply") == 0
    assert (env.read(SPLIT), env.read(CENSUS)) == (b'{"d": 1}', b"new!")
    ev = [(e["event"], e["key"]) for e in env.ledger()]
    assert ev.index(("intent", CENSUS)) < ev.index(("outcome", CENSUS))
    b = [e["backup"] for e in env.ledger() if e["event"] == "intent" and e["key"] == CENSUS][0]
    assert open(b, "rb").read() == b"old"
    n = len(env.gets())
    assert env.run("--apply") == 0 and len(env.gets()) == n                      # resume: nothing to do again
    assert env.run("--verify") == 0


def test_a_planted_md5_mismatch_is_caught(env, capsys):
    env.local(CENSUS, b"old")
    env.s3.put(CENSUS, b"new", etag="0" * 32)              # the bytes that arrive are not the ETag's
    assert env.run("--apply") == 1
    assert env.read(CENSUS) == b"old" and "not R2's ETag" in capsys.readouterr().out
    assert [f for f in os.listdir(os.path.join(env.data, "clean_full", "census")) if ".tmp" in f] == []


def test_same_size_other_bytes_is_a_difference(env):
    env.local(CENSUS, b"aaaa")
    env.s3.put(CENSUS, b"bbbb")
    assert env.run("--verify") == 1


def test_the_proof_reads_the_file_that_was_written(env, monkeypatch):
    """A replace that leaves other bytes on the disk is a failure, whatever the download check said."""
    from core import atomic
    env.s3.put(CENSUS, b"new")

    def bad(tmp, dest, **_k):
        os.remove(tmp)
        env.local(CENSUS, b"xxx")
    monkeypatch.setattr(atomic, "atomic_replace", bad)
    assert env.run("--apply") == 1
    assert [e["proven"] for e in env.ledger() if e["event"] == "outcome"] == [False]


def test_an_object_that_changes_after_the_listing_is_not_copied(env):
    env.s3.put(CENSUS, b"v1")

    def change(op, key):
        if op == "GetObject":
            env.s3.put(CENSUS, b"v2")
    env.s3.before = change
    assert env.run("--apply") == 1 and env.read(CENSUS) is None


def test_a_local_file_that_changes_during_the_copy_is_kept(env):
    env.local(CENSUS, b"old")
    env.s3.put(CENSUS, b"new")
    env.s3.before = lambda op, key: op == "GetObject" and env.local(CENSUS, b"a writer's own change")
    assert env.run("--apply") == 1 and env.read(CENSUS) == b"a writer's own change"


def test_a_newer_local_file_is_a_decision(env):
    env.local(CENSUS, b"local", mtime=F.T0.timestamp() + 5)
    env.s3.put(CENSUS, b"cloud")
    assert env.run("--apply") == 1 and env.read(CENSUS) == b"local"
    assert env.run("--apply", "--take-r2", CENSUS) == 0 and env.read(CENSUS) == b"cloud"
    assert env.run("--apply", "--take-r2", OTHER) == 2


def test_a_multipart_object(env):
    body = os.urandom(3 * F.MIB + 5)
    env.s3.put(CENSUS, body, etag=F.multipart(body, 2 * F.MIB))
    assert env.run("--apply") == 0 and env.read(CENSUS) == body
    env.s3.put(CENSUS, body, etag="1" * 32 + "-2")                              # no part size gives it
    assert env.run("--verify") == 1
    assert K.read_json(os.path.join(env.out, "verify.json"))["copy"][CENSUS] == S.UNJUDGED


def test_a_stopped_run_is_resumed_and_its_temporary_file_is_removed(env, monkeypatch):
    from core import atomic
    env.s3.put(CENSUS, b"new")
    env.s3.put(SPLIT, b"dims")
    real, calls = atomic.atomic_replace, []

    def die(tmp, dest, **k):
        calls.append(dest)
        if len(calls) == 2:
            raise KeyboardInterrupt
        return real(tmp, dest, **k)
    with monkeypatch.context() as m:
        m.setattr(atomic, "atomic_replace", die)
        m.setattr(S.os, "remove", lambda p: None)                               # a killed process cleans nothing
        with pytest.raises(KeyboardInterrupt):
            env.run("--apply")
    left = [e["tmp"] for e in env.ledger() if e["event"] == "temp" and os.path.exists(e["tmp"])]
    assert len(left) == 1
    foreign = env.local("clean_full/census/x.b19-77.tmp", b"not ours")          # not in the ledger: left alone
    assert env.run("--apply") == 1                                              # it stands only here: a person must say
    assert not os.path.exists(left[0]) and os.path.exists(foreign)
    os.remove(foreign)
    assert env.run("--verify") == 0
    assert env.read(CENSUS) == b"new" and env.read(SPLIT) == b"dims"


# ---- the statcan lane files (ruling t) -------------------------------------------------------------------------

@pytest.mark.parametrize("fault", ["differs", "absent locally", "absent on R2", "absent on both", "unjudged"])
def test_a_lane_file_that_is_not_proven_equal_stops_everything(env, fault):
    k = S.LANE_KEYS[1]
    if fault == "differs":
        env.s3.put(k, b'{"lane": 2}')
    if fault in ("absent locally", "absent on both"):
        os.remove(os.path.join(env.data, *k.split("/")))
    if fault in ("absent on R2", "absent on both"):
        del env.s3.o[k]
    if fault == "unjudged":
        env.s3.o[k]["etag"] = "2" * 32 + "-3"
    before = env.read(k)
    env.s3.put(CENSUS, b"new")
    assert env.run("--apply") == 3
    assert env.gets() == [] and env.read(CENSUS) is None and env.read(k) == before
    assert env.run() == 1


def test_no_statcan_key_can_be_in_the_copy_list(monkeypatch):
    monkeypatch.setitem(S.FIXED, "statcan", ("_lane_state.json",))
    with pytest.raises(K.Refused):
        S.copy_list([])


# ---- the store that the sidecar describes ----------------------------------------------------------------------

@pytest.mark.parametrize("fault", ["behind", "r2_only", "errors", "ahead", "old", "absent", "edited", "other"])
def test_a_sidecar_is_not_copied_beside_a_store_that_is_not_level(env, fault):
    rel = UN + "unctad_demo.parquet.release.json"
    env.s3.put(rel, b'{"token": "new"}')
    p = os.path.join(env.foot, "unctad_demo.json")
    if fault in ("behind", "r2_only", "errors", "ahead"):
        env.level("unctad_demo", **{fault: [["unctad_demo", 1, 2]]})
    elif fault == "old":
        env.level("unctad_demo", start="2026-12-01T00:00:00Z")
    elif fault == "absent":
        os.remove(p)
    elif fault == "edited":
        with open(p, "a") as f:
            f.write(" ")
    else:
        env.level("unctad_demo", source="census")
    assert env.run("--apply") == 1 and env.read(rel) is None
    assert env.run("--apply", "--allow-ahead", "unctad_demo") == (0 if fault == "ahead" else 1)


def test_owed_marks_go_first_and_release_records_last(env):
    for n in ("unctad_demo.parquet.release.json", "_unctad_owed.json", "unctad_demo.parquet.keyshape.json"):
        env.s3.put(UN + n, b"{}")
    env.s3.put(CENSUS, b"{}")
    env.s3.put("clean_full/wid/_country_vintage.json", b"{}")
    env.local("clean_full/wid/a.parquet", b"PAR1")
    env.level("wid")
    assert env.run("--apply") == 0
    assert [S.order(k) for k in env.gets()] == [0, 0, 1, 3, 3]


# ---- the key records: .dims.json, _key_tags.json, _key_form_hold.json -------------------------------------------

def lose(env, key, side):
    if side in ("local", "both"):
        os.remove(os.path.join(env.data, *key.split("/")))
    if side in ("r2", "both"):
        del env.s3.o[key]


@pytest.mark.parametrize("key", [IMTS_DIMS, SOO_DIMS, SOO_TAGS])
@pytest.mark.parametrize("side", ["local", "r2", "both"])
def test_a_planted_missing_record_fails_verify_and_refuses_READY(env, key, side):
    assert env.run("--verify") == 0 and env.ready()[0] is True
    lose(env, key, side)
    assert env.run("--verify") == 1
    ok, why = env.ready()
    assert ok is False and key in why


def test_apply_brings_every_record_of_every_registry_store_with_its_proof(env):
    more = "clean_full/sdmx_demo/deep.parquet"
    env.both(more, b"PAR1")
    env.level("sdmx_demo")
    env.s3.put(more + ".dims.json", GOOD_DIMS)                                  # a store that is not of the IMF
    env.s3.put(SOO_HOLD, b'{"why": "wait"}')
    for k in (IMTS_DIMS, SOO_DIMS, SOO_TAGS):
        lose(env, k, "local")
    assert env.ready()[0] is False
    assert env.run("--apply") == 0 and env.ready()[0] is True
    v = K.read_json(os.path.join(env.out, "apply.json"))
    assert v["record_counts"] == {"required": 3, "required_equal": 3, "accepted_absent": 0, "on_r2": 5, "local": 5, "equal": 5}
    for k in (IMTS_DIMS, SOO_DIMS, SOO_TAGS, SOO_HOLD, more + ".dims.json"):
        x = v["records"][k]
        assert (x["r2_size"], x["r2_etag"]) == (x["local_size"], x["local_md5"]) and env.read(k) == env.s3.o[k]["body"]


@pytest.mark.parametrize("key,body", [(SOO_DIMS, b""), (SOO_DIMS, b"{}"), (SOO_DIMS, b'{"key_dims": []}'),
                                      (SOO_DIMS, b'{"key_dims": [1]}'), (SOO_DIMS, b"[]"), (SOO_TAGS, b"{}"),
                                      (SOO_TAGS, b'{"tags": []}'), (SOO_TAGS, b'{"tags": {')])
def test_a_record_that_is_equal_but_useless_is_not_a_pass(env, key, body):
    env.both(key, body)
    assert env.run("--verify") == 1 and env.ready()[0] is False


@pytest.mark.parametrize("key", [SOO_HOLD, "clean_full/bfs/_key_tags.json", "clean_full/bfs/a.parquet.dims.json",
                                 "clean_full/bfs/_other_owed.json", "clean_grouped/sec_edgar/_x.json"])
def test_N1_a_file_that_is_only_here_is_seen(env, key, capsys):
    assert env.run("--verify") == 0
    env.local(key, b'{"tags": {}}')
    assert env.run("--verify") == 1 and key in capsys.readouterr().out


def test_T26_no_free_pass_for_a_store_that_this_computer_writes(env, monkeypatch):
    reg = {**dict.fromkeys(REG), "bfs": {"sources": ["bfs"], "local": True, "paused": False}}
    monkeypatch.setattr(K, "registry_sources", lambda path=None: reg)
    key = "clean_full/bfs/_progress.json"
    env.local(key, b"{}")
    assert env.run("--verify") == 1 and env.table("verify")[key]["route"] == "local"
    assert env.run("--verify", *env.sign({key: "keep-local"})) == 0
    hold = "clean_full/bfs/_key_form_hold.json"
    env.local(hold, b"{}")                                                       # a key record cannot be signed away
    assert env.run("--verify", *env.sign({key: "keep-local", hold: "keep-local"})) == 1


def test_the_soo_record_must_be_the_one_after_the_key_fold(env):
    assert REAL_PINNED == {SOO_DIMS: (158, "9e88e2f3c6a74799e9ca23343993c1e4")}
    assert env.run("--verify") == 0
    env.both(SOO_DIMS, b'{"key_dims": ["COUNTRY", "FREQ", "OLD"]}')              # equal on both sides, and usable
    assert env.run("--verify") == 1
    ok, why = env.ready()
    assert ok is False and S.NOT_PINNED in why


@pytest.mark.parametrize("fault", [None, "not paused", "no parquet here", "no parquet on R2", "record here",
                                   "record on R2", "another store"])
def test_two_paused_stores_may_lack_the_dims_record_on_both_sides(env, monkeypatch, fault):
    st = "imf_bop_direct" if fault == "another store" else "imf_fdi_direct"
    pq = f"clean_full/{st}/{st}.parquet"
    reg = {**dict.fromkeys(REG), st: {"sources": [st], "local": False, "paused": fault != "not paused"}}
    monkeypatch.setattr(K, "registry_sources", lambda path=None: reg)
    env.both(pq, b"PAR1")
    if fault == "no parquet here":
        os.remove(os.path.join(env.data, *pq.split("/")))
    elif fault == "no parquet on R2":
        del env.s3.o[pq]
    elif fault == "record here":
        env.local(pq + ".dims.json", GOOD_DIMS)
    elif fault == "record on R2":
        env.s3.put(pq + ".dims.json", GOOD_DIMS)
    ok, why = env.ready()
    assert ok is (fault is None) and env.run("--verify") == (0 if ok else 1)
    if ok:
        assert "1 accepted as absent" in why
        lose(env, SOO_TAGS, "both")                                              # no exception for the tag file
        assert env.ready()[0] is False


def test_the_registry_says_which_source_is_paused():
    reg = REAL_REGISTRY()
    assert all(reg[s]["paused"] is True for s in S.MAY_LACK_DIMS)


def test_an_older_footer_is_taken_only_with_the_receipt_of_the_hold(env, tmp_path):
    env.s3.put(CENSUS, b"{}")
    env.level("census", start=(dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=20)).isoformat())
    assert env.run("--apply") == 1 and env.read(CENSUS) is None
    assert env.run("--apply", "--max-age-h", "24") == 2
    hold = str(tmp_path / "hold.txt")
    open(hold, "w").close()
    assert env.run("--apply", "--max-age-h", "24", "--hold-receipt", hold) == 2  # an empty file proves nothing
    with open(hold, "w") as f:
        f.write("held")
    assert env.run("--apply", "--max-age-h", "19", "--hold-receipt", hold) == 1 and env.read(CENSUS) is None
    assert env.run("--apply", "--max-age-h", "24", "--hold-receipt", hold) == 0 and env.read(CENSUS) == b"{}"
    assert K.read_json(os.path.join(env.out, "apply.json"))["hold"]["sha256"] == K.sha256_file(hold)


def test_an_edited_record_is_a_difference(env):
    env.local(SOO_TAGS, GOOD_TAGS.replace(b"14", b"01"))
    assert env.run("--verify") == 1 and env.ready()[0] is False


def test_a_store_with_a_live_writer_is_not_opened_in_the_dry_run(env, monkeypatch, capsys):
    k = "clean_full/bfs/_other.json"
    env.both(k, b"{}")
    seen = []
    real = K.file_matches_etag
    monkeypatch.setattr(S.K, "file_matches_etag", lambda p, e: seen.append(os.path.basename(p)) or real(p, e))
    assert env.run("--no-read", "bfs") == 1 and "_other.json" not in seen
    out = capsys.readouterr().out
    assert [x for x in out.splitlines() if k in x and "unjudged" in x]
    assert env.run("--no-read", "bfs", "--verify") == 2 and env.run("--no-read", "bfs", "--apply") == 2


def test_a_file_that_appears_during_the_copy_is_not_replaced(env):
    env.s3.put(CENSUS, b"theirs")
    env.s3.before = lambda op, k: op == "GetObject" and k == CENSUS and env.local(CENSUS, b"mine")
    assert env.run("--apply") == 1 and env.read(CENSUS) == b"mine"


def test_a_record_of_no_store_is_named_and_not_copied(env, capsys):
    stage = SOO + "_staging_x.parquet.dims.json"                                # its parquet is gone
    alien = "clean_full/notserved/a.parquet"                                    # not in the registry
    env.s3.put(stage, GOOD_DIMS)
    env.both(alien, b"PAR1")
    env.level("notserved")                                                      # nothing but the registry keeps it out
    env.s3.put(alien + ".dims.json", GOOD_DIMS)
    assert env.run("--apply") == 1 and env.gets() == []
    out = capsys.readouterr().out
    assert stage in out and alien + ".dims.json" in out


def test_an_IMF_store_that_R2_lost_whole_is_still_asked_for(env):
    for k in [k for k in env.s3.o if k.startswith(SOO)]:
        del env.s3.o[k]
    assert env.ready()[0] is False and env.run("--verify") == 1


def test_the_READY_check_on_the_real_registry_and_its_place():
    import t0_ready
    assert ("key-records", t0_ready.key_records) in t0_ready.CHECKS
    must = S.required_records(REAL_REGISTRY())
    with open(os.path.join(ROOT, "updater", "registry.yaml"), encoding="utf-8") as f:
        import re
        ids = re.findall(r"^- source_id: (imf_[a-z0-9]+_direct)\s*$", f.read(), re.M)
    assert len(must) == len(ids) + 1 and SOO_TAGS in must and len(ids) > 40
    assert S.ready_check("x", None, gate=GATE, reg={"census": {}})[0] is False  # nothing to check is not a pass


# ---- the other objects, absent files, names --------------------------------------------------------------------

def test_T26_another_object_is_never_copied_without_a_signed_line(env, capsys):
    env.s3.put(OTHER, b"{}")
    env.level("bfs")
    assert env.run("--apply") == 1 and env.read(OTHER) is None and OTHER in capsys.readouterr().out
    for blank in ("decision", "reason", "signed_by"):
        assert env.run("--apply", *env.sign({OTHER: "take-r2"}, **{blank: ""})) == 1 and env.read(OTHER) is None
    assert env.run("--verify", *env.sign({OTHER: "take-r2"})) == 1               # signed is not done
    assert env.run("--apply", *env.sign({OTHER: "take-r2"})) == 0 and env.read(OTHER) == b"{}"


def test_T26_take_r2_replaces_an_older_and_a_newer_file_with_a_backup(env):
    env.level("bfs")
    for when in (OLD, F.T0.timestamp() + 999):
        env.s3.put(OTHER, b"cloud")
        env.local(OTHER, b"here!", when)
        line = env.sign({OTHER: "take-r2"})
        env.s3.put(OTHER, b"later")                                              # R2 went on: the line stays good
        assert env.run("--apply", *line) == 0 and env.read(OTHER) == b"later"
        assert env.ledger()[-1]["proven"] is True
        with open([e for e in env.ledger() if e["event"] == "intent"][-1]["backup"], "rb") as f:
            assert f.read() == b"here!"
        assert K.read_json(os.path.join(env.out, "apply.json"))["old_lines"] == [OTHER]


def test_T26_take_r2_needs_a_level_store_and_makes_the_folder_below_it(env):
    key = "clean_full/bfs/_repull/a/00000.chunk"
    env.s3.put(key, b"part")
    assert env.run("--apply", *env.sign({key: "take-r2"})) == 1 and env.read(key) is None    # no footer result
    env.level("bfs", behind=[["x", 1, 2]])
    assert env.run("--apply", *env.sign({key: "take-r2"})) == 1 and env.read(key) is None
    env.level("bfs")
    assert env.run("--apply", *env.sign({key: "take-r2"})) == 0 and env.read(key) == b"part"


@pytest.mark.parametrize("decision,here,cloud,ok", [
    ("keep-local", b"a", b"b", True), ("keep-local", b"a", None, True), ("keep-local", None, b"b", False),
    ("leave-on-r2", None, b"b", True), ("leave-on-r2", b"a", b"b", False), ("leave-on-r2", b"a", None, False),
    ("moved-aside", b"a", b"b", False), ("moved-aside", b"a", None, False), ("moved-aside", None, b"b", True),
    ("take-r2", b"a", None, False)])
def test_T26_each_decision_fits_its_state_only(env, decision, here, cloud, ok):
    if here:
        env.local(OTHER, here)
    if cloud:
        env.s3.put(OTHER, cloud)
    assert env.run("--verify", *env.sign({OTHER: decision})) == (0 if ok else 1)


@pytest.mark.parametrize("decision", ["keep-local", "leave-on-r2", "moved-aside", "take-r2"])
@pytest.mark.parametrize("side", ["here", "cloud"])
def test_T26_a_line_is_void_when_the_file_changed(env, decision, side, capsys):
    env.level("bfs")
    env.s3.put(OTHER, b"cloud")
    if decision in ("keep-local", "take-r2"):
        env.local(OTHER, b"here!")
    line = env.sign({OTHER: decision})
    env.local(OTHER, b"other") if side == "here" else env.s3.put(OTHER, b"third")
    rc = env.run("--apply", *line)
    if (decision, side) == ("take-r2", "cloud"):
        assert rc == 0 and env.read(OTHER) == b"third"
    else:
        assert rc == 1 and env.gets() == []
        assert decision == "moved-aside" and side == "here" or "VOID" in capsys.readouterr().out
        kept = env.lines("apply")[OTHER]["decision"]                             # a void line is not offered again
        assert kept == ("moved-aside" if (decision, side) == ("moved-aside", "here") else "")


def test_T26_a_take_r2_line_stays_signed_when_only_R2_changed(env, capsys):
    env.s3.put(OTHER, b"cloud")
    env.local(OTHER, b"here!")
    line = env.sign({OTHER: "take-r2"})
    env.s3.put(OTHER, b"third")
    assert env.run("--verify", *line) == 1 and "VOID" not in capsys.readouterr().out
    assert env.lines("verify")[OTHER]["signed_by"] == "me"
    env.local(OTHER, b"other")
    assert env.run("--verify", *line) == 1 and env.lines("verify")[OTHER]["signed_by"] == ""


def test_T26_old_lines_are_named_and_stop_nothing(env, capsys):
    env.both(OTHER, b"{}")
    gone = "clean_full/bfs/gone.json"
    assert env.run("--verify", *env.sign({OTHER: "keep-local", gone: "keep-local"})) == 0
    text = capsys.readouterr().out
    assert f"OLD LINE  {OTHER}" in text and f"OLD LINE  {gone}" in text
    for k in ("clean_full/hiddensrc/a.json", "clean_full/hiddensrc_log.txt"):
        assert env.run("--verify", *env.sign({k: "keep-local"})) == 1
        text = capsys.readouterr().out
        assert "OLD LINE  (a withheld name)" in text and "hiddensrc" not in text


def test_T26_a_wrong_list_is_refused(env):
    env.s3.put(OTHER, b"{}")
    assert env.run("--verify", *env.sign({OTHER: "yes"})) == 2
    assert env.run("--verify", *env.sign({"clean_full/statcan/_incr_state.json": "take-r2"})) == 2
    line = env.sign({OTHER: "leave-on-r2"})
    with open(line[1]) as f:
        rows = f.readlines()
    with open(line[1], "w") as f:
        f.writelines([*rows, rows[-1]])
    assert env.run("--verify", *line) == 2


def test_T26_the_lines_of_a_dry_run_can_be_signed_and_every_object_has_its_size(env):
    env.s3.put(OTHER, b"four")
    env.local("clean_full/bfs/mine.sdmx.tmp", b"12345")
    assert env.run() == 1
    t, n = env.table("plan"), env.lines("plan")
    assert set(n) == {OTHER, "clean_full/bfs/mine.sdmx.tmp"} and set(n) < set(t) and set(S.LANE_KEYS) < set(t)
    assert (t[OTHER]["r2_size"], t[OTHER]["local_size"], t[OTHER]["route"]) == ("4", "", "cloud")
    r = t["clean_full/bfs/mine.sdmx.tmp"]
    assert (r["r2_size"], r["local_size"], r["local_md5"], r["local_utc"]) == (
        "", "5", hashlib.md5(b"12345").hexdigest(), "2026-11-01T00:00:00Z")
    p = os.path.join(env.out, "plan.lines.tsv")
    rows = K.read_tsv(p, S.LINE)
    for r in rows:
        r.update(decision="leave-on-r2" if r["key"] == OTHER else "keep-local", reason="why", signed_by="me")
    K.write_tsv(p, list(rows[0]), rows)
    assert env.run("--verify", "--lines", p) == 0


ROOT_FILE = "clean_full/_sec_edgar_incr_state.json"


def test_T26_a_state_file_that_lies_directly_below_the_root(env):
    env.s3.put(ROOT_FILE, b"{}")
    assert env.run() == 1 and env.table("plan")[ROOT_FILE]["state"] == S.R2_ONLY
    line = env.sign({ROOT_FILE: "take-r2"})
    env.level("edgar_13f")
    assert env.run("--apply", *line) == 1 and env.read(ROOT_FILE) is None         # it describes two stores
    env.level("edgar_insider")
    assert env.run("--apply", *line) == 0 and env.read(ROOT_FILE) == b"{}"
    other = "clean_full/_unknown.json"
    env.s3.put(other, b"{}")
    assert env.run("--apply", *env.sign({other: "take-r2"})) == 1 and env.read(other) is None
    assert env.run("--verify", *env.sign({other: "leave-on-r2"})) == 0


def test_T26_a_withheld_name_in_a_root_level_file_is_not_shown(env, capsys):
    env.s3.put("clean_full/_hiddensrc_state.json", b"{}")
    assert env.run() == 1
    text = capsys.readouterr().out + open(os.path.join(env.out, "plan.table.tsv"), encoding="utf-8").read()
    assert "hiddensrc" not in text and "not judged): YES" in text


def test_absent_on_R2_is_listed_and_a_file_that_is_only_local_is_a_difference(env):
    assert env.run() == 0
    assert K.read_json(os.path.join(env.out, "plan.json"))["copy"][CENSUS] == S.ABSENT_BOTH
    env.local(CENSUS, b"{}")
    assert env.run() == 1 and env.read(CENSUS) == b"{}"


def test_a_withheld_name_gives_YES_only_and_is_not_a_pass(env, capsys):
    env.s3.put("clean_full/hiddensrc/_rotation.json", b"{}")
    assert env.run() == 1
    text = capsys.readouterr().out + open(os.path.join(env.out, "plan.json"), encoding="utf-8").read()
    assert "hiddensrc" not in text and "not judged): YES" in text
    assert env.run("--withheld-reviewed") == 0


# ---- refusals --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("name,present", [("STOP_DISPATCH", False), ("local_heavy.DONE", False),
                                          ("local_heavy.lock", True), ("statcan_writer.lock", True)])
def test_apply_needs_the_writers_held(env, name, present):
    p = os.path.join(env.logs, name)
    open(p, "w").close() if present else os.remove(p)
    env.s3.put(CENSUS, b"{}")
    asked = []
    env.s3.before = lambda op, k: asked.append(op)
    assert env.run("--apply") == 2 and env.read(CENSUS) is None and not asked  # refused before the first request
    assert env.run() == 1                                                       # the dry run may run


def test_a_writer_that_starts_in_the_middle_stops_the_copy(env):
    env.s3.put(CENSUS, b"{}")
    env.s3.put(SPLIT, b"{}")
    env.s3.before = lambda op, k: op == "GetObject" and open(os.path.join(env.logs, "local_heavy.lock"), "w").close()
    assert env.run("--apply") == 2 and len(env.gets()) == 1


def test_refused_after_the_flag_before_any_request(env, tmp_path, monkeypatch):
    flag = tmp_path / "CUTOVER"
    flag.write_text("")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(flag))
    for mode in ([], ["--apply"], ["--verify"]):
        with pytest.raises(cutover.CutoverRefused):
            env.run(*mode)
    assert env.s3.log == []


@pytest.mark.parametrize("root", K.ROOTS)
def test_an_empty_listing_is_not_a_level_store(env, root):
    for k in [k for k in env.s3.o if k.startswith(root)]:
        del env.s3.o[k]
    assert env.run() == 2


def test_a_listing_that_is_cut_raises(env, monkeypatch):
    real = F.FakeS3.list_objects_v2
    monkeypatch.setattr(F.FakeS3, "list_objects_v2", lambda *a, **k: {**real(*a, **k), "NextContinuationToken": None})
    with pytest.raises(RuntimeError, match="continuation"):
        env.run()


@pytest.mark.parametrize("key", ["clean_full/../x.json", "clean_full/a/..\\b", "clean_full/a/C:x", "series/a/b",
                                 "clean_full/a/b.parquet", "clean_full/a"])
def test_a_key_that_leaves_the_store_is_refused(tmp_path, key):
    with pytest.raises(K.Refused):
        S.local_path(str(tmp_path), key)


# ---- the read-only client, on the PRODUCTION factory (R1731) ----------------------------------------------------

@pytest.fixture
def prod(tmp_path, monkeypatch):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no" / "CUTOVER"))
    monkeypatch.delenv("ECON_R2_REPO", raising=False)
    monkeypatch.setattr(r2_util, "read_key_creds", lambda: {"endpoint": "http://127.0.0.1:9", "key": "k",
                                                            "secret": "s", "mode": "read-key"})
    monkeypatch.setattr(r2_util, "creds", lambda write=False: pytest.fail("the fallback key was asked for"))


def test_the_production_client_cannot_write_or_do_what_it_was_not_opened_for(prod):
    c = K.open_client(("ListObjectsV2", "HeadObject"))
    raw = c._client
    for op, kw in (("put_object", {"Body": b""}), ("delete_object", {}), ("get_object", {})):
        with pytest.raises(K.WriteRefused):
            getattr(raw, op)(Bucket="b", Key="k", **kw)                         # lock 2: the hook on the real client
        with pytest.raises(K.WriteRefused):
            getattr(c, op)(Bucket="b", Key="k", **kw)                           # lock 1: the wrapper
    assert c.counts == {"list": 0, "head": 0, "get": 0}
    assert raw.meta.config.max_pool_connections == 24
    with pytest.raises(K.WriteRefused):
        K.ReadOnlyS3(raw, ("PutObject",))
    with pytest.raises(K.WriteRefused):
        K.ReadOnlyS3(object())


def test_error_code_never_carries_the_message():
    assert K.error_code(F.ClientErr(503)) == "503" and K.error_code(OSError("https://x")) == "OSError"


def test_the_store_roots_are_footer_diffs():
    from tools import footer_diff
    assert K.ROOTS == footer_diff.ROOTS and K.BUCKET == footer_diff.BUCKET


def test_no_member_of_the_gate_in_the_level_tools():
    """R888, against the REAL gate: a source id as a whole word in one of these files."""
    import re

    from core import gen_denylist
    files = [os.path.join(ROOT, "tools", "selfhost", n) for n in os.listdir(os.path.join(ROOT, "tools", "selfhost"))
             if n in ("levelkit.py", "sidecar_copy.py", "ahead_list.py", "level_proof.py", "footer_runs.py")]
    files += [os.path.join(ROOT, "tests", n) for n in os.listdir(os.path.join(ROOT, "tests"))
              if n in ("_level_fake.py", "test_sidecar_copy.py", "test_ahead_list.py", "test_level_proof.py",
                       "test_footer_runs.py")]
    words = set()
    for f in files:
        with open(f, encoding="utf-8") as fh:
            words |= set(re.findall(r"[a-z0-9_]+", fh.read().lower()))
    carries = bool(words & {g.lower() for g in gen_denylist.committed_gate()})
    assert not carries
