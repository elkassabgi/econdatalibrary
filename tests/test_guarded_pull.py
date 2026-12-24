"""SB2 (T0 plan): tools/selfhost/guarded_pull.py and the `gate` of tools/mirror_sync.sync_source.

Offline. R2 is tests/_level_fake.py with If-Match; every line of mirror_sync runs, on real parquet files. Each
condition of the plan (P1 to P4), of Round 34 (M2, M3) and of Round 35 (N1 to N6) has a test that a planted fault in
the tool turns red (the list of faults is in the PR)."""
import argparse
import collections
import datetime as dt
import io
import json
import os
import shutil
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost")]
import _level_fake as F  # noqa: E402
import ahead_list as A  # noqa: E402
import evidence as E  # noqa: E402
import guarded_pull as G  # noqa: E402
import levelkit as K  # noqa: E402
from core import cutover  # noqa: E402
from tools import footer_diff as fd  # noqa: E402
from tools import mirror_sync as ms  # noqa: E402

CLOUD, LOCAL, NOREG = "cloudsrc", "localsrc", "noregsrc"
OLD = 1790000000 * 10**9 + 123456700                                    # the time of every local file, before F.T0
MANY = 10**15


def table(vals, keys=None, extra=None):
    n = len(vals)
    t = {"series_key": keys or [f"S{i:03d}" for i in range(n)],
         "obs_date": [f"2026-01-{1 + i % 28:02d}" for i in range(n)], "value": [float(v) for v in vals]}
    return pa.table({**t, **(extra or {})})


def body(t):
    b = io.BytesIO()
    pq.write_table(t, b)
    return b.getvalue()


def result(f):
    """What f gives, or the error that it raises: a test can then assert on both."""
    try:
        return f()
    except (Exception, SystemExit) as e:                                  # noqa: BLE001
        return e


class S3(F.FakeS3):
    """R2 answers 412 when the object is not the one that If-Match names."""

    def get_object(self, Bucket, Key, IfMatch=None, **k):  # noqa: N803
        self.gets.append((Key, IfMatch))
        if IfMatch is not None and IfMatch.strip('"') != self.o[Key]["etag"]:
            raise F.ClientErr(412)
        return super().get_object(Bucket=Bucket, Key=Key, **k)


class World:
    def __init__(self, tmp):
        self.repo, self.bl = str(tmp / "repo"), str(tmp / "bl")
        self.out, self.list, self.quiet = self.bl + "/pull", self.bl + "/pull.tsv", str(tmp / "QUIET")
        for d in ("data/clean_full", "data/clean_grouped", "logs", "updater"):
            os.makedirs(os.path.join(self.repo, d))
        os.makedirs(self.bl)
        with open(self.repo + "/updater/registry.yaml", "w", encoding="utf-8") as f:
            f.write(f"sources:\n- source_id: {CLOUD}\n- source_id: {LOCAL}\n  run_location: local\n- source_id: cbs_nl\n")
        self.s3, self.rows, self.free = S3(), [], lambda p: MANY
        self.s3.gets = []

    def path(self, src, name="a"):
        return os.path.join(self.repo, "data", "clean_full", src, *(name + ".parquet").split("/"))

    def put(self, src, name, local, r2, kind=None, etag=None, r2_body=None, **row):
        """One file on both sides, and its row of the list."""
        p, k = self.path(src, name), f"clean_full/{src}/{name}.parquet"
        if local is not None:
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "wb") as f:
                f.write(local if isinstance(local, bytes) else body(local))
            os.utime(p, ns=(OLD, OLD))
        self.s3.put(k, r2_body or body(r2), etag=etag)
        o, v = self.s3.o[k], G.version(p)
        self.rows.append({"source": src, "root": "clean_full", "kind": kind or ("behind" if v else "r2_only"), "name": name,
                          "r2_size": len(o["body"]), "r2_etag": o["etag"], "r2_time": "2026-12-01T00:00:00Z",
                          "local_size": v[0] if v else "", "local_mtime_ns": v[1] if v else "", **row})
        return p

    def grouped(self, name, b):
        """A local file of CLOUD in the other root."""
        p = os.path.join(self.repo, "data", "clean_grouped", CLOUD, name + ".parquet")
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(b)
        os.utime(p, ns=(OLD, OLD))
        return p

    def write(self, sign=True, age_h=1.0, only=None):
        K.write_tsv(self.list, G.COLS, self.rows)
        ago = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=age_h)).strftime("%Y-%m-%dT%H:%M:%SZ")
        K.write_json(self.list + ".receipt.json", {"scan_utc": ago, "not_scanned": []})
        if sign:
            only = {s: {"files": n, "reason": "new tables"} for s, n in G.only_stores(self.rows).items()} if only is None else only
            K.write_json(self.list + ".signed.json", {"list_sha256": K.sha256_file(self.list), "signed_by": "A Person",
                                                      "signed_utc": K.utcnow(), "r2_only": only})

    def args(self, **kw):
        return argparse.Namespace(**{**dict(list=self.list, out=self.out, next_pass_utc="2099-01-01T00:00Z", only=[],
                                            apply=True, max_age_h=6.0), **kw})

    def pull(self, write=True, gate=("hiddensrc",), **kw):
        if write:
            self.write()
        self.s3.meta = F.FakeS3().meta                 # a run opens its own client: not the hook of the scan before it
        ro = K.ReadOnlyS3(self.s3, ("GetObject", "HeadObject"))
        return G.pull(self.args(**kw), client=ro, gate=set(gate), commit="c0ffee", quiet=self.quiet, free=lambda p: self.free(p))

    def undo(self, **kw):
        return G.undo(self.args(**kw), commit="c0ffee", quiet=self.quiet)

    def is_r2(self, src, name="a"):
        with open(self.path(src, name), "rb") as f:
            return f.read() == self.s3.o[f"clean_full/{src}/{name}.parquet"]["body"]

    def events(self, *kinds):
        return [x for x in G.Ledger(self.out).lines if x["event"] in kinds]

    def why(self):
        return {r["key"].split("/", 1)[1][:-8]: r["why"] for r in K.read_tsv(self.out + "/not_pulled.tsv", ("key", "why"))}

    def strays(self):
        return [f for d, _s, fs in os.walk(self.repo + "/data") for f in fs if not f.endswith(".parquet")]


@pytest.fixture
def w(tmp_path, monkeypatch):
    x = World(tmp_path)
    monkeypatch.setattr(ms, "ROOT", x.repo)
    monkeypatch.setattr(ms, "REGISTRY_PATH", x.repo + "/updater/registry.yaml")
    monkeypatch.setattr(K, "ROOT", x.repo)
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    from core import atomic
    monkeypatch.setattr(atomic, "BACKOFF_S", (0.0, 0.0, 0.0))
    return x


# ---- the normal way --------------------------------------------------------------------------------------------

def test_a_behind_file_is_pulled_kept_and_recorded(w):
    p = w.put(CLOUD, "deep/a", table([1, 2]), table([1, 2, 3]))
    old, old_sha = open(p, "rb").read(), K.sha256_file(p)
    assert w.pull() == 0 and w.is_r2(CLOUD, "deep/a") and w.strays() == []
    r, = K.read_tsv(w.out + "/receipt.tsv", G.RECEIPT)
    o = w.s3.o[f"clean_full/{CLOUD}/deep/a.parquet"]
    assert (r["what"], r["old_sha256"], r["new_md5"], r["etag"], r["commit"], r["state"], r["proof"], r["lost"]) == (
        "replaced", old_sha, o["etag"], o["etag"], "c0ffee", "done", "md5", "0")
    assert r["old_size"] == str(len(old)) and r["new_size"] == str(len(o["body"])) and r["old_time"].startswith("2026-09-21")
    kept = G.Ledger(w.out).last()[f"clean_full/{CLOUD}/deep/a.parquet"]["old_copy"]
    assert os.path.exists(kept) and open(kept, "rb").read() == old and kept.replace("\\", "/").startswith(w.out.replace("\\", "/"))
    assert w.s3.gets == [(f"clean_full/{CLOUD}/deep/a.parquet", f'"{o["etag"]}"')]
    assert G.status(w.args(), gate=set()) == 0


def test_without_apply_nothing_is_written_and_no_request_is_sent(w, capsys):
    p = w.put(CLOUD, "a", table([1, 2]), table([1, 2, 3]))
    w.write(sign=False)
    before = open(p, "rb").read()
    assert w.pull(write=False, apply=False) == 0
    assert open(p, "rb").read() == before and w.s3.log == [] and not os.path.exists(w.out + "/receipts.jsonl")
    size = len(w.s3.o[f"clean_full/{CLOUD}/a.parquet"]["body"])
    assert f"{size:,} bytes from R2, {len(before):,} bytes of old files" in capsys.readouterr().out


def test_the_real_boto3_client_accepts_if_match(tmp_path):
    boto3 = pytest.importorskip("boto3")
    from botocore.response import StreamingBody
    from botocore.stub import Stubber
    c = boto3.client("s3", region_name="auto", endpoint_url="https://x.invalid", aws_access_key_id="x", aws_secret_access_key="x")
    row = {"root": "clean_full", "source": "s", "name": "a", "r2_etag": "0" * 32}
    with Stubber(c) as st:
        st.add_response("get_object", {"ETag": '"' + "0" * 32 + '"', "Body": StreamingBody(io.BytesIO(b"abc"), 3)},
                        {"Bucket": K.BUCKET, "Key": "clean_full/s/a.parquet", "IfMatch": '"' + "0" * 32 + '"'})
        s3 = G.PullS3(K.ReadOnlyS3(c, ("GetObject",)), [row])
        s3.download_file(K.BUCKET, "clean_full/s/a.parquet", str(tmp_path / "f"))
        assert (tmp_path / "f").read_bytes() == b"abc"
        st.add_client_error("get_object", "PreconditionFailed", "https://secret-endpoint", 412)
        with pytest.raises(RuntimeError) as e:
            s3.download_file(K.BUCKET, "clean_full/s/a.parquet", str(tmp_path / "f"))
        assert "PreconditionFailed" in str(e.value) and "secret" not in str(e.value)


# ---- the list and its signature --------------------------------------------------------------------------------

def test_no_signature_no_pull(w):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.write(sign=False)
    with pytest.raises(K.Refused, match="not signed"):
        w.pull(write=False)
    w.write()
    w.rows[0]["r2_time"] = "2026-12-01T00:00:01Z"
    K.write_tsv(w.list, G.COLS, w.rows)
    with pytest.raises(K.Refused, match="another version"):
        w.pull(write=False)
    s = K.read_json(w.list + ".signed.json")
    K.write_json(w.list + ".signed.json", {**s, "list_sha256": K.sha256_file(w.list), "signed_by": " "})
    with pytest.raises(K.Refused, match="no name"):
        w.pull(write=False)
    assert w.s3.log == []


@pytest.mark.parametrize("only", [{}, {f"clean_full/{CLOUD}": {"files": 2, "reason": "x"}},
                                  {f"clean_full/{CLOUD}": {"files": 1, "reason": " "}}])
def test_files_only_on_r2_need_a_reason_for_their_store_and_number(w, only):
    w.put(CLOUD, "a", None, table([1, 2]))
    w.write(only=only)
    with pytest.raises(K.Refused, match=r"1 file\(s\) only on R2"):
        w.pull(write=False)
    assert w.pull() == 0 and w.is_r2(CLOUD)
    assert w.events("intent")[0]["what"] == "new"


@pytest.mark.parametrize("src", ["cbs_nl", "gus_dbw", "istat", "statcan"])
def test_the_four_stores_with_their_own_programs_are_refused(w, src):
    w.put(src, "a", table([1]), table([1, 2]))
    with pytest.raises(K.Refused, match="writes this store at any time"):
        w.pull()
    assert not w.is_r2(src)


def test_a_store_that_may_not_be_handled_is_refused_without_its_name(w):
    w.put("hiddensrc", "a", table([1]), table([1, 2]))
    with pytest.raises(K.Refused) as e:
        w.pull()
    assert "YES" in str(e.value) and "hidden" not in str(e.value)


@pytest.mark.parametrize("bad", [{"name": "../x"}, {"name": "c:x"}, {"root": "_aqueduct"}, {"source": "a/b"}, {"r2_etag": ""},
                                 {"kind": "ahead"}, {"local_size": ""}])
def test_a_bad_row_refuses_the_list(w, bad):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.rows[0].update(bad)
    with pytest.raises(K.Refused, match="row 2"):
        w.pull()


def test_one_file_two_times_and_an_unknown_only_are_refused(w):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.rows.append({**w.rows[0], "name": "A"})
    with pytest.raises(K.Refused, match="two times"):
        w.pull()
    w.rows.pop()
    with pytest.raises(K.Refused, match="--only"):
        w.pull(only=["nosuch"])


def test_the_age_limit_is_6_hours_and_never_more_than_the_baseline(w):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.write(age_h=7)
    with pytest.raises(K.Refused, match="limit 6 h"):
        w.pull(write=False)
    w.write(age_h=169)
    with pytest.raises(K.Refused, match="limit 168 h"):
        w.pull(write=False, max_age_h=1000.0)
    w.write(age_h=160)
    assert w.pull(write=False, max_age_h=168.0) == 0


@pytest.mark.parametrize("only", [[], [CLOUD]])
def test_a_row_of_a_store_that_the_scan_did_not_look_at_is_refused(w, only):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.write()
    p = w.list + ".receipt.json"
    K.write_json(p, {**K.read_json(p), "not_scanned": [CLOUD]})
    with pytest.raises(K.Refused, match="did not look at"):
        w.pull(write=False, only=only)
    assert not w.is_r2(CLOUD, "a")


# ---- P1: the window --------------------------------------------------------------------------------------------

def lock(w):
    open(w.repo + "/logs/local_heavy.lock", "w").close()


def test_a_closed_window_at_the_start(w):
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    lock(w)
    with pytest.raises(K.Refused, match="local_heavy"):
        w.pull()
    os.remove(w.repo + "/logs/local_heavy.lock")
    soon = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=29)).isoformat()
    with pytest.raises(K.Refused, match="30 minutes"):
        w.pull(next_pass_utc=soon)
    open(w.quiet, "w").close()
    with pytest.raises(K.Refused, match="QUIET"):
        w.pull()
    assert G.version(p)[1] == OLD and w.s3.log == []


def test_a_pass_that_starts_during_the_download_stops_the_replace_and_the_rest(w, monkeypatch):
    monkeypatch.setattr(G.Gate, "WORKERS", 1)
    for n in "abc":
        w.put(CLOUD, n, table([1]), table([1, 2]))
    w.s3.before = lambda op, key: lock(w) if op == "GetObject" else None
    assert w.pull() == 1
    assert [w.is_r2(CLOUD, n) for n in "abc"] == [False] * 3 and len(w.s3.gets) == 1      # b and c: no download
    assert all("local_heavy" in x for x in w.why().values()) and len(w.why()) == 3 and w.strays() == []
    os.remove(w.repo + "/logs/local_heavy.lock")
    w.s3.before = None
    assert w.pull() == 0 and w.is_r2(CLOUD, "c")


def test_a_pass_that_starts_between_two_sources_stops_the_second(w, monkeypatch):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.put(NOREG, "a", table([1]), table([1, 2]))
    real, asked = ms.sync_source, []
    monkeypatch.setattr(ms, "sync_source", lambda s3, rec, *a, **k: (asked.append(rec["source"]), real(s3, rec, *a, **k), lock(w))[1])
    assert w.pull() == 1 and w.is_r2(CLOUD) and not w.is_r2(NOREG)
    assert asked == [CLOUD], "the second source was opened"
    assert "local_heavy" in w.why()[NOREG + "/a"]


def test_the_t0_flag_in_the_middle_stops_the_next_file(w, monkeypatch):
    for s in (CLOUD, NOREG):
        w.put(s, "a", table([1]), table([1, 2]))
    real = ms.sync_source

    def flag_after(*a, **k):
        n = real(*a, **k)
        monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
        return n
    monkeypatch.setattr(ms, "sync_source", flag_after)
    assert w.pull() == 1 and w.is_r2(CLOUD) and not w.is_r2(NOREG)
    assert "T0 flag" in w.why()[NOREG + "/a"]
    with pytest.raises(K.Refused, match="T0 flag"):
        w.undo()
    assert w.is_r2(CLOUD)


# ---- the last look at both sides -------------------------------------------------------------------------------

def test_another_object_on_r2_is_not_downloaded(w):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.s3.put(f"clean_full/{CLOUD}/a.parquet", body(table([1, 2, 3])))
    assert w.pull() == 1 and G.version(w.path(CLOUD))[1] == OLD and w.events("intent") == []


@pytest.mark.parametrize("change", ["etag", "time", "size"])
def test_r2_that_changes_after_the_download_stops_the_replace(w, change):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    k = f"clean_full/{CLOUD}/a.parquet"

    def before(op, key):
        if op == "HeadObject":
            o = w.s3.o[k]
            w.s3.o[k] = {"body": o["body"] + b"x" if change == "size" else o["body"],
                         "lm": o["lm"] + dt.timedelta(seconds=1) if change == "time" else o["lm"],
                         "etag": "1" * 32 if change == "etag" else o["etag"]}
    w.s3.before = before
    assert w.pull() == 1 and G.version(w.path(CLOUD))[1] == OLD
    assert "R2 changed" in w.why()[CLOUD + "/a"] and w.events("outcome")[0]["state"] == "not done"


@pytest.mark.parametrize("change", ["size", "time"])
def test_a_local_write_after_the_comparison_stops_the_replace(w, change):
    """The write comes while R2 answers the last question: so the local file must be looked at after R2."""
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))

    def before(op, key):
        if op == "HeadObject":
            if change == "size":
                with open(p, "ab") as f:
                    f.write(b"new rows")
                os.utime(p, ns=(OLD, OLD))
            else:
                os.utime(p, ns=(OLD + 100, OLD + 100))
    w.s3.before = before
    assert w.pull() == 1 and not w.is_r2(CLOUD) and "local file changed" in w.why()[CLOUD + "/a"]


def held_open(monkeypatch, dest, times, then=None):
    """os.replace onto dest is refused `times` times, as Windows does it while a reader holds the file."""
    real, n = os.replace, []

    def replace(a, b):
        if os.path.abspath(b) == os.path.abspath(dest) and len(n) < times:
            n.append(1)
            if then:
                then()
            raise PermissionError(5, "Access is denied")
        return real(a, b)
    monkeypatch.setattr(os, "replace", replace)
    return n


def test_a_reader_that_goes_away_does_not_stop_the_replace(w, monkeypatch):
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    n = held_open(monkeypatch, p, 3)
    assert w.pull() == 0 and len(n) == 3 and w.is_r2(CLOUD)


def test_a_reader_that_stays_keeps_the_local_file(w, monkeypatch):
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    held_open(monkeypatch, p, 99)
    assert w.pull() == 1 and G.version(p)[1] == OLD and w.strays() == []
    assert "holds the local file open" in w.why()[CLOUD + "/a"]


def test_a_writer_that_holds_the_file_open_wins(w, monkeypatch):
    """N1: the program that held the file has written new rows during the wait."""
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    new = body(table([1, 9, 9, 9]))
    held_open(monkeypatch, p, 1, then=lambda: open(p, "wb").write(new) and None)
    assert w.pull() == 1 and open(p, "rb").read() == new and "local file changed" in w.why()[CLOUD + "/a"]


def test_a_pass_that_starts_during_the_wait_stops_the_replace(w, monkeypatch):
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    held_open(monkeypatch, p, 1, then=lambda: lock(w))
    assert w.pull() == 1 and G.version(p)[1] == OLD


# ---- the bytes of the download ---------------------------------------------------------------------------------

class Lies(S3):
    """Another body under the listed ETag."""
    other = None

    def get_object(self, **k):
        r = super().get_object(**k)
        return {**r, "Body": io.BytesIO(self.other)}


def test_a_download_with_other_bytes_or_another_size_is_held(w):
    good = w.put(CLOUD, "a", table([1]), table([1, 2])) and w.s3.o[f"clean_full/{CLOUD}/a.parquet"]["body"]
    w.s3.__class__ = Lies
    w.s3.other = body(table([1, 7]))
    assert len(w.s3.other) == len(good)
    assert w.pull() == 1 and "md5 of the download" in w.why()[CLOUD + "/a"]
    w.s3.other = body(table([1, 2, 3, 4, 5, 6, 7, 8]))
    assert w.pull() == 1 and "listed size" in w.why()[CLOUD + "/a"] and G.version(w.path(CLOUD))[1] == OLD


def test_a_multipart_etag_that_no_part_size_gives_is_proved_by_sha256(w):
    b = body(table(range(400)))
    w.put(CLOUD, "a", table([1]), None, r2_body=b, etag=F.multipart(b, 1000))
    assert w.pull() == 0 and w.is_r2(CLOUD) and "sha256" in w.events("intent")[0]["proof"]
    assert G.status(w.args(out=None), gate=set()) == 1 and G.status(w.args(), gate=set()) == 0


# ---- P2: the local rows ----------------------------------------------------------------------------------------

SIGN = {"reason": "the publisher took it back", "signed_by": "A Person", "signed_utc": "2026-12-02T00:00:00Z"}


@pytest.mark.parametrize("src", [LOCAL, NOREG])
def test_a_store_outside_the_content_set_keeps_a_value_that_r2_does_not_have(w, src):
    """M2: R2 has more rows and every identity, and one other value."""
    p = w.put(src, "a", table([1, 2]), table([1, 5, 3]))
    assert w.pull() == 1 and G.version(p)[1] == OLD
    assert "1 local row(s) are not on R2" in w.why()[src + "/a"]
    assert [x["lost"] for x in w.events("intent")] == []
    w.rows[0].update(SIGN, lost_rows="2")                                 # signed for another number
    assert w.pull() == 1 and G.version(p)[1] == OLD
    w.rows[0].update(lost_rows="1", signed_by="")
    assert w.pull() == 1 and G.version(p)[1] == OLD
    w.rows[0].update(signed_by="A Person")
    assert w.pull() == 0 and w.is_r2(src) and w.events("intent")[0]["lost"] == 1


def test_the_same_value_revision_is_taken_in_the_content_set(w):
    w.put(CLOUD, "a", table([1, 2]), table([1, 5, 3]))
    assert w.pull() == 0 and w.is_r2(CLOUD)


def test_a_row_that_is_here_two_times_and_on_r2_one_time_is_a_loss(w):
    p = w.put(NOREG, "a", pa.concat_tables([table([1], keys=["S"])] * 2), table([1, 2, 3], keys=["S", "T", "U"]))
    assert w.pull() == 1 and G.version(p)[1] == OLD and "1 local row(s)" in w.why()[NOREG + "/a"]


def test_a_local_column_that_r2_does_not_have_is_held(w):
    w.put(NOREG, "a", table([1], extra={"note": ["x"]}), table([1, 2]))
    assert w.pull() == 1 and "missing 1 local column(s)" in w.why()[NOREG + "/a"]
    w.rows[0].update(SIGN, lost_rows="0")                                 # no signature opens a check that did not run
    assert w.pull() == 1 and not w.is_r2(NOREG)


def test_a_type_that_cannot_be_compared_is_held(w):
    w.put(NOREG, "a", table([1], extra={"x": pa.array(["no number"])}), table([1, 2], extra={"x": [1.0, 2.0]}))
    assert w.pull() == 1 and "could not run" in w.why()[NOREG + "/a"] and not w.is_r2(NOREG)


def test_a_file_only_on_r2_outside_the_content_set_needs_its_row_signed(w):
    w.put(NOREG, "a", None, table([1, 2]))
    assert w.pull() == 1 and "only on R2" in w.why()[NOREG + "/a"] and not os.path.exists(w.path(NOREG))
    w.rows[0].update(SIGN, lost_rows="0")
    assert w.pull() == 0 and w.is_r2(NOREG)


@pytest.mark.parametrize("lost,rc", [(5, 0), (6, 1)])
def test_more_than_5_percent_lost_identities_is_held_in_the_content_set(w, lost, rc):
    keys = [f"S{i:03d}" for i in range(100)]
    w.put(CLOUD, "a", table(range(100), keys), table(range(100, 210), [f"N{i}" for i in range(lost)] + keys[lost:] + [f"M{i}" for i in range(10)]))
    assert w.pull() == rc and w.is_r2(CLOUD) is (rc == 0)
    if rc:
        assert "6 of 100 local identities" in w.why()[CLOUD + "/a"]
        w.rows[0].update(SIGN, lost_rows="6")
        assert w.pull() == 0 and w.is_r2(CLOUD)


def test_a_file_with_no_key_column_only_records_the_number(w):
    t = lambda v: pa.table({"year": [2000 + i for i in range(len(v))], "x": [float(i) for i in v]})  # noqa: E731
    w.put(CLOUD, "a", t([1, 2]), t([8, 9, 10]))
    assert w.pull() == 0 and w.events("intent")[0]["lost"] == 2


def test_an_ahead_file_is_never_pulled(w):
    p = w.put(CLOUD, "a", table([1, 2, 3]), table([1, 2]))
    assert w.pull() == 1 and G.version(p)[1] == OLD and w.events("intent") == []
    assert "mirror_sync kept" in w.why()[CLOUD + "/a"]


def test_a_corrupt_local_file(w, monkeypatch):
    junk = b"PAR1 no parquet"
    p = w.put(CLOUD, "a", junk, table([1, 2]))
    q = w.put(NOREG, "a", junk, table([1, 2]))
    assert w.pull() == 1 and w.is_r2(CLOUD)
    kept = G.Ledger(w.out).last()[f"clean_full/{CLOUD}/a.parquet"]["old_copy"]
    assert open(kept, "rb").read() == junk and open(q, "rb").read() == junk and p != q


def test_a_revised_file_goes_the_way_of_mirror_sync(w):
    p = w.put(CLOUD, "a", table([1, 2]), table([1, 5]), kind="revised")
    r2 = w.bl + "/r2.parquet"
    open(r2, "wb").write(w.s3.o[f"clean_full/{CLOUD}/a.parquet"]["body"])
    w.rows[0].update(local_fp=fd.content_fingerprint(p), r2_fp=fd.content_fingerprint(r2), local_rows=2, r2_rows=2)
    assert w.pull() == 0 and w.is_r2(CLOUD)
    # N5: the old time is back, so the same revision can be pulled again; a new time would say "the local file is newer"
    assert w.undo() == 0 and G.version(p) == [int(w.rows[0]["local_size"]), OLD]
    w.rows[0]["local_rows"] = 3                                           # a new list
    assert w.pull() == 0 and w.is_r2(CLOUD)


# ---- P3 and P4: the copy, the receipts, a stop -----------------------------------------------------------------

def test_no_replace_without_a_proved_copy(w, monkeypatch):
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    real = shutil.copyfileobj

    def cut(a, b, n=0):
        b.write(a.read()[:-1])
    monkeypatch.setattr(shutil, "copyfileobj", cut)
    assert w.pull() == 1 and G.version(p)[1] == OLD and w.events("intent") == []
    monkeypatch.setattr(shutil, "copyfileobj", real)
    assert w.pull() == 0


def test_the_intent_is_on_the_disk_before_the_replace(w, monkeypatch):
    p, seen, real = w.put(CLOUD, "a", table([1]), table([1, 2])), [], os.replace

    def replace(a, b):
        if os.path.abspath(b) == os.path.abspath(p):
            seen.append([json.loads(x)["event"] for x in open(w.out + "/receipts.jsonl", encoding="utf-8")])
        return real(a, b)
    monkeypatch.setattr(os, "replace", replace)
    done = result(w.pull)
    assert seen == [["temp", "intent"]] and done == 0


def test_the_new_bytes_are_on_the_disk_before_the_replace_and_the_ledger_comes_last(w, monkeypatch):
    """After a loss of power the ledger must not say "done" for a file that is not whole. The flush is where the bytes are
    written: PullS3.download_file for a pull, copy_proved for an undo."""
    p, order, flushed = w.put(CLOUD, "a", table([1]), table([1, 2])), [], set()
    fsync, replace, add = os.fsync, os.replace, G.Ledger.add

    def on_disk(fd):
        fsync(fd)
        flushed.add((os.fstat(fd).st_ino, os.fstat(fd).st_size))

    def put_there(a, b):
        whole = (os.stat(a).st_ino, os.stat(a).st_size) in flushed
        real = replace(a, b)
        if os.path.abspath(b) == os.path.abspath(p):
            order.extend(["flush" if whole else "NO FLUSH", "replace"])
        return real

    def line(self, **kw):
        if kw["event"] == "outcome":
            order.append(kw["state"])
        return add(self, **kw)
    monkeypatch.setattr(os, "fsync", on_disk)
    monkeypatch.setattr(os, "replace", put_there)
    monkeypatch.setattr(G.Ledger, "add", line)
    assert w.pull() == 0 and order == ["flush", "replace", "done"]
    order.clear()
    assert w.undo() == 0 and order == ["flush", "replace", "undone"]


def test_a_file_that_does_not_read_back_stops_the_run_and_is_never_called_kept(w, monkeypatch):
    monkeypatch.setattr(G.Gate, "WORKERS", 1)
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.put(CLOUD, "b", table([1]), table([1, 2]))
    real = os.replace

    def bad_disk(a, b):
        real(a, b)
        if os.path.abspath(b) == os.path.abspath(p):
            with open(b, "r+b") as f:
                f.write(b"XXXX")
    monkeypatch.setattr(os, "replace", bad_disk)
    assert w.pull() == 1
    assert w.events("outcome")[0]["state"] == G.UNPROVEN and G.UNPROVEN in w.why()[CLOUD + "/a"]
    assert not w.is_r2(CLOUD, "b") and "read back" in w.why()[CLOUD + "/b"]
    for f in os.listdir(w.repo + "/logs"):
        if f.startswith("_mirror_sync"):
            assert not [ln for ln in open(w.repo + "/logs/" + f, encoding="utf-8") if "\ta\t" in ln and "local kept" in ln]
    monkeypatch.setattr(os, "replace", real)
    assert w.undo() == 0 and pq.read_table(p).num_rows == 1               # the copy goes back over the bad file


def test_a_fault_after_the_replace_says_that_r2s_copy_is_on_disk(w, monkeypatch):
    """N3 in mirror_sync itself: its own ledger line fails after the replace."""
    w.put(CLOUD, "a", table([1, 2], keys=["S", "T"]), table([1, 2, 3], keys=["S", "U", "V"]), lost_rows="1", **SIGN)
    real, n = ms.describe_loss, []

    def second(*a):
        n.append(1)
        if len(n) == 2:
            raise RuntimeError("disk full")
        return real(*a)
    monkeypatch.setattr(ms, "describe_loss", second)
    assert w.pull() == 0 and w.is_r2(CLOUD)                               # the count comes from the receipts
    led, = [f for f in os.listdir(w.repo + "/logs") if f.startswith("_mirror_sync")]
    text = open(w.repo + "/logs/" + led, encoding="utf-8").read()
    assert "FAULT AFTER THE REPLACE - R2's copy is on disk" in text and "local kept" not in text


class Killed(BaseException):
    pass


@pytest.mark.parametrize("when", ["before", "after"])
def test_a_kill_at_the_replace_is_settled_by_the_bytes(w, monkeypatch, when):
    p, real = w.put(CLOUD, "a", table([1]), table([1, 2])), os.replace

    def kill(a, b):
        if os.path.abspath(b) == os.path.abspath(p):
            if when == "after":
                real(a, b)
            raise Killed()
        return real(a, b)
    with monkeypatch.context() as m:
        m.setattr(os, "replace", kill)
        with pytest.raises(Killed):
            w.pull()
    assert len(w.events("intent")) == 1 and w.events("outcome") == []
    gets = len(w.s3.gets)
    assert w.pull() == 0 and w.is_r2(CLOUD) and w.strays() == []
    assert len(w.s3.gets) - gets == (0 if when == "after" else 1)
    assert [x["state"] for x in w.events("outcome")] == (["done"] if when == "after" else ["not done", "done"])


def test_only_recorded_temporary_files_are_removed(w):
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.pull(apply=False)
    mine, other = p + ".12.0123abcd.tmp", p + ".13.0123abcd.tmp"
    for f in (mine, mine + ".part", other):
        open(f, "w").close()
    led = G.Ledger(w.out)
    led.add(event="temp", key="x", tmp=mine)
    led.add(event="temp", key="x", tmp=p)                                 # a name that is no temporary name
    with open(led.path, "a", encoding="utf-8") as f:
        f.write('{"event": "tem')                                         # the cut last line of a killed run
    assert w.pull() == 0
    assert w.strays() == [os.path.basename(other)] and os.path.exists(p) and w.events("outcome")[0]["state"] == "done"


def test_the_line_after_a_cut_line_can_be_read(tmp_path):
    led = G.Ledger(str(tmp_path))
    led.add(event="one")
    with open(led.path, "a", encoding="utf-8") as f:
        f.write('{"event": "tw')
    G.Ledger(str(tmp_path)).add(event="three")
    assert [x["event"] for x in G.Ledger(str(tmp_path)).lines] == ["one", "three"]


def test_a_second_run_downloads_nothing(w, capsys, monkeypatch):
    got, real = [], ms.sync_source
    monkeypatch.setattr(ms, "sync_source", lambda *a, **k: got.append(real(*a, **k)) or got[-1])
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    assert w.pull() == 0 and len(w.s3.log) == 2 and "0 done before, 1 to do" in capsys.readouterr().out
    assert w.pull() == 0 and len(w.s3.log) == 2 and "1 done before, 0 to do" in capsys.readouterr().out
    p = w.path(CLOUD)
    os.utime(p, ns=(OLD, OLD))                                            # another write after the pull: not ours now
    assert w.pull() == 1 and "listed version" in w.why()[CLOUD + "/a"]
    assert [x[0] for x in got] == [1, 0], "mirror_sync counted a held file as pulled"
    logs = [open(os.path.join(w.repo, "logs", f), encoding="utf-8").read() for f in os.listdir(os.path.join(w.repo, "logs"))
            if f.startswith("_mirror_sync_withdrawals_")]
    assert any("HELD BY THE GATE" in t for t in logs), "the summary of mirror_sync names this ledger, so it must stay"


def test_one_run_at_a_time(w):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    with G.one_run():
        for act in (w.pull, w.undo):
            with pytest.raises(K.Refused, match="another pull or undo"):
                act()
    assert w.pull() == 0


def test_free_space_is_kept(w):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.free = lambda p: G.RESERVE + 10
    with pytest.raises(K.Refused, match="free space"):
        w.pull()
    n = []
    w.free = lambda p: n.append(p) or (MANY if len(n) <= 2 else G.RESERVE)   # the drive fills up after the first look
    assert w.pull() == 1 and w.s3.gets == [] and "free space" in w.why()[CLOUD + "/a"]
    n.clear()
    w.free = lambda p: n.append(p) or (MANY if len(n) <= 3 else G.RESERVE)
    assert w.pull() == 1 and w.events("intent") == [] and "copy of the old file" in w.why()[CLOUD + "/a"]


def test_a_file_that_the_list_does_not_name_is_held(w):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.write()
    run = G.Run([], "x", K.out_dir(w.out), dt.datetime(2099, 1, 1, tzinfo=dt.timezone.utc), "c", w.quiet, lambda p: MANY)
    ms.sync_source(None, {"source": CLOUD, "root": "clean_full", "behind": [["a", 1, 2]], "r2_only": [], "ahead": []}, True,
                   gate=G.Gate(run, CLOUD, "clean_full"))
    assert "not in the signed list" in run.held[f"clean_full/{CLOUD}/a.parquet"]


def test_at_most_8_files_at_one_time(w, monkeypatch):
    import concurrent.futures as cf
    seen, real = [], cf.ThreadPoolExecutor
    monkeypatch.setattr(cf, "ThreadPoolExecutor", lambda max_workers: seen.append(max_workers) or real(max_workers))
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    assert w.pull() == 0 and seen == [8] and ms.MIRROR_SYNC_WORKERS == 16


# ---- the place and the code ------------------------------------------------------------------------------------

def test_a_checkout_without_its_own_stores_is_refused(w, monkeypatch):
    w.put(CLOUD, "a", table([1]), table([1, 2]))
    w.write()
    shutil.move(w.repo + "/data/clean_grouped", w.bl + "/g")
    with pytest.raises(K.Refused, match="clean_grouped is not a real folder"):
        w.pull(write=False)
    if os.name == "nt":
        import _winapi
        _winapi.CreateJunction(os.path.abspath(w.bl + "/g"), os.path.abspath(w.repo + "/data/clean_grouped"))
    else:
        os.symlink(w.bl + "/g", w.repo + "/data/clean_grouped")
    with pytest.raises(K.Refused, match="not a real folder"):
        w.pull(write=False)
    with pytest.raises(K.Refused, match="not a real folder"):
        w.undo()


def test_changed_code_has_no_commit(tmp_path):
    import subprocess
    r = str(tmp_path / "r")
    git = lambda *a: subprocess.run(["git", "-C", r, "-c", "user.name=t", "-c", "user.email=t@t", *a], check=True,  # noqa: E731
                                    capture_output=True)
    subprocess.run(["git", "init", "-q", r], check=True)
    for f in ("tools/mirror_sync.py", "tools/footer_diff.py", "tools/selfhost/x.py", "core/x.py", "updater/registry.yaml", "x"):
        os.makedirs(os.path.dirname(os.path.join(r, f)), exist_ok=True)
        open(os.path.join(r, f), "w").close()
    git("add", "."), git("commit", "-qm", "x")
    assert len(G.commit_of(r)) == 40
    open(r + "/x", "w").write("1")                                        # not code of this tool
    assert len(G.commit_of(r)) == 40
    open(r + "/tools/mirror_sync.py", "w").write("1")
    with pytest.raises(K.Refused, match="not a commit"):
        G.commit_of(r)


def test_after_t0_each_command_refuses_before_its_arguments(monkeypatch, tmp_path):
    (tmp_path / "CUTOVER").write_text("")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    assert isinstance(result(lambda: G.main(["undo", "--no-such-option"])), cutover.CutoverRefused)


# ---- undo ------------------------------------------------------------------------------------------------------

def test_undo_brings_back_the_old_file_with_its_time_and_moves_a_new_one(w):
    p, q = w.put(CLOUD, "a", table([1]), table([1, 2])), w.put(CLOUD, "b", None, table([4]))
    old = open(p, "rb").read()
    assert w.pull() == 0
    assert w.undo(apply=False) == 0 and w.is_r2(CLOUD) and w.is_r2(CLOUD, "b")
    assert w.undo() == 0
    assert open(p, "rb").read() == old and G.version(p)[1] == OLD and not os.path.exists(q) and w.strays() == []
    moved = os.path.join(w.out, "undone", "clean_full", CLOUD, "b.parquet")
    assert os.path.exists(moved) and open(moved, "rb").read() == w.s3.o[f"clean_full/{CLOUD}/b.parquet"]["body"]
    assert {r["state"] for r in K.read_tsv(w.out + "/receipt.tsv", G.RECEIPT)} == {"undone"}
    assert w.undo() == 0                                                  # nothing is left to undo
    gets = len(w.s3.gets)
    assert w.pull() == 1 and len(w.s3.gets) == gets and "it was undone" in w.why()[CLOUD + "/a"]


def test_undo_leaves_a_file_that_somebody_wrote_later(w, capsys):
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    assert w.pull() == 0
    new = body(table([1, 2, 3]))
    open(p, "wb").write(new)
    assert w.undo() == 1 and open(p, "rb").read() == new and "another write came" in capsys.readouterr().out


def test_undo_reads_the_bytes_and_not_only_the_time(w):
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    assert w.pull() == 0
    v = G.version(p)
    with open(p, "r+b") as f:
        f.write(b"XXXX")
    os.utime(p, ns=(v[1], v[1]))
    assert w.undo() == 1 and open(p, "rb").read(4) == b"XXXX"


def test_undo_needs_the_proved_copy_the_window_and_the_last_look(w, monkeypatch):
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    assert w.pull() == 0
    copy = G.Ledger(w.out).last()[f"clean_full/{CLOUD}/a.parquet"]["old_copy"]
    good = open(copy, "rb").read()
    open(copy, "wb").write(good + b"x")
    assert result(w.undo) == 1 and w.is_r2(CLOUD)
    open(copy, "wb").write(good)
    lock(w)
    with pytest.raises(K.Refused, match="local_heavy"):
        w.undo()
    os.remove(w.repo + "/logs/local_heavy.lock")
    new = body(table([7, 8, 9]))
    with monkeypatch.context() as m:
        held_open(m, p, 1, then=lambda: open(p, "wb").write(new) and None)
        assert w.undo() == 1 and open(p, "rb").read() == new and w.strays() == []


@pytest.mark.parametrize("when", ["before", "after"])
def test_a_kill_in_an_undo_is_settled(w, monkeypatch, when):
    p, real = w.put(CLOUD, "a", table([1]), table([1, 2])), os.replace
    assert w.pull() == 0

    def kill(a, b):
        if os.path.abspath(b) == os.path.abspath(p):
            if when == "after":
                real(a, b)
            raise Killed()
        return real(a, b)
    with monkeypatch.context() as m:
        m.setattr(os, "replace", kill)
        with pytest.raises(Killed):
            w.undo()
    assert w.undo() == 0 and G.version(p)[1] == OLD and pq.read_table(p).num_rows == 1
    assert G.Ledger(w.out).last()[f"clean_full/{CLOUD}/a.parquet"]["state"] == "undone"


def test_a_failed_second_pull_does_not_hide_the_first_from_undo(w):
    p = w.put(CLOUD, "a", table([1]), table([1, 2]))
    assert w.pull() == 0
    w.rows.clear()
    w.s3.put(f"clean_full/{CLOUD}/a.parquet", body(table([1, 2, 3])))
    b = w.s3.o[f"clean_full/{CLOUD}/a.parquet"]
    v = G.version(p)
    w.rows.append({"source": CLOUD, "root": "clean_full", "kind": "behind", "name": "a", "r2_size": len(b["body"]),
                   "r2_etag": b["etag"], "r2_time": "2026-12-01T00:00:00Z", "local_size": v[0], "local_mtime_ns": v[1]})
    w.s3.before = lambda op, key: lock(w) if op == "HeadObject" else None
    assert w.pull() == 1
    os.remove(w.repo + "/logs/local_heavy.lock")
    assert w.undo() == 0 and G.version(p)[1] == OLD


# ---- build -----------------------------------------------------------------------------------------------------

@pytest.fixture
def base(w):
    """A scan by the real ahead_list, and runs with versions and receipts as footer_runs.py writes them, over four stores."""
    w.put(CLOUD, "beh", table([1]), table([1, 2]))
    w.put(CLOUD, "only", None, table([1]))
    w.put(CLOUD, "rev", table([1, 2]), table([1, 3]))
    w.put(CLOUD, "ahead", table([1, 2, 3]), table([1]))
    w.put("cbs_nl", "x", table([1]), table([1, 2]))
    w.put("hiddensrc", "x", table([1]), table([1, 2]))
    w.s3.put(f"clean_grouped/{CLOUD}/same.parquet", b"1")
    w.grouped("same", b"1")
    w.rows.clear()
    for p in E.FIXED:
        f = os.path.join(w.repo, *p.split("/"))
        os.makedirs(os.path.dirname(f), exist_ok=True)
        if not os.path.exists(f):
            open(f, "w").close()
    w.stores = [{"store": s, "content_set": s != LOCAL} for s in (CLOUD, LOCAL, "cbs_nl", "hiddensrc")]
    K.write_json(w.bl + "/sources.json", {"stores": w.stores})

    def scan():
        a = argparse.Namespace(data=w.repo + "/data", out=w.bl + "/b20", budget_s=60.0, workers=4, md5=True, head=False,
                               relist=True, max_age_h=6.0, only=[], no_md5=[], read_again=False)
        A.scan(a, client=K.ReadOnlyS3(w.s3, ("ListObjectsV2", "HeadObject")), gate={"hiddensrc"})
    w.scan = scan

    def run(folder, st, root="clean_full", content=False, asked=None, **lists):
        """A comparison of the versions that the scan lists now."""
        os.makedirs(f"{w.bl}/{folder}", exist_ok=True)
        p, js = A._part(w.bl + "/b20", "list", root, st), f"{w.bl}/{folder}/" + (f"{root}__{st}" if asked else st)
        rec = K.read_json(p) if os.path.exists(p) else {"local": {}, "r2": {}}
        K.write_json(js + ".json", {**dict(source=st, root=root, same=0, behind=[], ahead=[], r2_only=[], local_only=[],
                                           errors=[]), **({"revised": []} if content or asked else {}), **lists})
        K.write_json(js + ".versions.json", {"root": root, "versions": {n: E.version(rec, n) for n in rec["local"] if n in rec["r2"]}})
        K.write_json(js + ".receipt.json", {
            "store": st, "content": content, "asked": asked, "state": "done", "start_utc": K.utcnow(),
            "json_sha256": K.sha256_file(js + ".json"), "versions_sha256": K.sha256_file(js + ".versions.json"),
            "code": E.code_now(w.repo, w.stores)})
    w.run = run
    fps = []
    for b in (open(w.path(CLOUD, "rev"), "rb").read(), w.s3.o[f"clean_full/{CLOUD}/rev.parquet"]["body"]):
        open(w.bl + "/t", "wb").write(b)
        fps.append(fd.content_fingerprint(w.bl + "/t"))
    w.revised = [["rev", 2, 2, *fps, "2026-12-01T00:00:00+00:00"]]

    def compare():
        run("footer", CLOUD, behind=[["beh", 1, 2]], r2_only=["only"], ahead=[["ahead", 3, 1]])
        run("footer", "cbs_nl", behind=[["x", 1, 2]])
        run("footer", "hiddensrc", behind=[["x", 1, 2]])
        run("content", CLOUD, content=True, revised=w.revised)
    w.compare = compare
    scan()
    compare()
    w.build = lambda runs=("footer", "content"): G.build(argparse.Namespace(
        scan=w.bl + "/b20", sources=w.bl + "/sources.json", runs=[f"{w.bl}/{r}" for r in runs], out=w.list), gate={"hiddensrc"})
    return w


def rows_of(w):
    return {r["name"]: r["kind"] for r in K.read_tsv(w.list, G.COLS)}


def left_of(w):
    return collections.defaultdict(str, {(r["source"], r["name"]): r["why"] for r in
                                         K.read_tsv(w.list + ".left_out.tsv", ("source", "name", "why"))})


def sign(w, **files):
    K.write_json(w.list + ".signed.json", {"list_sha256": K.sha256_file(w.list), "signed_by": "A Person", "signed_utc": K.utcnow(),
                                           "r2_only": {f"{r}/{CLOUD}": {"files": n, "reason": "new"} for r, n in files.items()}})


def test_build_sign_pull_status_undo(base, capsys):
    w = base
    assert w.build() == 1                                                 # cbs_nl is left out, and that is said
    out = capsys.readouterr().out
    assert rows_of(w) == {"beh": "behind", "only": "r2_only", "rev": "revised"}
    assert "may not handle: YES" in out and "hiddensrc" not in out
    assert "ahead          1 file(s), not in the list" in out
    assert not [f for f in os.listdir(w.bl) if f.startswith("pull.tsv") and "hiddensrc" in open(w.bl + "/" + f).read()]
    assert left_of(w) == {("cbs_nl", "*"): "its own program writes this store at any time",
                          (LOCAL, "*"): G.NOT_SCANNED}
    assert K.read_json(w.list + ".receipt.json")["not_scanned"] == [LOCAL]
    assert K.read_tsv(w.list + ".r2_only.tsv", ("store", "files", "in_content_set"))[0]["store"] == f"clean_full/{CLOUD}"
    sign(w, clean_full=1)
    with pytest.raises(K.Refused, match=f"did not look at {LOCAL}"):
        w.pull(write=False, only=[LOCAL])
    assert G.status(w.args(), gate=set()) == 1
    assert w.pull(write=False) == 0
    assert all(w.is_r2(CLOUD, n) for n in ("beh", "only", "rev")) and not w.is_r2(CLOUD, "ahead") and not w.is_r2("cbs_nl", "x")
    assert G.status(w.args(), gate=set()) == 0 and w.undo() == 0 and G.version(w.path(CLOUD, "beh"))[1] == OLD


def test_the_age_of_a_list_is_the_age_of_its_scan(base):
    w = base
    w.build()
    p = w.bl + "/b20/round.json"
    assert K.parse_utc(K.read_json(w.list + ".receipt.json")["scan_utc"]) == K.parse_utc(K.read_json(p)["start_utc"])


@pytest.mark.parametrize("name", ["beh", "only", "rev"])
def test_build_leaves_out_a_local_file_that_is_not_the_listed_one_now(base, name):
    w = base
    if name == "only":
        shutil.copyfile(w.path(CLOUD, "beh"), w.path(CLOUD, "only"))
    else:
        os.utime(w.path(CLOUD, name), ns=(OLD + 100, OLD + 100))
    assert w.build() == 1 and set(rows_of(w)) == {"beh", "only", "rev"} - {name}
    assert "changed after the listing" in left_of(w)[CLOUD, name]


@pytest.mark.parametrize("side", ["local", "r2"])
def test_an_answer_for_another_version_is_no_answer(base, side):
    w = base
    if side == "local":
        os.utime(w.path(CLOUD, "beh"), ns=(OLD + 100, OLD + 100))
    else:
        w.s3.put(f"clean_full/{CLOUD}/beh.parquet", body(table([1, 2, 3, 4])))
    w.scan()
    assert w.build() == 1 and set(rows_of(w)) == {"only", "rev"}
    assert left_of(w)[CLOUD, "beh"] == "no answer: another version of the file was compared"


def test_an_answer_that_its_receipt_does_not_name_is_no_answer(base):
    w = base
    js = f"{w.bl}/footer/{CLOUD}.json"
    K.write_json(js, {**K.read_json(js), "behind": [["beh", 1, 9]]})      # changed after the run
    w.build(runs=["footer"])
    assert set(rows_of(w)) == {"only"} and "the one that the receipt names" in left_of(w)[CLOUD, "beh"]


def test_an_answer_of_other_code_is_no_answer(base):
    w = base
    with open(w.repo + "/tools/footer_diff.py", "a") as f:
        f.write("# another line\n")
    w.build()
    assert set(rows_of(w)) == {"only"} and "comparing code" in left_of(w)[CLOUD, "beh"]


def test_a_store_in_both_roots_is_judged_in_each_root(base):
    """Two files of one name: the answer for one root is no answer for the other one."""
    w, g = base, f"clean_grouped/{CLOUD}/"
    for n in ("beh", "blind"):
        w.grouped(n, body(table([1])))
        w.s3.put(g + n + ".parquet", body(table([1, 2, 7])))     # not the bytes of the other root
    w.s3.put(g + "new.parquet", body(table([5])))
    w.scan()
    w.compare()
    assert w.build() == 1
    rows = lambda: {(r["root"][6:], r["name"]): r["kind"] for r in K.read_tsv(w.list, G.COLS)}  # noqa: E731
    full = {("full", "beh"): "behind", ("full", "only"): "r2_only", ("full", "rev"): "revised", ("grouped", "new"): "r2_only"}
    assert rows() == full
    assert {n for s, n in left_of(w) if s == CLOUD} == {"clean_grouped:beh", "clean_grouped:blind"}
    w.run("files", CLOUD, root="clean_grouped", asked={"beh": "footer"}, behind=[["beh", 1, 3]])
    assert w.build(runs=["files", "footer", "content"]) == 1
    assert rows() == {**full, ("grouped", "beh"): "behind"}
    assert left_of(w)[CLOUD, "clean_grouped:blind"] == "no answer: no run compared this file"
    sign(w, clean_full=1, clean_grouped=1)
    assert w.pull(write=False) == 0
    on_disk = lambda n: open(f"{w.repo}/data/{g}{n}.parquet", "rb").read()  # noqa: E731
    assert all(on_disk(n) == w.s3.o[g + n + ".parquet"]["body"] for n in ("beh", "new")) and w.is_r2(CLOUD, "beh")
    assert on_disk("blind") != w.s3.o[g + "blind.parquet"]["body"]


def test_a_different_file_with_no_content_run_has_no_answer(base):
    w = base
    w.build(runs=["footer"])
    assert set(rows_of(w)) == {"beh", "only"} and left_of(w)[CLOUD, "rev"] == "no answer: only the footer was compared"


def test_a_file_only_on_r2_without_an_etag_is_left_out(base):
    w = base
    p = A._part(w.bl + "/b20", "list", "clean_full", CLOUD)
    rec = K.read_json(p)
    rec["r2"]["only"][1] = ""
    K.write_json(p, rec)
    w.build()
    assert "only" not in rows_of(w) and "no ETag" in left_of(w)[CLOUD, "only"]


def test_a_store_that_the_source_list_or_the_scan_does_not_have_is_named(base):
    w = base
    w.put(NOREG, "x", table([1]), table([1, 2]))
    w.rows.clear()
    w.scan()
    w.compare()
    w.build()
    assert left_of(w)[NOREG, "*"] == "no answer: the store is not in the source list"
    p = w.bl + "/b20/summary.json"
    K.write_json(p, {**K.read_json(p), "stores_not_listed": [f"clean_grouped/{CLOUD}"]})
    w.build()
    assert rows_of(w) == {} and "no good listing" in left_of(w)[CLOUD, "*"]


def test_build_names_footers_that_could_not_be_read(base):
    w = base
    w.run("footer", CLOUD, behind=[["beh", 1, 2]], errors=[["ahead", "bad"]])
    assert w.build(runs=["footer"]) == 1
    assert "`errors`" in left_of(w)[CLOUD, "ahead"] and "ahead" not in rows_of(w)


def test_a_revised_file_of_a_local_source_is_never_in_the_list(base):
    w = base
    w.put(LOCAL, "rev", table([1, 2]), table([1, 3]))
    w.rows.clear()
    w.scan()
    w.run("footer", LOCAL)
    w.run("content", LOCAL, content=True, revised=w.revised)
    w.build()
    assert LOCAL not in {r["source"] for r in K.read_tsv(w.list, G.COLS)}
    assert "a decision (B20)" in left_of(w)[LOCAL, "rev"]


def test_a_revised_file_that_is_newer_here_is_never_in_the_list(base):
    w = base
    os.utime(w.path(CLOUD, "rev"), (F.T0.timestamp() + 9, F.T0.timestamp() + 9))
    w.scan()
    w.compare()
    w.build()
    assert "rev" not in rows_of(w) and "a decision (B20)" in left_of(w)[CLOUD, "rev"]
