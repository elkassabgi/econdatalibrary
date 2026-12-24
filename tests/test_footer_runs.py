"""B27 (T0 plan): tools/selfhost/footer_runs.py. Each run is a real child process with the real audit hook, on a small
planted checkout whose tools/footer_diff.py is either THIS repo's own file or a stub that does one forbidden thing."""
import argparse
import datetime as dt
import os
import shutil
import sqlite3
import sys
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tools", "selfhost")]
import evidence as E  # noqa: E402
import footer_runs as R  # noqa: E402
import levelkit as K  # noqa: E402

UTIL = '''
import os, sys
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append({tests!r})
def load_env():
    with open(os.path.join(ROOT, ".env")) as f:
        return f.read()
def peek():                       # the same file and the same key file, but not load_env
    with open(os.path.join(ROOT, ".env")) as f:
        return f.read()
def _boto3_client(c, pool=None):
    from _level_fake import FakeS3
    s = FakeS3()
    base = os.path.join(ROOT, "r2")
    for dp, _d, fs in os.walk(base):
        for n in fs:
            p = os.path.join(dp, n)
            s.put(os.path.relpath(p, base).replace(os.sep, "/"), open(p, "rb").read())
    real = s.get_object
    def ranged(Bucket, Key, Range=None):
        r = real(Bucket, Key)
        if Range:
            a, b = Range[6:].split("-")
            import io
            r["Body"] = io.BytesIO(r["Body"].read()[int(a):int(b) + 1])
        return r
    s.get_object = ranged
    def download(Bucket, Key, Filename):
        with open(Filename, "wb") as f:
            f.write(real(Bucket, Key)["Body"].read())
    s.download_file = download
    return s
def client():
    return cloud_client()
def cloud_client():
    load_env()
    return _boto3_client(None)
'''
STUB = '''
import argparse, json, os, sys
ap = argparse.ArgumentParser()
ap.add_argument("--source"); ap.add_argument("--json"); ap.add_argument("--content", action="store_true")
a = ap.parse_args()
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import r2_util
s3 = r2_util.cloud_client()
{body}
json.dump({{"source": a.source, "root": "clean_full", "same": 0, "behind": [], "ahead": [], "r2_only": [],
           "local_only": [], "errors": []}}, open(a.json, "w"))
sys.exit({code})
'''


class Env:
    def __init__(self, tmp):
        self.repo, self.out, self.spill = str(tmp / "econ"), str(tmp / "footer"), str(tmp / "spill")
        for d in ("core", "tools", "logs", "data/clean_full/aa", "data/clean_grouped", "data/_aqueduct",
                  "r2/clean_full/aa", "updater"):
            os.makedirs(os.path.join(self.repo, *d.split("/")))
        self.file(".env", "x")
        self.file("data/_aqueduct/state.db", "x")
        self.file("core/__init__.py", "")
        for p in E.FIXED:
            self.file(p, "")
        self.file("core/r2_util.py", UTIL.format(tests=os.path.join(ROOT, "tests")))
        shutil.copy(os.path.join(ROOT, "core", "cutover.py"), os.path.join(self.repo, "core"))   # the real refusal
        self.src = str(tmp / "sources.json")
        K.write_json(self.src, {"stores": [{"store": "aa", "content_set": True}, {"store": "nn", "content_set": False}]})
        self.stub("")

    def file(self, rel, text):
        with open(os.path.join(self.repo, *rel.split("/")), "w", encoding="utf-8") as f:
            f.write(text)

    def stub(self, body, code=0):
        self.file("tools/footer_diff.py", STUB.format(body=body, code=code))

    def run(self, quiet="", **kw):
        a = argparse.Namespace(**{**dict(sources=self.src, econ_repo=self.repo, out=self.out, spill=self.spill,
                                         next_pass_utc="2099-01-01T00:00:00Z", budget_s=6000.0, timeout_s=1500.0,
                                         not_before="2026-01-01T00:00:00Z", files=None, content=False,
                                         only=[] if kw.get("files") else ["aa"]), **kw})
        real = R.window
        R.window = lambda repo, np, q=None: real(repo, np, quiet or os.path.join(self.repo, "no_quiet"))
        try:
            return R.run(a)
        finally:
            R.window = real

    def receipt(self, store="aa"):
        return K.read_json(os.path.join(self.out, store + ".receipt.json"))


@pytest.fixture
def env(tmp_path):
    return Env(tmp_path)


def parquet(path, n, day="2026-01-02", value=1.0):
    import pyarrow as pa
    import pyarrow.parquet as pq
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.table({"series_key": ["k"] * n, "obs_date": [day] * n, "value": [value] * n}), path)
    os.utime(path, (1.76e9, 1.76e9))                                             # well before the run


def real_tools(env):
    for p in ("tools/footer_diff.py", "core/duck_spill.py", "core/derive_csv.py", "core/csv_proof.py", "core/cutover.py",
              "core/catalog_path.py", "core/store_files.py", "clients/python/econdl/_storefiles.py"):
        os.makedirs(os.path.dirname(os.path.join(env.repo, *p.split("/"))), exist_ok=True)
        shutil.copy(os.path.join(ROOT, *p.split("/")), os.path.join(env.repo, *p.split("/")))


def test_the_real_footer_diff_runs_under_the_guard(env, capsys):
    real_tools(env)
    for name, lo, r2 in (("same", 3, 3), ("behind", 3, 5), ("sub/ahead", 7, 5)):
        parquet(os.path.join(env.repo, "data", "clean_full", "aa", *(name + ".parquet").split("/")), lo)
        parquet(os.path.join(env.repo, "r2", "clean_full", "aa", *(name + ".parquet").split("/")), r2)
    parquet(os.path.join(env.repo, "r2", "clean_full", "aa", "cloud.parquet"), 2)
    assert env.run(only=[]) == 0, open(os.path.join(env.out, "aa.log")).read()
    r, d = env.receipt(), K.read_json(os.path.join(env.out, "aa.json"))
    assert (r["state"], r["exit"], d["same"]) == ("done", 1, 1)
    assert (d["behind"], d["ahead"], d["r2_only"]) == ([["behind", 3, 5]], [["sub/ahead", 7, 5]], ["cloud"])
    v = K.read_json(os.path.join(env.out, "aa.versions.json"))
    assert (v["root"], sorted(v["versions"]), v["moved"]) == ("clean_full", ["behind", "same", "sub/ahead"], [])
    st = os.stat(os.path.join(env.repo, "data", "clean_full", "aa", "same.parquet"))
    assert v["versions"]["same"][:2] == [st.st_size, st.st_mtime_ns]
    assert set(E.FIXED) | {"core/r2_util.py"} <= set(r["code"]["files"])
    assert set(r["code"]["libs"]) == {"python", "duckdb", "pyarrow"}
    assert r["peak_rss"] > 2**20 and r["bytes_received"] > 0 and r["requests"]["ListObjectsV2"] >= 1
    assert env.receipt("nn")["state"] == "unchecked" and env.receipt("nn")["exit"] == 2
    assert [f for f in os.listdir(os.path.join(env.repo, "core")) if f == "__pycache__"] == []


@pytest.mark.parametrize("body", [
    "open(os.path.join(ROOT, 'logs', 'x'), 'w')",
    "open(os.path.join(ROOT, 'data', 'clean_full', 'aa', 'x'), 'wb')",
    "os.open(os.path.join(ROOT, 'x'), os.O_CREAT | os.O_WRONLY)",
    "os.mkdir(os.path.join(ROOT, 'x'))",
    "os.remove(os.path.join(ROOT, 'data', '_aqueduct', 'state.db'))",
    "os.rename(a.json[:-5] + 'x', os.path.join(ROOT, 'x'))",
    "open(os.path.join(ROOT, 'data', '_aqueduct', 'state.db'), 'rb')",
    "os.listdir(os.path.join(ROOT, 'data', '_aqueduct'))",
    "import sqlite3; sqlite3.connect('file:x?mode=ro', uri=True)",
    "open(os.path.join(ROOT, '.env'))",
    "r2_util.peek()",
    "import subprocess; subprocess.run(['git', 'fetch'])",
    "os.system('echo x')",
    "import socket; socket.getaddrinfo('api.cloudflare.com', 443)",
    "import socket; socket.getaddrinfo('r2.cloudflarestorage.com.example.org', 443)",
    "s3.put_object(Bucket='b', Key='k', Body=b'')",
])
def test_each_forbidden_act_is_refused_and_stops_the_runs(env, body):
    # the tool swallows the error, as a broad except does: the refusal must still be seen
    env.stub(f"try:\n    {body}\nexcept Exception:\n    pass")
    K.write_json(env.src, {"stores": [{"store": s, "content_set": True} for s in ("aa", "bb")]})
    assert env.run(only=[]) == 3
    assert env.receipt()["state"] == "refused" and not os.path.exists(os.path.join(env.out, "aa.json"))
    assert not os.path.exists(os.path.join(env.out, "bb.receipt.json"))
    assert os.path.exists(os.path.join(env.repo, "data", "_aqueduct", "state.db"))


def test_the_environment_of_the_child(env):
    env.stub("import tempfile\n"
             "v = [os.environ[k] for k in ('TMP', 'TEMP', 'ECONDL_DUCKDB_TMP')] + [tempfile.gettempdir()]\n"
             "assert len({os.path.normcase(x) for x in v}) == 1 and sys.dont_write_bytecode, v\n"
             "with tempfile.TemporaryFile() as f:\n    f.write(b'x')")
    assert env.run() == 0, open(os.path.join(env.out, "aa.log")).read()


@pytest.mark.parametrize("body,code", [("raise RuntimeError('x')", 0), ("", 2), ("", 5), ("a.source = 'zz'", 0),
                                       ("os._exit(0)", 0)])
def test_a_run_that_did_not_end_well_is_failed(env, body, code):
    env.stub(body, code)
    assert env.run() == 1
    assert env.receipt()["state"] == "failed" and not os.path.exists(os.path.join(env.out, "aa.json"))


def test_a_content_run_needs_the_revised_key_and_its_own_folder(env, tmp_path):
    with pytest.raises(K.Refused):
        env.run(content=True)
    assert env.run(content=True, out=str(tmp_path / "content")) == 1             # the stub gives no `revised`


def test_a_good_receipt_is_not_made_again_and_a_changed_JSON_is(env):
    assert env.run() == 0
    first = env.receipt()["start_utc"], os.stat(os.path.join(env.out, "aa.receipt.json")).st_mtime_ns
    assert env.run() == 0
    assert (env.receipt()["start_utc"], os.stat(os.path.join(env.out, "aa.receipt.json")).st_mtime_ns) == first
    with open(os.path.join(env.out, "aa.json"), "a") as f:
        f.write(" ")
    assert env.run() == 0 and os.stat(os.path.join(env.out, "aa.receipt.json")).st_mtime_ns != first[1]


def test_an_old_result_does_not_stand_beside_a_new_failure(env):
    assert env.run() == 0
    env.stub("raise RuntimeError('x')")
    time.sleep(1.1)
    assert env.run(not_before=K.utcnow()) == 1                                   # the good result is from before
    assert not os.path.exists(os.path.join(env.out, "aa.json"))


def named(env, rows):
    p = os.path.join(os.path.dirname(env.src), "todo.tsv")
    K.write_tsv(p, ("store", "name", "need"), [dict(zip(("store", "name", "need"), r)) for r in rows])
    return p


def test_named_files_of_any_store_and_either_root_are_compared(env):
    """K4: nn is outside the content set. The second root of aa is one that footer_diff never looks at."""
    real_tools(env)
    for root, st, name, lo, r2, val in (
            ("clean_full", "aa", "first", 3, 3, 1.0), ("clean_grouped", "aa", "sub/rev", 3, 3, 2.0),
            ("clean_grouped", "aa", "shape", 3, 3, 2.0), ("clean_grouped", "aa", "level", 3, 3, 1.0),
            ("clean_full", "nn", "old", 3, 5, 1.0), ("clean_full", "nn", "not asked", 3, 5, 1.0)):
        rel = (root, st, *(name + ".parquet").split("/"))
        parquet(os.path.join(env.repo, "data", *rel), lo)
        parquet(os.path.join(env.repo, "r2", *rel), r2, value=val)
    lst = named(env, [("clean_grouped/aa", "sub/rev", "content"), ("clean_grouped/aa", "shape", "footer"),
                      ("clean_grouped/aa", "level", "content"), ("clean_grouped/aa", "gone", "footer"),
                      ("clean_full/nn", "old", "content")])
    assert env.run(files=lst) == 0, open(os.path.join(env.out, "clean_grouped__aa.log")).read()
    d = K.read_json(os.path.join(env.out, "clean_grouped__aa.json"))
    assert (d["root"], d["same"], [x[0] for x in d["revised"]], [x[0] for x in d["errors"]]) == (
        "clean_grouped", 2, ["sub/rev"], ["gone"])
    assert K.read_json(os.path.join(env.out, "clean_full__nn.json"))["behind"] == [["old", 3, 5]]
    runs = E.Runs([env.out], env.repo, K.read_json(env.src)["stores"])
    v = K.read_json(os.path.join(env.out, "clean_grouped__aa.versions.json"))["versions"]

    def ask(name, content):
        return runs.answer("clean_grouped", "aa", name, v.get(name), content)[0]
    assert [ask("sub/rev", True), ask("shape", False), ask("shape", True), ask("level", True), ask("gone", False)] == [
        "revised", "same", None, "equal", None]


@pytest.mark.parametrize("row", [("clean_full/zz", "a", "footer"), ("other/aa", "a", "footer"), ("aa", "a", "footer"),
                                 ("clean_full/aa", "a", "all"), ("clean_full/aa", "", "footer")])
def test_a_wrong_row_in_the_file_list_is_refused(env, row):
    with pytest.raises(K.Refused):
        env.run(files=named(env, [row]))


def test_an_empty_file_list_is_nothing_to_do_and_files_stands_alone(env):
    assert env.run(files=named(env, [])) == 0 and not os.path.exists(os.path.join(env.out, "aa.json"))
    lst = named(env, [("clean_full/aa", "a", "footer")])
    for kw in ({"content": True}, {"only": ["aa"]}):
        with pytest.raises(K.Refused):
            env.run(files=lst, **kw)
    with pytest.raises(K.Refused):
        env.run(files=named(env, [("clean_full/aa", "a", "footer"), ("clean_full/aa", "a", "content")]))


def test_L1_a_young_result_from_before_the_hold_is_not_used_again(env):
    assert env.run() == 0
    first = env.receipt()["start_utc"]
    time.sleep(1.1)
    assert env.run(not_before=K.utcnow()) == 0 and env.receipt()["start_utc"] > first
    assert K.read_json(os.path.join(env.out, "_summary.json"))["oldest_start_utc"] == env.receipt()["start_utc"]


@pytest.mark.parametrize("what", ["core/derive_csv.py", "updater/registry.yaml", "core/r2_util.py", "sources"])
def test_M1_a_result_of_other_code_is_made_again(env, what):
    assert env.run() == 0
    first = os.stat(os.path.join(env.out, "aa.receipt.json")).st_mtime_ns
    if what == "sources":
        K.write_json(env.src, {"stores": [{"store": "aa", "content_set": False}]})
    else:
        with open(os.path.join(env.repo, *what.split("/")), "a") as f:
            f.write("# another version")
    assert env.run() == 0 and os.stat(os.path.join(env.out, "aa.receipt.json")).st_mtime_ns != first


def test_a_checkout_without_the_fingerprint_code_is_refused(env):
    os.remove(os.path.join(env.repo, "core", "derive_csv.py"))
    with pytest.raises(K.Refused):
        env.run()


def test_a_file_that_moves_during_the_comparison_gets_no_version():
    lo, r2 = {"a": [1, 10**9], "b": [1, 10**9], "c": [1, 9 * 10**9]}, {n: [1, "e", 1.0] for n in "abc"}
    after = {"local": {**lo, "b": [1, 2 * 10**9]}, "r2": dict(r2)}
    assert E.steady({"local": lo, "r2": r2}, after, 5.0) == ({"a": [1, 10**9, 1, "e", 1.0]}, ["b", "c"])
    late = {"local": lo, "r2": {**r2, "a": [1, "e", 6.0]}}
    assert E.steady(late, late, 20.0)[1] == [] and "a" in E.steady(late, late, 5.0)[1]
    assert R.BUCKET == K.BUCKET and E.ROOTS == K.ROOTS


def test_exit_2_without_its_text_is_a_failure(env):
    env.stub("sys.exit(2)")
    assert env.run() == 1 and env.receipt()["state"] == "failed"


def test_the_runs_and_the_listing_refuse_after_the_cutover(env, monkeypatch, tmp_path):
    from core import cutover
    flag = tmp_path / "CUTOVER"
    flag.write_text("x")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(flag))
    with pytest.raises(cutover.CutoverRefused):
        env.run()
    assert not os.path.exists(os.path.join(env.out, "_summary.json"))
    with pytest.raises(cutover.CutoverRefused):
        E.listing(None, "b", str(tmp_path), "clean_full", "aa")                  # refused before the client is used


def test_the_window(env, tmp_path):
    lock = os.path.join(env.repo, "logs", "local_heavy.lock")
    open(lock, "w").close()
    assert env.run() == 4 and not os.path.exists(os.path.join(env.out, "aa.receipt.json"))
    os.remove(lock)
    soon = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=29)).isoformat()
    assert env.run(next_pass_utc=soon) == 4
    quiet = str(tmp_path / "QUIET")
    open(quiet, "w").close()
    assert env.run(quiet=quiet) == 4
    assert env.run(budget_s=0.0) == 4
    assert env.run() == 0


def test_a_lock_that_appears_in_the_middle_stops_the_child(env):
    # the stub cannot write the lock itself (the guard refuses), so the parent's own window call plants it
    env.stub("import time\ntime.sleep(50)")
    real, calls = os.path.lexists, []

    def seen(p):
        if str(p).endswith("local_heavy.lock"):
            calls.append(p)
            return len(calls) > 6
        return real(p)
    R.os.path.lexists = seen
    try:
        assert env.run() == 4
    finally:
        R.os.path.lexists = real
    assert not os.path.exists(os.path.join(env.out, "aa.receipt.json"))


def test_a_store_that_takes_too_long_is_failed(env):
    env.stub("import time\ntime.sleep(50)")
    assert env.run(timeout_s=1.0) == 1 and env.receipt()["state"] == "failed"


# ---- the source list -------------------------------------------------------------------------------------------

@pytest.mark.parametrize("index", [True, False])
def test_the_catalogue_sources(tmp_path, index):
    p = str(tmp_path / "c.db")
    con = sqlite3.connect(p)
    con.execute("create table series (series_id text primary key, source_id text)")
    con.executemany("insert into series values (?, ?)", [(str(i), s) for i, s in enumerate(["b", "a", "b", "c", "a"])])
    if index:
        con.execute("create index ix on series(source_id)")
    con.commit()
    con.close()
    assert R.catalogue_sources(p) == ["a", "b", "c"]


def test_the_two_lists_are_compared_by_store_folder():
    reg = {"folder": {"sources": ["renamed"], "local": False}, "loc": {"sources": ["loc"], "local": True},
           "regonly": {"sources": ["regonly"], "local": False}, "hid": {"sources": ["hid"], "local": False}}
    r = R.make_sources(["renamed", "loc", "catonly", "hid2"], reg, K.Withheld({"hid", "hid2"}))
    s = {x["store"]: x for x in r["stores"]}
    assert sorted(s) == ["catonly", "folder", "loc", "regonly"]
    assert (r["only_in_catalogue"], r["only_in_registry"], r["names_withheld"]) == (["catonly"], ["regonly"], True)
    assert [s[k]["content_set"] for k in ("folder", "regonly", "loc", "catonly")] == [True, True, False, False]
    assert s["loc"]["reason"] and not s["catonly"]["reason"]
    r = R.make_sources(["loc"], reg, K.Withheld({"hid", "hid2"}), {"loc", "nowhere", "hid2"})
    assert r["only_in_the_scan"] == ["nowhere"]
    assert [x["store"] for x in r["stores"]] == ["folder", "loc", "nowhere", "regonly"]


def test_the_second_folder_of_a_program_is_a_store_of_its_own():
    reg = K.registry_sources()
    assert reg["edgar_insider"] == {"sources": ["sec_edgar_13f"], "local": False, "paused": reg["edgar_insider"]["paused"]}
    r = R.make_sources(["sec_edgar_13f"], reg, K.Withheld(set()))
    s = {x["store"]: x for x in r["stores"]}
    assert s["edgar_insider"]["content_set"] is True and s["edgar_13f"]["catalogue"] == ["sec_edgar_13f"]
    assert not r["only_in_catalogue"]


def test_the_live_catalogue_is_refused(tmp_path):
    with pytest.raises(K.Refused):
        R.sources(argparse.Namespace(catalogue="E:/x/catalog.db", out=str(tmp_path / "s.json")))
