"""core/catalog_path.py - the one catalogue resolver (plan 4a). The real E:/ProgramData paths are never
touched: the module constants are monkeypatched to temporary paths."""
import os
import re
import sqlite3
import subprocess
import sys
import time

import pytest

from core import catalog_path as cp
from core import cutover

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture
def paths(tmp_path, monkeypatch, live_checkout):
    checkout, build = tmp_path / "checkout" / "catalog.db", tmp_path / "live" / "catalog" / "catalog.db"
    for p, name in ((checkout, "checkout"), (build, "build")):
        p.parent.mkdir(parents=True)
        with sqlite3.connect(p) as c:
            c.execute("CREATE TABLE which (name TEXT)")
            c.execute("INSERT INTO which VALUES (?)", (name,))
    monkeypatch.setattr(cp, "CHECKOUT_PATH", str(checkout))
    monkeypatch.setattr(cp, "BUILD_PATH", str(build))
    monkeypatch.setattr(cp, "LOCK_PATH", str(tmp_path / "live" / "state" / "writer.lock"))
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    return tmp_path


def _which(conn):
    return conn.execute("SELECT name FROM which").fetchone()[0]


def test_before_t0_the_checkout_after_t0_the_build(paths):
    assert _which(cp.connect()) == "checkout"
    (paths / "CUTOVER").write_text("")
    assert _which(cp.connect()) == "build"


def test_read_connections_cannot_write(paths):
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        cp.connect().execute("INSERT INTO which VALUES ('x')")


def test_a_missing_catalogue_is_an_error_never_created(paths, monkeypatch):
    monkeypatch.setattr(cp, "CHECKOUT_PATH", str(paths / "nowhere" / "catalog.db"))
    for write in (False, True):
        with pytest.raises(FileNotFoundError):
            cp.connect(write=write)
    assert not (paths / "nowhere").exists()


def test_the_uri_never_creates_the_file(paths, monkeypatch):
    """Even past the isfile() check (a file removed in between), the mode=ro / mode=rw URI must not create a
    database (finding 7: 'rw' changed to 'rwc' survived because isfile() answered first)."""
    missing = paths / "gone" / "catalog.db"
    missing.parent.mkdir()
    monkeypatch.setattr(cp, "CHECKOUT_PATH", str(missing))
    monkeypatch.setattr(cp.os.path, "isfile", lambda p: True)
    for write in (False, True):
        with pytest.raises(sqlite3.OperationalError):
            cp.connect(write=write).execute("SELECT 1").fetchone()
    assert not missing.exists()


def test_before_t0_a_write_needs_no_lock(paths):
    c = cp.connect(write=True)
    c.execute("INSERT INTO which VALUES ('w')")
    c.commit()


def test_after_t0_a_write_needs_the_lock(paths):
    (paths / "CUTOVER").write_text("")
    with pytest.raises(cutover.CutoverRefused, match="single-writer lock"):
        cp.connect(write=True)
    with cp.writer_lock():
        c = cp.connect(write=True)
        c.execute("INSERT INTO which VALUES ('w')")
        c.commit()
        c.close()
    with pytest.raises(cutover.CutoverRefused):
        cp.connect(write=True)                           # released again


HOLDER = r"""
import sys, time
sys.path.insert(0, sys.argv[1])
from core import catalog_path as cp, cutover
cp.LOCK_PATH, cutover.FLAG_PATH, cp.BUILD_PATH, cp.CHECKOUT_PATH = sys.argv[2:6]   # never the machine's (R1230)
print("|".join((cp.LOCK_PATH, cutover.FLAG_PATH, cp.BUILD_PATH, cp.CHECKOUT_PATH)), flush=True)
with cp.writer_lock():
    print("held", flush=True)
    time.sleep(30)
"""


def test_a_second_process_is_refused_not_queued(paths):
    lock = str(paths / "live" / "state" / "writer.lock")
    mine = (lock, cutover.FLAG_PATH, cp.BUILD_PATH, cp.CHECKOUT_PATH)
    p = subprocess.Popen([sys.executable, "-B", "-c", HOLDER, ROOT, *mine], stdout=subprocess.PIPE, text=True)
    try:
        # the child runs on THIS test's paths, every one of them (R1235 mutant C6: a child given the lock alone
        # passed - and would have read the machine's flag and build)
        assert p.stdout.readline().strip() == "|".join(mine)
        assert p.stdout.readline().strip() == "held"
        t0 = time.monotonic()
        with pytest.raises(cutover.CutoverRefused, match="another process"):
            with cp.writer_lock():
                pass
        assert time.monotonic() - t0 < 5, "refused at once, not after waiting"
    finally:
        p.kill()
        p.wait()
    with cp.writer_lock():                               # free again once the holder is gone
        pass


def test_the_waiting_lock_waits_for_the_holder_and_leaves_no_marker(paths, capsys):
    """T0 plan B36, review round 4, M1: the pass waits for the holder, asks for the lock with a marker, and gives up in
    bounded time; a refusal that is not "another process holds" is never waited for."""
    lock = str(paths / "live" / "state" / "writer.lock")
    want = lock + ".want"
    mine = (lock, cutover.FLAG_PATH, cp.BUILD_PATH, cp.CHECKOUT_PATH)
    p = subprocess.Popen([sys.executable, "-B", "-c", HOLDER, ROOT, *mine], stdout=subprocess.PIPE, text=True)
    try:
        assert p.stdout.readline().strip() == "|".join(mine) and p.stdout.readline().strip() == "held"
        t0 = time.monotonic()
        with pytest.raises(cutover.CutoverRefused, match="another process"):
            with cp.waiting_writer_lock(max_wait_s=1.0, step_s=0.2):
                pytest.fail("held by another process")
        assert 0.9 < time.monotonic() - t0 < 10 and not os.path.exists(want)
        seen = []

        def nap(s, real=time.sleep):
            seen.append(os.path.exists(want))
            p.kill()
            p.wait()
            real(0.2)
        cp.time.sleep, old = nap, cp.time.sleep
        try:
            with cp.waiting_writer_lock(max_wait_s=30, step_s=0.2):
                assert cp._held is not None and not os.path.exists(want)
        finally:
            cp.time.sleep = old
        assert seen and all(seen), "the marker is there while it waits"
    finally:
        p.kill()
        p.wait()
    assert cp._held is None and "taken after the wait" in capsys.readouterr().out
    with pytest.raises(ZeroDivisionError):                # an error inside is raised, and the lock is let go
        with cp.waiting_writer_lock():
            1 / 0
    assert cp._held is None
    with cp.writer_lock():
        t0 = time.monotonic()
        with pytest.raises(RuntimeError, match="already held"):
            with cp.waiting_writer_lock(max_wait_s=30):
                pass
        assert time.monotonic() - t0 < 5


TORN = r"""
import sqlite3, sys, time
c = sqlite3.connect(sys.argv[1], isolation_level=None)
c.execute("PRAGMA cache_size=10")                   # tiny cache: changed pages spill into the file
c.execute("BEGIN IMMEDIATE")
c.executemany("INSERT INTO which VALUES (?)", [("torn" + "x" * 900,) for _ in range(3000)])
print("mid-transaction", flush=True)
time.sleep(60)                                      # killed here: no COMMIT, no ROLLBACK
"""


def test_taking_the_lock_recovers_a_writer_killed_mid_transaction(paths):
    """R1176 finding 4: a hot journal made every read-only open fail and any copy torn, while the lock was
    free. The next lock holder must roll it back before anyone reads or copies the catalogue."""
    (paths / "CUTOVER").write_text("")
    build = cp.BUILD_PATH
    p = subprocess.Popen([sys.executable, "-B", "-c", TORN, build], stdout=subprocess.PIPE, text=True)
    try:
        assert p.stdout.readline().strip() == "mid-transaction"
    finally:
        p.kill()
        p.wait()
    assert os.path.exists(build + "-journal"), "the crash left a hot journal (the test's own precondition)"
    with pytest.raises(sqlite3.OperationalError):
        cp.connect().execute("SELECT count(*) FROM which").fetchone()
    with cp.writer_lock():
        pass
    assert not os.path.exists(build + "-journal")
    assert cp.connect().execute("SELECT name FROM which").fetchall() == [("build",)], "the torn rows are gone"


def test_a_persist_mode_journal_is_not_hot(paths):
    """AR-153: journal_mode=PERSIST keeps the journal after a commit with a zeroed header - not hot. The lock
    refused every such catalogue when it tested only "exists and is not empty"."""
    build = cp.BUILD_PATH
    c = sqlite3.connect(build)                      # the setup is a writer: before the flag (R1209's hook)
    c.execute("PRAGMA journal_mode=PERSIST")
    c.execute("INSERT INTO which VALUES ('committed')")
    c.commit()
    c.close()
    (paths / "CUTOVER").write_text("")
    j = build + "-journal"
    assert os.path.getsize(j) > 0 and not cp.journal_is_hot(j), "precondition: a kept, zeroed journal"
    with cp.writer_lock():
        pass
    assert sorted(r[0] for r in cp.connect().execute("SELECT name FROM which")) == ["build", "committed"]


class _NoRollback:
    """A connection that opens fine but leaves the journal where it is (as a live writer's journal stays)."""
    def execute(self, *_a):
        return self

    def fetchone(self):
        return (1,)

    def close(self):
        pass


def test_a_live_journal_is_hot_and_refused(paths, monkeypatch):
    """Positive control for the magic check, and the message names the likely cause."""
    (paths / "CUTOVER").write_text("")
    j = cp.BUILD_PATH + "-journal"
    assert not cp.journal_is_hot(j), "no journal: not hot"
    with open(j, "wb") as fh:
        fh.write(cp.JOURNAL_MAGIC + bytes(504))
    assert cp.journal_is_hot(j)
    monkeypatch.setattr(cp.sqlite3, "connect", lambda *a, **k: _NoRollback())
    with pytest.raises(RuntimeError, match="WITHOUT the writer lock"):
        with cp.writer_lock():
            pass


def test_a_busy_catalogue_names_the_unlocked_writer(paths, monkeypatch):
    (paths / "CUTOVER").write_text("")

    class Busy(_NoRollback):
        def execute(self, *_a):
            raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(cp.sqlite3, "connect", lambda *a, **k: Busy())
    with pytest.raises(RuntimeError, match="WITHOUT the writer lock"):
        with cp.writer_lock():
            pass


# ---- connect_path: the one-line replacement for a tool's own sqlite3.connect(<catalogue>) ---------------
def test_connect_path_before_t0_opens_the_tool_s_own_path(paths, tmp_path):
    other = tmp_path / "a_test_catalogue.db"
    with sqlite3.connect(other) as c:
        c.execute("CREATE TABLE which (name TEXT)")
        c.execute("INSERT INTO which VALUES ('other')")
    assert _which(cp.connect_path(other, write=False)) == "other", "a --db argument or a test's copy still works"
    with pytest.raises(sqlite3.OperationalError):
        cp.connect_path(other, write=False).execute("INSERT INTO which VALUES ('x')")
    w = cp.connect_path(str(other), write=True)
    w.execute("INSERT INTO which VALUES ('x')")
    w.commit()
    with pytest.raises(FileNotFoundError):
        cp.connect_path(tmp_path / "missing.db", write=True)
    assert not (tmp_path / "missing.db").exists(), "never created"


def test_connect_path_after_t0_opens_only_the_build(paths, tmp_path):
    (paths / "CUTOVER").write_text("")
    with pytest.raises(cutover.CutoverRefused, match="not"):
        cp.connect_path(cp.CHECKOUT_PATH, write=False)               # a worktree's data/catalog.db
    assert _which(cp.connect_path(cp.BUILD_PATH, write=False)) == "build"
    spelled = os.path.join(os.path.dirname(cp.BUILD_PATH), ".", os.path.basename(cp.BUILD_PATH))
    assert _which(cp.connect_path(spelled.upper() if os.name == "nt" else spelled, write=False)) == "build"
    with pytest.raises(cutover.CutoverRefused, match="lock"):
        cp.connect_path(cp.BUILD_PATH, write=True)
    with cp.writer_lock():
        cp.connect_path(cp.BUILD_PATH, write=True).execute("INSERT INTO which VALUES ('y')").connection.commit()


def test_write_session_before_t0_takes_no_lock(paths):
    lock_dir = os.path.dirname(cp.LOCK_PATH)
    with cp.write_session():
        c = cp.connect(write=True)
        c.execute("INSERT INTO which VALUES ('w')")
        c.commit()
        c.close()
    assert not os.path.exists(lock_dir), "no lock folder is made before T0 (CI's Linux runner)"


def test_write_session_after_t0_holds_the_lock_and_is_reentrant(paths):
    (paths / "CUTOVER").write_text("")
    with pytest.raises(cutover.CutoverRefused, match="single-writer lock"):
        cp.connect(write=True)
    with cp.write_session():
        with cp.write_session():                          # the updater holds it; a cataloguer inside it
            c = cp.connect(write=True)
            c.execute("INSERT INTO which VALUES ('w')")
            c.commit()
            c.close()
        assert cp._held is not None, "the inner session did not release the outer one's lock"
    assert cp._held is None
    with pytest.raises(cutover.CutoverRefused):
        cp.connect(write=True)                           # released again


SCRIPT = r"""
import sys, time
sys.path.insert(0, {root!r})
from core import catalog_path as cp, cutover
cp.LOCK_PATH, cp.BUILD_PATH, cutover.FLAG_PATH = {lock!r}, {build!r}, {flag!r}
# after T0 the lock is the LIVE checkout's only (R1253): this script's own checkout plays it
import os
cp.LIVE_STORE_ROOT = {root!r}
for _v in ("ECONDL_DATA", "ECONDL_CATALOG", "ECONDL_ROOT", "AQUEDUCT_DATA_ROOT"):
    os.environ.pop(_v, None)
cp.write_session_for_process()
c = cp.connect(write=True)
c.execute("INSERT INTO which VALUES ('script')")
c.commit()
print("HELD", flush=True)
time.sleep(float(sys.argv[1]))
"""


def test_a_top_level_script_holds_the_lock_until_it_exits(paths):
    """write_session_for_process: a cataloguing script with no main() holds the lock for its whole life, and
    its exit - clean or killed - releases it."""
    (paths / "CUTOVER").write_text("")
    code = SCRIPT.format(root=ROOT, lock=cp.LOCK_PATH, build=cp.BUILD_PATH, flag=str(paths / "CUTOVER"))
    for how in ("exit", "kill"):
        p = subprocess.Popen([sys.executable, "-B", "-c", code, "2" if how == "exit" else "60"],
                             stdout=subprocess.PIPE, text=True)
        assert p.stdout.readline().strip() == "HELD"
        with pytest.raises(cutover.CutoverRefused, match="another process"):
            with cp.writer_lock():
                pass
        if how == "kill":
            p.kill()
        p.wait(30)
        with cp.writer_lock():                               # free again
            pass
    import pathlib
    c = sqlite3.connect(pathlib.Path(cp.BUILD_PATH).resolve().as_uri() + "?mode=ro", uri=True)   # a check reads
    assert [r[0] for r in c.execute("SELECT name FROM which WHERE name='script'")] == ["script", "script"]
    c.close()


def test_under_names_the_checkout_s_catalogue():
    """The real constants: a tool's own ROOT names the checkout's file, production's the build. CHECKOUT_PATH
    and BUILD_PATH are what the source builds from those roots (tests/conftest.py moves the attributes)."""
    src = open(cp.__file__, encoding="utf-8").read()
    assert 'CHECKOUT_PATH = os.path.join(ROOT, "data", "catalog.db")' in src
    assert 'BUILD_PATH = os.path.join(LIVE_STORE_ROOT, "data", "catalog.db")' in src
    assert cp.under(cp.ROOT) == os.path.join(cp.ROOT, "data", "catalog.db")
    assert cp.under(cp.LIVE_STORE_ROOT) == os.path.join(cp.LIVE_STORE_ROOT, "data", "catalog.db"), \
        "production's own ROOT names the build"


def test_connect_path_passes_sqlite_options(paths, tmp_path):
    sqlite3.register_converter("cp_test_marked", lambda b: ("converted", b.decode()))   # a type only this test uses
    with sqlite3.connect(cp.CHECKOUT_PATH) as w:
        w.execute("CREATE TABLE stamped (d cp_test_marked)")
        w.execute("INSERT INTO stamped VALUES ('2026-09-24')")
    w.close()
    c = cp.connect_path(cp.CHECKOUT_PATH, write=False, detect_types=sqlite3.PARSE_DECLTYPES, check_same_thread=False)
    assert _which(c) == "checkout"
    got = c.execute("SELECT d FROM stamped").fetchone()[0]
    assert got == ("converted", "2026-09-24"), f"detect_types did not reach sqlite3.connect: {got!r}"


def test_after_t0_a_link_to_the_build_opens_it(paths, tmp_path):
    """A junction (Windows) or symlink to the build's folder names the same file: realpath, not abspath."""
    link = tmp_path / "link_to_build"
    target = os.path.dirname(cp.BUILD_PATH)
    if os.name == "nt":
        made = subprocess.run(["cmd", "/c", "mklink", "/J", str(link), target], capture_output=True).returncode == 0
    else:
        os.symlink(target, link)
        made = True
    if not made:
        pytest.skip("could not make a junction here")
    (paths / "CUTOVER").write_text("")
    assert _which(cp.connect_path(link / "catalog.db", write=False)) == "build"


def test_the_lock_is_not_reentrant(paths):
    with cp.writer_lock():
        with pytest.raises(RuntimeError):
            with cp.writer_lock():
                pass


def test_the_resolver_has_no_override():
    src = open(cp.__file__, encoding="utf-8").read()
    code = re.sub(r'"""[\s\S]*?"""', "", src)
    code = "\n".join(l for l in code.splitlines() if not l.lstrip().startswith("#"))
    for banned in ("environ", "getenv", "argv"):
        assert banned not in code, f"core/catalog_path.py reads {banned!r}: the paths must not be overridable"
    # the DEFAULTS, read from the source: tests/conftest.py points LOCK_PATH, BUILD_PATH, CHECKOUT_PATH and (since
    # B24's review M7) LIVE_STATE_DIR at temporary paths for every test (R1227/R1230), so the live attributes are
    # not the defaults here
    assert 'LIVE_STORE_ROOT = r"E:\\research\\econfindatalibrary"' in src
    assert 'LOCK_PATH = r"E:\\econ_live\\state\\writer.lock"' in src
    assert cp.LIVE_STORE_ROOT == r"E:\research\econfindatalibrary"
    assert 'BUILD_PATH = os.path.join(LIVE_STORE_ROOT, "data", "catalog.db")' in src, "the production checkout IS the build"
    assert 'LIVE_STATE_DIR = os.path.join(LIVE_STORE_ROOT, "data", "_aqueduct")' in src


# ---- the ratchet: files that name catalog.db outside the resolver may only become fewer ---------------
LEGACY = os.path.join(ROOT, "tests", "catalog_db_legacy.txt")
# clients/ IS scanned (R1176: the updater's own catalogue open lives in clients/python/econdl/_catalog.py).
# Code that names the catalogue: the literal, the variable that overrides it, the name split in two, or
# the module constant several files import instead of naming the file (AR-153).
NAMES_CATALOGUE = re.compile(r"catalog\.db|ECONDL_CATALOG|\bCATALOG_DB\b|[\"']catalog[\"']\s*[+,]\s*[\"']\.db[\"']")
# A narrow exemption: only the named function of the named file is left out of the scan.
EXEMPT_FUNCTIONS = {"updater/run.py": frozenset({"_selfhost_preflight"}),   # names ECONDL_CATALOG to REFUSE it
                    "updater/blob.py": frozenset({"refuse_unless_live_checkout"}),   # the same refusal (R1217)
                    # the release-watch probe child's env points ECONDL_CATALOG at a path that cannot exist (premise
                    # pinned in tests/test_release_watch_sandbox.py: test_b8_6_the_child_env_is_exactly_the_allow_list)
                    "updater/release_watch.py": frozenset({"child_env"}),
                    # test fixtures: hand the devserver child its TEMPORARY fixture catalogue ($ECONDL_CATALOG)
                    # and name their own temporary copies; none opens the real catalogue (premise pinned below)
                    "api/test_conformance.py": frozenset({"store", "test_metadata_description_citation_fallback",
                                                          "test_status_data_unavailable_vs_resolver_empty_distinct"})}
# Whole files outside the resolver BY DESIGN, each with the premise that makes it safe pinned below.
EXEMPT_FILES = {
    # The PUBLISHED client (pip install econdl): standalone, so it cannot import core.catalog_path, and its
    # users point it at their own copy. It opens mode=ro only (pinned by the test below), and in-repo the
    # updater's post-T0 preflight refuses to run unless econdl's default_db() IS the build
    # (updater/run.py _selfhost_preflight).
    "clients/python/econdl/_catalog.py",
    # the two paths that econdl/_catalog.py reads in a checkout; it opens nothing (premise pinned below)
    "clients/python/econdl_checkout.py",
}


def _code_only(src: str, ext: str, rel: str = "") -> str:
    """Only CODE counts, so a migrated file that still MENTIONS catalog.db in a comment or docstring leaves
    the list (R1176). Python goes through the parser (tests/_repo_walk.code_text, AR-153): other strings,
    triple-quoted ones included, are kept and implicit concatenation is joined. Shell: '#' lines dropped."""
    import _repo_walk
    if ext == ".py":
        return _repo_walk.code_text(src, EXEMPT_FUNCTIONS.get(rel, frozenset()))
    return "\n".join(l for l in src.splitlines() if not l.lstrip().startswith("#"))


def _naming_files(root=ROOT):
    found = set()
    import _repo_walk                                  # the one shared walk (R1178): the TRACKED files of a checkout
    for rel, p in _repo_walk.code_files((".py", ".ps1", ".sh"), root):
        with open(p, encoding="utf-8", errors="replace") as fh:
            if NAMES_CATALOGUE.search(_code_only(fh.read(), os.path.splitext(p)[1], rel)):
                found.add(rel)
    found.discard("core/catalog_path.py")
    return found - EXEMPT_FILES


def test_the_exempt_client_opens_read_only_and_the_preflight_checks_it(tmp_path):
    """The premises of EXEMPT_FILES: econdl's catalogue open cannot write, and updater/run.py's preflight
    compares econdl's default_db() with the build."""
    sys.path.insert(0, os.path.join(ROOT, "clients", "python"))
    from econdl import _catalog
    db = tmp_path / "c.db"
    with sqlite3.connect(db) as c:
        c.execute("CREATE TABLE series (series_id TEXT)")
    c.close()
    con = _catalog.connect(str(db))
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        con.execute("INSERT INTO series VALUES ('x')")
    con.close()
    run_src = open(os.path.join(ROOT, "updater", "run.py"), encoding="utf-8").read()
    pre = run_src[run_src.index("def _selfhost_preflight"):]
    body = pre[:pre.index("\ndef ")]
    assert "econdl_db = econdl_catalog.default_db()" in body and "econdl_db, BUILD_PATH" in body
    import ast
    ws = ast.parse(open(os.path.join(ROOT, "clients", "python", "econdl_checkout.py"), encoding="utf-8").read())
    assert [type(n).__name__ for n in ws.body] == ["Expr", "Assign", "Assign"], "it only names two paths"
    assert EXEMPT_FILES == {"clients/python/econdl/_catalog.py", "clients/python/econdl_checkout.py"}, \
        "a new exemption needs its own premise test"


def test_the_exempt_client_answers_only_the_build_after_t0(tmp_path, monkeypatch):
    """R1194 finding 2: the preflight guards updater/run.py only, yet core/derive_csv.py and other in-repo
    users read through econdl's default_db(). After the cutover it answers the build or refuses."""
    sys.path.insert(0, os.path.join(ROOT, "clients", "python"))
    from econdl import _catalog
    # the DEFAULTS, from the sources (tests/conftest.py moves the attributes of both, R1230)
    client = open(os.path.join(ROOT, "clients", "python", "econdl_checkout.py"), encoding="utf-8").read()
    core_src = open(cutover.__file__, encoding="utf-8").read() + open(cp.__file__, encoding="utf-8").read()
    assert _catalog._checkout_rule() == (r"C:\ProgramData\econ\CUTOVER",
                                       r"E:\research\econfindatalibrary\data\catalog.db"), \
        "econdl from this checkout reads that file"
    assert 'CUTOVER_FLAG = r"C:\\ProgramData\\econ\\CUTOVER"' in client and \
        'FLAG_PATH = r"C:\\ProgramData\\econ\\CUTOVER"' in core_src, "the client's copy of the flag drifted from core"
    assert 'BUILD_DB = r"E:\\research\\econfindatalibrary\\data\\catalog.db"' in client and \
        'LIVE_STORE_ROOT = r"E:\\research\\econfindatalibrary"' in core_src, \
        "the client's copy of the build drifted from core"
    assert _catalog._CUTOVER_FLAG == cutover.FLAG_PATH and _catalog._BUILD_DB == cp.BUILD_PATH, \
        "and the guard moved both copies together"
    build, other = tmp_path / "build.db", tmp_path / "other.db"
    for p in (build, other):
        p.write_bytes(b"")
    monkeypatch.setattr(_catalog, "_CUTOVER_FLAG", str(tmp_path / "CUTOVER"))
    monkeypatch.setattr(_catalog, "_BUILD_DB", str(build))
    monkeypatch.setattr(_catalog, "_DEFAULT_DB", str(other))
    monkeypatch.setenv("ECONDL_CATALOG", str(other))
    assert _catalog.default_db() == str(other), "before the cutover: unchanged"
    (tmp_path / "CUTOVER").write_text("")
    with pytest.raises(RuntimeError, match="refused"):
        _catalog.default_db()                                  # the override
    spelled = os.path.join(str(tmp_path), ".", "BUILD.DB" if os.name == "nt" else "build.db")
    monkeypatch.setenv("ECONDL_CATALOG", spelled)
    assert _catalog.default_db() == str(build), "the build under another spelling is the build (realpath/normcase)"
    monkeypatch.delenv("ECONDL_CATALOG")
    assert _catalog.default_db() == str(build), \
        "a checkout whose own copy is not the build gets the build - core.catalog_path's answer (R1199)"


def test_the_exempt_clients_flag_rule_is_cores(tmp_path, monkeypatch):
    """R1199: econdl used os.path.exists; core.cutover counts an UNREADABLE flag as cut over (fail closed)."""
    sys.path.insert(0, os.path.join(ROOT, "clients", "python"))
    from econdl import _catalog
    monkeypatch.setattr(_catalog, "_CUTOVER_FLAG", str(tmp_path / "CUTOVER"))
    assert _catalog._cut_over() is False
    real = os.stat

    def unreadable(p, *a, **k):
        if str(p) == str(tmp_path / "CUTOVER"):
            raise PermissionError(13, "denied")
        return real(p, *a, **k)
    monkeypatch.setattr(_catalog.os, "stat", unreadable)
    assert _catalog._cut_over() is True


def _conformance_functions():
    import ast
    tree = ast.parse(open(os.path.join(ROOT, "api", "test_conformance.py"), encoding="utf-8").read())
    return {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}


def _bindings(fn, var):
    """Every statement or node that binds `var` inside `fn`: an assignment of any kind (=, +=, annotated, walrus),
    a for / comprehension / with target, del, an except name, an argument, an import alias, global/nonlocal and
    a match capture. Each statement counts once; a nested def or lambda that binds it counts too."""
    import ast
    out = []
    for n in ast.walk(fn):
        if isinstance(n, (ast.Assign, ast.AugAssign, ast.AnnAssign, ast.For, ast.AsyncFor, ast.With, ast.AsyncWith,
                          ast.Delete, ast.NamedExpr, ast.comprehension)):
            targets = (n.targets if isinstance(n, (ast.Assign, ast.Delete)) else
                       [i.optional_vars for i in n.items if i.optional_vars is not None]
                       if isinstance(n, (ast.With, ast.AsyncWith)) else [n.target])
            if any(isinstance(x, ast.Name) and x.id == var for t in targets for x in ast.walk(t)):
                out.append(n)
        elif isinstance(n, ast.ExceptHandler) and n.name == var:
            out.append(n)
        elif isinstance(n, ast.arg) and n.arg == var:
            out.append(n)
        elif isinstance(n, (ast.Import, ast.ImportFrom)) and any((a.asname or a.name.split('.')[0]) == var
                                                                for a in n.names):
            out.append(n)
        elif isinstance(n, (ast.Global, ast.Nonlocal)) and var in n.names:
            out.append(n)
        elif isinstance(n, (ast.MatchAs, ast.MatchStar)) and n.name == var:
            out.append(n)
    return out


_PATCHABLE = {"tempfile", "os", "os.path", "shutil"}


def _module_attribute_writes(tree):
    import ast
    names = set(_PATCHABLE)
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            names |= {a.asname for a in n.names if a.asname and a.name in _PATCHABLE}
        elif isinstance(n, ast.ImportFrom) and n.module == "os":
            names |= {a.asname or a.name for a in n.names if a.name == "path"}
    out = []
    for n in ast.walk(tree):
        targets = (n.targets if isinstance(n, ast.Assign) else [n.target] if isinstance(n, (ast.AugAssign, ast.AnnAssign))
                   else [])
        out += [ast.unparse(t) for t in targets if isinstance(t, ast.Attribute) and ast.unparse(t.value) in names]
        if isinstance(n, ast.Call) and ast.unparse(n.func) in ("setattr", "delattr") and n.args \
                and ast.unparse(n.args[0]) in names:
            out.append(ast.unparse(n))
    return out


def test_the_module_rules_can_fail():
    import ast
    fn = ast.parse("def f():\n    import os.path as tempfile\n    tmpdir = tempfile.mkdtemp(prefix='x')\n").body[0]
    b = _bindings(fn, "tempfile")
    assert len(b) == 1 and b[0].names[0].asname == "tempfile", "P: an alias binding is seen, and it is not plain"
    for code in ("import tempfile as _tf\n_tf.mkdtemp = lambda **k: 'x'\n", "tempfile.mkdtemp = None\n",
                 "setattr(shutil, 'copy', None)\n", "os.path.join = None\n", "from os import path as p\np.join = 1\n"):
        assert _module_attribute_writes(ast.parse(code)), code
    assert not _module_attribute_writes(ast.parse("x = tempfile.mkdtemp()\nos.environ['A'] = 'b'\n"))


def test_the_binding_rule_can_fail():
    import ast
    good = "def f():\n    tmpdir = tempfile.mkdtemp(prefix='x')\n"
    assert len(_bindings(ast.parse(good).body[0], "tmpdir")) == 1
    for extra in ("    tmpdir += 'y'\n", "    tmpdir: str = 'y'\n", "    (tmpdir := 'y')\n",
                  "    for tmpdir in []:\n        pass\n", "    [0 for tmpdir in []]\n",
                  "    with open('x') as tmpdir:\n        pass\n", "    del tmpdir\n",
                  "    try:\n        pass\n    except Exception as tmpdir:\n        pass\n",
                  "    import os as tmpdir\n", "    global tmpdir\n", "    a, tmpdir = 1, 2\n"):
        assert len(_bindings(ast.parse(good + extra).body[0], "tmpdir")) == 2, extra


def test_the_conformance_exemption_names_only_temporary_fixtures():
    """The premise of EXEMPT_FUNCTIONS["api/test_conformance.py"] (t0_ready legacy-catalogue, 2026-11-17): the three
    functions never open the real catalogue. The `store` fixture builds a catalogue in a tempfile.mkdtemp() folder,
    hands it to the devserver child as $ECONDL_CATALOG (the devserver's documented input) and restores the
    variable; the two tests copy THAT fixture into their own tempfile.mkdtemp() folder and open only the copy."""
    import ast
    assert EXEMPT_FUNCTIONS["api/test_conformance.py"] == frozenset({
        "store", "test_metadata_description_citation_fallback",
        "test_status_data_unavailable_vs_resolver_empty_distinct"}), "a new exemption needs its premise checked here"
    fns = _conformance_functions()
    store = ast.unparse(fns["store"])
    assert "tmp = tempfile.mkdtemp(" in store and "paths = conformance_fixture.build(tmp)" in store
    sets = [n for n in ast.walk(fns["store"]) if isinstance(n, ast.Assign)
            and any("os.environ" in ast.unparse(t) for t in n.targets)]
    # the two exports, and the restore loop's `os.environ[k] = v` over the saved `prev` values - nothing else
    assert {ast.unparse(n.targets[0]): ast.unparse(n.value) for n in sets} == {
        "os.environ['ECONDL_DATA']": "paths['data_root']", "os.environ['ECONDL_CATALOG']": "paths['catalog']",
        "os.environ[k]": "v"}
    assert "finally:" in store and "prev.items()" in store, "the fixture restores the variables"
    assert not [n for n in ast.walk(fns["store"]) if isinstance(n, ast.Call) and ast.unparse(n.func) == "sqlite3.connect"]
    for name in ("test_metadata_description_citation_fallback", "test_status_data_unavailable_vs_resolver_empty_distinct"):
        fn = fns[name]
        # review AR-283 round 2 (R1925): `tmpdir = mkdtemp(...) and <real dir>` and `tmpdir += ...` passed a check
        # of the last assignment's text. Each of the three names is bound EXACTLY ONCE in the function, by any
        # binding form, and that one binding is a plain assignment of exactly the expected expression.
        for var, ok in (
                ("src_cat", lambda v: ast.unparse(v) == "store['catalog']"),
                ("tmpdir", lambda v: isinstance(v, ast.Call) and ast.unparse(v.func) == "tempfile.mkdtemp"
                 and not v.args and all(k.arg == "prefix" and isinstance(k.value, ast.Constant) for k in v.keywords)),
                ("tmp_cat", lambda v: ast.unparse(v) == "os.path.join(tmpdir, 'catalog.db')")):
            binds = _bindings(fn, var)
            assert len(binds) == 1, (name, var, [ast.unparse(b) if isinstance(b, ast.AST) else b for b in binds])
            b = binds[0]
            assert isinstance(b, ast.Assign) and len(b.targets) == 1 and isinstance(b.targets[0], ast.Name) \
                and ok(b.value), (name, var, ast.unparse(b))
        # round 3 (P): the modules those expressions name are the real ones - each bound at most once in the
        # test, and only by a plain `import <name>` (an alias such as `import os.path as tempfile` repointed it)
        for mod in ("tempfile", "os", "shutil"):
            binds = _bindings(fn, mod)
            assert len(binds) <= 1 and all(isinstance(b, ast.Import) and len(b.names) == 1
                                           and b.names[0].name == mod and b.names[0].asname is None for b in binds), \
                (name, mod, [ast.unparse(b) if isinstance(b, ast.AST) else b for b in binds])
        opens = [n for n in ast.walk(fn) if isinstance(n, ast.Call) and ast.unparse(n.func) == "sqlite3.connect"]
        assert opens and all(ast.unparse(o.args[0]) == "tmp_cat" for o in opens), name
    # Q: nothing in the file replaces an attribute of those modules (an assignment or a setattr), under their own
    # name or a module-level alias
    tree = ast.parse(open(os.path.join(ROOT, "api", "test_conformance.py"), encoding="utf-8").read())
    assert not _module_attribute_writes(tree), _module_attribute_writes(tree)


# Review AR-283 (R1923): checking a few opener SHAPES proved nothing - a repointed path, a copy of the real file,
# an ATTACH, a --catalog argument and os.environ.update all named the real catalogue and passed. So the rule is
# on what the exemption hides: in EVERY top-level def of an exempted name (a dead duplicate def included), the
# lines that name the catalogue (NAMES_CATALOGUE over _repo_walk.code_text, the ratchet's own reader) are
# EXACTLY these. Any other naming line, anywhere in the three functions, fails.
_CONFORMANCE_NAMING_LINES = {
    "store": ["prev = {k: os.environ.get(k) for k in ('ECONDL_DATA', 'ECONDL_CATALOG')}",
              "os.environ['ECONDL_CATALOG'] = paths['catalog']"],
    "test_metadata_description_citation_fallback": ["tmp_cat = os.path.join(tmpdir, 'catalog.db')"],
    "test_status_data_unavailable_vs_resolver_empty_distinct": ["tmp_cat = os.path.join(tmpdir, 'catalog.db')"],
}


def _naming_lines_of_each_def(src):
    import ast
    import _repo_walk
    out = []
    for n in ast.parse(src).body:
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name in _CONFORMANCE_NAMING_LINES:
            code = _repo_walk.code_text(ast.get_source_segment(src, n))
            out.append((n.name, [l.strip() for l in code.splitlines() if NAMES_CATALOGUE.search(l)]))
    return out


def test_the_conformance_exemption_hides_only_the_four_known_lines():
    assert set(_CONFORMANCE_NAMING_LINES) == EXEMPT_FUNCTIONS["api/test_conformance.py"]
    src = open(os.path.join(ROOT, "api", "test_conformance.py"), encoding="utf-8").read()
    got = _naming_lines_of_each_def(src)
    assert sorted(name for name, _l in got) == sorted(_CONFORMANCE_NAMING_LINES), \
        f"each exempted name is defined exactly once at top level: {[name for name, _l in got]}"
    for name, lines in got:
        assert lines == _CONFORMANCE_NAMING_LINES[name], (name, lines)


def test_the_four_line_rule_can_fail():
    src = open(os.path.join(ROOT, "api", "test_conformance.py"), encoding="utf-8").read()
    anchor = "    paths = conformance_fixture.build(tmp)\n"
    assert src.count(anchor) == 1
    for extra in ("    paths['catalog'] = os.path.join(_REPO, 'data', 'catalog.db')\n",
                  "    os.environ.update(ECONDL_CATALOG=paths['data_root'])\n",
                  "    x = sqlite3.connect('x').execute(\"ATTACH 'data/catalog.db' AS live\")\n"):
        lines = dict(_naming_lines_of_each_def(src.replace(anchor, anchor + extra)))["store"]
        assert lines != _CONFORMANCE_NAMING_LINES["store"], extra
    dup = "def store():\n    return 1\n\n\n" + src
    assert [n for n, _l in _naming_lines_of_each_def(dup)].count("store") == 2


def test_the_conformance_exemption_can_fail():
    """Dropping the three functions is what clears the file - and nothing else in it names the catalogue."""
    import _repo_walk
    src = open(os.path.join(ROOT, "api", "test_conformance.py"), encoding="utf-8").read()
    assert NAMES_CATALOGUE.search(_repo_walk.code_text(src)), "without the exemption the file names the catalogue"
    assert not NAMES_CATALOGUE.search(_code_only(src, ".py", "api/test_conformance.py"))


def test_the_catalogue_ratchet_can_fail():
    for code in ('p = os.path.join(ROOT, "data", "catalog.db")', 'os.environ.get("ECONDL_CATALOG")',
                 'name = "catalog" + ".db"', 'os.path.join(d, "catalog", ".db")'):
        assert NAMES_CATALOGUE.search(_code_only(code, ".py")), code
    assert not NAMES_CATALOGUE.search(_code_only('# the old catalog.db road\nx = 1\n"""uses catalog.db"""', ".py"))
    # AR-153: what the regex-based reader missed or hid
    for code in ('p = "catalog" ".db"',                                   # implicit concatenation
                 "SQL = '''ATTACH \"data/catalog.db\" AS c'''\nx = 1",   # a triple-quoted string that is CODE
                 'from core.paths import CATALOG_DB',                      # the module constant
                 'def f():\n    """doc"""\n    return "catalog.db"'):    # code after a docstring
        assert NAMES_CATALOGUE.search(_code_only(code, ".py")), code
    assert not NAMES_CATALOGUE.search(_code_only('def f():\n    """uses catalog.db"""\n    return 1', ".py"))
    run = 'def _selfhost_preflight(a):\n    os.environ.get("ECONDL_CATALOG")\n\ndef other():\n    return "catalog.db"'
    assert NAMES_CATALOGUE.search(_code_only(run, ".py", "updater/run.py")), "the rest of run.py is scanned"
    assert not NAMES_CATALOGUE.search(_code_only(run.split("\n\n")[0], ".py", "updater/run.py"))
    assert NAMES_CATALOGUE.search(_code_only("x = (", ".py") + "catalog.db"), "unparsable: scanned raw"
    nested = 'class C:\n    def _selfhost_preflight(self):\n        return "catalog.db"'
    assert NAMES_CATALOGUE.search(_code_only(nested, ".py", "updater/run.py")), "only the module-level function is exempt"


def test_no_new_file_names_catalog_db_outside_the_resolver():
    legacy = {l.strip() for l in open(LEGACY, encoding="utf-8") if l.strip() and not l.startswith("#")}
    found = _naming_files()
    assert found - legacy == set(), "new files name catalog.db: open it through core.catalog_path.connect"
    gone = legacy - found
    assert not gone, f"these no longer name catalog.db - remove them from {LEGACY}: {sorted(gone)}"


def test_after_t0_the_writer_lock_refuses_a_non_live_checkout_before_opening_the_lock(paths, monkeypatch):
    """R1253: one check in writer_lock() covers every catalogue writer (57 files) - and a refused run never
    holds the machine-wide lock, not even for a moment (the lock file is not even created)."""
    from updater import blob
    (paths / "CUTOVER").write_text("")
    monkeypatch.setattr(blob, "_code_root", lambda: str(paths / "a_worktree"))
    blob._live_checkout_ok.clear()
    for enter in (cp.writer_lock, cp.write_session):
        with pytest.raises(cutover.CutoverRefused, match="R1203"):
            with enter():
                pass
    assert not os.path.exists(cp.LOCK_PATH), "the lock file was opened before the refusal"


@pytest.mark.parametrize("root", ["config.ROOT", "config.DATA_ROOT", "ECONDL_DATA", "ECONDL_CATALOG"])
def test_after_t0_the_writer_lock_refuses_a_live_checkout_that_reads_another_root(paths, monkeypatch, root):
    """Round 5 N3: the code root alone is not the rule. A run from the LIVE checkout whose ECONDL_ROOT / data root /
    ECONDL_DATA / ECONDL_CATALOG points at a worktree still publishes the worktree's data - refused, before the lock."""
    from updater import blob, config
    (paths / "CUTOVER").write_text("")
    elsewhere = paths / "a_worktree"
    (elsewhere / "data" / "clean_full").mkdir(parents=True)
    if root == "config.ROOT":
        monkeypatch.setattr(config, "ROOT", str(elsewhere))
    elif root == "config.DATA_ROOT":
        monkeypatch.setattr(config, "DATA_ROOT", str(elsewhere / "data" / "clean_full"))
    elif root == "ECONDL_DATA":
        monkeypatch.setenv("ECONDL_DATA", str(elsewhere / "data" / "clean_full"))
    else:
        monkeypatch.setenv("ECONDL_CATALOG", str(elsewhere / "catalog.db"))
    blob._live_checkout_ok.clear()
    with pytest.raises(cutover.CutoverRefused, match=re.escape(root)):
        with cp.writer_lock():
            pass
    assert not os.path.exists(cp.LOCK_PATH), "the lock file was opened before the refusal"


def test_negative_control_the_live_checkout_with_live_roots_takes_the_writer_lock(paths):
    from updater import blob
    (paths / "CUTOVER").write_text("")
    blob._live_checkout_ok.clear()
    with cp.writer_lock():
        assert os.path.exists(cp.LOCK_PATH)
