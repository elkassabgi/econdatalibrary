"""Suite-wide guards.

NO TEST STARTS A STATE SYNC (R1204). tests/test_derive_csv_bulk_blob_route.py ran derive_csv_bulk end to end,
and after a clean put the tool's _durable_clear started `python -m updater.run --pull-state` as a CHILD
process in the real checkout - where none of the test's patches reach (not the flag, not STATE_DB, not
R2Blob). With credentials in the environment that child downloads production state and replaces the
checkout's data/_aqueduct/state.db (the R340 class); tools/pretest.py runs this suite in the production
checkout, which has a .env. Worktrees and CI were safe only because they hold no credentials.

So every process a test starts is checked: a command line that carries --pull-state or --push-state is
refused, and the test FAILS at teardown even when the tool under test catches the refusal (a swallowed
error must not read as a pass)."""
import re
import subprocess

import pytest

_FORBIDDEN = ("--pull-state", "--push-state")
# NO TEST STARTS A REAL WRANGLER. The wrangler PROCESS roads (core/d1_remote.execute_wrangler, _wrangler and
# execute_file, the deploy and secret tools) reach production from a machine with a Cloudflare login. Tests
# fake subprocess.run or core.d1_remote._wrangler; a wrangler process that gets past the fake is refused here,
# through subprocess.Popen (so subprocess.run too) and os.system.
# What it does NOT cover:
#   * the REST road: core/d1_remote.query() reaches D1 through urllib, which this guard cannot see. It is
#     covered by the empty CLOUDFLARE_API_TOKEN set in _no_cloud_credentials_in_a_test, and its tests fake
#     urlopen;
#   * a wrangler started INSIDE a bash or PowerShell script that a test runs: the guard sees only the
#     command line Python starts (`bash script.sh`). Those tests put a fake npx first on PATH;
#   * a Python tool run as a child process (`[sys.executable, "tools/x.py"]`) that then starts wrangler
#     itself: the child is a new interpreter that loads no conftest, so it has no guard.
# The name is the cutover hook's own pattern (tools/selfhost/cutover_hook.py `_W`: wrangler, wrangler@<version>,
# .cmd/.js/.mjs/.ps1/.exe), widened here to any version after @ (wrangler@^4, 'wrangler@>=3') and to .bat, plus
# npm:wrangler and wrangler-dist/cli.js. It is refused only where it would RUN: as the program (after wrappers
# such as nice/cmd /c/bash -c), or ANYWHERE after a launcher in the same command (npx/pnpx/pnpm/yarn/bunx/bun/
# npm/node, env/sudo/timeout/nohup/xargs/corepack/deno), so a launcher's own options (`env -u HOME`,
# `timeout -s KILL 60`) cannot hide it. Backticks and $( ) cut a command the way ; and | do.
# A plain mention (`grep wrangler`, `rg wrangler`, `pytest -k wrangler`, a stand-in's argument) is not refused.
# Behind a launcher it IS (`timeout 60 pytest -k wrangler`): refusing too much fails one test loudly; refusing
# too little reaches production.
_LAUNCHERS = frozenset({"npx", "pnpx", "pnpm", "yarn", "bunx", "bun", "npm", "node",
                        "env", "sudo", "timeout", "nohup", "xargs", "corepack", "deno"})
_WRAPPERS = frozenset({"nice", "env", "sudo", "cmd", "bash", "sh", "call", "start", "time", "timeout", "pwsh",
                       "powershell", "exec"})


def _hook_wrangler_name():
    """The cutover hook's `_W` without its trailing `\\b.*?`, so it can name ONE token. Read from the hook
    itself (no copy to drift); a hook whose pattern changed shape fails the whole suite here, loudly."""
    import importlib.util
    import os
    import core
    path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(core.__file__))),
                        "tools", "selfhost", "cutover_hook.py")
    spec = importlib.util.spec_from_file_location("_cutover_hook_for_tests", path)
    hook = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(hook)
    tail, version, exts = r"\b.*?", r"(?:@[\w.\-]+)?", r"(?:\.cmd|\.js|\.mjs|\.ps1|\.exe)?"
    if not (version in hook._W and exts in hook._W and hook._W.endswith(tail)):     # not assert: -O drops it
        raise RuntimeError(f"tools/selfhost/cutover_hook.py _W changed shape: {hook._W!r}")
    name = hook._W[:-len(tail)].replace(version, r"(?:@\S+?)?").replace(exts, exts[:-2] + r"|\.bat)?")
    return re.compile(name, re.IGNORECASE)


_WRANGLER_NAME = _hook_wrangler_name()
_WRANGLER_DIST = re.compile(r"(?:^|[/\\])wrangler-dist[/\\]cli\.m?js$", re.IGNORECASE)
_LEX = re.compile(r'"([^"]*)"|\'([^\']*)\'|([;&|()`\r\n]+)|([^\s"\';&|()`]+)')


def _base(token):
    name = re.split(r"[/\\]", token)[-1].lower()
    return re.sub(r"\.(exe|cmd|ps1|bat)$", "", name)


def _is_wrangler(token):
    name = re.sub(r"^npm:", "", re.split(r"[/\\]", token)[-1], flags=re.IGNORECASE)
    return bool(_WRANGLER_NAME.fullmatch(name) or _WRANGLER_DIST.search(token))


def _segments(text, depth=0):
    """The commands in a command line: cut at ; & | ( ) and newlines outside quotes. A quoted part is one token
    AND, when it holds spaces, a command of its own (`bash -c "npx wrangler ..."`)."""
    segs, cur = [], []
    for m in _LEX.finditer(text):
        quoted = m.group(1) if m.group(1) is not None else m.group(2)
        if quoted is not None:
            cur.append(quoted)
            if depth < 4 and re.search(r"\s", quoted.strip()):
                segs.extend(_segments(quoted, depth + 1))
        elif m.group(3):
            segs.append(cur)
            cur = []
        else:
            cur.append(m.group(4))
    segs.append(cur)
    return [s for s in segs if s]


def _starts_a_wrangler(args):
    """True when this command line would RUN wrangler (see the comment above)."""
    if isinstance(args, bytes):
        args = args.decode(errors="replace")
    text = args if isinstance(args, str) else subprocess.list2cmdline([str(a) for a in args])
    for seg in _segments(text):
        i = 0
        while i < len(seg) and (seg[i].startswith("-") or re.fullmatch(r"/[A-Za-z]|\d+|[A-Za-z_]\w*=.*", seg[i])
                                or _base(seg[i]) in _WRAPPERS):
            i += 1
        if i == len(seg):
            continue
        if _is_wrangler(seg[i]):
            return True
        launched = False
        for t in seg:
            if launched and _is_wrangler(t):
                return True
            launched = launched or _base(t) in _LAUNCHERS
    return False

pytest_plugins = ["pytester"]          # the guard's own can-fail test runs an isolated pytest


# BOTH GUARDS USE THEIR OWN MonkeyPatch, never the shared `monkeypatch` fixture: an autouse fixture that
# requests it creates it FIRST, so it is torn down LAST - after the test's other fixtures. A test that patched
# swap.stop to raise then had the rig's teardown run while the patch was still in place (R1204 follow-up:
# test_any_error_after_the_flip errored at teardown in the first whole-suite run with this file).
@pytest.fixture(autouse=True)
def _no_cloud_credentials_in_a_test(tmp_path_factory):
    """AND NO TEST HOLDS CLOUD CREDENTIALS. Several tools call pull_state/push_state IN-PROCESS, where the
    subprocess guard below cannot see them; and the production checkout, where tools/pretest.py runs this
    suite, has a .env. So every test runs with the R2 variables removed and core.r2_util reading a .env that
    does not exist: a real R2 client fails with "credentials are not set" instead of reaching the bucket.
    A test that needs a client fakes it (monkeypatch r2_util.client / creds), as they already do."""
    import os
    missing = str(tmp_path_factory.getbasetemp() / "no-such-dir" / ".env")
    with pytest.MonkeyPatch.context() as mp:
        for k in list(os.environ):
            if k.startswith(("R2_READ_", "R2_WRITE_", "CLOUDFLARE_API_TOKEN", "CF_API_TOKEN")):
                mp.delenv(k)
        # EMPTY, not absent (R1213): core.config.load_env() - which every connector's require() calls - does
        # os.environ.setdefault from the checkout's .env, so a deleted key came back. An empty one stays empty,
        # and core.r2_util ignores empty values.
        for side in ("READ", "WRITE"):
            for part in ("ENDPOINT", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY"):
                mp.setenv(f"R2_{side}_{part}", "")
        mp.setenv("CLOUDFLARE_API_TOKEN", "")
        # NO TEST SENDS MAIL: core/status_mail.py sends through Cloudflare or Resend whenever these are
        # set, and the production checkout's .env carries both. Empty, for the same reason as above.
        mp.setenv("CLOUDFLARE_EMAIL_TOKEN", "")
        mp.setenv("RESEND_API_KEY", "")
        # NO TEST WRITES A STEP OUTPUT OF THE JOB THAT RUNS THE SUITE: on a GitHub runner GITHUB_OUTPUT
        # names the real file of the pytest step, and updater.run appends to it when a state push is
        # refused. A test that wants the output sets its own file.
        mp.delenv("GITHUB_OUTPUT", raising=False)
        # NO TEST READS THE REAL UNCTAD CREDENTIALS. jobs/ingest_unctad_ds.creds() reads the environment
        # first and the checkout's .env second, and the production checkout has that .env. The dimension
        # request sends them as headers, and the title tool loads its OWN module object of the ingest, so
        # a test that patches `jobs.ingest_unctad_ds.creds` does not cover the tool's copy. Test values in
        # the environment cover every copy: a request that escaped a stand-in would carry these, not the
        # real ones.
        mp.setenv("UNCTAD_CLIENT_ID", "test-client-id-not-real")
        mp.setenv("UNCTAD_API_KEY", "test-api-key-not-real")
        try:
            from core import r2_util
        except Exception:                                # noqa: BLE001 - a test tree without core/
            r2_util = None
        if r2_util is not None:
            mp.setattr(r2_util, "ENV", missing)
        try:
            from core import config as core_config
        except Exception:                                # noqa: BLE001
            core_config = None
        if core_config is not None and hasattr(core_config, "_DEFAULT"):
            mp.setattr(core_config, "_DEFAULT", missing)
        yield


def _import_istat_pacer():
    """jobs/_istat_pacer, or None in a tree WITHOUT it. A tree that has the file but cannot import it fails
    loudly: silently running every test without the redirect and the stub is the R503 shape (a guard's own
    failure branch disarming it)."""
    import importlib.util
    try:
        spec = importlib.util.find_spec("jobs._istat_pacer")
    except (ImportError, ValueError):                    # no `jobs` package on the path at all
        spec = None
    if spec is None:
        return None
    from jobs import _istat_pacer                        # the file exists: an error here must fail the run
    return _istat_pacer


@pytest.fixture(autouse=True)
def _no_production_paths(tmp_path_factory):
    """AND NO TEST REACHES THE MACHINE'S OWN SELF-HOSTING PATHS. core.catalog_path.LOCK_PATH is E:\\econ_live\\
    state\\writer.lock - the machine's single-writer lock after T0. A test that forgot to point it elsewhere
    took it (R1227, tests/test_probe_csv_freshness_selfhost.py; it existed and was not changed, but a test must
    never hold what the live updater holds). The lock was one of five (R1230): the T0 flag (a test that forgot
    it runs pre-T0 or post-T0 by what the MACHINE is, not what the test says), the served blob store, the live
    catalogue build, and the checkout's catalogue - which in the production checkout, where tools/pretest.py
    runs this suite, IS the live build. Every test starts with paths of its own that do not exist yet (no
    folder is made: tests assert that no lock folder is created before T0); a test that sets its own path
    wins, since its setattr comes after this one."""
    import uuid
    try:
        from core import catalog_path, csv_proof, cutover
    except Exception:                                    # noqa: BLE001 - a test tree without core/
        yield
        return
    try:
        from updater import blob
    except Exception:                                    # noqa: BLE001
        blob = None
    try:
        # econdl keeps its OWN copies of the flag and the build (it cannot import core), plus the checkout's
        # catalogue; imported the way core.derive_csv makes the updater import it (the checkout's copy first)
        import core.derive_csv  # noqa: F401
        from econdl import _catalog as econdl_catalog
    except Exception:                                    # noqa: BLE001 - a test tree without the client
        econdl_catalog = None
    _istat_pacer = _import_istat_pacer()                 # the machine's ISTAT pacer state (DESIGN 6.8)
    own = tmp_path_factory.getbasetemp() / "machine-paths" / uuid.uuid4().hex
    with pytest.MonkeyPatch.context() as mp:
        if _istat_pacer is not None:
            # E:\research\econfindatalibrary\logs\istat_pacer is the lock and request log EVERY ISTAT request
            # on this workstation shares. A test that took it would pace production, or be paced by it.
            mp.setattr(_istat_pacer, "STATE_DIR", str(own / "istat_pacer"))
        mp.setattr(catalog_path, "LOCK_PATH", str(own / "state" / "writer.lock"))
        mp.setattr(csv_proof, "PROOF_DIR", str(own / "logs"))
        # the live state folder (E:'s data/_aqueduct): core/licence_targets.py appends its removal log there, and a
        # tool's pre-T0 refusal compares paths with it - no test may reach the real one (B24 review M7, R1940)
        mp.setattr(catalog_path, "LIVE_STATE_DIR", str(own / "live" / "data" / "_aqueduct"))
        mp.setattr(cutover, "FLAG_PATH", str(own / "CUTOVER"))
        mp.setattr(catalog_path, "BUILD_PATH", str(own / "live" / "data" / "catalog.db"))
        mp.setattr(catalog_path, "CHECKOUT_PATH", str(own / "checkout" / "data" / "catalog.db"))
        if blob is not None and hasattr(blob, "SELFHOST_BLOB_ROOT"):
            mp.setattr(blob, "SELFHOST_BLOB_ROOT", str(own / "blobs"))
        # the machine-wide "publish_<source>" locks live in E:'s logs/ (updater/writer_lock.py): core.derive_csv,
        # core.upload_r2 and derive_one take them for cbs_nl and gus_dbw, and a test must never hold the real one
        from updater import writer_lock
        (own / "live" / "logs").mkdir(parents=True, exist_ok=True)
        if hasattr(writer_lock, "LIVE_LOGS"):
            mp.setattr(writer_lock, "LIVE_LOGS", str(own / "live" / "logs"))
        if econdl_catalog is not None:
            for name, value in (("_CUTOVER_FLAG", cutover.FLAG_PATH), ("_BUILD_DB", catalog_path.BUILD_PATH),
                                ("_DEFAULT_DB", catalog_path.CHECKOUT_PATH)):
                if hasattr(econdl_catalog, name):
                    mp.setattr(econdl_catalog, name, value)
        yield


_PROCESS_KEYS = ("AQUEDUCT_BACKEND", "AQUEDUCT_DERIVE_WORKERS", "AQUEDUCT_DATA_ROOT", "AQUEDUCT_STATE_DIR")


@pytest.fixture(autouse=True)
def _no_process_leak(request):
    """AND NO TEST LEAVES THE PROCESS CHANGED. A tool that sets the store backend or changes directory when it is
    IMPORTED moved every later test onto R2 - 42 failures far from their cause (R1239), then one more from
    tools/rekey_ons_uk.py's import-time setdefault. The test that leaks now fails itself, and the values are put
    back so nothing after it inherits them. (This fixture requests nothing, so it is torn down after the test's
    own monkeypatch has undone its deliberate changes.)"""
    import os
    before = (os.getcwd(), {k: os.environ.get(k) for k in _PROCESS_KEYS})
    yield
    after = (os.getcwd(), {k: os.environ.get(k) for k in _PROCESS_KEYS})
    if after == before:
        return
    os.chdir(before[0])
    for k, v in before[1].items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v
    pytest.fail(f"{request.node.nodeid} left the process changed (cwd / store settings): {before} -> {after}",
                pytrace=False)


class NetworkRefused(ConnectionRefusedError):
    """Raised by _no_network_beyond_loopback. An OSError on purpose: code that swallows a failed connect still
    sees a failed connect, and the guard fails the test at teardown anyway."""


_LOOPBACK_NAMES = frozenset({"localhost", "localhost.localdomain", "ip6-localhost", "ip6-loopback"})


def _host_text(host) -> str:
    if isinstance(host, (bytes, bytearray)):
        host = bytes(host).decode("ascii", "replace")
    return str(host).strip().rstrip(".").lower()


def _is_istat_name(host) -> bool:
    h = _host_text(host)
    return h == "istat.it" or h.endswith(".istat.it")


def _is_local_address(host) -> bool:
    import ipaddress
    h = _host_text(host)
    if h in _LOOPBACK_NAMES:
        return True
    h = h.strip("[]").split("%", 1)[0]
    try:
        ip = ipaddress.ip_address(h)
    except ValueError:
        return False
    return ip.is_loopback or ip.is_unspecified


@pytest.fixture(autouse=True)
def _no_network_beyond_loopback(request):
    """AND NO TEST REACHES THE NETWORK BEYOND THIS MACHINE (review B of the ISTAT pacer, phase 1, item 1; 2026-11-25).

    The tests that touch ISTAT code replace `requests.get`, a Session factory or socket.create_connection with a
    fake, and the ISTAT pacer is a zero-wait stub in every test (V7). A test whose fake is BYPASSED - a switch from
    requests.get to a Session, a name bound with `from x import y` at import time - would send a REAL, UNPACED
    request to ISTAT from this workstation's IP (tools/pretest.py runs this suite in the production checkout), and
    ISTAT blocks an IP for 1 to 2 days. So in every test: a socket connect (connect / connect_ex, which
    create_connection, urllib3, http.client and ssl all reach) to anything but a loopback (or unspecified) address
    is refused, and so is any DNS lookup of an ISTAT name (`istat.it`, `*.istat.it`). The test FAILS at teardown
    even when the code under test swallows the refusal, as the state-sync guard does. What it does NOT see: a child
    process (a new interpreter loads no conftest), asyncio's Windows proactor (ConnectEx, not connect), and a raw
    `_socket.socket` connect (review B 3b: it slips past this guard; no ISTAT code makes one)."""
    import socket as _s
    refused = []
    real_connect, real_connect_ex = _s.socket.connect, _s.socket.connect_ex
    real_gai, real_ghbn, real_ghbn_ex = _s.getaddrinfo, _s.gethostbyname, _s.gethostbyname_ex
    af_unix = getattr(_s, "AF_UNIX", None)

    def _check(sock, address, what):
        if af_unix is not None and getattr(sock, "family", None) == af_unix:
            return
        host = address[0] if isinstance(address, (tuple, list)) and address else address
        if isinstance(host, (str, bytes, bytearray)) and _is_local_address(host):
            return
        refused.append(f"{what} {address!r}")
        raise NetworkRefused(f"test network guard: {what} to {address!r} refused (only loopback; tests/conftest.py)")

    def connect(self, address):
        _check(self, address, "connect")
        return real_connect(self, address)

    def connect_ex(self, address):
        _check(self, address, "connect_ex")
        return real_connect_ex(self, address)

    def _dns(name, what):
        if _is_istat_name(name):
            refused.append(f"{what} {name!r}")
            raise NetworkRefused(f"test network guard: DNS lookup of ISTAT name {name!r} refused (tests/conftest.py)")

    def getaddrinfo(host, *a, **k):
        _dns(host, "getaddrinfo")
        return real_gai(host, *a, **k)

    def gethostbyname(host):
        _dns(host, "gethostbyname")
        return real_ghbn(host)

    def gethostbyname_ex(host):
        _dns(host, "gethostbyname_ex")
        return real_ghbn_ex(host)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(_s.socket, "connect", connect)
        mp.setattr(_s.socket, "connect_ex", connect_ex)
        mp.setattr(_s, "getaddrinfo", getaddrinfo)
        mp.setattr(_s, "gethostbyname", gethostbyname)
        mp.setattr(_s, "gethostbyname_ex", gethostbyname_ex)
        yield
    if refused:
        pytest.fail(f"{request.node.nodeid} tried the network beyond loopback (refused, but the attempt is the bug): "
                    f"{refused[:3]}", pytrace=False)


def pytest_configure(config):
    config.addinivalue_line("markers", "state_sync_refusal_expected: the guard's own can-fail test")
    config.addinivalue_line("markers", "wrangler_refusal_expected: the wrangler guard's own can-fail test")
    config.addinivalue_line("markers", "istat_pacer_real: this test runs the REAL jobs/_istat_pacer (tmp folder, "
                                       "never the machine's); every other test gets the zero-wait stub")


ISTAT_PACER_REAL_SLEEP_MAX_S = 2.0


class ZeroWaitIstatPacer:
    """THE RECORDING, ZERO-WAIT ISTAT PACER every test gets unless it opts in to the real one (verdict V7).

    On Linux CI the real pacer is in fail-safe ALWAYS (one token per 64 s); on the workstation a tmp folder is
    in shared mode (16 s per token). A test that reaches the fetcher's update() or the crawler with a real clock
    would then sleep for real. So this stand-in answers every call at once: a token whose slot is the caller's
    clock now (mode "stub"), and it raises WindowEnd only where a zero wait would (now > deadline - 1 s, the
    real rule). Every call is recorded in `calls` for the rigs to assert on. It is installed through the
    module's _TEST_OVERRIDE seam, which the real functions check first, so it reaches every importer whatever
    its import style."""

    def __init__(self):
        self.calls = []

    @staticmethod
    def _now(clock):
        import time as _time
        return (clock if clock is not None else _time).time()

    def acquire(self, participant, host, kind, path_class, *, deadline_ts=None, flow=None, clock=None):
        from jobs import _istat_pacer as pacer
        now = self._now(clock)
        self.calls.append(("acquire", participant, host, kind, path_class, flow, deadline_ts, now))
        if deadline_ts is not None and now > float(deadline_ts) - 1.0:
            raise pacer.WindowEnd("zero-wait stub: now is later than deadline - 1 s", slot=now,
                                  deadline_ts=deadline_ts)
        return pacer.Token(f"stub-{len(self.calls)}", now, 0.0, "stub", participant, pacer.host_of(host), kind,
                           path_class, flow, start=now)

    def outcome(self, token, text, elapsed_s):
        self.calls.append(("outcome", getattr(token, "id", None), text, elapsed_s))

    def penalize(self, seconds, participant, clock=None):
        now = self._now(clock)
        self.calls.append(("penalize", seconds, participant, now))
        return now + float(seconds)

    def begin_turn(self, end_ts=None, clock=None):
        self.calls.append(("begin_turn", end_ts))
        return True

    def end_turn(self, clock=None):
        self.calls.append(("end_turn",))
        return True

    def yield_to_turn(self, log=None, clock=None):
        self.calls.append(("yield_to_turn",))
        return 0.0

    def describe(self):
        self.calls.append(("describe",))
        return "[istat-pacer] state (test stub); mode stub (zero-wait); gap 16 s; budget 4/min"


@pytest.fixture(autouse=True)
def _istat_pacer_zero_wait(request):
    """AND NO TEST SLEEPS FOR REAL ON THE ISTAT PACER (verdict V7). Every test gets ZeroWaitIstatPacer; a test
    marked `istat_pacer_real` runs the real module (its folder is the tmp one _no_production_paths set). Either
    way the test FAILS at teardown when the pacer slept more than ISTAT_PACER_REAL_SLEEP_MAX_S of REAL time in
    this process, and the module's per-process memory (own last start, fail-safe episode, counters) starts
    empty and is cleared after. Harmless while nothing imports the pacer: it only sets module attributes.

    LIMIT (review_A condition 7): the guard counts THIS process only. A child process a test starts (the
    Windows subprocess tests' tests/_istat_pacer_child.py, which sleep for real by design and are skipped on
    Linux CI) is not counted here; those tests bound each child's own reported sleep instead."""
    import os
    pacer = _import_istat_pacer()
    if pacer is None:                                    # a tree without the pacer
        yield
        return
    real = request.node.get_closest_marker("istat_pacer_real") is not None
    production = os.path.normcase(os.path.abspath(pacer.PRODUCTION_STATE_DIR))   # read BEFORE any test patch
    pacer._reset_process_state()
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(pacer, "_TEST_OVERRIDE", None if real else ZeroWaitIstatPacer())
        mp.setattr(pacer, "_REAL_SLEPT_S", 0.0)
        yield
        slept = pacer._REAL_SLEPT_S
        tried = [p for p in pacer._OPENED_PATHS
                 if os.path.normcase(os.path.abspath(p)).startswith(production + os.sep)]
    pacer._reset_process_state()
    if tried:
        pytest.fail(f"{request.node.nodeid} made the ISTAT pacer try the MACHINE's state folder {production} "
                    f"({tried[:2]}); a test must use its own folder (DESIGN 6.8)", pytrace=False)
    if slept > ISTAT_PACER_REAL_SLEEP_MAX_S:
        pytest.fail(f"{request.node.nodeid} slept {slept:.2f} s of REAL time inside jobs/_istat_pacer "
                    f"(limit {ISTAT_PACER_REAL_SLEEP_MAX_S:g} s): give the pacer a fake clock, or let the "
                    f"zero-wait stub answer (verdict V7)", pytrace=False)


@pytest.fixture(autouse=True)
def _no_state_sync_from_a_test(request):
    started, wrangler = [], []
    real = subprocess.Popen

    class _Guarded(real):
        def __init__(self, args, *a, **k):
            flat = args if isinstance(args, (str, bytes)) else " ".join(map(str, args))
            flat = flat.decode() if isinstance(flat, bytes) else flat
            if any(f in flat for f in _FORBIDDEN):
                started.append(flat)
                raise RuntimeError(f"a test started a state sync: {flat[:160]} (tests/conftest.py, R1204)")
            if _starts_a_wrangler(args):
                wrangler.append(flat)
                raise RuntimeError(f"a test started a real wrangler: {flat[:160]} (tests/conftest.py)")
            super().__init__(args, *a, **k)
    import os
    real_system = os.system

    def _system(cmd):
        if any(f in str(cmd) for f in _FORBIDDEN):          # R1213: os.system bypassed the Popen guard
            started.append(str(cmd))
            raise RuntimeError(f"a test started a state sync: {str(cmd)[:160]} (tests/conftest.py, R1204)")
        if _starts_a_wrangler(str(cmd)):
            wrangler.append(str(cmd))
            raise RuntimeError(f"a test started a real wrangler: {str(cmd)[:160]} (tests/conftest.py)")
        return real_system(cmd)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(subprocess, "Popen", _Guarded)
        mp.setattr(os, "system", _system)
        yield
    if not request.node.get_closest_marker("wrangler_refusal_expected"):
        assert not wrangler, f"this test started a real wrangler (refused, but the attempt is the bug): {wrangler}"
    if request.node.get_closest_marker("state_sync_refusal_expected"):
        return
    assert not started, f"this test started a state sync (refused, but the attempt is the bug): {started}"



@pytest.fixture(autouse=True)
def _fresh_merge_served_cache():
    """AND NO TEST INHERITS ANOTHER TEST'S REGISTRY. derive._merge_served_sources() caches the registry's
    csv_merge_served set on the function (#79). A test that read it while the registry was faked left a set
    without ecb, and every later ecb merge test uploaded an unmerged CSV (found by the 2026-09-28 merge train,
    order-dependent: the full suite's order hid it). Cleared before and after each test."""
    from updater import derive
    derive._merge_served_sources._cache = None
    # The orchestrator's registry caches likewise (PR-1 review F4): a test that faked the registry while
    # _csv_derive_workers or _csv_grain filled its cache would hand later tests a fake width or grain - and a
    # declared width passes `workers=` to stubs without **kwargs (the run-34166306918 class). Restored to what
    # it was before the test (a COPY, so an in-place change cannot leak). Before the first load that state is
    # None, so in practice this clears, and each test that reaches the CSV phase re-reads the registry.
    try:
        from updater import orchestrate
    except Exception:                                    # noqa: BLE001
        orchestrate = None
    saved = None
    if orchestrate is not None:
        _w = getattr(orchestrate._csv_derive_workers, "_cache", None)
        saved = (dict(_w) if _w is not None else None,
                 dict(orchestrate._csv_grain.__dict__.get("_cache") or {}))
    # The csv_misses_from hold decision (Fix B PR-2) is run-scoped: no test inherits another's. None = no
    # decision, which HOLDS a source that declares csv_misses_from (fail closed) and touches no other.
    if orchestrate is not None:
        orchestrate._CSV_MISSES_HOLD = None
    yield
    derive._merge_served_sources._cache = None
    if orchestrate is not None:
        orchestrate._CSV_MISSES_HOLD = None
    if orchestrate is not None and saved is not None:
        orchestrate._csv_derive_workers._cache = dict(saved[0]) if saved[0] is not None else None
        orchestrate._csv_grain._cache = dict(saved[1])


_ALARM_MODULES = ("updater.orchestrate", "updater.derive")


@pytest.fixture(autouse=True)
def _no_release_calendar_from_the_network():
    """A pass of a source with `release_calendar` (bea) reads its publisher's public calendar first. In a test the calendar
    counts as "not readable", without a request; tests/test_release_calendar.py puts its own calendars in."""
    from updater import release_calendar as rc
    before, rc._read = rc._read, {p: rc.CalendarProblem("no network in a test") for p in rc.PUBLISHERS}
    yield
    rc._read = before


@pytest.fixture(autouse=True)
def _alarm_state_isolation():
    """NO TEST INHERITS ANOTHER TEST'S ALARM PLUMBING (2026-09-29). HARDENING: the 2026-09-28 fence-test failures
    were TIMING, not a leak (fixed in the `alarm` fixture of tests/test_derive_fence_aware.py); no test in the suite
    was found to leak this state. This guard makes one that ever does fail by name.

    tests/test_derive_fence_aware.py emulates SIGALRM with a SIGINT handler that runs orchestrate._deliver_alarm,
    and derive catches the trip as `except fence`, where fence is UnitTimeout imported LAZILY from
    sys.modules['updater.orchestrate']. So its results depend on process-wide state another test can leave behind:
      - orchestrate._DEFER_ALARM / _ALARM_PENDING (a deferred trip swallowed or delivered in the wrong test),
      - orchestrate.UNIT_TIMEOUT_FIRED (derive's _raise_if_fence_in_disguise turns a plain error into the fence),
      - a replaced sys.modules['updater.orchestrate' / 'updater.derive'] (two UnitTimeout classes: the trip is
        raised as one and caught as the other, and derive's `except Exception` swallows it - "DID NOT RAISE"),
        AND the `updater` package's attribute for it (derive._wait_slice reads `from . import orchestrate`, which is
        the package attribute, not sys.modules - a re-import rebinds both), AND orchestrate.UnitTimeout itself
        (importlib.reload keeps the module object but makes a new class),
      - the SIGINT handler.
    Each test starts clean, and a test that LEAVES any of these changed fails at its own teardown, naming it -
    instead of a fence test failing three files later with a message that points nowhere.

    Minimal order, measured on 2026-09-29: one test that pops and re-imports updater.orchestrate, run before
    tests/test_derive_fence_aware.py, gives 14 x "DID NOT RAISE UnitTimeout" on main; with this guard the
    re-importing test fails by name and the fence file passes."""
    import signal
    import sys
    import updater
    from updater import derive, orchestrate                     # noqa: F401 - both present BEFORE the snapshot,
    mods = {k: sys.modules.get(k) for k in _ALARM_MODULES}     # or a first import would read as a replacement
    attrs = {k: getattr(updater, k.rpartition(".")[2], None) for k in _ALARM_MODULES}
    fence_cls = orchestrate.UnitTimeout
    sigint = signal.getsignal(signal.SIGINT)
    orchestrate._DEFER_ALARM, orchestrate._ALARM_PENDING, orchestrate.UNIT_TIMEOUT_FIRED = False, None, False
    yield
    left = []
    for k, m in mods.items():
        if sys.modules.get(k) is not m:
            left.append(f"sys.modules[{k!r}] replaced")
            sys.modules[k] = m
        name = k.rpartition(".")[2]
        if getattr(updater, name, None) is not attrs[k]:
            left.append(f"the updater package's {name!r} attribute replaced")
            setattr(updater, name, attrs[k])
    orch = mods["updater.orchestrate"]
    if orch.UnitTimeout is not fence_cls:
        left.append("orchestrate.UnitTimeout is a different class (a reload?)")
        orch.UnitTimeout = fence_cls
    if orch._DEFER_ALARM or orch._ALARM_PENDING is not None:
        left.append(f"orchestrate._DEFER_ALARM={orch._DEFER_ALARM!r} / _ALARM_PENDING={orch._ALARM_PENDING!r}")
    if orch.UNIT_TIMEOUT_FIRED:
        left.append("orchestrate.UNIT_TIMEOUT_FIRED=True")
    orch._DEFER_ALARM, orch._ALARM_PENDING, orch.UNIT_TIMEOUT_FIRED = False, None, False
    if signal.getsignal(signal.SIGINT) is not sigint:
        left.append("the SIGINT handler")
        signal.signal(signal.SIGINT, sigint)
    if left:
        pytest.fail("this test left process-wide alarm state changed (restored now): " + "; ".join(left))


@pytest.fixture
def live_checkout(tmp_path, monkeypatch):
    """Make this process THE LIVE CHECKOUT for the test. After T0, catalog_path.writer_lock() (R1253) and the served
    store refuse any other checkout - by comparing the code's own root, config.ROOT, config.DATA_ROOT, ECONDL_DATA
    and ECONDL_CATALOG with core.catalog_path.LIVE_STORE_ROOT / BUILD_PATH - so a test that takes the lock after T0
    requests this. It does not move BUILD_PATH or LOCK_PATH; the test's own fixture does that."""
    from core import catalog_path
    from updater import blob, config
    root = tmp_path / "live_checkout"
    (root / "data" / "clean_full").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(catalog_path, "LIVE_STORE_ROOT", str(root))
    monkeypatch.setattr(blob, "_code_root", lambda: str(root))
    monkeypatch.setattr(config, "ROOT", str(root))
    monkeypatch.setattr(config, "DATA_ROOT", str(root / "data" / "clean_full"))
    monkeypatch.delenv("ECONDL_DATA", raising=False)
    monkeypatch.delenv("ECONDL_CATALOG", raising=False)
    blob._live_checkout_ok.clear()
    return root


@pytest.fixture
def healthy_values(monkeypatch):
    """The mail is never green without a result of the value check. A test about another part of the mail asks for
    this healthy result; the absent, old and red results are in tests/test_value_check_wiring.py."""
    import datetime as dt
    from updater import value_check
    at = dt.datetime.now(dt.timezone.utc).isoformat()                     # one time: a test may compare two mails
    monkeypatch.setattr(value_check, "read_local", lambda _d: {
        "generated_utc": at, "sources": {}, "red": [], "not_measured": [],
        "files_changed": 0, "files_listed": 0, "files_not_read": 0, "run_id": value_check.this_run()})
