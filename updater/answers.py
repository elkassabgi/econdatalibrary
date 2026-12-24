"""What the publisher answered in one unit's pass. A pass that got no good answer is an error, not "no change".

WHY (2026-12-24). A dead address answers 404 to everything. Thirteen loaders then booked "no new data" or "deferred", because the fact
was lost before it reached the Tally: a floor that is above the number of items, or a function that returns [] for a 404. A repair in each
fetcher can be forgotten in the next one, so this module looks at the answers below all of them.

    with answers.watch() as seen:
        res = strat.run(...)
    seen.judge(unit, res, wrote)        # raises DefinitiveError or TransientError, or returns

It wraps requests' HTTPAdapter.send and urllib's OpenerDirector.open, the only two clients of the fetchers
(tests/test_answers.py scans the imports), and puts both back. boto3 uses neither, so our own store is not counted.

RULE A, an error. The pass wrote nothing, no GET or POST got a good answer, and at least one was refused.
RULE B, only a printed line (since 2026-12-24, for seven daily passes; then a person decides). At least three different addresses below one
path were refused and none there was good. See PATHS.

WHAT IT DOES NOT CATCH. A dead address that sends us to a home page: 200 is good here. A probe before the pass (detect_change) that gives
the same token for ever. One dead item among good ones: Tally.missing_unit. Jobs that do not run through the orchestrator. A pass that asked
only a helper host (HELPER_HOSTS), not the publisher."""
from __future__ import annotations

import collections
import contextlib
import http.client
import re
import threading
import urllib.request
import weakref
from urllib.parse import urlsplit

import requests

from .errors import DefinitiveError, TransientError

# Not the publisher: a good answer from here says nothing about the source.
HELPER_HOSTS = re.compile(r"(?:^|\.)(?:api\.github\.com|api\.cloudflare\.com|r2\.cloudflarestorage\.com|econdatalibrary\.com)$", re.I)
# Sources for which a refused request is a normal answer. Rule A then needs FEW_PATHS different addresses, and rule B does not look.
# Each name has its reason here; tests/test_answers.py holds the list.
REFUSED_IS_NORMAL = {
    "ecb": "a flow without a change since the asked day answers 404",
    "istat": "a flow that this host does not serve answers 404, and one turn asks only a few flows",
    "fsi_fundforpeace": "a dead link of one listed year is a note by decision (R2209)",
}
FEW_PATHS = 5
# (source, method, code) that is neither good nor refused: a bfs query that is too large answers 403, and the fetcher splits it.
NOT_A_REFUSAL = {("bfs", "POST", 403)}
PATHS = 3                    # rule B: so many different refused addresses below one path
_MAX_PATHS = 50_000          # the memory of one pass; the counts go on after it
_depth = threading.local()


def _kind(source, method, code) -> str:
    """good | refused | busy | moved | other. A code of None: no answer at all."""
    if code is None or code in (408, 425, 429) or code >= 500:
        return "busy"
    if (source, method, code) in NOT_A_REFUSAL:
        return "other"
    if 200 <= code < 300 or code == 304:
        return "good"
    return "moved" if 300 <= code < 400 else "refused" if code >= 400 else "other"


class Watch:
    """The answers of one unit. Host and path only: a query can hold a key, so it is never kept."""

    def __init__(self, source: str):
        self.source = source
        self.lock = threading.Lock()
        self.open = True
        # A thread of the unit before can live on. Its answers belong to nobody (review Round 200, G13).
        self.old = weakref.WeakSet(t for t in threading.enumerate() if t is not threading.current_thread())
        self.codes = collections.Counter()                    # (kind, code)
        self.paths: dict = {}                                 # (host, part, part, ...) -> set of kinds
        self.moved: dict = {}                                 # asked host -> host that answered

    def add(self, method, url, code, answered=None) -> None:
        if not self.open or method not in ("GET", "POST") or threading.current_thread() in self.old:
            return                                            # HEAD is a probe; some fetchers guess file names with it
        u = urlsplit(url)
        host = (u.hostname or "").lower()
        if not host or HELPER_HOSTS.search(host):
            return
        kind = _kind(self.source, method, code)
        path = (host, *[p for p in u.path.split("/") if p])
        to = (urlsplit(answered).hostname or "").lower() if answered else ""
        with self.lock:
            self.codes[kind, code] += 1
            if path in self.paths or len(self.paths) < _MAX_PATHS:
                self.paths.setdefault(path, set()).add(kind)
            if to and to != host:
                self.moved[host] = to

    def n(self, kind) -> int:
        return sum(v for (k, _c), v in self.codes.items() if k == kind)

    def text(self) -> str:
        """'12 x 404, 1 x 503, 2 x no answer' - every answer that was not good."""
        got = sorted(((c, v) for (k, c), v in self.codes.items() if k != "good"), key=lambda x: (-x[1], str(x[0])))
        return ", ".join(f"{v} x {'no answer' if c is None else c}" for c, v in got)

    def dead_paths(self) -> list:
        """The highest paths with at least PATHS different refused addresses below them and no other answer there."""
        nodes: dict = {}
        for path, kinds in self.paths.items():
            for d in range(1, min(len(path), 5) + 1):
                n = nodes.setdefault(path[:d], [0, 0])
                n[0] += kinds == {"refused"}
                n[1] += kinds != {"refused"}
        dead = sorted(p for p, (no, other) in nodes.items() if no >= PATHS and not other)
        return [("/".join(p), nodes[p][0]) for p in dead if p[:-1] not in dead]

    def judge(self, unit, res, wrote: bool) -> None:
        """Rule A raises, or marks the Result when that hands over work of an earlier pass. Rule B and a move to another host print one
        line each, also when the pass is ok."""
        name = unit.key
        good, refused, busy = self.n("good"), self.n("refused"), self.n("busy")
        for a, b in sorted(self.moved.items()):
            print(f"[answers] {name}: {a} sends us to {b}", flush=True)
        if self.source not in REFUSED_IS_NORMAL:
            for path, n in self.dead_paths():
                print(f"[answers] {name}: rule B, print only - would be refused: {n} different addresses below {path}, none good "
                      f"({self.text()})", flush=True)
        if wrote or res.status not in ("no_change", "partial"):
            return
        bad = [p for p, kinds in self.paths.items() if "refused" in kinds]
        if refused and not good and len(bad) >= (FEW_PATHS if self.source in REFUSED_IS_NORMAL else 1):
            what = "the address is dead or moved" if self.codes["refused", 404] + self.codes["refused", 410] > refused / 2 \
                else "the publisher refuses our requests"
            first = "/".join(min(bad))[:120]
            print(f"[answers] {name}: refused; the pass itself said {res.status}: {res.error}", flush=True)
            # "N/N sub-unit(s) REFUSED" is what health._STUCK_ALL_FAILED reads: such a pass is a failed day, not a good one.
            says = f"no good answer in this pass ({self.text()}); stored data kept" if busy > refused else (
                f"{len(bad)}/{len(bad)} sub-unit(s) REFUSED - no good answer in this pass ({self.text()}), first {first}: {what}; stored data kept")
            said = f"the pass itself said: {str(res.error)[:200].replace('; ', ', ')}" if res.error else ""
            # census gives CSVs that an EARLIER pass owes in its Result, whatever the publisher answers today, and takes its mark
            # away. An exception would lose them. A no_change Result with cursors only owes nothing: no CSV was made from it before.
            if res.changed_keys or res.cursor_cap_hit or res.csv_batch or res.build_receipt or (res.series_cursors and res.status == "partial"):
                res.status, res.error = "partial", (said + "; " if said else "") + says
                return
            raise (TransientError if busy > refused else DefinitiveError)(f"{self.source}: {says}" + (f"; {said}" if said else ""))


def _count(seen, *a) -> None:
    """A fault of the counter never reaches the fetcher."""
    try:
        seen.add(*a)
    except Exception as e:                                                                    # noqa: BLE001 - see above
        print(f"[answers] {seen.source}: an answer was not counted ({type(e).__name__})", flush=True)


@contextlib.contextmanager
def watch(source: str):
    """Count the answers of the pass inside. The two functions are put back at the end, also after an exception."""
    seen = Watch(source)
    send, opened = requests.adapters.HTTPAdapter.send, urllib.request.OpenerDirector.open
    errors = (OSError, http.client.HTTPException)            # requests' exceptions are OSErrors; the hard limit is none and is no answer

    def counted_send(self, request, *a, **k):
        try:
            r = send(self, request, *a, **k)
        except errors:
            _count(seen, request.method, request.url, None)
            raise
        _count(seen, request.method, request.url, r.status_code, _next_host(r))
        return r

    def counted_open(self, fullurl, data=None, *a, **k):
        if getattr(_depth, "n", 0):                          # a redirect calls open() again: only the outermost call counts
            return opened(self, fullurl, data, *a, **k)
        url = getattr(fullurl, "full_url", fullurl)
        method = fullurl.get_method() if hasattr(fullurl, "get_method") else "GET" if data is None else "POST"
        _depth.n = 1
        try:
            r = opened(self, fullurl, data, *a, **k)
        except errors as e:
            _count(seen, method, url, getattr(e, "code", None))
            raise
        finally:
            _depth.n = 0
        _count(seen, method, url, getattr(r, "status", None) or 200, getattr(r, "url", None))
        return r

    requests.adapters.HTTPAdapter.send, urllib.request.OpenerDirector.open = counted_send, counted_open
    try:
        yield seen
    finally:
        requests.adapters.HTTPAdapter.send, urllib.request.OpenerDirector.open = send, opened
        seen.open = False


def _next_host(r):
    """The place that a permanent redirect names, else None. requests asks it as a request of its own."""
    return requests.compat.urljoin(r.url or "", r.headers["location"]) if r.status_code in (301, 308) and "location" in r.headers else None
