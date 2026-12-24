"""Shared parts of the S5 level tools (T0 plan items B19, B20, B25, B27). A library: it runs nothing by itself.

READ-ONLY R2. `open_client()` gives a client behind two locks, taken over from the reviewed helper
F:/work/owed_pay/tools/_r2ro.py (review AR-475) so that the committed tools do not depend on an untracked file:
  1. ReadOnlyS3 offers only the operations it was opened for; any other attribute raises;
  2. a botocore before-call hook, registered FIRST, refuses every other operation before it is signed or sent.
A client with no botocore event system is refused (R1731). It counts each logical request (class A = list, class B =
head and get), so a tool reports its own cost. The credentials are loaded in-process by core/r2_util.py with
client(write=False, require_read_key=True): the read-only key, or a refusal; there is no fallback to the write key.
This file opens no key file and prints no message of a client error (it can carry the endpoint): only error_code().

`ECON_R2_REPO` may name another checkout whose core/r2_util.py loads the key (a clone on F: holds none). Only that
ONE file is loaded from it; the rest of the code is this checkout's.

AFTER T0 the cloud copy is frozen and local is the truth: open_client() refuses.
"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import importlib.util
import json
import os
import re
import sys
import tempfile
import threading

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
for _p in (ROOT, os.path.dirname(os.path.abspath(__file__))):
    if _p not in sys.path:
        sys.path.insert(0, _p)

BUCKET = "econ-data"
ROOTS = ("clean_full", "clean_grouped")          # tools/footer_diff.py ROOTS, pinned equal by a test
READS = frozenset({"ListObjectsV2", "HeadObject", "GetObject"})
MAX_WORKERS = 24
MIB = 1 << 20
SOURCE_RE = re.compile(r"^[A-Za-z0-9_]{1,80}$")
_SAFE_CODE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")


class Refused(RuntimeError):
    """The tool may not continue. The text is safe to print."""


class WriteRefused(RuntimeError):
    """An operation the client was not opened for."""


def utcnow() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_utc(s: str) -> dt.datetime:
    d = dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    if d.tzinfo is None:
        raise ValueError(f"a time with no zone: {s!r}")
    return d.astimezone(dt.timezone.utc)


# ---- the read-only client --------------------------------------------------------------------------------------

def error_code(exc: BaseException) -> str:
    """A short, safe code. The message text is never read."""
    resp = getattr(exc, "response", None)
    if isinstance(resp, dict):
        code = (resp.get("Error") or {}).get("Code")
        status = (resp.get("ResponseMetadata") or {}).get("HTTPStatusCode")
        if isinstance(code, str) and _SAFE_CODE.match(code):
            return code
        return str(status) if isinstance(status, int) else "ClientError"
    name = type(exc).__name__
    return name if _SAFE_CODE.match(name) else "Exception"


def is_404(exc: BaseException) -> bool:
    resp = getattr(exc, "response", None)
    if not isinstance(resp, dict):
        return False
    return ((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode") == 404
            or (resp.get("Error") or {}).get("Code") in ("404", "NoSuchKey", "NotFound"))


class ReadOnlyS3:
    _CALL = {"list_objects_v2": "ListObjectsV2", "head_object": "HeadObject", "get_object": "GetObject"}

    def __init__(self, client, operations=READS):
        ops = frozenset(operations)
        if not ops or ops - READS:
            raise WriteRefused("only list, head and get can be allowed")
        events = getattr(getattr(client, "meta", None), "events", None)
        if events is None:
            raise WriteRefused("the R2 client has no botocore event system, so the read-only hook cannot be "
                               "installed - refusing to use it")

        def refuse(model=None, **_kw):
            if getattr(model, "name", None) not in ops:
                raise WriteRefused(f"refused the operation {getattr(model, 'name', None)}")

        events.register_first("before-call.*.*", refuse, unique_id="levelkit-ro-any")
        events.register_first("before-call.s3", refuse, unique_id="levelkit-ro-s3")
        s = object.__setattr__
        s(self, "_client", client)
        s(self, "_ops", ops)
        s(self, "_lock", threading.Lock())
        s(self, "counts", {"list": 0, "head": 0, "get": 0})

    def _go(self, name, short, kw):
        if self._CALL[name] not in self._ops:
            raise WriteRefused(f"refused the call {name}: this client was not opened for it")
        with self._lock:
            self.counts[short] += 1
        return getattr(self._client, name)(**kw)

    def list_objects_v2(self, **kw):
        return self._go("list_objects_v2", "list", kw)

    def head_object(self, **kw):
        return self._go("head_object", "head", kw)

    def get_object(self, **kw):
        return self._go("get_object", "get", kw)

    def __getattr__(self, name):
        raise WriteRefused(f"read-only client: refused the call {name}")

    def __setattr__(self, name, value):
        raise WriteRefused(f"read-only client: refused to set {name}")


def _r2_util():
    repo = os.environ.get("ECON_R2_REPO")
    if not repo:
        from core import r2_util                                        # noqa: PLC0415
        return r2_util
    path = os.path.join(repo, "core", "r2_util.py")
    if not os.path.isabs(repo) or not os.path.isfile(path):
        raise Refused("ECON_R2_REPO does not name a checkout with core/r2_util.py")
    spec = importlib.util.spec_from_file_location("_econ_r2_util", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def open_client(operations=READS, pool: int = MAX_WORKERS) -> ReadOnlyS3:
    from core.cutover import refuse_if_cut_over                          # noqa: PLC0415
    refuse_if_cut_over("a read of the cloud copy to level the local store (after T0 local is the truth)")
    return ReadOnlyS3(_r2_util().client(write=False, pool=pool, require_read_key=True), operations)


def list_prefix(s3, prefix: str, delimiter: str | None = None, max_pages: int = 2000):
    """(objects, common prefixes). A malformed page, a key outside the prefix, a page with no next token or a
    listing longer than max_pages RAISES: a part of a listing is never returned as the listing."""
    objs, subs, tok, pages = [], [], None, 0
    while True:
        if pages >= max_pages:
            raise RuntimeError(f"the listing is longer than {max_pages} pages - refused, not cut")
        kw = {"Bucket": BUCKET, "Prefix": prefix}
        if delimiter:
            kw["Delimiter"] = delimiter
        if tok:
            kw["ContinuationToken"] = tok
        r = s3.list_objects_v2(**kw)
        pages += 1
        for o in r.get("Contents") or []:
            if not str(o.get("Key", "")).startswith(prefix):
                raise RuntimeError("the listing returned a key outside the prefix")
            objs.append(o)
        subs += [p["Prefix"] for p in r.get("CommonPrefixes") or []]
        if not r.get("IsTruncated"):
            return objs, subs
        tok = r.get("NextContinuationToken")
        if not tok:
            raise RuntimeError("a listing page is truncated but has no continuation token")


def norm_etag(e) -> str:
    return str(e or "").strip().strip('"')


# ---- md5 against an ETag, by stream ----------------------------------------------------------------------------

def _part_sizes(size: int, n: int) -> list:
    """The part sizes to try: 8 and 64 MiB, then each whole MiB that gives n parts (import_from_r2.etag_matches)."""
    out = [p for p in (8 * MIB, 64 * MIB) if max(1, -(-size // p)) == n]
    if n >= 1 and size:
        lo = max(1, -(-size // n) // MIB)
        hi = (size // max(1, n - 1)) // MIB if n > 1 else size // MIB + 1
        out += [m * MIB for m in range(lo, hi + 1) if -(-size // (m * MIB)) == n and m * MIB not in out]
    return out


def file_matches_etag(path: str, etag: str) -> bool | None:
    """True = the file's bytes are the object's. False = proven other (a plain ETag). None = cannot be told: a
    multipart ETag that no whole-MiB part size gives. The caller must count None as a failure."""
    etag = norm_etag(etag)
    if re.fullmatch(r"[0-9a-f]{32}", etag):
        h = hashlib.md5()
        with open(path, "rb") as f:
            for b in iter(lambda: f.read(8 * MIB), b""):
                h.update(b)
        return h.hexdigest() == etag
    m = re.fullmatch(r"[0-9a-f]{32}-(\d+)", etag)
    if not m:
        return None
    # The most likely part size alone, then all the others together: at most two reads of a file, not one for each size.
    sizes = _part_sizes(os.path.getsize(path), int(m.group(1)))
    return True if any(group and etag in _multipart_etags(path, group) for group in (sizes[:1], sizes[1:])) else None


def _multipart_etags(path: str, sizes: list) -> set:
    """The ETag that each part size (a whole number of MiB) gives, from ONE read of the file."""
    run = {ps: [b"", hashlib.md5()] for ps in sizes}                     # the digests of the whole parts, the open part
    done = 0
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(MIB), b""):
            done += len(b)
            for ps, st in run.items():
                st[1].update(b)
                if done % ps == 0:
                    st[0], st[1] = st[0] + st[1].digest(), hashlib.md5()
    out = set()
    for ps, (digests, h) in run.items():
        if done % ps or not digests:
            digests += h.digest()
        out.add(f"{hashlib.md5(digests).hexdigest()}-{len(digests) // 16}")
    return out


def md5_file(path: str) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(8 * MIB), b""):
            h.update(b)
    return h.hexdigest()


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(8 * MIB), b""):
            h.update(b)
    return h.hexdigest()


# ---- output, lists ---------------------------------------------------------------------------------------------

def _within(p: str, root: str) -> bool:
    try:
        return os.path.commonpath([p, root]) == root
    except ValueError:                       # two drives
        return False


def out_dir(path: str) -> str:
    """An absolute folder on F: or below the system temp folder, not inside a checkout's data."""
    if not path or not os.path.isabs(path):
        raise Refused("the output folder must be an absolute path")
    p = os.path.normcase(os.path.realpath(path))
    tmp = os.path.normcase(os.path.realpath(tempfile.gettempdir()))
    if not (os.path.splitdrive(p)[0] == "f:" or _within(p, tmp)):
        raise Refused("the output folder must be on F: or below the system temp folder")
    if _within(p, os.path.normcase(os.path.realpath(ROOT))):
        raise Refused("the output folder must not be inside the checkout")
    os.makedirs(path, exist_ok=True)
    return path


def write_json(path: str, obj) -> None:
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        json.dump(obj, f, indent=1, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def append_line(path: str, obj) -> None:
    """One JSON line, on the disk before this returns (an intent must outlive a kill, R612)."""
    with open(path, "a", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(obj, sort_keys=True) + "\n")
        f.flush()
        os.fsync(f.fileno())


def read_json(path: str):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def write_tsv(path: str, cols, rows) -> None:
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, delimiter="\t", lineterminator="\n")
        w.writerow(cols)
        for r in rows:
            w.writerow([r.get(c, "") for c in cols])
    os.replace(tmp, path)


def read_tsv(path: str, cols) -> list:
    """The rows of a reviewed list. A missing column, or a row with another number of cells, is refused."""
    with open(path, encoding="utf-8-sig", newline="") as f:
        rows = [r for r in csv.reader(f, delimiter="\t") if r and not r[0].startswith("#")]
    if not rows or [c for c in cols if c not in rows[0]]:
        raise Refused(f"{os.path.basename(path)}: the header must hold the columns {', '.join(cols)}")
    head, out = rows[0], []
    for i, r in enumerate(rows[1:], 2):
        if len(r) != len(head):
            raise Refused(f"{os.path.basename(path)}: row {i} has {len(r)} cells, the header has {len(head)}")
        out.append({k: v.strip() for k, v in zip(head, r)})
    return out


# ---- names that are never printed or written (R888) ------------------------------------------------------------

class Withheld:
    """Answers one question: may this name be shown? Only YES or NO leaves the class, never the name or a count.
    A gate that cannot be read stops the tool: it is not an empty gate."""

    def __init__(self, gate=None):
        if gate is None:
            from core import gen_denylist                                # noqa: PLC0415
            if not os.path.exists(gen_denylist.OUT):
                raise Refused("the worker gate (api/worker/src/denylist.ts) is absent")
            try:
                gate = gen_denylist.committed_gate()
            except Exception as e:                                       # noqa: BLE001
                raise Refused(f"the worker gate cannot be read ({type(e).__name__})") from None
        self._gate = {g.lower() for g in gate if g}
        self.hit = False

    def source(self, src: str) -> bool:
        """True = this source is withheld; the fact is remembered, the name is not."""
        if src.lower() in self._gate:
            self.hit = True
            return True
        return False

    def text(self, s: str) -> bool:
        """True = a withheld name stands somewhere in this text (for a file that is in no store folder)."""
        if any(g in s.lower() for g in self._gate):
            self.hit = True
            return True
        return False


def registry_sources(path: str | None = None) -> dict:
    """{store folder: {"sources": [ids], "local": bool, "paused": bool}} from updater/registry.yaml. The folder is out_dir, else
    the source_id (tools/mirror_sync.py r2_authoritative, AR-464). An entry that writes more folders names them in
    second_dirs; each is a row of its own."""
    import yaml                                                          # noqa: PLC0415
    with open(path or os.path.join(ROOT, "updater", "registry.yaml"), encoding="utf-8") as f:
        ents = (yaml.safe_load(f) or {}).get("sources") or []
    out = {}
    for e in ents:
        for d in (e.get("out_dir") or e["source_id"], *(e.get("second_dirs") or ())):
            r = out.setdefault(d, {"sources": [], "local": False, "paused": False})
            r["sources"].append(e["source_id"])
            r["local"] = r["local"] or e.get("run_location") == "local"
            r["paused"] = r["paused"] or bool(e.get("paused"))
    if not out:
        raise Refused("updater/registry.yaml holds no source")
    return out


def below_normal() -> str:
    """Lower this process; a failure REFUSES (the run rules ask for it)."""
    import psutil                                                        # noqa: PLC0415
    p = psutil.Process()
    if os.name == "nt":
        p.nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
        if p.nice() != psutil.BELOW_NORMAL_PRIORITY_CLASS:
            raise Refused("the process priority could not be lowered")
        return "BelowNormal"
    # A process that is lower already stays there: without root, a raise is refused by the system.
    p.nice(max(10, p.nice()))
    return f"nice {p.nice()}"
